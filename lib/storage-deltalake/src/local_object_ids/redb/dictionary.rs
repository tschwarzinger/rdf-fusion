use crate::local_object_ids::redb::blocks::{
    BlockBuilder, BlockDirectoryEntry, BlockStorage, block_slot, decompress_block,
};
use crate::local_object_ids::redb::cache::RedbObjectIdCache;
use crate::local_object_ids::redb::{
    BLOCKS_TABLE, FORMAT_VERSION, FORMAT_VERSION_KEY, ID_TO_TERM_TABLE, LAST_FREE_ID_KEY,
    METADATA_TABLE, NEXT_FREE_ID_KEY, RedbTerm, SYNCED_VERSION_KEY, TERM_TO_ID_TABLE,
    TERMS_LEN_KEY, TermHash, TermLocation, read_metadata_number,
    try_load_initial_claim_redb,
};
use crate::local_object_ids::{
    LocalDictionaryTerm, LocalObjectIdDictionary, LocalObjectIdDictionarySnapshot,
    LocalObjectIdError, LocalObjectIdTransaction, ObjectIdClaim, ObjectIdClaimer,
};
use async_trait::async_trait;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int64Array, RecordBatch};
use datafusion::arrow::datatypes::Int64Type;
use datafusion::common::runtime::SpawnedTask;
use rdf_fusion_encoding::EncodingArray;
use rdf_fusion_encoding::plain_term::{
    PlainTermArray, PlainTermArrayElementBuilder, PlainTermScalar,
};
use redb::{
    Database, Durability, ReadableDatabase, ReadableTable, ReadableTableMetadata, Table,
    Value, WriteTransaction,
};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};

/// Where the term blocks of a dictionary are stored.
pub(crate) enum BlockStorageConfig {
    File(PathBuf),
    Memory,
}

/// The state shared by a dictionary, its snapshots, and its transactions.
struct DictionaryStorage {
    db: Database,
    blocks: BlockStorage,
    /// The target size of new blocks.
    target_block_size: usize,
    /// An in-memory copy of [`BLOCKS_TABLE`], indexed by the block id.
    ///
    /// Entries of new blocks are added right before the redb transaction is committed, such that
    /// they are available to all readers that see the transaction.
    block_directory: RwLock<Vec<BlockDirectoryEntry>>,
}

impl DictionaryStorage {
    fn block_entry(
        &self,
        block_id: u32,
    ) -> Result<BlockDirectoryEntry, LocalObjectIdError> {
        self.block_directory
            .read()
            .expect("poisoned")
            .get(block_id as usize)
            .copied()
            .ok_or_else(|| {
                LocalObjectIdError::Corruption(format!("Unknown term block {block_id}"))
            })
    }
}

/// A [`LocalObjectIdDictionary`] backed by redb and a file of compressed term blocks.
///
/// See the [module documentation](super) for the storage layout. Use the
/// [`LocalDictionaryBuilder`](super::LocalDictionaryBuilder) to create instances.
#[derive(Clone)]
pub struct RedbLocalObjectIdDictionary {
    storage: Arc<DictionaryStorage>,
    claimer: Option<Arc<dyn ObjectIdClaimer>>,
    cache: Option<RedbObjectIdCache>,
}

impl std::fmt::Debug for RedbLocalObjectIdDictionary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedbLocalObjectIdDictionary")
            .field("cache", &self.cache)
            .finish_non_exhaustive()
    }
}

impl RedbLocalObjectIdDictionary {
    /// Opens a dictionary in the given database and block storage.
    pub(crate) fn try_new(
        db: Database,
        blocks: BlockStorageConfig,
        target_block_size: usize,
        cache: Option<RedbObjectIdCache>,
        claimer: Option<Arc<dyn ObjectIdClaimer>>,
    ) -> Result<Self, LocalObjectIdError> {
        let write_txn = db.begin_write()?;
        let (committed_len, block_directory) = {
            let mut metadata_table = write_txn.open_table(METADATA_TABLE)?;
            let format_version = metadata_table
                .get(FORMAT_VERSION_KEY)?
                .map(|v| v.value().to_owned());
            match format_version {
                Some(version) if version == FORMAT_VERSION => {}
                Some(version) => {
                    return Err(LocalObjectIdError::Corruption(format!(
                        "Unsupported local object id dictionary format version '{version}' (expected '{FORMAT_VERSION}')."
                    )));
                }
                None if metadata_table.is_empty()? => {
                    metadata_table.insert(FORMAT_VERSION_KEY, FORMAT_VERSION)?;
                }
                None => {
                    return Err(LocalObjectIdError::Corruption(
                        "The local object id dictionary uses an old storage format. Delete it to rebuild it from the global dictionary.".to_owned(),
                    ));
                }
            }
            let committed_len =
                read_metadata_number::<u64>(&metadata_table, TERMS_LEN_KEY)?.unwrap_or(0);

            let _ = write_txn.open_table(ID_TO_TERM_TABLE)?;
            let _ = write_txn.open_table(TERM_TO_ID_TABLE)?;
            let blocks_table = write_txn.open_table(BLOCKS_TABLE)?;
            let mut block_directory = Vec::with_capacity(blocks_table.len()? as usize);
            for entry in blocks_table.iter()? {
                let (block_id, block) = entry?;
                if block_id.value() as usize != block_directory.len() {
                    return Err(LocalObjectIdError::Corruption(
                        "The term block ids are not contiguous.".to_owned(),
                    ));
                }
                block_directory.push(block.value());
            }

            let blocks_end = block_directory.last().map_or(0, |(o, l)| o + u64::from(*l));
            if blocks_end != committed_len {
                return Err(LocalObjectIdError::Corruption(format!(
                    "The term blocks end at {blocks_end}, but {committed_len} bytes were committed."
                )));
            }
            (committed_len, block_directory)
        };
        write_txn.commit()?;

        let blocks = match blocks {
            BlockStorageConfig::File(path) => {
                BlockStorage::open_file(&path, committed_len)?
            }
            BlockStorageConfig::Memory if committed_len == 0 => BlockStorage::memory(),
            BlockStorageConfig::Memory => {
                return Err(LocalObjectIdError::Corruption(
                    "An in-memory database references stored term blocks.".to_owned(),
                ));
            }
        };

        Ok(Self {
            storage: Arc::new(DictionaryStorage {
                db,
                blocks,
                target_block_size,
                block_directory: RwLock::new(block_directory),
            }),
            claimer,
            cache,
        })
    }
}

#[async_trait]
impl LocalObjectIdDictionary for RedbLocalObjectIdDictionary {
    async fn snapshot(
        &self,
    ) -> Result<Arc<dyn LocalObjectIdDictionarySnapshot>, LocalObjectIdError> {
        Ok(Arc::new(RedbObjectIdDictionarySnapshot {
            storage: Arc::clone(&self.storage),
            cache: self.cache.clone(),
        }))
    }

    async fn transaction(
        &self,
    ) -> Result<Box<dyn LocalObjectIdTransaction>, LocalObjectIdError> {
        let write_txn = self.storage.db.begin_write()?;
        let initial_claim = try_load_initial_claim_redb(&write_txn)?;
        Ok(Box::new(RedbObjectIdDictionaryTransaction {
            storage: Arc::clone(&self.storage),
            write_txn,
            claimed_ids: ObjectIdClaim::new(initial_claim, self.claimer.clone()),
            cache: self.cache.clone(),
            reset_state_on_conflict: initial_claim,
            pending_hashes: HashMap::new(),
            pending_ids: HashMap::new(),
            may_contain_existing_ids: false,
            durable: true,
        }))
    }
}

/// A read-only view of a [`RedbLocalObjectIdDictionary`].
#[derive(Clone)]
pub struct RedbObjectIdDictionarySnapshot {
    storage: Arc<DictionaryStorage>,
    cache: Option<RedbObjectIdCache>,
}

impl RedbObjectIdDictionarySnapshot {
    /// Resolves the `ids` only from the cache. Returns [`None`] if an id is not cached.
    ///
    /// This runs on the calling (async) thread. Handing lookups that are answered by the cache to
    /// the blocking thread pool costs far more than the lookups themselves: a blocking thread
    /// must be woken up, and the async worker parks until the result is ready.
    fn try_resolve_from_cache(&self, ids: &Int64Array) -> Option<ArrayRef> {
        let cache = self.cache.as_ref()?;
        let mut builder = PlainTermArrayElementBuilder::with_capacity(ids.len());
        let mut last: Option<(i64, Arc<LocalDictionaryTerm>)> = None;

        for id in ids.iter() {
            let Some(id) = id else {
                builder.append_null();
                continue;
            };

            let term = match &last {
                Some((last_id, term)) if *last_id == id => Arc::clone(term),
                _ => cache.get_by_id(id)?,
            };
            append_term(&mut builder, &RedbTerm::from(term.as_ref()));
            last = Some((id, term));
        }

        Some(builder.finish().into_array_ref())
    }

    /// Resolves the `ids`, reading the terms that are not cached from the storage.
    ///
    /// The locations of the missing terms are looked up in `id_to_term` and grouped by block,
    /// such that every block is decompressed at most once.
    fn resolve_blocking(&self, ids: &Int64Array) -> Result<ArrayRef, LocalObjectIdError> {
        // Look up the cache and collect the distinct missing ids.
        let mut cached = Vec::with_capacity(ids.len());
        let mut missing = Vec::new();
        for id in ids.iter() {
            let term = id.and_then(|id| self.cache.as_ref()?.get_by_id(id));
            if let (Some(id), None) = (id, &term) {
                missing.push(id);
            }
            cached.push(term);
        }
        missing.sort_unstable();
        missing.dedup();

        // Encoded terms of the missing ids. `ranges[i]` is the range of `missing[i]` in `arena`.
        let mut arena = Vec::new();
        let mut ranges = vec![(0, 0); missing.len()];
        if !missing.is_empty() {
            let read_txn = self.storage.db.begin_read()?;
            let id_to_term_table = read_txn.open_table(ID_TO_TERM_TABLE)?;
            let mut locations = Vec::with_capacity(missing.len());
            for (index, id) in missing.iter().enumerate() {
                let location = id_to_term_table
                    .get(id)?
                    .ok_or(LocalObjectIdError::NotFound(*id))?
                    .value();
                locations.push((TermLocation::unpack(location), index));
            }
            locations.sort_unstable();

            let mut stored_scratch = Vec::new();
            let mut block = Vec::new();
            let mut current_block = None;
            for (location, index) in locations {
                if current_block != Some(location.block_id) {
                    let entry = self.storage.block_entry(location.block_id)?;
                    self.storage.blocks.with_block(
                        entry,
                        &mut stored_scratch,
                        |stored| decompress_block(stored, &mut block),
                    )?;
                    current_block = Some(location.block_id);
                }
                let start = arena.len();
                arena.extend_from_slice(block_slot(&block, location.slot)?);
                ranges[index] = (start, arena.len());
            }

            if let Some(cache) = &self.cache {
                for (id, (start, end)) in missing.iter().zip(&ranges) {
                    let term = RedbTerm::from_bytes(&arena[*start..*end]);
                    cache.insert(Arc::new(term.as_local_dictionary_term()), *id);
                }
            }
        }

        let mut builder = PlainTermArrayElementBuilder::with_capacity(ids.len());
        for (id, cached) in ids.iter().zip(cached) {
            match (id, cached) {
                (None, _) => builder.append_null(),
                (Some(_), Some(term)) => {
                    append_term(&mut builder, &RedbTerm::from(term.as_ref()))
                }
                (Some(id), None) => {
                    let index = missing.binary_search(&id).expect("id was collected");
                    let (start, end) = ranges[index];
                    append_term(&mut builder, &RedbTerm::from_bytes(&arena[start..end]));
                }
            }
        }
        Ok(builder.finish().into_array_ref())
    }

    /// Runs `f` with a new read transaction on the blocking thread pool.
    async fn read<R: Send + 'static>(
        &self,
        f: impl FnOnce(&Self) -> Result<R, LocalObjectIdError> + Send + 'static,
    ) -> Result<R, LocalObjectIdError> {
        let this = self.clone();
        SpawnedTask::spawn_blocking(move || f(&this))
            .await
            .map_err(|e| LocalObjectIdError::Storage(format!("Join Error:: {e}")))?
    }
}

#[async_trait]
impl LocalObjectIdDictionarySnapshot for RedbObjectIdDictionarySnapshot {
    async fn resolve_plain_terms(
        &self,
        ids: &Int64Array,
    ) -> Result<ArrayRef, LocalObjectIdError> {
        if let Some(terms) = self.try_resolve_from_cache(ids) {
            return Ok(terms);
        }

        // At least one id must be read from the database, which may block.
        let ids = ids.clone();
        self.read(move |this| this.resolve_blocking(&ids)).await
    }

    async fn len(&self) -> Result<u64, LocalObjectIdError> {
        self.read(|this| {
            let read_txn = this.storage.db.begin_read()?;
            Ok(read_txn.open_table(ID_TO_TERM_TABLE)?.len()?)
        })
        .await
    }

    async fn read_claimed_object_ids(
        &self,
    ) -> Result<Option<(i64, i64)>, LocalObjectIdError> {
        self.read(|this| {
            let read_txn = this.storage.db.begin_read()?;
            let metadata_table = read_txn.open_table(METADATA_TABLE)?;
            let next = read_metadata_number(&metadata_table, NEXT_FREE_ID_KEY)?;
            let last = read_metadata_number(&metadata_table, LAST_FREE_ID_KEY)?;
            match (next, last) {
                (Some(next), Some(last)) => Ok(Some((next, last))),
                (None, None) => Ok(None),
                _ => Err(LocalObjectIdError::Corruption(
                    "Found only one of next and last free id.".to_string(),
                )),
            }
        })
        .await
    }

    async fn is_empty(&self) -> Result<bool, LocalObjectIdError> {
        self.read(|this| {
            let read_txn = this.storage.db.begin_read()?;
            Ok(read_txn.open_table(ID_TO_TERM_TABLE)?.is_empty()?)
        })
        .await
    }

    async fn get_id_by_term(
        &self,
        term: &PlainTermScalar,
    ) -> Result<Option<i64>, LocalObjectIdError> {
        let Some(parts) = term.as_parts() else {
            return Ok(None);
        };

        let redb_term = RedbTerm {
            term_type: parts.term_type,
            value: parts.value,
            data_type: parts.data_type,
            language: parts.language_tag,
        };

        if let Some(id) = self.cache.as_ref().and_then(|c| c.get_by_term(&redb_term)) {
            return Ok(Some(id));
        }

        let hash = TermHash::of_term(&redb_term, &mut Vec::new());
        let id = self
            .read(move |this| {
                let read_txn = this.storage.db.begin_read()?;
                let term_to_id_table = read_txn.open_table(TERM_TO_ID_TABLE)?;
                Ok(term_to_id_table.get(hash)?.map(|g| g.value()))
            })
            .await?;

        if let (Some(id), Some(cache)) = (id, &self.cache) {
            cache.insert(Arc::new(redb_term.as_local_dictionary_term()), id);
        }
        Ok(id)
    }

    async fn get_synced_version(&self) -> Result<Option<u64>, LocalObjectIdError> {
        self.read(|this| {
            let read_txn = this.storage.db.begin_read()?;
            let metadata_table = read_txn.open_table(METADATA_TABLE)?;
            read_metadata_number(&metadata_table, SYNCED_VERSION_KEY)
        })
        .await
    }
}

/// A transaction that updates a [`RedbLocalObjectIdDictionary`].
///
/// New terms are buffered in memory and written when the transaction is committed.
pub struct RedbObjectIdDictionaryTransaction {
    storage: Arc<DictionaryStorage>,
    write_txn: WriteTransaction,
    claimed_ids: ObjectIdClaim,
    cache: Option<RedbObjectIdCache>,
    reset_state_on_conflict: Option<(i64, i64)>,
    /// The ids of the pending terms, by the hash of the term.
    pending_hashes: HashMap<TermHash, i64>,
    pending_ids: HashMap<i64, Arc<LocalDictionaryTerm>>,
    /// Whether some pending ids may already be stored (e.g., ids from a global batch).
    may_contain_existing_ids: bool,
    /// Whether the commit is durable.
    durable: bool,
}

/// Reads the term at `index` of a plain term array.
fn term_at<'a>(
    parts: &'a rdf_fusion_encoding::plain_term::PlainTermArrayParts<'a>,
    index: usize,
) -> RedbTerm<'a> {
    RedbTerm {
        term_type: parts.term_type.value(index),
        value: parts.value.value(index),
        data_type: parts
            .data_type
            .is_valid(index)
            .then(|| parts.data_type.value(index)),
        language: parts
            .language_tag
            .is_valid(index)
            .then(|| parts.language_tag.value(index)),
    }
}

impl RedbObjectIdDictionaryTransaction {
    /// Writes the pending terms and commits the redb transaction.
    ///
    /// The terms are sorted by id and packed into blocks, such that `id_to_term` is updated in key
    /// order and terms with nearby ids share blocks. Then, the hashes are sorted, such that
    /// `term_to_id` is also updated in key order.
    fn commit_blocking(self, delta_version: u64) -> Result<(), LocalObjectIdError> {
        let Self {
            storage,
            mut write_txn,
            claimed_ids,
            cache,
            pending_ids,
            may_contain_existing_ids,
            durable,
            ..
        } = self;

        if !durable {
            write_txn
                .set_durability(Durability::None)
                .map_err(|e| LocalObjectIdError::Storage(e.to_string()))?;
        }

        let mut entries = pending_ids.iter().collect::<Vec<_>>();
        entries.sort_unstable_by_key(|(id, _)| **id);

        let (committed_len, new_blocks) = {
            let mut id_to_term_table = write_txn.open_table(ID_TO_TERM_TABLE)?;
            let mut term_to_id_table = write_txn.open_table(TERM_TO_ID_TABLE)?;
            let mut blocks_table = write_txn.open_table(BLOCKS_TABLE)?;
            let mut metadata_table = write_txn.open_table(METADATA_TABLE)?;

            if may_contain_existing_ids {
                let mut new_entries = Vec::with_capacity(entries.len());
                for entry in entries {
                    if id_to_term_table.get(entry.0)?.is_none() {
                        new_entries.push(entry);
                    }
                }
                entries = new_entries;
            }

            let committed_len =
                read_metadata_number::<u64>(&metadata_table, TERMS_LEN_KEY)?.unwrap_or(0);
            let next_block_id = u32::try_from(blocks_table.len()?).map_err(|_| {
                LocalObjectIdError::Storage("Too many term blocks".to_owned())
            })?;

            // Pass 1: Pack the terms into blocks and insert them into `id_to_term` by id.
            let mut block_builder = BlockBuilder::new(
                next_block_id,
                committed_len,
                storage.target_block_size,
            );
            let mut hashes = Vec::with_capacity(entries.len());
            let mut encoded = Vec::new();
            for (id, term) in entries {
                encoded.clear();
                RedbTerm::from(term.as_ref()).encode_into(&mut encoded);
                let location = block_builder.push(&encoded)?;
                id_to_term_table.insert(*id, location.pack())?;
                hashes.push((TermHash::of_encoded(&encoded), *id));
            }

            // Pass 2: Insert the terms into `term_to_id` by hash.
            hashes.sort_unstable();
            for (hash, id) in hashes {
                term_to_id_table.insert(hash, id)?;
            }

            let (data, new_blocks) = block_builder.finish()?;
            for (block_id, entry) in &new_blocks {
                blocks_table.insert(*block_id, *entry)?;
            }

            let new_len = (committed_len + data.len() as u64).to_string();
            metadata_table.insert(TERMS_LEN_KEY, new_len.as_str())?;
            let delta_version = delta_version.to_string();
            metadata_table.insert(SYNCED_VERSION_KEY, delta_version.as_str())?;
            write_claim(&mut metadata_table, claimed_ids.peek_current_claim())?;

            // The blocks must be durable before the transaction that references them.
            if !data.is_empty() {
                storage.blocks.write_at(committed_len, &data)?;
            }
            if durable {
                storage.blocks.sync()?;
            }

            (committed_len, new_blocks)
        };

        let mut directory = storage.block_directory.write().expect("poisoned");
        let directory_len = directory.len();
        directory.extend(new_blocks.into_iter().map(|(_, entry)| entry));
        if let Err(error) = write_txn.commit() {
            // Uncommitted blocks are overwritten by the next transaction.
            directory.truncate(directory_len);
            tracing::warn!(
                "Failed to commit local dictionary transaction. Term blocks after {committed_len} are discarded."
            );
            return Err(error.into());
        }
        drop(directory);

        if let Some(cache) = cache {
            for (id, term) in pending_ids {
                cache.insert(term, id);
            }
        }

        Ok(())
    }
}

#[async_trait]
impl LocalObjectIdTransaction for RedbObjectIdDictionaryTransaction {
    async fn encode_array(
        &mut self,
        array: &PlainTermArray,
    ) -> Result<Int64Array, LocalObjectIdError> {
        let parts = array.as_parts();
        let mut result: Vec<Option<i64>> = vec![None; array.len()];

        // Look up the cache and hash the remaining terms.
        let mut hashes = Vec::new();
        let mut scratch = Vec::new();
        for (index, result) in result.iter_mut().enumerate() {
            if array.inner().is_null(index) {
                continue;
            }
            let term = term_at(&parts, index);
            if let Some(id) = self.cache.as_ref().and_then(|c| c.get_by_term(&term)) {
                *result = Some(id);
            } else {
                hashes.push((TermHash::of_term(&term, &mut scratch), index));
            }
        }

        // Look up the stored terms in hash order, such that the B-tree is traversed in order.
        hashes.sort_unstable();
        let mut unresolved = Vec::new();
        if !hashes.is_empty() {
            let term_to_id_table = self.write_txn.open_table(TERM_TO_ID_TABLE)?;
            for group in hashes.chunk_by(|a, b| a.0 == b.0) {
                let (hash, first_index) = group[0];
                let id = match self.pending_hashes.get(&hash) {
                    Some(id) => Some(*id),
                    None => {
                        let id = term_to_id_table.get(hash)?.map(|g| g.value());
                        if let (Some(id), Some(cache)) = (id, &self.cache) {
                            let term = term_at(&parts, first_index);
                            cache.insert(Arc::new(term.as_local_dictionary_term()), id);
                        }
                        id
                    }
                };
                match id {
                    Some(id) => group.iter().for_each(|(_, i)| result[*i] = Some(id)),
                    None => unresolved.extend_from_slice(group),
                }
            }
        }

        // Assign new ids in the order of the array.
        unresolved.sort_unstable_by_key(|(_, index)| *index);
        for (hash, index) in unresolved {
            let id = match self.pending_hashes.get(&hash) {
                Some(id) => *id,
                None => {
                    let next_id = self.claimed_ids.acquire_next_id().await?;
                    let term = term_at(&parts, index).as_local_dictionary_term();
                    self.pending_hashes.insert(hash, next_id.id);
                    self.pending_ids.insert(next_id.id, Arc::new(term));
                    if next_id.newly_claimed.is_some() {
                        self.reset_state_on_conflict = next_id.newly_claimed;
                    }
                    next_id.id
                }
            };
            result[index] = Some(id);
        }

        Ok(Int64Array::from(result))
    }

    async fn add_global_batch(
        &mut self,
        batch: &RecordBatch,
    ) -> Result<(), LocalObjectIdError> {
        let id_col = batch
            .column_by_name("id")
            .ok_or_else(|| {
                LocalObjectIdError::Corruption("Missing 'id' column".to_string())
            })?
            .as_primitive::<Int64Type>();
        let term_col = batch.column_by_name("term").ok_or_else(|| {
            LocalObjectIdError::Corruption("Missing 'term' column".to_string())
        })?;

        let plain_term_array = PlainTermArray::try_from(Arc::clone(term_col))?;
        let parts = plain_term_array.as_parts();

        let current_claim = self.claimed_ids.peek_current_claim();
        let mut max_id: Option<i64> = None;
        let mut scratch = Vec::new();

        self.may_contain_existing_ids = true;
        self.pending_ids.reserve(batch.num_rows());
        self.pending_hashes.reserve(batch.num_rows());
        for i in 0..batch.num_rows() {
            let id = id_col.value(i);
            max_id = Some(max_id.map_or(id, |m| m.max(id)));

            let term = term_at(&parts, i);
            self.pending_hashes
                .insert(TermHash::of_term(&term, &mut scratch), id);
            self.pending_ids
                .insert(id, Arc::new(term.as_local_dictionary_term()));
        }

        if let (Some(max_id), Some((next_free, last_free))) = (max_id, current_claim)
            && max_id >= next_free
        {
            self.reset_state_on_conflict = if max_id >= last_free {
                None
            } else {
                Some((max_id + 1, last_free))
            };
            self.claimed_ids
                .set_claim_state(self.reset_state_on_conflict);
        }

        Ok(())
    }

    async fn commit(
        self: Box<Self>,
        delta_version: u64,
    ) -> Result<(), LocalObjectIdError> {
        SpawnedTask::spawn_blocking(move || self.commit_blocking(delta_version))
            .await
            .map_err(|e| LocalObjectIdError::Storage(format!("Join Error:: {e}")))?
    }

    async fn abort(mut self: Box<Self>) -> Result<(), LocalObjectIdError> {
        {
            let mut metadata_table = self.write_txn.open_table(METADATA_TABLE)?;
            write_claim(&mut metadata_table, self.reset_state_on_conflict)?;
        }
        // This commit is durable. It also persists earlier non-durable commits, whose blocks must
        // be durable before redb references them.
        self.storage.blocks.sync()?;
        self.write_txn.commit()?;

        self.claimed_ids
            .set_claim_state(self.reset_state_on_conflict);
        Ok(())
    }

    fn set_durable(&mut self, durable: bool) {
        self.durable = durable;
    }

    fn pending_ids(&self) -> &HashMap<i64, Arc<LocalDictionaryTerm>> {
        &self.pending_ids
    }
}

fn append_term(builder: &mut PlainTermArrayElementBuilder, term: &RedbTerm<'_>) {
    builder.append_raw(term.term_type, term.value, term.data_type, term.language);
}

/// Writes the new claim to the dictionary. If the claim is `None`, the claim is removed.
fn write_claim(
    metadata_table: &mut Table<&str, &str>,
    claim: Option<(i64, i64)>,
) -> Result<(), LocalObjectIdError> {
    match claim {
        None => {
            metadata_table.remove(NEXT_FREE_ID_KEY)?;
            metadata_table.remove(LAST_FREE_ID_KEY)?;
        }
        Some((next_free_id, last_free_id)) => {
            let next = next_free_id.to_string();
            let last = last_free_id.to_string();
            metadata_table.insert(NEXT_FREE_ID_KEY, next.as_str())?;
            metadata_table.insert(LAST_FREE_ID_KEY, last.as_str())?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::local_object_ids::{LocalDictionaryBuilder, StaticObjectIdClaimer};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use rdf_fusion_encoding::plain_term::PlainTermEncoding;
    use std::fs::OpenOptions;
    use std::path::Path;

    fn terms(indices: impl IntoIterator<Item = usize>) -> PlainTermArray {
        let mut builder = PlainTermArrayElementBuilder::new();
        for i in indices {
            match i % 3 {
                0 => {
                    builder.append_raw(0, &format!("http://example.com/{i}"), None, None)
                }
                1 => builder.append_raw(1, &format!("label {i}"), None, Some("en")),
                _ => builder.append_raw(
                    1,
                    &i.to_string(),
                    Some("http://www.w3.org/2001/XMLSchema#integer"),
                    None,
                ),
            }
        }
        builder.finish()
    }

    fn open(path: Option<&Path>, cache: bool) -> RedbLocalObjectIdDictionary {
        match path {
            None => LocalDictionaryBuilder::new_in_memory(),
            Some(path) => LocalDictionaryBuilder::new_on_disk(path),
        }
        .with_cache_size(cache.then_some(1000))
        .with_claimer(Some(Arc::new(StaticObjectIdClaimer)))
        .finish()
        .unwrap()
    }

    async fn encode(
        dictionary: &RedbLocalObjectIdDictionary,
        array: &PlainTermArray,
        durable: bool,
    ) -> Int64Array {
        let mut txn = dictionary.transaction().await.unwrap();
        txn.set_durable(durable);
        let ids = txn.encode_array(array).await.unwrap();
        txn.commit(1).await.unwrap();
        ids
    }

    async fn assert_resolves(
        dictionary: &RedbLocalObjectIdDictionary,
        ids: &Int64Array,
        expected: &PlainTermArray,
    ) {
        let snapshot = dictionary.snapshot().await.unwrap();
        let resolved = snapshot.resolve_plain_terms(ids).await.unwrap();
        assert_eq!(resolved.as_ref(), expected.inner().as_ref());
    }

    #[tokio::test]
    async fn encode_and_resolve_many_blocks() {
        let dir = tempfile::tempdir().unwrap();
        for (path, cache) in [(None, false), (None, true), (Some(dir.path()), false)] {
            let dictionary = open(path, cache);
            let array = terms(0..5000);
            let ids = encode(&dictionary, &array, true).await;
            assert!(dictionary.storage.block_directory.read().unwrap().len() > 10);

            // Duplicates within an array and across transactions get the same id.
            let again = terms(2500..7500);
            let again_ids = encode(&dictionary, &again, true).await;
            assert_eq!(&ids.values()[2500..], &again_ids.values()[..2500]);
            assert_eq!(
                dictionary.snapshot().await.unwrap().len().await.unwrap(),
                7500
            );

            // Reversed and repeated ids.
            let reversed = ids.iter().rev().chain(ids.iter()).collect::<Int64Array>();
            let expected = terms((0..5000).rev().chain(0..5000));
            assert_resolves(&dictionary, &reversed, &expected).await;

            let snapshot = dictionary.snapshot().await.unwrap();
            let scalar = terms(7..8).iter().next().unwrap();
            assert_eq!(
                snapshot.get_id_by_term(&scalar).await.unwrap(),
                Some(ids.value(7))
            );
            drop(dictionary);
            let _ = std::fs::remove_dir_all(dir.path());
        }
    }

    #[tokio::test]
    async fn reopen_and_recover_from_uncommitted_blocks() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dictionary");
        let array = terms(0..1000);
        let ids = {
            let dictionary = open(Some(&path), false);
            encode(&dictionary, &array, true).await
        };

        // Simulate a crash after the blocks were written, but before redb committed.
        let terms_file = path.join(super::super::builder::TERMS_FILE);
        let committed_len = std::fs::metadata(&terms_file).unwrap().len();
        {
            use std::io::Write;
            let mut file = OpenOptions::new().append(true).open(&terms_file).unwrap();
            file.write_all(&[0xAB; 100]).unwrap();
        }

        let dictionary = open(Some(&path), false);
        assert_eq!(std::fs::metadata(&terms_file).unwrap().len(), committed_len);
        assert_resolves(&dictionary, &ids, &array).await;

        // New terms are appended after the committed blocks.
        let more = terms(1000..2000);
        let more_ids = encode(&dictionary, &more, false).await;
        assert_resolves(&dictionary, &more_ids, &more).await;
        assert_resolves(&dictionary, &ids, &array).await;
        assert_eq!(
            dictionary
                .snapshot()
                .await
                .unwrap()
                .get_synced_version()
                .await
                .unwrap(),
            Some(1)
        );
    }

    #[tokio::test]
    async fn global_batch_with_existing_ids() {
        let dictionary = open(None, false);
        let array = terms(0..10);
        let ids = encode(&dictionary, &array, true).await;

        let global_ids = ids
            .iter()
            .chain([Some(100), Some(101)])
            .collect::<Int64Array>();
        let global_terms = terms(0..12);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("term", PlainTermEncoding::data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(global_ids.clone()),
                global_terms.clone().into_array_ref(),
            ],
        )
        .unwrap();

        let mut txn = dictionary.transaction().await.unwrap();
        txn.add_global_batch(&batch).await.unwrap();
        txn.commit(2).await.unwrap();

        let snapshot = dictionary.snapshot().await.unwrap();
        assert_eq!(snapshot.len().await.unwrap(), 12);
        assert_resolves(&dictionary, &global_ids, &global_terms).await;
    }
}
