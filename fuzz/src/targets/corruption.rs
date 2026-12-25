//! Opens storages with truncated, corrupt, or missing files.

use crate::case::{Minimize, Part, parse_quads, quad_lines, write_section};
use crate::engine::{Compaction, EngineSpec, OpenedStore, Storage};
use crate::extension::Extensions;
use crate::failure::{Failure, FailureKind};
use crate::generate::data::Vocabulary;
use crate::rng::Rng;
use crate::targets::internal_error;
use futures::TryStreamExt;
use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use rdf_fusion::store::Store;
use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter};
use std::sync::Arc;

/// A change of a single file.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Damage {
    /// Only keeps the given per mille of the file.
    Truncate(usize),
    /// Flips a bit of the byte at the given per mille of the file.
    FlipBit(usize, u8),
    /// Flips a bit of the byte with the given distance to the end of the file. The footers of
    /// Parquet files are at their end.
    FlipBitFromEnd(usize, u8),
    /// Overwrites the file with zeros.
    Zero,
    /// Deletes the file.
    Delete,
}

/// A storage with damaged files.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CorruptionCase {
    /// The dataset in N-Quads.
    pub data: Vec<String>,
    pub engine: EngineSpec,
    /// The damages and the files, given as an index into the sorted list of files.
    pub damages: Vec<(usize, Damage)>,
}

impl CorruptionCase {
    /// Generates a case.
    pub fn generate(rng: &mut Rng, extensions: &Extensions) -> Self {
        let mut data = Vocabulary::new(extensions).dataset(rng);
        while data.is_empty() {
            data = Vocabulary::new(extensions).dataset(rng);
        }
        let mut damages = Vec::new();
        for _ in 0..rng.weighted(&[(4, 1), (1, 2)]) {
            let bit = rng.below(8) as u8;
            let damage = match rng.below(9) {
                0..=2 => Damage::Truncate(rng.below(1_000)),
                3 | 4 => Damage::FlipBit(rng.below(1_000), bit),
                5 | 6 => Damage::FlipBitFromEnd(rng.below(600), bit),
                7 => Damage::Zero,
                _ => Damage::Delete,
            };
            damages.push((rng.below(1_000), damage));
        }
        Self {
            data: quad_lines(&data),
            engine: EngineSpec::random(rng, &Storage::ALL[1..]),
            damages,
        }
    }

    /// Runs the case.
    pub async fn run(&self, extensions: &Extensions) -> Result<(), Failure> {
        let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        self.create(extensions, &object_store)
            .await
            .map_err(|e| internal_error("create store", format!("{e:#}")))?;
        let must_fail = self
            .damage(&object_store)
            .await
            .map_err(|e| internal_error("damage", format!("{e:#}")))?;

        // All errors are fine. Panics are detected by the caller.
        let Ok(store) = self.open(extensions, object_store).await else {
            return Ok(());
        };
        let len = read(&store).await;
        let _ = store.validate().await;
        if self.engine.storage.is_delta() {
            let update = "INSERT DATA { <http://e/a> <http://e/b> <http://e/c> }";
            let _ = store.update(update).await;
            let _ = store.optimize().await;
            let _ = read(&store).await;
        }
        match len {
            Ok(len) if must_fail && len != self.data.len() => Err(Failure::new(
                FailureKind::WrongResult,
                "truncated file",
                format!(
                    "returned {len} of {} quads instead of an error",
                    self.data.len()
                ),
            )),
            _ => Ok(()),
        }
    }

    async fn create(
        &self,
        extensions: &Extensions,
        object_store: &Arc<dyn ObjectStore>,
    ) -> anyhow::Result<()> {
        let quads = parse_quads(&self.data);
        if self.engine.storage.is_parquet() {
            return self.engine.write_parquet(&quads, object_store).await;
        }
        let store =
            OpenedStore::create(&self.engine, extensions, Arc::clone(object_store))
                .await?
                .store;
        let (first, second) = quads.split_at(match self.engine.compaction {
            Compaction::None => 0,
            Compaction::Half => quads.len() / 2,
            Compaction::Full => quads.len(),
        });
        store.extend(first.iter().cloned()).await?;
        store.optimize().await?;
        store.extend(second.iter().cloned()).await?;
        Ok(())
    }

    async fn open(
        &self,
        extensions: &Extensions,
        object_store: Arc<dyn ObjectStore>,
    ) -> anyhow::Result<Store> {
        if self.engine.storage.is_parquet() {
            return self.engine.open_parquet(&object_store, extensions).await;
        }
        Ok(OpenedStore::create(&self.engine, extensions, object_store)
            .await?
            .store)
    }

    /// Damages the files and returns whether this must result in an error (unless the damaged
    /// file is not needed).
    async fn damage(&self, object_store: &Arc<dyn ObjectStore>) -> anyhow::Result<bool> {
        let mut files = object_store
            .list(None)
            .map_ok(|meta| meta.location)
            .try_collect::<Vec<_>>()
            .await?;
        files.retain(|file| !file.as_ref().starts_with("input/"));
        files.sort();

        let mut must_fail = true;
        for (index, damage) in &self.damages {
            // The names of the files are random, but their number is not.
            let file = &files[index % files.len()];
            let Ok(result) = object_store.get(file).await else {
                continue;
            };
            let mut bytes = result.bytes().await?.to_vec();
            // Without its last commits, a Delta table looks like an older version. Flipped bits in
            // the data cannot be detected without checksums.
            must_fail &= file.as_ref().ends_with(".parquet");
            let len = bytes.len();
            match damage {
                Damage::Truncate(position) => bytes.truncate(len * position / 1_000),
                Damage::FlipBit(position, bit) => {
                    must_fail = false;
                    if let Some(byte) = bytes.get_mut(len * position / 1_000) {
                        *byte ^= 1 << bit;
                    }
                }
                Damage::FlipBitFromEnd(distance, bit) => {
                    must_fail = false;
                    if let Some(byte) = bytes.iter_mut().rev().nth(*distance) {
                        *byte ^= 1 << bit;
                    }
                }
                Damage::Zero => bytes.fill(0),
                Damage::Delete => {
                    object_store.delete(file).await?;
                    continue;
                }
            }
            object_store.put(file, PutPayload::from(bytes)).await?;
        }
        Ok(must_fail)
    }
}

/// Reads all quads.
async fn read(store: &Store) -> anyhow::Result<usize> {
    let quads = store.stream().await?.try_collect_to_vec().await?;
    let _ = store.len().await?;
    let _ = store.named_graphs().await?;
    Ok(quads.len())
}

impl Minimize for CorruptionCase {
    fn parts(&self) -> Vec<Part> {
        vec![
            Part::Items(
                self.damages
                    .iter()
                    .map(|d| serde_json::to_string(d).expect("Can be serialized"))
                    .collect(),
            ),
            Part::Items(self.data.clone()),
        ]
    }

    fn with_part(&self, index: usize, part: Part) -> Option<Self> {
        let mut result = self.clone();
        match (index, part) {
            (0, Part::Items(damages)) => {
                result.damages = damages
                    .iter()
                    .map(|d| serde_json::from_str(d).ok())
                    .collect::<Option<_>>()?;
            }
            (1, Part::Items(data)) => result.data = data,
            _ => return None,
        }
        Some(result)
    }
}

impl Display for CorruptionCase {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write_section(f, "Data", &self.data)?;
        write_section(f, "Engine", [&self.engine])?;
        write_section(
            f,
            "Damages",
            self.damages
                .iter()
                .map(|(index, damage)| format!("file {index}: {damage:?}")),
        )
    }
}
