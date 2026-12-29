use crate::dataset::{
    DATASET_DESCRIPTION_FILE, ParquetDatasetDescription, ParquetQuadTableDescription,
};
use crate::reader::{ParquetMetadataFetcher, max_concurrent_files};
use crate::snapshot::ParquetQuadStorageSnapshot;
use crate::writer_properties::file_sort_order;
use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::common::Result as DFResult;
use datafusion::common::instant::Instant;
use datafusion::datasource::listing::{ListingTableUrl, PartitionedFile};
use datafusion::datasource::object_store::ObjectStoreUrl;
use datafusion::datasource::physical_plan::parquet::metadata::DFParquetMetadata;
use datafusion::execution::context::SessionState;
use datafusion::parquet::arrow::parquet_to_arrow_schema;
use datafusion::parquet::file::metadata::ParquetMetaData;
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStoreExt};
use rdf_fusion_common::config::ParquetStorageOptions;
use rdf_fusion_common::quads::COL_SUBJECT;
use rdf_fusion_common::{RdfSortOrder, StorageError, url_to_object_store_url};
use rdf_fusion_encoding::object_id::ObjectIdDictionary;
use rdf_fusion_encoding::plain_term::PLAIN_TERM_ENCODING;
use rdf_fusion_encoding::{QuadStorageEncoding, QuadStorageEncodingName, TermEncoding};
use rdf_fusion_extensions::storage::{
    OptimizeMode, QuadStorage, QuadStorageSnapshot, QuadStorageTransaction,
};
use rdf_fusion_storage::block_cache::BlockCache;
use std::fmt::{Debug, Formatter};
use std::sync::Arc;
use tracing::info;
use url::Url;

/// Builder for [`ParquetQuadStorage`].
pub struct ParquetQuadStorageBuilder {
    url: Url,
    encoding: Option<QuadStorageEncodingName>,
    options: ParquetStorageOptions,
    cache: Option<Arc<BlockCache>>,
}

impl ParquetQuadStorageBuilder {
    /// Creates a new [`ParquetQuadStorageBuilder`].
    ///
    /// The URL either points to the directory of a dataset (ending with `/`), to its
    /// [`DATASET_DESCRIPTION_FILE`], or to a single Parquet file.
    pub fn new(url: Url) -> Self {
        Self {
            url,
            encoding: None,
            options: ParquetStorageOptions::default(),
            cache: None,
        }
    }

    /// Sets the expected encoding for the storage.
    ///
    /// If not set, the encoding is detected automatically from the dataset description or the
    /// Parquet file schema. If set, building fails if it does not match the storage's encoding.
    pub fn with_encoding(mut self, encoding: QuadStorageEncodingName) -> Self {
        self.encoding = Some(encoding);
        self
    }

    /// Sets the options for the Parquet storage.
    pub fn with_options(mut self, options: ParquetStorageOptions) -> Self {
        self.options = options;
        self
    }

    /// Sets the block cache for caching Parquet file reads.
    pub fn with_cache(mut self, cache: Option<Arc<BlockCache>>) -> Self {
        self.cache = cache;
        self
    }

    /// Builds the [`ParquetQuadStorage`].
    ///
    /// If the URL points to the directory of a dataset (or to its [`DATASET_DESCRIPTION_FILE`]),
    /// the quad tables, files, and statistics are read from the description. Hence, neither
    /// listing the directory (which static file hosts usually do not support) nor opening a file
    /// is necessary. A directory without a description is an error. Otherwise, the URL points to a
    /// single Parquet file, whose footer is eagerly loaded into the file metadata cache of the
    /// `state`'s runtime environment.
    ///
    /// The page index of a file is only loaded when a scan needs it. The object store for the URL
    /// must be registered in this runtime environment.
    ///
    /// The same runtime environment should be used for querying the storage. Otherwise, the
    /// metadata is loaded again during the first query.
    pub async fn build(
        self,
        state: &SessionState,
    ) -> Result<ParquetQuadStorage, StorageError> {
        if let Some(encoding) = self.encoding {
            parquet_storage_encoding(encoding)?;
        }

        let table_url =
            ListingTableUrl::parse(self.url.as_str()).map_err(to_storage_error)?;

        let cache = if let Some(cache) = self.cache {
            Some(cache)
        } else if self.options.data_cache_enabled && self.url.scheme() != "file" {
            // The operating system already caches local files in its page cache.
            Some(Arc::new(BlockCache::new(
                self.options.data_cache_block_size,
                self.options.data_cache_num_blocks,
            )))
        } else {
            None
        };

        let start = Instant::now();
        let (encoding, quad_tables) = match load_dataset_description(
            state, &self.url, &table_url,
        )
        .await?
        {
            Some((directory, description)) => {
                if let Some(requested) = self.encoding
                    && description.encoding != requested
                {
                    return Err(StorageError::Other(
                        format!(
                            "The dataset at {} uses the {} encoding, but {} was requested",
                            self.url, description.encoding, requested
                        )
                        .into(),
                    ));
                }
                let encoding = parquet_storage_encoding(description.encoding)?;
                let quad_tables = description
                    .quad_tables
                    .into_iter()
                    .map(|table| ParquetQuadTable::from_description(&directory, table))
                    .collect::<Vec<_>>();
                (encoding, quad_tables)
            }
            None => {
                info!("Loading the footer of {}...", self.url);
                let (encoding, quad_table) = ParquetQuadTable::from_file(
                    state,
                    &self.url,
                    &table_url,
                    self.encoding,
                )
                .await?;
                (encoding, vec![quad_table])
            }
        };
        if quad_tables.iter().all(|table| table.files.is_empty()) {
            return Err(StorageError::Other(
                format!("No Parquet files found at {}", self.url).into(),
            ));
        }

        let num_quads = quad_tables[0]
            .files
            .iter()
            .filter_map(|file| file.statistics.as_ref()?.num_rows.get_value().copied())
            .sum::<usize>();
        info!(
            "Opened {} quad tables with {} Parquet files ({num_quads} quads) for {} in {:.2?}.",
            quad_tables.len(),
            quad_tables.iter().map(|t| t.files.len()).sum::<usize>(),
            self.url,
            start.elapsed()
        );

        Ok(ParquetQuadStorage {
            url: self.url,
            object_store_url: table_url.object_store(),
            encoding,
            quad_tables: Arc::new(quad_tables),
            options: self.options,
            cache,
        })
    }
}

/// A quad table of a [`ParquetQuadStorage`]: Parquet files that store all quads of the storage,
/// optionally sorted.
#[derive(Debug, Clone)]
pub struct ParquetQuadTable {
    /// The order of the quads in the files, if known.
    sort_order: Option<RdfSortOrder>,
    /// The files, with their statistics.
    files: Arc<Vec<PartitionedFile>>,
}

impl ParquetQuadTable {
    /// Returns the order of the quads in the files, if known.
    pub fn sort_order(&self) -> Option<&RdfSortOrder> {
        self.sort_order.as_ref()
    }

    /// Returns the files of the quad table.
    pub fn files(&self) -> &Arc<Vec<PartitionedFile>> {
        &self.files
    }

    /// Creates a quad table from the single Parquet file at `table_url`, using the statistics in
    /// its footer.
    async fn from_file(
        state: &SessionState,
        url: &Url,
        table_url: &ListingTableUrl,
        expected_encoding: Option<QuadStorageEncodingName>,
    ) -> Result<(QuadStorageEncoding, Self), StorageError> {
        let store = state
            .runtime_env()
            .object_store(table_url.object_store())
            .map_err(to_storage_error)?;
        let files = vec![PartitionedFile::from(
            store
                .head(table_url.prefix())
                .await
                .map_err(to_storage_error)?,
        )];
        let footers = load_footers(state, table_url, &files)
            .await
            .map_err(to_storage_error)?;
        let footer = footers.first().ok_or_else(|| {
            StorageError::Other(format!("No Parquet files found at {url}").into())
        })?;
        let detected_encoding = detect_parquet_file_encoding(footer)?;
        if let Some(requested) = expected_encoding
            && detected_encoding != requested
        {
            return Err(StorageError::Other(
                format!(
                    "The Parquet file at {url} uses the {detected_encoding} encoding, but \
                     {requested} was requested"
                )
                .into(),
            ));
        }
        let encoding = parquet_storage_encoding(detected_encoding)?;
        let sort_order = file_sort_order(footer);
        let schema = encoding.quad_schema();
        let files = with_footer_statistics(schema.inner(), files, &footers)
            .map_err(to_storage_error)?;
        Ok((
            encoding,
            Self {
                sort_order,
                files: Arc::new(files),
            },
        ))
    }

    /// Creates a quad table from its description. The paths of the files are relative to the
    /// `directory` of the dataset.
    fn from_description(directory: &Path, table: ParquetQuadTableDescription) -> Self {
        let files = table
            .files
            .into_iter()
            .map(|file| {
                // The size and the time the file was written identify the cached metadata of
                // the file (see `dataset.rs`).
                let object_meta = ObjectMeta {
                    location: Path::from(format!("{}/{}", directory.as_ref(), file.path)),
                    last_modified: file.written_at.unwrap_or_default(),
                    size: file.size,
                    e_tag: None,
                    version: None,
                };
                PartitionedFile::from(object_meta)
                    .with_statistics(Arc::new(file.statistics))
            })
            .collect();
        Self {
            sort_order: table.sort_order,
            files: Arc::new(files),
        }
    }
}

/// Loads the [`ParquetDatasetDescription`] of the dataset at `url`. Returns the directory of the
/// dataset and the description, or [`None`] if `url` does not point to a dataset (but to a single
/// file).
async fn load_dataset_description(
    state: &SessionState,
    url: &Url,
    table_url: &ListingTableUrl,
) -> Result<Option<(Path, ParquetDatasetDescription)>, StorageError> {
    let (directory, description_url) = if let Some(directory) = url
        .path()
        .strip_suffix(DATASET_DESCRIPTION_FILE)
        .filter(|directory| directory.ends_with('/'))
    {
        (Path::from(directory), url.clone())
    } else if table_url.is_collection() {
        let description_url = url
            .join(DATASET_DESCRIPTION_FILE)
            .map_err(to_storage_error)?;
        (Path::from(url.path()), description_url)
    } else {
        return Ok(None);
    };

    let object_store_url = url_to_object_store_url(url).map_err(to_storage_error)?;
    let store = state
        .runtime_env()
        .object_store(&object_store_url)
        .map_err(to_storage_error)?;
    let location = directory.clone().join(DATASET_DESCRIPTION_FILE);
    let bytes = match store.get(&location).await {
        Ok(result) => result.bytes().await.map_err(to_storage_error)?,
        Err(object_store::Error::NotFound { .. }) => {
            return Err(StorageError::Other(
                format!(
                    "No {DATASET_DESCRIPTION_FILE} found at {description_url}. A directory must \
                     contain a dataset written by the RdfParquetLoader."
                )
                .into(),
            ));
        }
        Err(error) => return Err(to_storage_error(error)),
    };
    let description =
        ParquetDatasetDescription::from_turtle(&bytes, description_url.as_str())
            .map_err(to_storage_error)?;
    Ok(Some((directory, description)))
}

fn parquet_storage_encoding(
    encoding: QuadStorageEncodingName,
) -> Result<QuadStorageEncoding, StorageError> {
    match encoding {
        QuadStorageEncodingName::PlainTerm => Ok(QuadStorageEncoding::PlainTerm),
        QuadStorageEncodingName::String => Ok(QuadStorageEncoding::String),
        QuadStorageEncodingName::ObjectId => Err(StorageError::Other(
            "ObjectId encoding is not supported for Parquet storage".into(),
        )),
    }
}

fn detect_parquet_file_encoding(
    footer: &ParquetMetaData,
) -> Result<QuadStorageEncodingName, StorageError> {
    let file_metadata = footer.file_metadata();
    let arrow_schema = parquet_to_arrow_schema(
        file_metadata.schema_descr(),
        file_metadata.key_value_metadata(),
    )
    .map_err(to_storage_error)?;
    let field = arrow_schema.field_with_name(COL_SUBJECT).map_err(|_| {
        StorageError::Other(
            format!("Column '{COL_SUBJECT}' not found in Parquet file schema").into(),
        )
    })?;
    let data_type = field.data_type();
    if data_type == PLAIN_TERM_ENCODING.data_type() {
        Ok(QuadStorageEncodingName::PlainTerm)
    } else if matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) {
        Ok(QuadStorageEncodingName::String)
    } else {
        Err(StorageError::Other(
            format!(
                "Unsupported Parquet column data type for '{COL_SUBJECT}': {data_type}"
            )
            .into(),
        ))
    }
}

/// Loads the footers of the `files` into the file metadata cache. The footers are returned in the
/// order of `files`.
///
/// Only the footers are loaded. The page index of a file is loaded on demand during planning, if
/// the file survives the row group pruning.
async fn load_footers(
    state: &SessionState,
    table_url: &ListingTableUrl,
    files: &[PartitionedFile],
) -> DFResult<Vec<Arc<ParquetMetaData>>> {
    let store = state.runtime_env().object_store(table_url.object_store())?;
    let object_metas = files
        .iter()
        .map(|file| file.object_meta.clone())
        .collect::<Vec<_>>();
    ParquetMetadataFetcher::new(state, store)
        .fetch_footers(&object_metas, max_concurrent_files(state))
        .await
}

/// Attaches the statistics computed from the `footers` to the `files`.
fn with_footer_statistics(
    schema: &Arc<Schema>,
    files: Vec<PartitionedFile>,
    footers: &[Arc<ParquetMetaData>],
) -> DFResult<Vec<PartitionedFile>> {
    files
        .into_iter()
        .zip(footers)
        .map(|(file, footer)| {
            let statistics =
                DFParquetMetadata::statistics_from_parquet_metadata(footer, schema)?;
            Ok(file.with_statistics(Arc::new(statistics)))
        })
        .collect()
}

fn to_storage_error(
    error: impl std::error::Error + Send + Sync + 'static,
) -> StorageError {
    StorageError::Other(Box::new(error))
}

/// A quad storage that reads from one or multiple Parquet files.
///
/// The core approach of this storage layer is based on the storing a large triples / quad table
/// in Parquet. The Parquet files themselves are not specialized for RDF. Any off-the-shelve Parquet
/// reader can access them.
///
/// The files are either read from the description of a dataset (see [`ParquetDatasetDescription`])
/// or the storage consists of a single file. Their metadata (footer and, once needed, page index) is held in DataFusion's file metadata cache, while the data (including Bloom
/// filters) can be cached in an optional [`BlockCache`].
///
/// # References
///
/// - [COTTAS](https://link.springer.com/chapter/10.1007/978-3-032-09530-5_18) that discusses the
///   storage of a triple/quad table in Parquet. Note that we do not follow all recommendations of
///   the paper.
#[derive(Clone)]
pub struct ParquetQuadStorage {
    url: Url,
    object_store_url: ObjectStoreUrl,
    encoding: QuadStorageEncoding,
    /// The quad tables. Each quad table stores all quads, possibly in a different sort order.
    quad_tables: Arc<Vec<ParquetQuadTable>>,
    options: ParquetStorageOptions,
    cache: Option<Arc<BlockCache>>,
}

impl ParquetQuadStorage {
    /// Creates a [`ParquetQuadStorageBuilder`].
    pub fn builder(url: Url) -> ParquetQuadStorageBuilder {
        ParquetQuadStorageBuilder::new(url)
    }

    /// Returns the quad tables of this storage.
    pub fn quad_tables(&self) -> &[ParquetQuadTable] {
        &self.quad_tables
    }

    /// Returns the Parquet files of all quad tables of this storage.
    pub fn files(&self) -> Vec<PartitionedFile> {
        self.quad_tables
            .iter()
            .flat_map(|table| table.files.iter().cloned())
            .collect()
    }

    pub fn options(&self) -> &ParquetStorageOptions {
        &self.options
    }

    pub fn cache(&self) -> Option<&Arc<BlockCache>> {
        self.cache.as_ref()
    }
}

impl Debug for ParquetQuadStorage {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParquetQuadStorage")
            .field("url", &self.url)
            .field("encoding", &self.encoding)
            .field("num_quad_tables", &self.quad_tables.len())
            .field("options", &self.options)
            .finish()
    }
}

#[async_trait]
impl QuadStorage for ParquetQuadStorage {
    fn encoding(&self) -> QuadStorageEncoding {
        self.encoding.clone()
    }

    fn object_id_mapping(&self) -> Option<Arc<dyn ObjectIdDictionary>> {
        None
    }

    async fn snapshot(&self) -> Result<Arc<dyn QuadStorageSnapshot>, StorageError> {
        Ok(Arc::new(ParquetQuadStorageSnapshot::new(
            self.encoding.clone(),
            self.url.clone(),
            self.object_store_url.clone(),
            Arc::clone(&self.quad_tables),
            self.cache.clone(),
        )))
    }

    async fn begin_transaction(
        &self,
        _state: &SessionState,
    ) -> Result<Box<dyn QuadStorageTransaction>, StorageError> {
        Err(StorageError::Other("Parquet storage is read-only".into()))
    }

    async fn optimize(
        &self,
        _state: &SessionState,
        _mode: OptimizeMode,
    ) -> Result<(), StorageError> {
        Ok(())
    }

    async fn validate(&self, _state: &SessionState) -> Result<(), StorageError> {
        // TODO: Validate that quads are unique.
        Ok(())
    }
}
