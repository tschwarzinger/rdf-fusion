//! API to access an [RDF dataset](https://www.w3.org/TR/rdf11-concepts/#dfn-rdf-dataset).
//!
//! The entry point of the module is the [`Store`] struct.
//!
//! Usage example:
//! ```
//! use rdf_fusion::common::*;
//! use rdf_fusion::store::Store;
//! use rdf_fusion::execution::results::QueryResults;
//! use futures::StreamExt;
//!
//! # tokio_test::block_on(async {
//! let store = Store::new_in_memory();
//!
//! // insertion
//! let ex = NamedNode::new("http://example.com")?;
//! let quad = Quad::new(ex.clone(), ex.clone(), ex.clone(), GraphName::DefaultGraph);
//! store.insert(&quad).await?;
//!
//! // quad filter
//! let results = store.quads_for_pattern(None, None, None, None).await?
//!     .try_collect_to_vec().await?;
//! assert_eq!(vec![quad], results);
//!
//! // SPARQL query
//! if let QueryResults::Solutions(mut solutions) = store.query("SELECT ?s WHERE { ?s ?p ?o }").await? {
//!     assert_eq!(solutions.next().await.unwrap()?.get("s"), Some(&ex.into()));
//! };
//! # Result::<_, Box<dyn std::error::Error>>::Ok(())
//! # }).unwrap();
//! ```

mod dump;

use datafusion::error::DataFusionError;
pub use dump::{DumpEncoding, RdfDumpOptions, TripleFallbackStrategy};
pub use rdf_fusion_extensions::storage::OptimizeMode;

use crate::error::{LoaderError, SerializerError};
use crate::options::{query_options_to_parser, update_options_to_parser};
use crate::store::dump::dump_store;
use datafusion::arrow::datatypes::{Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::dataframe::DataFrame;
use datafusion::logical_expr::{Extension, LogicalPlan, col, lit};
use datafusion::optimizer::OptimizerConfig;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::{ExecutionPlan, execute_stream};
use futures::StreamExt;
use rdf_fusion_common::quads::COL_GRAPH;
use rdf_fusion_common::{CorruptionError, RdfDumpFormat, RdfInputSource, StorageError};
use rdf_fusion_common::{
    GraphNameRef, NamedNodeRef, NamedOrBlankNode, NamedOrBlankNodeRef, Quad, QuadRef,
    TermRef, Variable,
};
use rdf_fusion_encoding::EncodingName;
use rdf_fusion_encoding::EncodingScalar;
use rdf_fusion_encoding::plain_term::PLAIN_TERM_ENCODING;
use rdf_fusion_encoding::string::STRING_ENCODING;
use rdf_fusion_encoding::{
    QuadStorageEncoding, TermEncoding, quads_to_plain_term_dataframe,
};
use rdf_fusion_execution::results::{QuadStream, QueryResults, QuerySolutionStream};
use rdf_fusion_execution::sparql::QueryEvaluationError;
use rdf_fusion_execution::sparql::{
    QueryExplanation, QueryOptions, UpdateExplanation, UpdateOptions,
};
use rdf_fusion_execution::{RdfFusionContext, RdfFusionContextBuilder};
use rdf_fusion_extensions::storage::{
    QuadStorageGraphTarget, graph_target_to_plain_term_dataframe,
};
use rdf_fusion_sparql_parser::{parse_query, parse_update};
use rdf_fusion_storage::rdf_files::{ParseRdfFileNode, RdfFileScanOptions};
use std::sync::{Arc, LazyLock};
use tokio::io::AsyncRead;
use url::Url;

static QUAD_VARIABLES: LazyLock<Arc<[Variable]>> = LazyLock::new(|| {
    Arc::new([
        Variable::new_unchecked("graph"),
        Variable::new_unchecked("subject"),
        Variable::new_unchecked("predicate"),
        Variable::new_unchecked("object"),
    ])
});

/// An [RDF dataset](https://www.w3.org/TR/rdf11-concepts/#dfn-rdf-dataset) store.
///
/// The store can be updated and queried using [SPARQL](https://www.w3.org/TR/sparql11-query).
///
/// Usage example:
/// ```
/// use rdf_fusion::common::*;
/// use rdf_fusion::execution::results::QueryResults;
/// use rdf_fusion::store::Store;
/// use futures::StreamExt;
///
/// # let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
/// # runtime.block_on(async {
/// let store = Store::new_in_memory();
///
/// // insertion
/// let ex = NamedNode::new("http://example.com")?;
/// let quad = Quad::new(ex.clone(), ex.clone(), ex.clone(), GraphName::DefaultGraph);
/// store.insert(&quad).await?;
///
/// // quad filter
/// let results = store.quads_for_pattern(None, None, None, None).await?.try_collect_to_vec().await?;
/// assert_eq!(vec![quad], results);
///
/// // SPARQL query
/// if let QueryResults::Solutions(mut solutions) = store.query("SELECT ?s WHERE { ?s ?p ?o }").await? {
///     assert_eq!(solutions.next().await.unwrap()?.get("s"), Some(&ex.into()));
/// };
///
/// Result::<_, Box<dyn std::error::Error>>::Ok(())
/// # }).unwrap();
/// ```
/// The format for dumping a store.
#[derive(Clone)]
pub struct Store {
    context: RdfFusionContext,
}

impl Store {
    /// Creates a [`Store`] with the given [`RdfFusionContext`].
    pub fn new(context: RdfFusionContext) -> Store {
        Self { context }
    }

    /// Creates a [`Store`] with a simple in-memory storage for small datasets (e.g., in tests).
    ///
    /// The storage keeps all quads in an indexed in-memory dataset. It is not designed for large
    /// datasets. See [`MemoryQuadStorage`](rdf_fusion_storage::memory::MemoryQuadStorage) for
    /// details.
    ///
    /// For larger datasets, use [`RdfFusionContextBuilder::with_storage`] with a scalable storage (e.g., the Delta
    /// Lake storage).
    pub fn new_in_memory() -> Store {
        RdfFusionContextBuilder::default()
            .in_memory()
            .try_into()
            .expect("building in-memory should succeed")
    }

    /// Returns a reference to the underlying [`RdfFusionContext`].
    pub fn context(&self) -> &RdfFusionContext {
        &self.context
    }

    /// Returns whether the underlying storage of this store is read-only.
    pub fn is_read_only(&self) -> bool {
        self.context.storage().properties().is_read_only()
    }

    /// Executes a [SPARQL](https://www.w3.org/TR/sparql11-query/) query.
    ///
    /// Usage example:
    /// ```
    /// use rdf_fusion::common::*;
    /// use rdf_fusion::execution::results::QueryResults;
    /// use rdf_fusion::store::Store;
    /// use futures::StreamExt;
    ///
    /// # let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
    /// # runtime.block_on(async {
    /// let store = Store::new_in_memory();
    ///
    /// // insertions
    /// let ex = NamedNodeRef::new("http://example.com")?;
    /// store.insert(QuadRef::new(ex, ex, ex, GraphNameRef::DefaultGraph)).await?;
    ///
    /// // SPARQL query
    /// if let QueryResults::Solutions(mut solutions) = store.query("SELECT ?s WHERE { ?s ?p ?o }").await? {
    ///     assert_eq!(
    ///         solutions.next().await.unwrap()?.get("s"),
    ///         Some(&ex.into_owned().into())
    ///     );
    /// }
    /// # Result::<_, Box<dyn std::error::Error>>::Ok(())
    /// # }).unwrap();
    /// ```
    pub async fn query(&self, query: &str) -> Result<QueryResults, QueryEvaluationError> {
        self.query_opt(query, QueryOptions::default()).await
    }

    /// Executes a [SPARQL 1.1 query](https://www.w3.org/TR/sparql11-query/) with some options.
    ///
    /// Usage example with a custom function serializing terms to N-Triples:
    /// ```
    /// use rdf_fusion::common::*;
    /// use rdf_fusion::execution::results::QueryResults;
    /// use rdf_fusion::execution::sparql::QueryOptions;
    /// use rdf_fusion::store::Store;
    /// use futures::StreamExt;
    ///
    /// # let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
    /// # runtime.block_on(async {
    /// let store = Store::new_in_memory();
    /// if let QueryResults::Solutions(mut solutions) = store.query_opt(
    ///     "SELECT (STR(1) AS ?nt) WHERE {}",
    ///     QueryOptions::default(),
    /// ).await? {
    ///     assert_eq!(
    ///         solutions.next().await.unwrap()?.get("nt"),
    ///         Some(&Literal::from("1").into())
    ///     );
    /// }
    /// # Result::<_, Box<dyn std::error::Error>>::Ok(())
    /// # }).unwrap();
    /// ```
    pub async fn query_opt(
        &self,
        query: &str,
        options: QueryOptions,
    ) -> Result<QueryResults, QueryEvaluationError> {
        self.explain_query_opt(query, options).await.map(|(r, _)| r)
    }

    /// Executes a [SPARQL 1.1 query](https://www.w3.org/TR/sparql11-query/) with some options and
    /// returns a query explanation with some statistics (if enabled with the `with_stats` parameter).
    ///
    /// <div class="warning">If you want to compute statistics you need to exhaust the results iterator before having a look at them.</div>
    ///
    /// Usage example serialising the explanation with statistics in JSON:
    /// ```
    /// use rdf_fusion::store::Store;
    /// use rdf_fusion::execution::sparql::QueryOptions;
    /// use rdf_fusion::execution::results::QueryResults;
    /// use futures::StreamExt;
    ///
    /// # let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
    /// # runtime.block_on(async {
    /// let store = Store::new_in_memory();
    /// if let (QueryResults::Solutions(mut solutions), _explanation) = store.explain_query_opt(
    ///     "SELECT ?s WHERE { VALUES ?s { 1 2 3 } }",
    ///     QueryOptions::default(),
    /// ).await? {
    ///     // We make sure to have read all the solutions
    ///     while let Some(_) = solutions.next().await { }
    ///     // TODO
    ///     // let mut buf = Vec::new();
    ///     // explanation.write_in_json(&mut buf)?;
    /// }
    /// # Result::<_, Box<dyn std::error::Error>>::Ok(())
    /// # }).unwrap();
    /// ```
    pub async fn explain_query_opt(
        &self,
        query: &str,
        options: QueryOptions,
    ) -> Result<(QueryResults, QueryExplanation), QueryEvaluationError> {
        let parser_config = query_options_to_parser(&options).build();
        let query = parse_query(&self.context.create_view(), query, &parser_config)
            .map_err(|err| QueryEvaluationError::Parsing(Box::new(err)))?;

        self.context.execute_query(&query, options).await
    }

    /// Retrieves quads with a filter on each quad component
    ///
    /// Usage example:
    /// ```
    /// use rdf_fusion::common::*;
    /// use rdf_fusion::store::Store;
    ///
    /// # let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
    /// # runtime.block_on(async {
    /// let store = Store::new_in_memory();
    ///
    /// // insertion
    /// let ex = NamedNode::new("http://example.com")?;
    /// let quad = Quad::new(ex.clone(), ex.clone(), ex.clone(), GraphName::DefaultGraph);
    /// store.insert(&quad).await?;
    ///
    /// // quad filter by object
    /// let results = store
    ///     .quads_for_pattern(None, None, Some((&ex).into()), None).await?
    ///     .try_collect_to_vec().await?;
    /// assert_eq!(vec![quad], results);
    /// # Result::<_, Box<dyn std::error::Error>>::Ok(())
    /// # }).unwrap();
    /// ```
    pub async fn quads_for_pattern(
        &self,
        subject: Option<NamedOrBlankNodeRef<'_>>,
        predicate: Option<NamedNodeRef<'_>>,
        object: Option<TermRef<'_>>,
        graph_name: Option<GraphNameRef<'_>>,
    ) -> Result<QuadStream, QueryEvaluationError> {
        let record_batch_stream = self
            .context
            .quads_for_pattern(
                graph_name,
                subject,
                predicate,
                object,
                Some(EncodingName::PlainTerm),
            )
            .await?
            .execute_stream()
            .await?;
        let solution_stream =
            QuerySolutionStream::try_new(QUAD_VARIABLES.clone(), record_batch_stream)?;
        QuadStream::try_new(solution_stream).map_err(QueryEvaluationError::InternalError)
    }

    /// Returns all the quads contained in the store.
    ///
    /// Usage example:
    /// ```
    /// use rdf_fusion::common::*;
    /// use rdf_fusion::store::Store;
    ///
    /// # let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
    /// # runtime.block_on(async {
    /// let store = Store::new_in_memory();
    ///
    /// // insertion
    /// let ex = NamedNode::new("http://example.com")?;
    /// let quad = Quad::new(ex.clone(), ex.clone(), ex.clone(), GraphName::DefaultGraph);
    /// store.insert(&quad).await?;
    ///
    /// // quad filter by object
    /// let results = store.stream().await?.try_collect_to_vec().await?;
    /// assert_eq!(vec![quad], results);
    /// # Result::<_, Box<dyn std::error::Error>>::Ok(())
    /// # }).unwrap();
    /// ```
    pub async fn stream(&self) -> Result<QuadStream, QueryEvaluationError> {
        self.quads_for_pattern(None, None, None, None).await
    }

    /// Checks if this store contains a given quad.
    ///
    /// Usage example:
    /// ```
    /// use rdf_fusion::common::*;
    /// use rdf_fusion::store::Store;
    ///
    /// # let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
    /// # runtime.block_on(async {
    /// let ex = NamedNodeRef::new("http://example.com")?;
    /// let quad = QuadRef::new(ex, ex, ex, ex);
    ///
    /// let store = Store::new_in_memory();
    /// assert!(!store.contains(quad).await?);
    ///
    /// store.insert(quad).await?;
    /// assert!(store.contains(quad).await?);
    /// # Result::<_, Box<dyn std::error::Error>>::Ok(())
    /// # }).unwrap();
    /// ```
    pub async fn contains<'a>(
        &self,
        quad: impl Into<QuadRef<'a>>,
    ) -> Result<bool, QueryEvaluationError> {
        let quad = quad.into();
        self.context
            .contains(&quad)
            .await
            .map_err(QueryEvaluationError::from)
    }

    /// Returns the number of quads in the store.
    ///
    /// <div class="warning">This function executes a full scan.</div>
    ///
    /// Usage example:
    /// ```
    /// use rdf_fusion::common::*;
    /// use rdf_fusion::store::Store;
    ///
    /// # let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
    /// # runtime.block_on(async {
    /// let ex = NamedNodeRef::new("http://example.com")?;
    /// let store = Store::new_in_memory();
    /// store.insert(QuadRef::new(ex, ex, ex, ex)).await?;
    /// store.insert(QuadRef::new(ex, ex, ex, GraphNameRef::DefaultGraph)).await?;
    /// assert_eq!(2, store.len().await?);
    /// # Result::<_, Box<dyn std::error::Error>>::Ok(())
    /// # }).unwrap();
    /// ```
    pub async fn len(&self) -> Result<usize, QueryEvaluationError> {
        self.context.len().await.map_err(QueryEvaluationError::from)
    }

    /// Returns if the store is empty.
    ///
    /// Usage example:
    /// ```
    /// use rdf_fusion::common::*;
    /// use rdf_fusion::store::Store;
    ///
    /// # let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
    /// # runtime.block_on(async {
    /// let store = Store::new_in_memory();
    /// assert!(store.is_empty().await?);
    ///
    /// let ex = NamedNodeRef::new("http://example.com")?;
    /// store.insert(QuadRef::new(ex, ex, ex, ex)).await?;
    /// assert!(!store.is_empty().await?);
    /// # Result::<_, Box<dyn std::error::Error>>::Ok(())
    /// # }).unwrap();
    /// ```
    pub async fn is_empty(&self) -> Result<bool, QueryEvaluationError> {
        Ok(self.len().await? == 0)
    }

    /// Executes a [SPARQL 1.1 update](https://www.w3.org/TR/sparql11-update/).
    ///
    /// Usage example:
    /// ```
    /// use rdf_fusion::store::Store;
    /// use rdf_fusion::common::*;
    ///
    /// # let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
    /// # runtime.block_on(async {
    /// let store = Store::new_in_memory();
    /// store
    ///    .update("INSERT DATA { <http://example.com> <http://example.com> <http://example.com> }").await?;
    ///
    /// // we inspect the store contents
    /// let ex = NamedNodeRef::new("http://example.com")?;
    /// assert!(store.contains(QuadRef::new(ex, ex, ex, GraphNameRef::DefaultGraph)).await?);
    /// # Result::<_, Box<dyn std::error::Error>>::Ok(())
    /// # }).unwrap();
    /// ```
    pub async fn update(&self, update: &str) -> Result<(), QueryEvaluationError> {
        self.update_opt(update, UpdateOptions::default()).await
    }

    /// Executes a [SPARQL 1.1 update](https://www.w3.org/TR/sparql11-update/) with some options.
    ///
    /// ```
    /// use rdf_fusion::store::Store;
    /// use rdf_fusion_execution::sparql::UpdateOptions;
    ///
    /// let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
    /// # runtime.block_on(async {
    /// let store = Store::new_in_memory();
    /// store.update_opt(
    ///   "INSERT { ?s <http://example.com/name2> ?n } WHERE { ?s <http://example.com/name1> ?n }",
    ///   UpdateOptions::default()
    /// ).await?;
    /// # Result::<_, Box<dyn std::error::Error>>::Ok(())
    /// # }).unwrap();
    /// ```
    pub async fn update_opt(
        &self,
        update: &str,
        options: UpdateOptions,
    ) -> Result<(), QueryEvaluationError> {
        self.explain_update_opt(update, options, true)
            .await
            .map(|_| ())
    }

    /// Plans (and optionally executes) a [SPARQL 1.1 update](https://www.w3.org/TR/sparql11-update/)
    /// with the given options and returns an [`UpdateExplanation`].
    ///
    /// When `analyze` is `false`, the update is planned without modifying the store.
    /// When `analyze` is `true`, the update is executed and committed, and the returned
    /// explanation includes execution metrics and latencies.
    pub async fn explain_update_opt(
        &self,
        update: &str,
        options: UpdateOptions,
        analyze: bool,
    ) -> Result<UpdateExplanation, QueryEvaluationError> {
        let parser_config = update_options_to_parser(&options).build();
        let update = parse_update(&self.context.create_view(), update, &parser_config)
            .map_err(|err| QueryEvaluationError::Parsing(Box::new(err)))?;
        if analyze {
            self.context.execute_update(&update, options).await
        } else {
            self.context.explain_update(&update, options).await
        }
    }

    /// Loads a RDF file under into the store.
    ///
    /// This function is atomic, quite slow and memory hungry.
    ///
    /// Usage example:
    /// ```
    /// use rdf_fusion::store::Store;
    /// use rdf_fusion::common::*;
    /// use rdf_fusion_storage::rdf_files::RdfFileScanOptions;
    ///
    /// # let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
    /// # runtime.block_on(async {
    /// let store = Store::new_in_memory();
    ///
    /// // insert a dataset file (former load_dataset method)
    /// let file = b"<http://example.com> <http://example.com> <http://example.com> <http://example.com/g> .";
    /// store.load_from_reader(file.as_ref(), RdfFileScanOptions::with_format(RdfFormat::NQuads)).await?;
    ///
    /// // insert a graph file (former load_graph method)
    /// let file = b"<> <> <> .";
    /// store.load_from_reader(
    ///     file.as_ref(),
    ///     RdfFileScanOptions::with_format(RdfFormat::Turtle)
    ///         .with_base_iri("http://example.com".to_owned())?
    ///         .without_named_graphs(false) // No named graphs allowed in the input
    ///         .with_default_graph(NamedNodeRef::new("http://example.com/g2")?), // we put the file default graph inside of a named graph
    /// ).await?;
    ///
    /// // we inspect the store contents
    /// let ex = NamedNodeRef::new("http://example.com")?;
    /// assert!(store.contains(QuadRef::new(ex, ex, ex, NamedNodeRef::new("http://example.com/g")?)).await?);
    /// assert!(store.contains(QuadRef::new(ex, ex, ex, NamedNodeRef::new("http://example.com/g2")?)).await?);
    /// # Result::<_, Box<dyn std::error::Error>>::Ok(())
    /// # }).unwrap();
    /// ```
    pub async fn load_from_reader(
        &self,
        reader: impl AsyncRead + Unpin + Send + 'static,
        options: RdfFileScanOptions,
    ) -> Result<(), LoaderError> {
        self.load_from_source(RdfInputSource::from_stream(reader), options)
            .await
    }

    /// Loads a file at `url` into the store. The URL must be resolvable by the object store
    /// registry of the store's runtime environment.
    ///
    /// Unlike [`Self::load_from_reader`], files in a line-based format (N-Triples and N-Quads) are
    /// split into chunks that are parsed in parallel.
    pub async fn load_from_url(
        &self,
        url: Url,
        options: RdfFileScanOptions,
    ) -> Result<(), LoaderError> {
        self.load_from_source(RdfInputSource::from_url(url), options)
            .await
    }

    async fn load_from_source(
        &self,
        source: RdfInputSource,
        options: RdfFileScanOptions,
    ) -> Result<(), LoaderError> {
        let df = self.load_data_frame(source, options);

        let transaction = self
            .context
            .storage()
            .begin_transaction(&self.context.session_context().state())
            .await?;

        transaction.insert(df).await?;

        transaction.commit().await?;

        Ok(())
    }

    /// Returns the [`DataFrame`] that parses the quads of `source` for loading them into the store.
    fn load_data_frame(
        &self,
        source: RdfInputSource,
        options: RdfFileScanOptions,
    ) -> DataFrame {
        let options = options.with_rename_blank_nodes(true);
        let schema = QuadStorageEncoding::String.quad_schema();
        let node = ParseRdfFileNode::new(source, options, schema);
        DataFrame::new(
            self.context.session_context().state(),
            LogicalPlan::Extension(Extension {
                node: Arc::new(node),
            }),
        )
    }

    /// Adds a quad to this store.
    ///
    /// Returns `true` if the quad was not already in the store, if the underlying storage
    /// layer supports it. If the storage layer does not support it, this method returns [`None`].
    ///
    /// Usage example:
    /// ```
    /// use rdf_fusion::common::*;
    /// use rdf_fusion::store::Store;
    ///
    /// # let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
    /// # runtime.block_on(async {
    /// let ex = NamedNodeRef::new("http://example.com")?;
    /// let quad = QuadRef::new(ex, ex, ex, GraphNameRef::DefaultGraph);
    ///
    /// let store = Store::new_in_memory();
    /// store.insert(quad).await?;
    /// store.insert(quad).await?; // Inserting a quad twice handles deduplication.
    ///
    /// assert!(store.contains(quad).await?);
    /// # Result::<_, Box<dyn std::error::Error>>::Ok(())
    /// # }).unwrap();
    /// ```
    pub async fn insert<'a>(
        &self,
        quad: impl Into<QuadRef<'a>>,
    ) -> Result<Option<bool>, StorageError> {
        let quad = quad.into();
        let transaction = self
            .context
            .storage()
            .begin_transaction(&self.context.session_context().state())
            .await?;
        let result = transaction
            .insert(quads_to_plain_term_dataframe(
                self.context.session_context(),
                &[quad.into_owned()],
            ))
            .await?
            .map(|inserted| inserted > 0);
        transaction.commit().await?;
        Ok(result)
    }
    /// Atomically adds a set of quads to this store.
    pub async fn extend(
        &self,
        quads: impl IntoIterator<Item = impl Into<Quad>>,
    ) -> Result<(), StorageError> {
        let quads = quads.into_iter().map(Into::into).collect::<Vec<_>>();
        let transaction = self
            .context
            .storage()
            .begin_transaction(&self.context.session_context().state())
            .await?;
        transaction
            .insert(quads_to_plain_term_dataframe(
                self.context.session_context(),
                &quads,
            ))
            .await?;
        transaction.commit().await?;
        Ok(())
    }

    /// Removes a quad from this store.
    ///
    /// Returns `true` if the quad was in the store and has been removed, if the underlying storage
    /// layer supports it. If the storage layer does not support it, this method returns [`None`].
    ///
    /// Usage example:
    /// ```
    /// use rdf_fusion::common::*;
    /// use rdf_fusion::store::Store;
    ///
    /// # let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
    /// # runtime.block_on(async {
    /// let ex = NamedNodeRef::new("http://example.com")?;
    /// let quad = QuadRef::new(ex, ex, ex, GraphNameRef::DefaultGraph);
    ///
    /// let store = Store::new_in_memory();
    /// store.insert(quad).await?;
    /// store.remove(quad).await?;
    /// store.remove(quad).await?; // Removing a quad that does not exist does nothing.
    ///
    /// assert!(!store.contains(quad).await?);
    /// # Result::<_, Box<dyn std::error::Error>>::Ok(())
    /// # }).unwrap();
    /// ```
    pub async fn remove<'a>(
        &self,
        quad: impl Into<QuadRef<'a>>,
    ) -> Result<Option<bool>, StorageError> {
        let quad = quad.into();
        let transaction = self
            .context
            .storage()
            .begin_transaction(&self.context.session_context().state())
            .await?;
        let result = transaction
            .remove(quads_to_plain_term_dataframe(
                self.context.session_context(),
                &[quad.into_owned()],
            ))
            .await?;
        transaction.commit().await?;
        Ok(result)
    }

    /// Dumps the store into a file at the given URL.
    ///
    /// This method supports both RDF formats and Parquet.
    ///
    ///
    /// ### Example
    ///
    /// ```
    /// use rdf_fusion::common::*;
    /// use rdf_fusion::store::{RdfDumpOptions, Store};
    /// use rdf_fusion_storage::rdf_files::RdfFileScanOptions;
    ///
    /// let file = "<http://example.com> <http://example.com> <http://example.com> .\n".as_bytes();
    ///
    /// # let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
    /// # runtime.block_on(async {
    /// let store = Store::new_in_memory();
    /// store.load_from_reader(file.as_ref(), RdfFileScanOptions::with_format(RdfFormat::NTriples)).await?;
    ///
    /// store.dump("memory:///my-target.ttl".to_owned(), RdfFormat::Turtle, RdfDumpOptions::default()).await?;
    /// # Result::<_, Box<dyn std::error::Error>>::Ok(())
    /// # }).unwrap();
    /// ```
    pub async fn dump(
        &self,
        output_url: String,
        format: impl Into<RdfDumpFormat>,
        options: RdfDumpOptions,
    ) -> Result<(), SerializerError> {
        dump_store(self, output_url, format.into(), options).await
    }

    /// Returns all the store named graphs.
    ///
    /// Usage example:
    /// ```
    /// use rdf_fusion::common::*;
    /// use rdf_fusion::store::Store;
    ///
    /// # let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
    /// # runtime.block_on(async {
    /// let ex = NamedNode::new("http://example.com")?;
    /// let store = Store::new_in_memory();
    /// store.insert(QuadRef::new(&ex, &ex, &ex, &ex)).await?;
    /// store.insert(QuadRef::new(&ex, &ex, &ex, GraphNameRef::DefaultGraph)).await?;
    /// assert_eq!(
    ///     vec![NamedOrBlankNode::from(ex)],
    ///     store.named_graphs().await?
    /// );
    /// # Result::<_, Box<dyn std::error::Error>>::Ok(())
    /// # }).unwrap();
    /// ```
    pub async fn named_graphs(&self) -> Result<Vec<NamedOrBlankNode>, StorageError> {
        let state = self.context.session_context().state();
        let storage_properties = self.context.storage().properties();
        let named_graphs = self
            .context
            .storage()
            .snapshot()
            .await?
            .named_graphs(&self.context.session_context().state())
            .await?;

        let mut result = Vec::new();
        let mut stream = execute_stream(named_graphs, state.task_ctx())
            .map_err(|e| StorageError::Other(Box::new(e)))?;

        while let Some(record_batch) = stream.next().await {
            let record_batch =
                record_batch.map_err(|e| StorageError::Other(Box::new(e)))?;
            let column = &record_batch.columns()[0];
            let plain_term_array = match storage_properties.encoding() {
                QuadStorageEncoding::PlainTerm => PLAIN_TERM_ENCODING
                    .try_new_array(Arc::clone(column))
                    .map_err(|e| StorageError::Other(Box::new(e)))?,
                QuadStorageEncoding::ObjectId(encoding) => encoding
                    .mapping()
                    .decode_array(column)
                    .await
                    .map_err(|e| StorageError::Other(Box::new(e)))?,
                QuadStorageEncoding::String => STRING_ENCODING
                    .try_new_array(Arc::clone(column))
                    .map_err(|e| StorageError::Other(Box::new(e)))?
                    .as_plain_term_array()
                    .map_err(|e| StorageError::Other(Box::new(e)))?,
            };

            let new_named_nodes = plain_term_array
                .iter()
                .map(|term| match term.as_term() {
                    Ok(term) => match term {
                        TermRef::NamedNode(named_node) => {
                            Ok(named_node.to_owned().into())
                        }
                        TermRef::BlankNode(blank_node) => {
                            Ok(blank_node.to_owned().into())
                        }
                        TermRef::Literal(_) => Err(StorageError::Corruption(
                            CorruptionError::new("Named graphs contained null"),
                        )),
                    },
                    Err(_) => Err(StorageError::Corruption(CorruptionError::new(
                        "Named graphs contained null",
                    ))),
                })
                .collect::<Result<Vec<NamedOrBlankNode>, StorageError>>()?;
            result.extend(new_named_nodes);
        }

        Ok(result)
    }

    /// Checks if the store contains a given graph
    ///
    /// Usage example:
    /// ```
    /// use rdf_fusion::common::{NamedNode, QuadRef};
    /// use rdf_fusion::store::Store;
    ///
    /// # let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
    /// # runtime.block_on(async {
    /// let ex = NamedNode::new("http://example.com")?;
    /// let store = Store::new_in_memory();
    /// store.insert(QuadRef::new(&ex, &ex, &ex, &ex)).await?;
    /// assert!(store.contains_named_graph(&ex).await?);
    /// # Result::<_, Box<dyn std::error::Error>>::Ok(())
    /// # }).unwrap();
    pub async fn contains_named_graph<'a>(
        &self,
        graph_name: impl Into<NamedOrBlankNodeRef<'a>>,
    ) -> Result<bool, StorageError> {
        let state = self.context.session_context().state();
        let graph_name = graph_name.into();
        let storage_properties = self.context.storage().properties();
        let storage_encoding = storage_properties.encoding();
        let scalar = storage_encoding.try_encode_term(graph_name.into()).await?;

        let scalar = match scalar {
            Some(s) => s,
            None => return Ok(false),
        };

        let snapshot = self.context.storage().snapshot().await?;
        let graphs = snapshot.named_graphs(&state).await?;
        let filter_expr = state.create_physical_expr(
            col(COL_GRAPH).eq(lit(scalar)),
            storage_encoding.quad_schema().as_ref(),
        )?;

        let filter = FilterExec::try_new(filter_expr, graphs).expect("Valid filter");
        let plan = Arc::new(filter) as Arc<dyn ExecutionPlan>;

        // Try to push the filter down into the scan.
        let optimized = FilterPushdown::new().optimize(plan, state.options().as_ref())?;

        let mut stream = execute_stream(optimized, state.task_ctx())?;
        while let Some(batch) = stream.next().await {
            if batch?.num_rows() > 0 {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Inserts a graph into this store.
    ///
    /// Returns `true` if the graph was not already in the store.
    ///
    /// Usage example:
    /// ```
    /// use rdf_fusion::common::NamedNodeRef;
    /// use rdf_fusion::store::Store;
    ///
    /// # let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
    /// # runtime.block_on(async {
    /// let ex = NamedNodeRef::new("http://example.com")?;
    /// let store = Store::new_in_memory();
    /// store.insert_named_graph(ex).await?;
    ///
    /// assert_eq!(
    ///     store.named_graphs().await?,
    ///     vec![ex.into_owned().into()]
    /// );
    /// # Result::<_, Box<dyn std::error::Error>>::Ok(())
    /// # }).unwrap();
    /// ```
    pub async fn insert_named_graph<'a>(
        &self,
        graph_name: impl Into<NamedOrBlankNodeRef<'a>>,
    ) -> Result<bool, StorageError> {
        let storage = self.context.storage();
        let scalar_value = PLAIN_TERM_ENCODING
            .encode_term(Ok(graph_name.into().into()))
            .unwrap()
            .into_scalar_value();

        let transaction = storage
            .begin_transaction(&self.context.session_context().state())
            .await?;

        let schema = Arc::new(Schema::new(vec![Field::new(
            COL_GRAPH,
            scalar_value.data_type(),
            true,
        )]));
        let batch = RecordBatch::try_new(
            schema,
            vec![scalar_value.to_array_of_size(1).expect("Valid array")],
        )
        .expect("Valid batch");
        let df = self
            .context
            .session_context()
            .read_batch(batch)
            .map_err(|e| StorageError::Other(Box::new(e)))?;

        let result = transaction.create_named_graph(df).await?;
        transaction.commit().await?;
        Ok(result.unwrap_or(true))
    }

    /// Clears a graph from this store.
    ///
    /// Usage example:
    /// ```
    /// use rdf_fusion::common::{NamedNode, QuadRef};
    /// use rdf_fusion::store::Store;
    /// use rdf_fusion_extensions::storage::QuadStorageGraphTarget;
    ///
    /// # let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
    /// # runtime.block_on(async {
    /// let ex = NamedNode::new("http://example.com")?;
    /// let quad = QuadRef::new(ex.as_ref(), ex.as_ref(), ex.as_ref(), ex.as_ref());
    /// let store = Store::new_in_memory();
    /// store.insert(quad).await?;
    /// assert_eq!(1, store.len().await?);
    ///
    /// store.clear_graph(&QuadStorageGraphTarget::NamedNode(ex)).await?;
    /// assert!(store.is_empty().await?);
    /// assert_eq!(1, store.named_graphs().await?.len());
    /// # Result::<_, Box<dyn std::error::Error>>::Ok(())
    /// # }).unwrap();
    /// ```
    pub async fn clear_graph(
        &self,
        graph: &QuadStorageGraphTarget,
    ) -> Result<(), StorageError> {
        let storage = self.context.storage();
        let storage_properties = storage.properties();

        let transaction = storage
            .begin_transaction(&self.context.session_context().state())
            .await?;
        let snapshot = transaction.snapshot().await?;

        let df = graph_target_to_plain_term_dataframe(
            self.context.session_context(),
            storage_properties.encoding(),
            snapshot.as_ref(),
            graph,
        )
        .await?;

        transaction.clear_graph(df).await?;
        transaction.commit().await
    }

    /// Removes a graph from this store.
    ///
    /// Returns `true` if the graph was in the store and has been removed.
    ///
    /// Usage example:
    /// ```
    /// use rdf_fusion::common::{NamedNode, QuadRef};
    /// use rdf_fusion::store::Store;
    /// use rdf_fusion_extensions::storage::QuadStorageGraphTarget;
    ///
    /// # let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
    /// # runtime.block_on(async {
    /// let ex = NamedNode::new("http://example.com")?;
    /// let quad = QuadRef::new(ex.as_ref(), ex.as_ref(), ex.as_ref(), ex.as_ref());
    /// let store = Store::new_in_memory();
    /// store.insert(quad).await?;
    /// assert_eq!(1, store.len().await?);
    ///
    /// store.drop_graph(&QuadStorageGraphTarget::NamedNode(ex.to_owned())).await?;
    /// assert!(store.is_empty().await?);
    /// assert_eq!(0, store.named_graphs().await?.len());
    /// # Result::<_, Box<dyn std::error::Error>>::Ok(())
    /// # }).unwrap();
    /// ```
    pub async fn drop_graph(
        &self,
        graph: &QuadStorageGraphTarget,
    ) -> Result<bool, StorageError> {
        let storage = self.context.storage();
        let storage_properties = storage.properties();

        let transaction = storage
            .begin_transaction(&self.context.session_context().state())
            .await?;
        let snapshot = transaction.snapshot().await?;

        let df = graph_target_to_plain_term_dataframe(
            self.context.session_context(),
            storage_properties.encoding(),
            snapshot.as_ref(),
            graph,
        )
        .await?;

        transaction.drop_graph(df).await?;
        transaction.commit().await?;
        Ok(true)
    }

    /// Optimizes the database for future workloads using [`OptimizeMode::Auto`].
    ///
    /// Useful to call after a batch upload or another similar operation. See
    /// [`Self::optimize_with_mode`] to control the optimization strategy explicitly.
    pub async fn optimize(&self) -> Result<(), StorageError> {
        self.optimize_with_mode(OptimizeMode::Auto).await
    }

    /// Optimizes the database for future workloads using the given [`OptimizeMode`].
    ///
    /// Useful to call after a batch upload or another similar operation.
    pub async fn optimize_with_mode(
        &self,
        mode: OptimizeMode,
    ) -> Result<(), StorageError> {
        self.context
            .storage()
            .optimize(&self.context.session_context().state(), mode)
            .await
    }

    /// Validates that all the store invariants hold in the data storage
    pub async fn validate(&self) -> Result<(), StorageError> {
        self.context
            .storage()
            .validate(&self.context.session_context().state())
            .await
    }
}

impl TryFrom<RdfFusionContextBuilder> for Store {
    type Error = DataFusionError;

    fn try_from(value: RdfFusionContextBuilder) -> Result<Self, Self::Error> {
        Ok(value.build()?.into())
    }
}

impl From<RdfFusionContext> for Store {
    fn from(value: RdfFusionContext) -> Self {
        Self { context: value }
    }
}

#[cfg(test)]
#[allow(clippy::panic_in_result_fn)]
mod tests {
    use super::*;
    use rdf_fusion_common::RdfFormat;
    use rdf_fusion_common::{
        BlankNode, DateTime, GraphName, Literal, NamedNode, NamedOrBlankNode, Term,
        TypedValueRef,
    };
    use std::collections::HashSet;

    #[tokio::test]
    async fn test_load_from_url_parses_in_parallel()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut options = rdf_fusion_common::config::RdfFusionOptions::default();
        // Split even the small test file into chunks.
        options.storage.rdf_files.parallel_parsing_min_chunk_size = 1024;
        let config = datafusion::prelude::SessionConfig::new()
            .with_target_partitions(4)
            .with_option_extension(options);
        let store: Store = RdfFusionContextBuilder::new()
            .in_memory()
            .with_session_config(Some(config))
            .try_into()?;

        let dir = tempfile::tempdir()?;
        let path = dir.path().join("input.nt");
        let content = (0..1000)
            .map(|i| {
                format!("<http://example.com/s{i}> <http://example.com/p> \"{i}\" .\n")
            })
            .collect::<String>();
        std::fs::write(&path, content)?;
        let url = Url::from_file_path(&path).map_err(|()| "invalid file path")?;
        let options = RdfFileScanOptions::with_format(RdfFormat::NTriples);

        let plan = store
            .load_data_frame(RdfInputSource::from_url(url.clone()), options.clone())
            .create_physical_plan()
            .await?;
        assert_eq!(plan.properties().partitioning.partition_count(), 4);

        store.load_from_url(url, options).await?;
        assert_eq!(store.len().await?, 1000);
        Ok(())
    }

    #[test]
    fn test_send_sync() {
        fn is_send_sync<T: Send + Sync>() {}
        is_send_sync::<Store>();
    }

    #[tokio::test]
    async fn test_stream_default_graph_quads() -> Result<(), QueryEvaluationError> {
        let store = Store::new_in_memory();
        let ex = NamedNodeRef::new("http://example.com")
            .map_err(|e| QueryEvaluationError::InternalError(e.to_string()))?;
        let quad = QuadRef::new(ex, ex, ex, GraphNameRef::DefaultGraph);

        store.insert(quad).await?;

        let collected_quads = store.stream().await?.try_collect_to_vec().await?;
        assert_eq!(collected_quads, vec![quad.into_owned()]);

        Ok(())
    }

    #[tokio::test]
    async fn test_stream_named_graph_quads() -> Result<(), QueryEvaluationError> {
        let store = Store::new_in_memory();
        let ex = NamedNodeRef::new("http://example.com")
            .map_err(|e| QueryEvaluationError::InternalError(e.to_string()))?;
        let graph = GraphName::BlankNode(BlankNode::default());
        let quad = QuadRef::new(ex, ex, ex, graph.as_ref());

        store.insert(quad).await?;

        let collected_quads = store.stream().await?.try_collect_to_vec().await?;
        assert_eq!(collected_quads, vec![quad.into_owned()]);

        Ok(())
    }

    #[tokio::test]
    async fn test_query_respects_now() -> Result<(), QueryEvaluationError> {
        let store = Store::new_in_memory();
        let now = DateTime::from_unix_millis(0).expect("valid datetime");
        let options = QueryOptions {
            now: Some(now),
            ..QueryOptions::default()
        };

        let mut solutions = match store
            .query_opt("SELECT (NOW() AS ?now) WHERE {}", options)
            .await?
        {
            QueryResults::Solutions(solutions) => solutions,
            _ => unreachable!("SELECT query must return solutions"),
        };

        let results = solutions.next().await.unwrap().unwrap();
        let expected = Term::from(TypedValueRef::DateTimeLiteral(now));
        assert_eq!(results.get("now"), Some(&expected));

        Ok(())
    }

    #[tokio::test]
    async fn store() -> Result<(), QueryEvaluationError> {
        let main_s = NamedOrBlankNode::from(BlankNode::default());
        let main_p = NamedNode::new("http://example.com").unwrap();
        let main_o = Term::from(Literal::from(1));
        let main_g = GraphName::from(BlankNode::default());

        let default_quad = Quad::new(
            main_s.clone(),
            main_p.clone(),
            main_o.clone(),
            GraphName::DefaultGraph,
        );
        let named_quad = Quad::new(
            main_s.clone(),
            main_p.clone(),
            main_o.clone(),
            main_g.clone(),
        );
        let mut default_quads = vec![
            Quad::new(
                main_s.clone(),
                main_p.clone(),
                Literal::from(0),
                GraphName::DefaultGraph,
            ),
            default_quad.clone(),
            Quad::new(
                main_s.clone(),
                main_p.clone(),
                Literal::from(200_000_000),
                GraphName::DefaultGraph,
            ),
        ];
        let all_quads = [
            named_quad.clone(),
            Quad::new(
                main_s.clone(),
                main_p.clone(),
                Literal::from(200_000_000),
                GraphName::DefaultGraph,
            ),
            default_quad.clone(),
            Quad::new(
                main_s.clone(),
                main_p.clone(),
                Literal::from(0),
                GraphName::DefaultGraph,
            ),
        ];

        let store = Store::new_in_memory();
        for t in &default_quads {
            assert!(store.insert(t).await?.unwrap_or(true));
        }
        assert!(!store.insert(&default_quad).await?.unwrap_or(false));

        assert!(store.remove(&default_quad).await?.unwrap_or(true));
        assert!(!store.remove(&default_quad).await?.unwrap_or(false));
        assert!(store.insert(&named_quad).await?.unwrap_or(true));
        assert!(!store.insert(&named_quad).await?.unwrap_or(false));
        assert!(store.insert(&default_quad).await?.unwrap_or(true));
        assert!(!store.insert(&default_quad).await?.unwrap_or(false));
        store.validate().await?;

        assert_eq!(store.len().await?, 4);

        assert_eq!(
            store.stream().await?.try_collect_to_set().await?,
            HashSet::from_iter(all_quads.iter().cloned())
        );
        assert_eq!(
            store
                .quads_for_pattern(Some(main_s.as_ref()), None, None, None)
                .await?
                .try_collect_to_set()
                .await?,
            HashSet::from_iter(all_quads.iter().cloned())
        );
        assert_eq!(
            store
                .quads_for_pattern(
                    Some(main_s.as_ref()),
                    Some(main_p.as_ref()),
                    None,
                    None
                )
                .await?
                .try_collect_to_set()
                .await?,
            HashSet::from_iter(all_quads.iter().cloned())
        );
        assert_eq!(
            store
                .quads_for_pattern(
                    Some(main_s.as_ref()),
                    Some(main_p.as_ref()),
                    Some(main_o.as_ref()),
                    None
                )
                .await?
                .try_collect_to_set()
                .await?,
            HashSet::from([named_quad.clone(), default_quad.clone()])
        );
        assert_eq!(
            store
                .quads_for_pattern(
                    Some(main_s.as_ref()),
                    Some(main_p.as_ref()),
                    Some(main_o.as_ref()),
                    Some(GraphNameRef::DefaultGraph)
                )
                .await?
                .try_collect_to_set()
                .await?,
            HashSet::from([default_quad.clone()])
        );
        assert_eq!(
            store
                .quads_for_pattern(
                    Some(main_s.as_ref()),
                    Some(main_p.as_ref()),
                    Some(main_o.as_ref()),
                    Some(main_g.as_ref())
                )
                .await?
                .try_collect_to_set()
                .await?,
            HashSet::from([named_quad.clone()])
        );

        default_quads.reverse();

        assert_eq!(
            store
                .quads_for_pattern(
                    Some(main_s.as_ref()),
                    Some(main_p.as_ref()),
                    None,
                    Some(GraphNameRef::DefaultGraph)
                )
                .await?
                .try_collect_to_set()
                .await?,
            HashSet::from_iter(default_quads.iter().cloned())
        );
        assert_eq!(
            store
                .quads_for_pattern(
                    Some(main_s.as_ref()),
                    None,
                    Some(main_o.as_ref()),
                    None
                )
                .await?
                .try_collect_to_set()
                .await?,
            HashSet::from([named_quad.clone(), default_quad.clone()])
        );
        assert_eq!(
            store
                .quads_for_pattern(
                    Some(main_s.as_ref()),
                    None,
                    Some(main_o.as_ref()),
                    Some(GraphNameRef::DefaultGraph)
                )
                .await?
                .try_collect_to_set()
                .await?,
            HashSet::from([default_quad.clone()])
        );
        assert_eq!(
            store
                .quads_for_pattern(
                    Some(main_s.as_ref()),
                    None,
                    Some(main_o.as_ref()),
                    Some(main_g.as_ref())
                )
                .await?
                .try_collect_to_set()
                .await?,
            HashSet::from([named_quad.clone()])
        );
        assert_eq!(
            store
                .quads_for_pattern(
                    Some(main_s.as_ref()),
                    None,
                    None,
                    Some(GraphNameRef::DefaultGraph)
                )
                .await?
                .try_collect_to_set()
                .await?,
            HashSet::from_iter(default_quads.iter().cloned())
        );
        assert_eq!(
            store
                .quads_for_pattern(None, Some(main_p.as_ref()), None, None)
                .await?
                .try_collect_to_set()
                .await?,
            HashSet::from_iter(all_quads.iter().cloned())
        );
        assert_eq!(
            store
                .quads_for_pattern(
                    None,
                    Some(main_p.as_ref()),
                    Some(main_o.as_ref()),
                    None
                )
                .await?
                .try_collect_to_set()
                .await?,
            HashSet::from([named_quad.clone(), default_quad.clone()])
        );
        assert_eq!(
            store
                .quads_for_pattern(None, None, Some(main_o.as_ref()), None)
                .await?
                .try_collect_to_set()
                .await?,
            HashSet::from([named_quad.clone(), default_quad.clone()])
        );
        assert_eq!(
            store
                .quads_for_pattern(None, None, None, Some(GraphNameRef::DefaultGraph))
                .await?
                .try_collect_to_set()
                .await?,
            HashSet::from_iter(default_quads.iter().cloned())
        );
        assert_eq!(
            store
                .quads_for_pattern(
                    None,
                    Some(main_p.as_ref()),
                    Some(main_o.as_ref()),
                    Some(GraphNameRef::DefaultGraph)
                )
                .await?
                .try_collect_to_set()
                .await?,
            HashSet::from([default_quad.clone()])
        );
        assert_eq!(
            store
                .quads_for_pattern(
                    None,
                    Some(main_p.as_ref()),
                    Some(main_o.as_ref()),
                    Some(main_g.as_ref())
                )
                .await?
                .try_collect_to_set()
                .await?,
            HashSet::from([named_quad.clone()])
        );

        Ok(())
    }
}
