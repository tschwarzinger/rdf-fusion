use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use deltalake::logstore::{IORuntime, StorageConfig, logstore_with};
use futures::StreamExt;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use rdf_fusion::common::{GraphNameRef, NamedNode, Quad, RdfFormat};
use rdf_fusion::execution::results::QueryResults;
use rdf_fusion::execution::sparql::{QueryExplanation, QueryOptions};
use rdf_fusion::store::Store;
use rdf_fusion_encoding::QuadStorageEncodingName;
use rdf_fusion_execution::RdfFusionContextBuilder;
use rdf_fusion_storage::quad_tables::QuadTableName;
use rdf_fusion_storage::rdf_files::RdfFileScanOptions;
use rdf_fusion_storage_deltalake::DeltaQuadsStorageBuilder;
use std::sync::Arc;
use tokio::fs::File;
use tokio::runtime::Handle;
use url::Url;

mod bgp;
mod exists;
mod memory;
mod minus;
mod optimization_level;

/// Encapsulates all setup and data manipulation via the public `Store` API.
pub struct StoreTestContext {
    pub store: Store,
}

impl StoreTestContext {
    /// Bootstraps a fresh, empty in-memory Store.
    pub async fn new() -> Self {
        // The storage and the query engine must share the object store, as planning reads the
        // Parquet metadata of the storage's files.
        let memory_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let runtime_env = RuntimeEnvBuilder::default().build_arc().unwrap();
        runtime_env.register_object_store(
            &Url::parse("memory:///").unwrap(),
            Arc::clone(&memory_store),
        );
        let log_store = logstore_with(
            memory_store,
            &Url::parse("memory:///").unwrap(),
            StorageConfig::default().with_io_runtime(IORuntime::RT(Handle::current())),
        )
        .unwrap();

        let storage = DeltaQuadsStorageBuilder::new()
            .with_log_store(log_store)
            .with_encoding(QuadStorageEncodingName::ObjectId)
            .with_quad_tables(vec![QuadTableName::GPOS])
            .build()
            .await
            .unwrap();

        let ctx = RdfFusionContextBuilder::new(Arc::new(storage))
            .with_runtime_env(Some(runtime_env))
            .with_single_partition_session_config()
            .build()
            .unwrap();

        Self {
            store: Store::new(ctx),
        }
    }

    /// Bootstraps a fresh, empty Store with the simple in-memory storage.
    pub fn new_in_memory() -> Self {
        Self {
            store: Store::new_in_memory(),
        }
    }

    /// Inserts a slice of quads into the store in a single transaction.
    pub async fn extend(&self, quads: &[Quad]) -> &Self {
        self.store
            .extend(quads.iter().map(Quad::as_ref))
            .await
            .unwrap();
        self
    }

    /// Inserts a slice of quads into the store, one transaction per quad.
    pub async fn insert(&self, quads: &[Quad]) -> &Self {
        for quad in quads {
            self.store.insert(quad.as_ref()).await.unwrap();
        }
        self
    }

    /// Loads data from a Turtle file.
    pub async fn load_ttl(&self, path: &str) -> &Self {
        self.store
            .load_from_reader(
                File::open(path).await.unwrap(),
                RdfFileScanOptions::with_format(RdfFormat::Turtle),
            )
            .await
            .unwrap();
        self
    }

    /// Triggers store optimization (e.g., applying updates/deltas to quad tables).
    pub async fn optimize(&self) -> &Self {
        self.store.optimize().await.unwrap();
        self
    }

    /// Retrieves the logical and physical query plans as trimmed strings.
    pub async fn get_query_plans(&self, query: &str) -> (String, String) {
        let explanation = self.explain(query).await;

        let logical_str = format!("{}", explanation.optimized_logical_plan)
            .lines()
            .map(str::trim_end)
            .collect::<Vec<_>>()
            .join("\n");

        let physical_str =
            datafusion::physical_plan::displayable(explanation.execution_plan.as_ref())
                .indent(true)
                .to_string()
                .lines()
                .map(str::trim_end)
                .collect::<Vec<_>>()
                .join("\n");

        (logical_str, physical_str)
    }

    /// Helper: Generates the plan explanation for a given SPARQL query.
    pub async fn explain(&self, query: &str) -> QueryExplanation {
        let (_, explanation) = self
            .store
            .explain_query_opt(query, QueryOptions::default())
            .await
            .unwrap();
        explanation
    }

    /// Returns the number of solutions of the SELECT `query`.
    pub async fn count_solutions(&self, query: &str) -> usize {
        let QueryResults::Solutions(solutions) = self.store.query(query).await.unwrap()
        else {
            panic!("Expected solutions for {query}");
        };
        solutions
            .into_record_batch_stream()
            .unwrap()
            .map(|batch| batch.unwrap().num_rows())
            .fold(0, |acc, rows| async move { acc + rows })
            .await
    }

    // ------------------------------------------------------------------------
    // Pre-configured Scenarios
    // ------------------------------------------------------------------------

    /// Creates a store, inserts a standard single quad, and optimizes it.
    pub async fn setup_basic() -> Self {
        let ctx = Self::new().await;
        ctx.insert(&[
            Quad::new(
                NamedNode::new_unchecked("http://example.org/s1"),
                NamedNode::new_unchecked("http://example.org/p1"),
                NamedNode::new_unchecked("http://example.org/o1"),
                GraphNameRef::DefaultGraph,
            ),
            Quad::new(
                NamedNode::new_unchecked("http://example.org/o1"),
                NamedNode::new_unchecked("http://example.org/p2"),
                NamedNode::new_unchecked("http://example.org/o2"),
                GraphNameRef::DefaultGraph,
            ),
        ])
        .await;
        ctx.optimize().await;
        ctx
    }

    /// Creates a store, loads a Turtle file, and optimizes it.
    pub async fn setup_with_ttl(path: &str) -> Self {
        let ctx = Self::new().await;
        ctx.load_ttl(path).await;
        ctx.optimize().await;
        ctx
    }
}

#[macro_export]
macro_rules! assert_plan_snapshot {
    ($plan:expr, @$snapshot:literal) => {
        insta::with_settings!({filters => vec![
            (r"part-[0-9a-f-]+\.snappy\.parquet", "<file>"),
            // Delta Lake includes the compression codec in the name (e.g., `.zstd.parquet`).
            (r"part-[0-9a-f-]+(\.[a-z0-9]+)?\.parquet", "<file>.parquet"),
        ]}, {
            insta::assert_snapshot!($plan, @$snapshot);
        });
    };
}
