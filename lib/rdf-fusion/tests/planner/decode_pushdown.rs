//! End-to-end scenarios for pushing object-ID decodes below cross joins.

use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use deltalake::logstore::{IORuntime, StorageConfig, logstore_with};
use futures::TryStreamExt;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use rdf_fusion::common::RdfFormat;
use rdf_fusion::common::config::{OptimizationLevel, RdfFusionOptions};
use rdf_fusion::execution::results::QueryResults;
use rdf_fusion::execution::sparql::QueryOptions;
use rdf_fusion::store::Store;
use rdf_fusion_encoding::QuadStorageEncodingName;
use rdf_fusion_execution::RdfFusionContextBuilder;
use rdf_fusion_storage::quad_tables::QuadTableName;
use rdf_fusion_storage::rdf_files::RdfFileScanOptions;
use rdf_fusion_storage_deltalake::DeltaQuadsStorageBuilder;
use std::collections::BTreeSet;
use std::io::Cursor;
use std::sync::Arc;
use tokio::runtime::Handle;
use url::Url;

const PRODUCT_CATALOG_TTL: &str = r#"
    @prefix ex: <http://example.org/> .

    ex:p1 a ex:Product ; ex:hasFeature ex:f1 .
    ex:p2 a ex:Product ; ex:hasFeature ex:f1, ex:f2 .
    ex:p3 a ex:Product ; ex:hasFeature ex:f3 .

    ex:o1 ex:product ex:p1 ; ex:price 10 ; ex:note "sale" .
    ex:o2 ex:product ex:p1 ; ex:price 20 .
    ex:o3 ex:product ex:p2 ; ex:price 30 ; ex:note "promo" .
    ex:o4 ex:product ex:p3 ; ex:price 40 .
"#;

#[tokio::test]
async fn q4_not_exists_decodes_price_below_cross_join() {
    let query = r"
        PREFIX ex: <http://example.org/>
        SELECT ?feature (AVG(?price) AS ?avgPrice) WHERE {
            { SELECT DISTINCT ?feature WHERE { ?any ex:hasFeature ?feature } }
            ?product a ex:Product .
            ?offer ex:product ?product ;
                   ex:price ?price .
            FILTER NOT EXISTS { ?product ex:hasFeature ?feature }
        }
        GROUP BY ?feature
    ";

    let catalog = ProductCatalog::load(PRODUCT_CATALOG_TTL).await;
    catalog.assert_same_results_at_all_levels(query).await;
    catalog
        .assert_decoded_below_cross_join(query, "price")
        .await;
}

#[tokio::test]
async fn q4_minus_preserves_results_across_optimization_levels() {
    let query = r"
        PREFIX ex: <http://example.org/>
        SELECT ?feature (AVG(?price) AS ?avgPrice) WHERE {
            { SELECT DISTINCT ?feature WHERE { ?any ex:hasFeature ?feature } }
            ?product a ex:Product .
            ?offer ex:product ?product ;
                   ex:price ?price .
            MINUS { ?product ex:hasFeature ?feature }
        }
        GROUP BY ?feature
    ";

    let catalog = ProductCatalog::load(PRODUCT_CATALOG_TTL).await;
    catalog.assert_same_results_at_all_levels(query).await;
}

#[tokio::test]
async fn q4_optional_with_not_exists_preserves_results_across_optimization_levels() {
    let query = r"
        PREFIX ex: <http://example.org/>
        SELECT ?feature ?product ?price ?note WHERE {
            { SELECT DISTINCT ?feature WHERE { ?any ex:hasFeature ?feature } }
            ?product a ex:Product .
            ?offer ex:product ?product ;
                   ex:price ?price .
            OPTIONAL { ?offer ex:note ?note }
            FILTER NOT EXISTS { ?product ex:hasFeature ?feature }
        }
    ";

    let catalog = ProductCatalog::load(PRODUCT_CATALOG_TTL).await;
    catalog.assert_same_results_at_all_levels(query).await;
}

/// Three Delta Lake `ObjectId` stores loaded with the same Turtle dataset, one per
/// [`OptimizationLevel`].
struct ProductCatalog {
    none: Store,
    default: Store,
    full: Store,
}

impl ProductCatalog {
    async fn load(ttl: &str) -> Self {
        Self {
            none: Self::store_with_level(OptimizationLevel::None, ttl).await,
            default: Self::store_with_level(OptimizationLevel::Default, ttl).await,
            full: Self::store_with_level(OptimizationLevel::Full, ttl).await,
        }
    }

    async fn assert_same_results_at_all_levels(&self, query: &str) {
        let baseline = eval_solutions(&self.none, query).await;
        assert!(
            !baseline.is_empty(),
            "query returned no solutions:\n{query}"
        );
        assert_eq!(
            eval_solutions(&self.default, query).await,
            baseline,
            "Default optimization level diverged from None"
        );
        assert_eq!(
            eval_solutions(&self.full, query).await,
            baseline,
            "Full optimization level diverged from None"
        );
    }

    async fn assert_decoded_below_cross_join(&self, query: &str, column: &str) {
        for (level, store) in [
            (OptimizationLevel::Default, &self.default),
            (OptimizationLevel::Full, &self.full),
        ] {
            let (_, explanation) = store
                .explain_query_opt(query, QueryOptions::default())
                .await
                .unwrap();
            let logical = explanation
                .optimized_logical_plan
                .display_indent()
                .to_string();

            let cross_pos = logical.find("Cross Join:").unwrap_or_else(|| {
                panic!("expected Cross Join in {level} plan:\n{logical}")
            });
            let bgp_decode = format!("columns_to_decode=[{column}]");
            let node_decode = format!("DecodeObjectIds: columns=[{column}]");
            let decode_pos = logical
                .find(&bgp_decode)
                .or_else(|| logical.find(&node_decode))
                .unwrap_or_else(|| {
                    panic!("expected {column} decode in {level} plan:\n{logical}")
                });

            assert!(
                decode_pos > cross_pos,
                "expected {column} decode below Cross Join in {level} plan:\n{logical}"
            );
        }
    }

    async fn store_with_level(level: OptimizationLevel, ttl: &str) -> Store {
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

        let mut options = RdfFusionOptions::default();
        options.execution.optimization_level = level;
        let mut session_config =
            datafusion::prelude::SessionConfig::new().with_target_partitions(1);
        session_config.options_mut().extensions.insert(options);

        let ctx = RdfFusionContextBuilder::new()
            .with_storage(Arc::new(storage))
            .with_runtime_env(Some(runtime_env))
            .with_session_config(Some(session_config))
            .build()
            .unwrap();

        let store = Store::new(ctx);
        store
            .load_from_reader(
                Cursor::new(ttl.as_bytes().to_vec()),
                RdfFileScanOptions::with_format(RdfFormat::Turtle),
            )
            .await
            .unwrap();
        store
    }
}

async fn eval_solutions(store: &Store, query: &str) -> BTreeSet<String> {
    let QueryResults::Solutions(solutions) = store.query(query).await.unwrap() else {
        panic!("expected solutions");
    };
    let rows: Vec<_> = solutions.try_collect().await.unwrap();
    rows.into_iter()
        .map(|s| {
            let mut pairs: Vec<String> =
                s.iter().map(|(v, t)| format!("{v}={t}")).collect();
            pairs.sort();
            pairs.join(", ")
        })
        .collect()
}
