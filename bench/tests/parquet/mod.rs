mod estimated_vs_actual;
mod file_size;
mod scanned_bytes;

use rdf_fusion::encoding::QuadStorageEncodingName;
use rdf_fusion::store::{RdfDumpOptions, Store};
use rdf_fusion_bench::benchmarks::bsbm::{BsbmBenchmark, ExploreUseCase, NumProducts};
use rdf_fusion_bench::benchmarks::{Benchmark, BenchmarkName};
use rdf_fusion_bench::environment::RdfFusionBenchContext;
use std::path::PathBuf;

/// The number of rows of a page in the Parquet files of the tests (see [`setup_test_store`]).
const TEST_DATA_PAGE_ROW_COUNT_LIMIT: usize = 1024;

/// The number of rows of a row group in the Parquet files of the tests (see [`setup_test_store`]).
const TEST_MAX_ROW_GROUP_SIZE: usize = 32 * 1024;

pub struct ParquetTestConfig {
    pub name: String,
    pub config: RdfDumpOptions,
}

impl ParquetTestConfig {
    pub fn new(name: impl Into<String>, config: RdfDumpOptions) -> Self {
        Self {
            name: name.into(),
            config,
        }
    }
}

/// Creates a store with the BSBM dataset with 1000 products (about 375k quads).
///
/// The Parquet files of the tests use small pages and row groups ([`TEST_DATA_PAGE_ROW_COUNT_LIMIT`]
/// and [`TEST_MAX_ROW_GROUP_SIZE`]). The defaults are made for big graphs: with them, the whole
/// dataset fits into two row groups, which neither the statistics nor the Bloom filters of the
/// row groups can prune. The pruning that the tests show would then be hard to make sense of.
async fn setup_test_store() -> Store {
    let benchmarking_context = RdfFusionBenchContext::new_for_criterion(
        PathBuf::from("./data"),
        QuadStorageEncodingName::String,
        1,
    )
    .with_configure_engine(|mut config| {
        let parquet = &mut config.options_mut().execution.parquet;
        parquet.data_page_row_count_limit = TEST_DATA_PAGE_ROW_COUNT_LIMIT;
        parquet.max_row_group_size = TEST_MAX_ROW_GROUP_SIZE;
        parquet.bloom_filter_ndv = Some((TEST_MAX_ROW_GROUP_SIZE / 4) as u64);
        config.set_bool("rdf_fusion.storage.parquet.data_cache_enabled", false)
    })
    .build();

    let name = BenchmarkName::BsbmExplore {
        num_products: NumProducts::N1_000,
        max_query_count: None,
    };
    let ctx = benchmarking_context.create_benchmark_context(name).unwrap();
    let benchmark =
        BsbmBenchmark::<ExploreUseCase>::try_new(&ctx, NumProducts::N1_000, None)
            .unwrap();

    benchmark.prepare_store(&ctx, false).await.unwrap()
}

fn format_bytes(n: u64) -> String {
    let s = n.to_string();
    let mut result = String::new();
    let len = s.len();
    for (i, c) in s.chars().enumerate() {
        if i > 0 && (len - i).is_multiple_of(3) {
            result.push(' ');
        }
        result.push(c);
    }
    result
}

async fn get_dumped_bytes(store: &Store, url_str: &str) -> bytes::Bytes {
    use deltalake::delta_datafusion::engine::AsObjectStoreUrl;
    use object_store::ObjectStoreExt;
    use url::Url;

    let url = Url::parse(url_str).unwrap();
    let object_store = store
        .context()
        .session_context()
        .runtime_env()
        .object_store(url.as_object_store_url())
        .unwrap();

    let path = object_store::path::Path::from(url.path());

    object_store
        .get(&path)
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap()
}
