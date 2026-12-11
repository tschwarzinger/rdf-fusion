use crate::load_queries;
use crate::parquet::{
    ParquetTestConfig, format_bytes, get_dumped_bytes, setup_test_store,
};
use datafusion::physical_expr_common::metrics::MetricValue;
use datafusion::physical_plan::ExecutionPlan;
use futures::StreamExt;
use prettytable::{Row, Table, cell};
use rdf_fusion::common::{QuadComponent, RdfDumpFormat, RdfSortOrder};
use rdf_fusion::execution::RdfFusionContextBuilder;
use rdf_fusion::execution::results::QueryResults;
use rdf_fusion::execution::sparql::QueryOptions;
use rdf_fusion::store::{DumpEncoding, RdfDumpOptions, Store};
use rdf_fusion_storage_parquet::ParquetQuadStorage;
use std::sync::Arc;
use url::Url;

fn find_bytes_scanned(plan: &Arc<dyn ExecutionPlan>) -> u64 {
    let mut total = 0;
    if let Some(metrics) = plan.metrics() {
        for metric in metrics.iter() {
            if let MetricValue::Count { name, count } = metric.value()
                && name == "bytes_scanned"
            {
                total += count.value() as u64;
            }
        }
    }
    for child in plan.children() {
        total += find_bytes_scanned(child);
    }
    total
}

/// This test counts the bytes scanned when querying different Parquet configurations. Note that
/// this is done on a significantly smaller dataset (1000 products) and thus will have different
/// results compared to the benchmark with a larger number of products.
#[tokio::test]
async fn test_parquet_scanned_bytes() {
    let base_store = setup_test_store().await;

    let configs = vec![
        ParquetTestConfig::new(
            "String(POS)",
            RdfDumpOptions::default()
                .with_encoding(DumpEncoding::String)
                .with_sort_by(Some(RdfSortOrder::NativeOrder(vec![
                    QuadComponent::Predicate,
                    QuadComponent::Object,
                    QuadComponent::Subject,
                ]))),
        ),
        ParquetTestConfig::new(
            "String(SPO)",
            RdfDumpOptions::default()
                .with_encoding(DumpEncoding::String)
                .with_sort_by(Some(RdfSortOrder::NativeOrder(vec![
                    QuadComponent::Subject,
                    QuadComponent::Predicate,
                    QuadComponent::Object,
                ]))),
        ),
        ParquetTestConfig::new(
            "String(Sparql(POS))",
            RdfDumpOptions::default()
                .with_encoding(DumpEncoding::String)
                .with_sort_by(Some(RdfSortOrder::SparqlOrder(vec![
                    QuadComponent::Predicate,
                    QuadComponent::Object,
                    QuadComponent::Subject,
                ]))),
        ),
        ParquetTestConfig::new(
            "PlainTerm(POS)",
            RdfDumpOptions::default()
                .with_encoding(DumpEncoding::PlainTerm)
                .with_sort_by(Some(RdfSortOrder::NativeOrder(vec![
                    QuadComponent::Predicate,
                    QuadComponent::Object,
                    QuadComponent::Subject,
                ]))),
        ),
    ];

    let mut queries = Vec::new();

    queries.extend(load_queries("tests/test_queries/bsbm/micro").unwrap());
    queries.extend(load_queries("tests/test_queries/bsbm/explore").unwrap());
    queries.extend(load_queries("tests/test_queries/bsbm/bi").unwrap());

    // We will collect results to print a nice comparison table
    let mut table = Table::new();

    let mut header = Vec::new();
    header.push(cell!("Access Pattern"));
    header.extend(configs.iter().map(|c| cell!(c.name)));
    table.add_row(Row::new(header));

    // To keep it highly performant, we dump each configuration once
    let mut stores = Vec::new();
    for config in &configs {
        let clean_name = config.name.replace("(", "_").replace(")", "_");
        let test_url = format!("memory:///test_{clean_name}.parquet");

        base_store
            .dump(
                test_url.clone(),
                RdfDumpFormat::Parquet,
                config.config.clone(),
            )
            .await
            .unwrap();

        let bytes = get_dumped_bytes(&base_store, &test_url).await;
        let file_size = bytes.len() as u64;

        let state = base_store.context().session_context().state();
        let storage = ParquetQuadStorage::builder(Url::parse(&test_url).unwrap())
            .with_encoding(config.config.encoding().into())
            .build(&state)
            .await
            .unwrap();

        let context = RdfFusionContextBuilder::new()
            .with_storage(Arc::new(storage))
            .with_single_partition_session_config()
            .with_runtime_env(Some(Arc::clone(
                &base_store.context().session_context().runtime_env(),
            )))
            .build()
            .unwrap();

        let parquet_store = Store::new(context);
        stores.push((&config.name, parquet_store, file_size));
    }

    // Now execute all queries on all stores
    for (q_name, query_str) in &queries {
        let mut row_data = vec![q_name.clone()];

        for (_, store, file_size) in &stores {
            let (results, explanation) = store
                .explain_query_opt(query_str, QueryOptions::default())
                .await
                .unwrap();

            match results {
                QueryResults::Solutions(mut solutions) => {
                    while let Some(row) = solutions.next().await {
                        row.unwrap();
                    }
                }
                QueryResults::Graph(mut triples) => {
                    while let Some(triple) = triples.next().await {
                        triple.unwrap();
                    }
                }
                _ => panic!("Unexpected query results format"),
            }

            let bytes_scanned = find_bytes_scanned(&explanation.execution_plan);
            let percentage = (bytes_scanned as f64 / *file_size as f64) * 100.0;
            row_data.push(format!(
                "{} ({:.1}%)",
                format_bytes(bytes_scanned),
                percentage
            ));
        }

        table.add_row(Row::new(row_data.into_iter().map(|s| cell!(s)).collect()));
    }

    insta::assert_snapshot!(table.to_string(), @"
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | Access Pattern                | String(POS)       | String(SPO)         | String(Sparql(POS)) | PlainTerm(POS)      |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bound-object                  | 73 300 (0.8%)     | 8 583 000 (84.6%)   | 73 300 (0.8%)       | 1 975 610 (22.5%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bound-predicate               | 693 079 (8.0%)    | 2 005 504 (19.8%)   | 693 488 (8.0%)      | 714 812 (8.1%)      |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bound-subject                 | 1 725 780 (20.0%) | 24 629 (0.2%)       | 1 725 780 (20.0%)   | 2 410 432 (27.5%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | load-review                   | 4 275 340 (49.5%) | 8 371 881 (82.5%)   | 4 279 309 (49.6%)   | 5 705 534 (65.1%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | load-review-with-lang-filter  | 4 275 340 (49.5%) | 8 371 881 (82.5%)   | 4 279 309 (49.6%)   | 5 705 534 (65.1%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q1                    | 654 145 (7.6%)    | 1 253 608 (12.4%)   | 1 176 041 (13.6%)   | 2 216 431 (25.3%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q10                   | 1 539 230 (17.8%) | 2 972 253 (29.3%)   | 2 031 076 (23.5%)   | 2 146 435 (24.5%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q11                   | 956 561 (11.1%)   | 751 340 (7.4%)      | 956 561 (11.1%)     | 3 380 547 (38.5%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q12                   | 1 458 424 (16.9%) | 68 372 (0.7%)       | 1 460 343 (16.9%)   | 6 934 385 (79.1%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q2-empty-optional     | 3 278 176 (38.0%) | 643 817 (6.3%)      | 3 281 711 (38.0%)   | 14 810 038 (168.9%) |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q2-non-empty-optional | 3 512 730 (40.7%) | 764 999 (7.5%)      | 3 516 238 (40.7%)   | 15 197 239 (173.3%) |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q3                    | 682 206 (7.9%)    | 313 664 (3.1%)      | 1 162 360 (13.5%)   | 2 282 968 (26.0%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q4                    | 1 698 652 (19.7%) | 3 025 478 (29.8%)   | 2 734 818 (31.7%)   | 4 886 048 (55.7%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q5                    | 1 101 517 (12.8%) | 2 427 044 (23.9%)   | 1 103 900 (12.8%)   | 3 794 423 (43.3%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q7                    | 2 492 716 (28.9%) | 15 310 902 (150.9%) | 3 005 514 (34.8%)   | 4 616 580 (52.6%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q8                    | 6 482 572 (75.1%) | 19 913 525 (196.3%) | 6 489 850 (75.2%)   | 7 923 434 (90.3%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q9                    | 1 020 090 (11.8%) | 82 315 (0.8%)       | 1 020 611 (11.8%)   | 2 709 304 (30.9%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bi-q1                         | 1 768 086 (20.5%) | 25 266 370 (249.1%) | 3 111 720 (36.1%)   | 4 251 463 (48.5%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bi-q2                         | 334 623 (3.9%)    | 2 876 472 (28.4%)   | 779 227 (9.0%)      | 2 351 583 (26.8%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bi-q3                         | 359 530 (4.2%)    | 28 997 109 (285.8%) | 362 628 (4.2%)      | 454 552 (5.2%)      |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bi-q4                         | 1 390 176 (16.1%) | 8 805 709 (86.8%)   | 3 994 507 (46.3%)   | 5 199 255 (59.3%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bi-q5                         | 2 679 647 (31.0%) | 30 516 936 (300.8%) | 4 010 630 (46.5%)   | 6 468 849 (73.8%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bi-q6                         | 2 237 090 (25.9%) | 80 577 082 (794.3%) | 2 350 965 (27.2%)   | 2 481 039 (28.3%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bi-q7                         | 1 373 654 (15.9%) | 3 527 435 (34.8%)   | 2 262 528 (26.2%)   | 2 257 193 (25.7%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bi-q8                         | 1 242 580 (14.4%) | 8 392 936 (82.7%)   | 3 907 764 (45.3%)   | 5 145 024 (58.7%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    ");
}
