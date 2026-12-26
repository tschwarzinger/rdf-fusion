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
    | load-review                   | 4 258 922 (49.3%) | 8 366 260 (82.5%)   | 4 262 891 (49.4%)   | 5 705 534 (65.1%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | load-review-with-lang-filter  | 4 258 922 (49.3%) | 8 366 260 (82.5%)   | 4 262 891 (49.4%)   | 5 705 534 (65.1%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q1                    | 603 158 (7.0%)    | 1 249 969 (12.3%)   | 1 115 349 (12.9%)   | 2 216 431 (25.3%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q10                   | 1 359 995 (15.8%) | 2 495 487 (24.6%)   | 1 864 940 (21.6%)   | 2 146 435 (24.5%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q11                   | 956 561 (11.1%)   | 751 340 (7.4%)      | 956 561 (11.1%)     | 3 380 547 (38.5%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q12                   | 1 440 565 (16.7%) | 65 913 (0.6%)       | 1 442 484 (16.7%)   | 6 934 385 (79.1%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q2-empty-optional     | 3 251 672 (37.7%) | 534 085 (5.3%)      | 3 255 207 (37.7%)   | 14 810 038 (168.9%) |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q2-non-empty-optional | 3 486 226 (40.4%) | 652 109 (6.4%)      | 3 489 734 (40.4%)   | 15 197 239 (173.3%) |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q3                    | 631 219 (7.3%)    | 311 324 (3.1%)      | 1 104 141 (12.8%)   | 2 282 968 (26.0%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q4                    | 1 497 345 (17.3%) | 3 016 357 (29.7%)   | 2 535 016 (29.4%)   | 4 886 048 (55.7%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q5                    | 1 167 683 (13.5%) | 2 397 772 (23.6%)   | 1 192 518 (13.8%)   | 3 794 423 (43.3%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q7                    | 2 271 528 (26.3%) | 15 201 241 (149.8%) | 2 798 910 (32.4%)   | 4 616 580 (52.6%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q8                    | 6 318 764 (73.2%) | 19 774 810 (194.9%) | 6 326 042 (73.3%)   | 7 923 434 (90.3%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q9                    | 978 975 (11.3%)   | 81 241 (0.8%)       | 979 496 (11.3%)     | 2 709 304 (30.9%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bi-q1                         | 1 573 519 (18.2%) | 25 129 691 (247.7%) | 2 952 557 (34.2%)   | 4 251 463 (48.5%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bi-q2                         | 295 654 (3.4%)    | 2 876 472 (28.4%)   | 740 258 (8.6%)      | 2 351 583 (26.8%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bi-q3                         | 326 076 (3.8%)    | 28 906 116 (284.9%) | 335 300 (3.9%)      | 454 552 (5.2%)      |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bi-q4                         | 1 247 519 (14.5%) | 8 800 051 (86.7%)   | 3 946 883 (45.7%)   | 5 199 255 (59.3%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bi-q5                         | 2 524 875 (29.3%) | 30 232 187 (298.0%) | 3 867 721 (44.8%)   | 6 468 849 (73.8%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bi-q6                         | 2 021 272 (23.4%) | 80 310 651 (791.7%) | 2 243 255 (26.0%)   | 2 481 039 (28.3%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bi-q7                         | 945 590 (11.0%)   | 3 441 963 (33.9%)   | 1 849 851 (21.4%)   | 2 257 193 (25.7%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bi-q8                         | 1 125 389 (13.0%) | 8 339 570 (82.2%)   | 3 858 828 (44.7%)   | 5 145 024 (58.7%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    ");
}
