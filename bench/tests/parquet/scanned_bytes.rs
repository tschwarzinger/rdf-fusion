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
    | bound-object                  | 73 300 (0.8%)     | 8 583 000 (83.7%)   | 73 300 (0.8%)       | 1 975 610 (22.1%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bound-predicate               | 693 079 (7.9%)    | 2 005 504 (19.6%)   | 693 488 (7.9%)      | 714 812 (8.0%)      |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bound-subject                 | 1 725 780 (19.6%) | 24 629 (0.2%)       | 1 725 780 (19.6%)   | 2 410 432 (27.0%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | load-review                   | 4 275 340 (48.6%) | 8 366 260 (81.6%)   | 4 279 309 (48.7%)   | 5 705 534 (63.9%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | load-review-with-lang-filter  | 4 275 340 (48.6%) | 8 366 260 (81.6%)   | 4 279 309 (48.7%)   | 5 705 534 (63.9%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q1                    | 616 478 (7.0%)    | 1 249 969 (12.2%)   | 1 139 976 (13.0%)   | 2 216 431 (24.8%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q10                   | 1 453 608 (16.5%) | 2 384 766 (23.2%)   | 1 945 454 (22.1%)   | 2 146 435 (24.0%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q11                   | 956 561 (10.9%)   | 751 340 (7.3%)      | 956 561 (10.9%)     | 3 380 547 (37.8%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q12                   | 1 466 234 (16.7%) | 65 913 (0.6%)       | 1 468 153 (16.7%)   | 6 934 385 (77.6%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q2-empty-optional     | 3 276 299 (37.3%) | 542 294 (5.3%)      | 3 279 834 (37.3%)   | 14 810 038 (165.8%) |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q2-non-empty-optional | 3 510 853 (39.9%) | 660 318 (6.4%)      | 3 514 361 (40.0%)   | 15 197 239 (170.1%) |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q3                    | 664 055 (7.6%)    | 311 324 (3.0%)      | 1 143 375 (13.0%)   | 2 282 968 (25.6%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q4                    | 1 595 853 (18.2%) | 3 016 357 (29.4%)   | 2 617 106 (29.8%)   | 4 886 048 (54.7%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q5                    | 1 150 389 (13.1%) | 2 368 550 (23.1%)   | 1 152 338 (13.1%)   | 3 794 423 (42.5%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q7                    | 2 019 961 (23.0%) | 6 685 495 (65.2%)   | 2 872 791 (32.7%)   | 4 616 580 (51.7%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q8                    | 6 409 063 (72.9%) | 11 995 365 (116.9%) | 6 416 341 (73.0%)   | 7 923 434 (88.7%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | explore-q9                    | 995 393 (11.3%)   | 81 241 (0.8%)       | 995 914 (11.3%)     | 2 709 304 (30.3%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bi-q1                         | 2 148 554 (24.4%) | 15 560 558 (151.7%) | 3 492 067 (39.7%)   | 4 251 463 (47.6%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bi-q2                         | 295 654 (3.4%)    | 2 876 472 (28.0%)   | 740 258 (8.4%)      | 2 351 583 (26.3%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bi-q3                         | 332 202 (3.8%)    | 28 906 116 (281.8%) | 335 300 (3.8%)      | 454 552 (5.1%)      |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bi-q4                         | 1 241 932 (14.1%) | 9 992 858 (97.4%)   | 3 889 567 (44.2%)   | 5 199 255 (58.2%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bi-q5                         | 4 502 357 (51.2%) | 31 130 596 (303.5%) | 3 862 721 (43.9%)   | 6 468 849 (72.4%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bi-q6                         | 2 042 298 (23.2%) | 80 392 741 (783.8%) | 2 243 255 (25.5%)   | 2 481 039 (27.8%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bi-q7                         | 942 485 (10.7%)   | 3 441 963 (33.6%)   | 1 831 359 (20.8%)   | 2 257 193 (25.3%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    | bi-q8                         | 1 187 706 (13.5%) | 10 444 613 (101.8%) | 3 852 890 (43.8%)   | 5 145 024 (57.6%)   |
    +-------------------------------+-------------------+---------------------+---------------------+---------------------+
    ");
}
