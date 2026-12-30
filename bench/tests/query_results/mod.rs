use futures::StreamExt;
use insta::Settings;
use rdf_fusion::execution::results::{
    QueryResults, QueryResultsFormat, QueryResultsSerializer,
};
use rdf_fusion::store::Store;
use serde_json::Value;

mod bsbm;
mod ontology_exploration;

/// Returns the [`Settings`] for storing the snapshots of a benchmark in its own `subfolder`.
fn snapshot_settings(subfolder: &str) -> Settings {
    let mut settings = Settings::clone_current();
    settings.set_snapshot_path(format!("snapshots/{subfolder}"));
    settings
}

async fn run_select_query(store: &Store, query: &str) -> String {
    let result = store.query(query).await.unwrap();
    let QueryResults::Solutions(mut solutions) = result else {
        panic!("Unexpected result format!")
    };

    let mut buffer = Vec::new();
    let mut serializer = QueryResultsSerializer::from_format(QueryResultsFormat::Json)
        .serialize_solutions_to_writer(&mut buffer, solutions.variables().to_vec())
        .unwrap();
    while let Some(solution) = solutions.next().await {
        let solution = solution.unwrap();
        serializer.serialize(solution.iter()).unwrap();
    }
    serializer.finish().unwrap();

    let raw_json = String::from_utf8(buffer).unwrap();
    let v: Value = serde_json::from_str(&raw_json).unwrap();
    serde_json::to_string_pretty(&v).unwrap()
}

async fn count_select_query_results(store: &Store, query: &str) -> usize {
    let result = store.query(query).await.unwrap();
    let QueryResults::Solutions(mut solutions) = result else {
        panic!("Unexpected result format!")
    };

    let mut count = 0;
    while let Some(solution) = solutions.next().await {
        solution.unwrap();
        count += 1;
    }
    count
}

async fn run_graph_result_query(store: &Store, query: &str) -> String {
    let result = store.query(query).await.unwrap();
    let QueryResults::Graph(mut solutions) = result else {
        panic!("Unexpected result format!")
    };

    let mut buffer = Vec::new();
    let mut serializer = oxrdfio::RdfSerializer::from_format(oxrdfio::RdfFormat::Turtle)
        .for_writer(&mut buffer);
    while let Some(triple) = solutions.next_ref().await {
        let triple = triple.unwrap();
        serializer.serialize_triple(triple).unwrap();
    }
    serializer.finish().unwrap();

    String::from_utf8(buffer).unwrap()
}
