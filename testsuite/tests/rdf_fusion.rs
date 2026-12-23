#![cfg(test)]

use anyhow::Result;
use rdf_fusion::encoding::QuadStorageEncodingName;
use rdf_fusion_testsuite::store_factories::{
    delta_quads_store_factory, parquet_store_factory,
};
use rdf_fusion_testsuite::w3c::{StoreFactory, W3CSparqlTestSuiteBuilder};

const MANIFEST: &str = "https://codeberg.org/rdf-fusion/rdf-fusion/raw/branch/main/testsuite/rdf-fusion-tests/sparql/manifest.ttl";

async fn run_rdf_fusion_sparql_testsuite(
    store_factory: Option<StoreFactory>,
) -> Result<()> {
    let builder = W3CSparqlTestSuiteBuilder::load_manifest(MANIFEST).await?;
    let builder = match store_factory {
        None => builder,
        Some(store_factory) => builder.with_store_factory(store_factory),
    };
    builder.build().await?.run().await.assert_success();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn rdf_fusion_sparql_testsuite() -> Result<()> {
    run_rdf_fusion_sparql_testsuite(None).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn rdf_fusion_sparql_testsuite_parquet_string() -> Result<()> {
    run_rdf_fusion_sparql_testsuite(Some(parquet_store_factory(
        QuadStorageEncodingName::String,
    )))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn rdf_fusion_sparql_testsuite_delta_string() -> Result<()> {
    run_rdf_fusion_sparql_testsuite(Some(delta_quads_store_factory(
        QuadStorageEncodingName::String,
    )))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn rdf_fusion_sparql_testsuite_delta_object_id() -> Result<()> {
    run_rdf_fusion_sparql_testsuite(Some(delta_quads_store_factory(
        QuadStorageEncodingName::ObjectId,
    )))
    .await
}
