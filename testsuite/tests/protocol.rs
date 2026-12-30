#![cfg(test)]

use anyhow::Result;
use rdf_fusion_testsuite::store_factories::memory_store_factory;
use rdf_fusion_testsuite::w3c::W3CSparqlTestSuiteBuilder;

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn w3c_sparql11_protocol() -> Result<()> {
    W3CSparqlTestSuiteBuilder::load_manifest(
        "https://w3c.github.io/rdf-tests/sparql/sparql11/protocol/manifest.ttl",
    )
    .await?
    .with_store_factory(memory_store_factory())
    .build()
    .await?
    .run()
    .await
    .assert_success();

    Ok(())
}
