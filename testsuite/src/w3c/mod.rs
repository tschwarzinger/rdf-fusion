pub mod custom_functions;
pub mod evaluation;
pub mod files;
pub mod manifest;
mod proto;
mod protocol;
pub mod report;
mod syntax;
mod update;
pub mod utils;

use crate::test::{Test, UnsupportedTest};
use crate::testsuite::{TestSuite, TestSuiteBuilder};
use crate::w3c::evaluation::W3CSparqlEvaluationTest;
use crate::w3c::files::{TEST_RUNTIME_ENV, W3CTestRuntime};
use crate::w3c::protocol::W3CSparqlProtocolTest;
use crate::w3c::syntax::W3CSparqlSyntaxTest;
use crate::w3c::update::W3CSparqlUpdateEvaluationTest;
use anyhow::{Context, Result, bail};
use datafusion::execution::runtime_env::RuntimeEnv;
use futures::future::BoxFuture;
use manifest::TestManifests;
use rdf_fusion::common::{GraphName, NamedNode};
use rdf_fusion::execution::RdfFusionContextBuilder;
use rdf_fusion::storage::rdf_files::RdfFileSourceConfig;
use rdf_fusion::store::Store;
use std::sync::Arc;

pub struct StoreConfig {
    /// Customize the [`RdfFusionContextBuilder`] used for this [`Store`].
    ///
    /// If [`None`], a default is created automatically.
    pub builder: Option<RdfFusionContextBuilder>,
    pub runtime_env: Arc<RuntimeEnv>,
    pub default_graphs: Vec<(GraphName, RdfFileSourceConfig)>,
    pub named_graphs: Vec<(NamedNode, RdfFileSourceConfig)>,
}

pub type StoreFactory =
    Arc<dyn Fn(StoreConfig) -> BoxFuture<'static, Result<Store>> + Send + Sync>;

/// Returns a default function registry for parsing queries/updates that rely only
/// on the built-in SPARQL functions.
pub(crate) fn default_registry()
-> rdf_fusion::extensions::functions::RdfFusionFunctionRegistryRef {
    use rdf_fusion::encoding::RdfFusionEncodings;
    use rdf_fusion::encoding::plain_term::PLAIN_TERM_ENCODING;
    use rdf_fusion::encoding::string::STRING_ENCODING;
    use rdf_fusion::encoding::typed_family::TypedFamilyEncoding;
    use rdf_fusion::functions::registry::DefaultRdfFusionFunctionRegistry;

    let encodings = RdfFusionEncodings::new(
        Arc::clone(&PLAIN_TERM_ENCODING),
        Arc::new(TypedFamilyEncoding::default()),
        None,
        Arc::clone(&STRING_ENCODING),
    );
    Arc::new(DefaultRdfFusionFunctionRegistry::new(encodings))
}

/// Provides a hook for registering a factory function that creates the actual [`Test`] instances.
/// This can be used to run different tests, given the queries of the manifest as input.
pub type TestFactory = Arc<
    dyn Fn(&manifest::Test, &StoreFactory) -> BoxFuture<'static, Result<Box<dyn Test>>>
        + Send
        + Sync,
>;

pub struct W3CSparqlTestSuiteBuilder {
    builder: TestSuiteBuilder,
    manifest_tests: Vec<manifest::Test>,
    optimize_after_load: bool,
    store_factory: Option<StoreFactory>,
    test_factory: Option<TestFactory>,
}

impl W3CSparqlTestSuiteBuilder {
    pub async fn load_manifest(manifest_url: impl Into<String>) -> Result<Self> {
        let manifest_url = manifest_url.into();
        let mut manifest_tests = Vec::new();
        let mut manifest = TestManifests::new([&manifest_url]);
        let runtime = W3CTestRuntime::new(TEST_RUNTIME_ENV.clone());
        while let Some(test) = manifest.next(&runtime).await {
            manifest_tests.push(test?);
        }
        let mut builder = TestSuiteBuilder::new();
        builder.with_name(format!("W3C SPARQL Test Suite - {manifest_url}"));
        Ok(Self {
            builder,
            manifest_tests,
            optimize_after_load: false,
            store_factory: None,
            test_factory: None,
        })
    }

    /// Ignores the given test by its ID.
    pub fn ignore_test(mut self, id: impl Into<String>) -> Self {
        self.builder.ignore_test(id);
        self
    }

    /// Ignores the given tests by their IDs.
    pub fn ignore_tests<I, S>(mut self, ids: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.builder.ignore_tests(ids);
        self
    }

    /// Ignores all tests that match the given predicate.
    pub fn ignore_tests_predicate(
        mut self,
        predicate: impl Fn(&manifest::Test) -> bool,
    ) -> Self {
        let ids_to_ignore = self
            .manifest_tests
            .iter()
            .filter(|t| predicate(t))
            .map(|t| t.id.as_str().to_string());
        self.builder.ignore_tests(ids_to_ignore);
        self
    }

    pub fn only_test(mut self, id: impl Into<String>) -> Self {
        self.builder.only_test(id);
        self
    }

    pub fn with_optimize_after_load(mut self, optimize: bool) -> Self {
        self.optimize_after_load = optimize;
        self
    }

    /// Sets the factory for the stores of the tests. Defaults to
    /// [`memory_store_factory`](crate::store_factories::memory_store_factory).
    pub fn with_store_factory(mut self, factory: StoreFactory) -> Self {
        self.store_factory = Some(factory);
        self
    }

    pub fn with_test_factory(mut self, factory: TestFactory) -> Self {
        self.test_factory = Some(factory);
        self
    }

    pub async fn build(mut self) -> Result<TestSuite> {
        let test_ids: std::collections::HashSet<_> = self
            .manifest_tests
            .iter()
            .map(|t| t.id.as_str().to_string())
            .collect();

        for id in &self.builder.ignored_tests {
            if !test_ids.contains(id) {
                bail!("Ignored test {id} not found in manifest");
            }
        }

        if let Some(id) = &self.builder.only_test
            && !test_ids.contains(id)
        {
            bail!("Only test {id} not found in manifest");
        }

        let store_factory = self
            .store_factory
            .unwrap_or_else(crate::store_factories::memory_store_factory);

        for test in self.manifest_tests {
            if let Some(test_factory) = &self.test_factory {
                let test = test_factory(&test, &store_factory).await?;
                self.builder.add_test(test);
                continue;
            }

            let kind = test.kind.as_str();

            match kind {
                "http://www.w3.org/2001/sw/DataAccess/tests/test-manifest#PositiveSyntaxTest"
                | "http://www.w3.org/2001/sw/DataAccess/tests/test-manifest#PositiveSyntaxTest11"
                | "http://www.w3.org/2001/sw/DataAccess/tests/test-manifest#NegativeSyntaxTest"
                | "http://www.w3.org/2001/sw/DataAccess/tests/test-manifest#NegativeSyntaxTest11"
                | "http://www.w3.org/2001/sw/DataAccess/tests/test-manifest#PositiveUpdateSyntaxTest11"
                | "http://www.w3.org/2001/sw/DataAccess/tests/test-manifest#NegativeUpdateSyntaxTest11" =>
                {
                    let is_positive = kind.contains("Positive");
                    let is_update = kind.contains("Update");
                    let action_file = test
                        .action
                        .as_deref()
                        .context("No action found for syntax test")?
                        .to_string();

                    let w3c_test = W3CSparqlSyntaxTest {
                        id: test.id.clone().into_string(),
                        name: test.name.clone(),
                        action_file,
                        is_positive,
                        is_update,
                        store_factory: Arc::clone(&store_factory),
                        runtime: W3CTestRuntime::new(TEST_RUNTIME_ENV.clone()),
                    };
                    self.builder.add_test(Box::new(w3c_test));
                }
                "http://www.w3.org/2001/sw/DataAccess/tests/test-manifest#QueryEvaluationTest" =>
                {
                    let w3c_test = W3CSparqlEvaluationTest {
                        id: test.id.clone().into_string(),
                        name: test.name.clone(),
                        test_data: test,
                        optimize_after_load: self.optimize_after_load,
                        store_factory: Arc::clone(&store_factory),
                        runtime: W3CTestRuntime::new(TEST_RUNTIME_ENV.clone()),
                    };
                    self.builder.add_test(Box::new(w3c_test));
                }
                "http://www.w3.org/2001/sw/DataAccess/tests/test-manifest#UpdateEvaluationTest" =>
                {
                    let w3c_test = W3CSparqlUpdateEvaluationTest {
                        id: test.id.clone().into_string(),
                        name: test.name.clone(),
                        test_data: test,
                        optimize_after_load: self.optimize_after_load,
                        store_factory: Arc::clone(&store_factory),
                        runtime: W3CTestRuntime::new(TEST_RUNTIME_ENV.clone()),
                    };
                    self.builder.add_test(Box::new(w3c_test));
                }
                "http://www.w3.org/2001/sw/DataAccess/tests/test-manifest#ProtocolTest" =>
                {
                    let w3c_test = W3CSparqlProtocolTest {
                        id: test.id.clone().into_string(),
                        name: test.name.clone(),
                        test_data: test,
                        store_factory: Arc::clone(&store_factory),
                        runtime: W3CTestRuntime::new(TEST_RUNTIME_ENV.clone()),
                    };
                    self.builder.add_test(Box::new(w3c_test));
                }
                _ => {
                    self.builder.add_test(Box::new(UnsupportedTest {
                        id: test.id.into_string(),
                        name: test.name,
                        kind: kind.to_string(),
                    }));
                }
            }
        }

        Ok(self.builder.build())
    }
}
