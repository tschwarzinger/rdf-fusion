//! The ontology exploration benchmark.
//!
//! The benchmark runs the queries that a user (or a tool) issues while exploring an ontology
//! against the [Gene Ontology](https://geneontology.org/) (GO).
//!
//! # Licenses
//!
//! - The benchmark uses release 2026-08-05 of the Gene Ontology by the
//!   [Gene Ontology Consortium](https://geneontology.org/), which is licensed under
//!   [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). The ontology has been converted
//!   from RDF/XML to N-Triples (see `generate-go-dataset` in `bench/justfile`).
//! - The VOWLGrapher query (`queries/vowlgrapher.rq`) is licensed under the MIT license by the VOWLGrapher team. The
//!   license is included in the query file.

use crate::benchmarks::{Benchmark, BenchmarkName};
use crate::environment::BenchmarkContext;
use crate::operation::{SparqlOperation, execute_operations};
use crate::report::BenchmarkReport;
use crate::requirement::BenchRequirement;
use async_trait::async_trait;
use rdf_fusion::store::Store;
use std::path::{Path, PathBuf};

/// The queries of the benchmark as `(name, text)` pairs.
const QUERIES: [(&str, &str); 1] =
    [("VOWLGrapher", include_str!("queries/vowlgrapher.rq"))];

/// The ontology exploration benchmark (see the [module documentation](self)).
#[derive(Clone)]
pub struct OntologyExplorationBenchmark {
    /// A path to the N-Triples file of the ontology.
    dataset: PathBuf,
}

impl OntologyExplorationBenchmark {
    /// Creates a new [`OntologyExplorationBenchmark`].
    pub fn new(context: &BenchmarkContext) -> Self {
        Self {
            dataset: context.data_dir().join("go.nt"),
        }
    }

    /// Returns the queries of the benchmark as `(name, text)` pairs.
    pub fn queries() -> impl Iterator<Item = (&'static str, &'static str)> {
        QUERIES.into_iter()
    }

    /// Returns the queries of the benchmark as [`SparqlOperation`]s.
    pub fn list_operations() -> Vec<SparqlOperation> {
        Self::queries()
            .map(|(name, text)| SparqlOperation::new(name, text))
            .collect()
    }
}

#[async_trait]
impl Benchmark for OntologyExplorationBenchmark {
    fn name(&self) -> BenchmarkName {
        BenchmarkName::OntologyExploration
    }

    fn requirements(&self, _bench_files_path: &Path) -> Vec<BenchRequirement> {
        vec![BenchRequirement::FileExists(self.dataset.clone())]
    }

    async fn prepare_store(
        &self,
        ctx: &BenchmarkContext<'_>,
        print_info: bool,
    ) -> anyhow::Result<Store> {
        ctx.prepare_store_from_ntriples(&self.dataset, print_info)
            .await
    }

    async fn execute(
        &self,
        ctx: &BenchmarkContext<'_>,
    ) -> anyhow::Result<Box<dyn BenchmarkReport>> {
        let store = self.prepare_store(ctx, true).await?;
        let report = execute_operations(ctx, Self::list_operations(), &store).await?;
        Ok(Box::new(report))
    }
}
