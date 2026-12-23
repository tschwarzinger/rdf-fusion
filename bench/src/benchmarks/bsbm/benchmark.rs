use crate::benchmarks::bsbm::operation::list_operations;

use crate::benchmarks::bsbm::use_case::{BsbmQuerySelection, BsbmUseCase};
use crate::benchmarks::bsbm::{BusinessIntelligenceUseCase, ExploreUseCase, NumProducts};
use crate::benchmarks::{Benchmark, BenchmarkName};
use crate::environment::BenchmarkContext;
use crate::operation::{SparqlOperation, execute_operations};
use crate::report::BenchmarkReport;
use crate::requirement::BenchRequirement;
use anyhow::Context;
use async_trait::async_trait;
use rdf_fusion::store::Store;
use std::marker::PhantomData;
use std::path::{Path, PathBuf};

/// Holds file paths for the files required for executing a BSBM run.
#[derive(Clone)]
struct BsbmFilePaths {
    /// A path to the dataset NTriples file.
    dataset: PathBuf,
    /// A path to the csv file that contains the pre-generated queries.
    queries: PathBuf,
    /// A path to the target of the explore queries.
    queries_explore_target: PathBuf,
    /// A path to the target of the business intelligence queries.
    queries_bi_target: PathBuf,
}

/// The [Berlin SPARQL Benchmark](http://wbsg.informatik.uni-mannheim.de/bizer/berlinsparqlbenchmark/)
/// is a widely adopted benchmark built around an e-commerce use case.
///
/// This struct implements the logic for preparing and executing a BSBM benchmark. For that, it
/// requires a concrete [BsbmUseCase] implementation.
#[derive(Clone)]
pub struct BsbmBenchmark<TUseCase: BsbmUseCase> {
    /// The name of the benchmark.
    name: BenchmarkName,
    /// The number of products in the dataset.
    num_products: NumProducts,
    /// How many queries to execute at most.
    max_query_count: Option<u64>,
    /// Path file.
    paths: BsbmFilePaths,
    /// The use case
    phantom_data: PhantomData<TUseCase>,
}

impl<TUseCase: BsbmUseCase> BsbmBenchmark<TUseCase> {
    /// Creates a new [BsbmBenchmark] with the given sizes.
    pub fn try_new(
        context: &BenchmarkContext,
        num_products: NumProducts,
        max_query_count: Option<u64>,
    ) -> anyhow::Result<Self> {
        let dataset_path = context.data_dir().join("dataset.nt");
        let queries_path = context.data_dir().join(TUseCase::queries_file_path());

        let queries_explore_target =
            context.data_dir().join(ExploreUseCase::queries_file_path());

        let queries_bi_target = context
            .data_dir()
            .join(BusinessIntelligenceUseCase::queries_file_path());

        let paths = BsbmFilePaths {
            dataset: dataset_path,
            queries: queries_path,
            queries_explore_target,
            queries_bi_target,
        };

        Ok(Self {
            name: TUseCase::name().into_benchmark_name(num_products, max_query_count),
            num_products,
            max_query_count,
            paths,
            phantom_data: PhantomData,
        })
    }

    /// The BSBM generator produces a list of queries that are tailored to the generated data. This
    /// method returns a list of these queries that should be executed during this run.
    pub fn list_operations(
        &self,
        _ctx: &BenchmarkContext,
    ) -> anyhow::Result<Vec<SparqlOperation>> {
        println!("Loading queries ...");

        let queries_path = self.paths.queries.clone();
        let operations = list_operations(queries_path)?;

        let result = match self.max_query_count {
            None => operations.collect(),
            Some(max_query_count) => {
                operations.take(usize::try_from(max_query_count)?).collect()
            }
        };

        println!("Queries loaded.");
        Ok(result)
    }

    /// Returns one instance of each query as `(name, text)` pairs (see [BsbmUseCase::queries]).
    pub fn queries(
        &self,
        ctx: &BenchmarkContext,
    ) -> anyhow::Result<Vec<(String, String)>> {
        self.resolve(ctx, TUseCase::queries(self.num_products))
    }

    /// Returns instances with an empty result as `(name, text)` pairs (see
    /// [BsbmUseCase::empty_queries]).
    pub fn empty_queries(
        &self,
        ctx: &BenchmarkContext,
    ) -> anyhow::Result<Vec<(String, String)>> {
        self.resolve(ctx, TUseCase::empty_queries(self.num_products)?)
    }

    /// Looks up the text of the selected query instances.
    fn resolve(
        &self,
        ctx: &BenchmarkContext,
        selections: Vec<BsbmQuerySelection>,
    ) -> anyhow::Result<Vec<(String, String)>> {
        let operations = self.list_operations(ctx)?;
        selections
            .into_iter()
            .map(|selection| {
                let operation = match selection.line {
                    // Line 1 is the header of the CSV file.
                    Some(line) => line.checked_sub(2).and_then(|idx| operations.get(idx)),
                    None => operations.iter().find(|op| op.name() == selection.query),
                }
                .with_context(|| format!("No instance for {selection:?}"))?;
                anyhow::ensure!(
                    operation.name() == selection.query,
                    "Expected an instance of {} for {selection:?} but got {}",
                    selection.query,
                    operation.name()
                );
                Ok((selection.name, operation.text().to_owned()))
            })
            .collect()
    }
}

#[async_trait]
impl<TUseCase: BsbmUseCase + 'static> Benchmark for BsbmBenchmark<TUseCase> {
    fn name(&self) -> BenchmarkName {
        self.name
    }

    fn requirements(&self, _bench_files_path: &Path) -> Vec<BenchRequirement> {
        vec![
            BenchRequirement::FileExists(self.paths.dataset.clone()),
            BenchRequirement::FileExists(self.paths.queries_explore_target.clone()),
            BenchRequirement::FileExists(self.paths.queries_bi_target.clone()),
        ]
    }

    async fn prepare_store(
        &self,
        ctx: &BenchmarkContext<'_>,
        print_info: bool,
    ) -> anyhow::Result<Store> {
        ctx.prepare_store_from_ntriples(&self.paths.dataset, print_info)
            .await
    }

    async fn execute(
        &self,
        bench_context: &BenchmarkContext<'_>,
    ) -> anyhow::Result<Box<dyn BenchmarkReport>> {
        let operations = self.list_operations(bench_context)?;
        let memory_store = self.prepare_store(bench_context, true).await?;
        let report = execute_operations(bench_context, operations, &memory_store).await?;

        Ok(Box::new(report))
    }
}
