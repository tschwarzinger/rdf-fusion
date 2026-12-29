use crate::environment::BenchmarkContext;
use crate::report::{QueryDetails, QueryReport, QueryReportBuilder};
use crate::runs::BenchmarkRun;
use anyhow::Context;
use datafusion::common::runtime::SpawnedTask;
use futures::StreamExt;
use rdf_fusion::execution::results::QueryResults;
use rdf_fusion::execution::sparql::{QueryExplanation, QueryOptions};
use rdf_fusion::store::Store;

/// A SPARQL operation (a named query) that gets executed during a benchmark run.
#[derive(Clone)]
pub struct SparqlOperation {
    name: String,
    text: String,
}

impl SparqlOperation {
    /// Creates a new [`SparqlOperation`] from a query name and its SPARQL text.
    pub fn new(name: impl Into<String>, text: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            text: text.into(),
        }
    }

    /// Returns the name of the operation.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the SPARQL query text.
    pub fn text(&self) -> &str {
        &self.text
    }

    /// Executes the operation against the given store and returns the measured run along with the
    /// query explanation and the number of results.
    pub async fn run(
        &self,
        store: &Store,
    ) -> anyhow::Result<(BenchmarkRun, QueryExplanation, usize)> {
        let start = datafusion::common::instant::Instant::now();

        let mut num_results = 0;
        let options = QueryOptions::default();
        let (result, explanation) = store.explain_query_opt(self.text(), options).await?;
        match result {
            QueryResults::Boolean(_) => (),
            QueryResults::Solutions(s) => {
                let mut stream = s.into_record_batch_stream()?;
                while let Some(s) = stream.next().await {
                    num_results += s?.num_rows();
                }
            }
            QueryResults::Graph(mut g) => {
                while let Some(t) = g.next_ref().await {
                    t?;
                    num_results += 1;
                }
            }
        }

        let duration = start.elapsed();
        Ok((BenchmarkRun { duration }, explanation, num_results))
    }
}

/// Executes the `operations` against `store` and collects the measurements in a [`QueryReport`].
///
/// Up to [`BenchmarkingConfig::max_parallel_tasks`](crate::BenchmarkingConfig) operations run
/// concurrently.
pub async fn execute_operations(
    context: &BenchmarkContext<'_>,
    operations: Vec<SparqlOperation>,
    store: &Store,
) -> anyhow::Result<QueryReport> {
    println!("Evaluating queries ...");

    let mut recorder = crate::utils::cache::CacheMetricsRecorder::new(context)?;

    let mut report = QueryReportBuilder::new();
    let len = operations.len();
    let max_parallel_tasks = context.parent().options().max_parallel_tasks;

    let mut stream = futures::stream::iter(operations.into_iter().enumerate())
        .map(|(idx, operation)| {
            let store = store.clone();
            SpawnedTask::spawn(async move {
                let (run, explanation, num_results) = operation.run(&store).await?;
                Ok::<_, anyhow::Error>((idx, operation, run, explanation, num_results))
            })
        })
        .buffer_unordered(max_parallel_tasks);

    while let Some(result) = stream.next().await {
        let result = result.context("Failed to join query task")??;
        let (idx, operation, run, explanation, num_results) = result;

        if idx % 25 == 0 {
            println!("Progress: {idx}/{len}");
        }

        report.add_run(operation.name().to_string(), run.clone());
        if context.parent().options().verbose_results {
            let details = QueryDetails {
                query: operation.text().to_string(),
                query_type: operation.name().to_string(),
                total_time: run.duration,
                explanation,
                num_results,
            };
            report.add_explanation(details);
        }

        recorder.record_run(context, operation.name())?;
    }

    let report = report.build();

    recorder.write_summary(context)?;

    println!("Progress: {len}/{len}");
    println!("All queries evaluated.");

    Ok(report)
}
