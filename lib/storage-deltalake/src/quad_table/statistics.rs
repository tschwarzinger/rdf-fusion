use crate::error::DeltaQuadsStorageError;
use crate::log::{
    ChangesetContext, DeltaQuadsStorageLogChangeset, DeltaQuadsStorageLogChangesetRef,
};
use crate::quad_table::{DeltaQuadsQuadTableSnapshot, add_to_object_meta};
use datafusion::arrow::array::RecordBatch;
use datafusion::execution::SessionState;
use datafusion::physical_plan::{ExecutionPlan, collect};
use object_store::path::Path;
use rdf_fusion_common::quads::{COL_GRAPH, COL_PREDICATE};
use rdf_fusion_extensions::storage::statistics::{
    QuadStatistics, QuadStatisticsCollector, TermHash, hash_terms,
};
use rdf_fusion_storage_parquet::{
    ParquetMetadataFetcher, QuadStatisticsCache, max_concurrent_files,
};
use std::collections::HashMap;
use std::sync::{Arc, Weak};
use tokio::sync::Mutex;

/// Provides the [`QuadStatistics`] of a quad table.
///
/// The statistics are merged from the ones in the active files. Files that are removed from the
/// quad table drop out, and compactions create files with new statistics. Changes that are not in
/// the quad table are applied to the merged statistics.
#[derive(Debug, Default)]
pub struct QuadTableStatistics {
    files: QuadStatisticsCache,
    /// The statistics for the latest changeset.
    latest_changed: Mutex<Option<ChangedStatistics>>,
}

struct ChangedStatistics {
    table_version: u64,
    /// Identifies the changeset. As long as the weak pointer exists, no other changeset can have
    /// the same address.
    changeset: Weak<dyn DeltaQuadsStorageLogChangeset>,
    statistics: Arc<QuadStatistics>,
}

impl std::fmt::Debug for ChangedStatistics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChangedStatistics")
            .field("table_version", &self.table_version)
            .finish_non_exhaustive()
    }
}

impl QuadTableStatistics {
    /// Returns the statistics of the quads in `quad_table` after applying the `changeset`.
    ///
    /// Returns [`None`] if a file has no statistics, or if the changeset is too large.
    pub(crate) async fn get(
        &self,
        quad_table: &DeltaQuadsQuadTableSnapshot,
        state: &SessionState,
        changeset: Option<&DeltaQuadsStorageLogChangesetRef>,
    ) -> Result<Option<Arc<QuadStatistics>>, DeltaQuadsStorageError> {
        if changeset.is_some_and(|changeset| !changeset.is_in_memory()) {
            return Ok(None);
        }

        let table_version = quad_table.eager_snapshot().version();
        let log_store = quad_table.log_store();
        let table_path = Path::from(log_store.config().location().path());
        let files = quad_table
            .active_files()
            .iter()
            .map(|add| add_to_object_meta(&table_path, add))
            .collect::<Result<Vec<_>, _>>()?;
        let fetcher =
            ParquetMetadataFetcher::new(state, log_store.root_object_store(None));
        let statistics = self
            .files
            .get(&fetcher, table_version, &files, max_concurrent_files(state))
            .await?;
        let (Some(statistics), Some(changeset)) = (statistics.clone(), changeset) else {
            return Ok(statistics);
        };

        let mut latest = self.latest_changed.lock().await;
        if let Some(latest) = latest.as_ref()
            && latest.table_version == table_version
            && std::ptr::addr_eq(latest.changeset.as_ptr(), Arc::as_ptr(changeset))
        {
            return Ok(Some(Arc::clone(&latest.statistics)));
        }
        let statistics =
            Arc::new(apply_changeset(&statistics, changeset.as_ref(), state).await?);
        *latest = Some(ChangedStatistics {
            table_version,
            changeset: Arc::downgrade(changeset),
            statistics: Arc::clone(&statistics),
        });
        Ok(Some(statistics))
    }
}

/// Computes the statistics after applying the `changeset`.
///
/// Added quads are treated like another file. For removed quads, only the counts are reduced, as
/// terms cannot be removed from the sketches.
async fn apply_changeset(
    statistics: &QuadStatistics,
    changeset: &dyn DeltaQuadsStorageLogChangeset,
    state: &SessionState,
) -> Result<QuadStatistics, DeltaQuadsStorageError> {
    let context = ChangesetContext::default();
    let mut result = statistics.clone();

    let cleared_graphs = changeset.cleared_graphs(&context, state).await?;
    for batch in collect_batches(cleared_graphs, state).await? {
        for graph in hash_column(&batch, COL_GRAPH)? {
            result.remove_graph(graph);
        }
    }

    let mut removed = HashMap::<(TermHash, TermHash), u64>::new();
    let removed_quads = changeset.removed_quads(&context, state).await?;
    for batch in collect_batches(removed_quads, state).await? {
        let graphs = hash_column(&batch, COL_GRAPH)?;
        let predicates = hash_column(&batch, COL_PREDICATE)?;
        for key in graphs.into_iter().zip(predicates) {
            *removed.entry(key).or_default() += 1;
        }
    }
    for ((graph, predicate), count) in removed {
        result.remove_quads(graph, predicate, count);
    }

    let mut added = QuadStatisticsCollector::new();
    let added_quads = changeset.added_quads(&context, state).await?;
    let added_quads = collect_batches(added_quads, state).await?;
    added.update_unsorted(&added_quads)?;
    result.merge(&added.finish());
    Ok(result)
}

async fn collect_batches(
    plan: Option<Arc<dyn ExecutionPlan>>,
    state: &SessionState,
) -> Result<Vec<RecordBatch>, DeltaQuadsStorageError> {
    match plan {
        None => Ok(vec![]),
        Some(plan) => Ok(collect(plan, state.task_ctx()).await?),
    }
}

fn hash_column(
    batch: &RecordBatch,
    name: &str,
) -> Result<Vec<TermHash>, DeltaQuadsStorageError> {
    let index = batch.schema_ref().index_of(name)?;
    Ok(hash_terms(batch.column(index).as_ref())?)
}
