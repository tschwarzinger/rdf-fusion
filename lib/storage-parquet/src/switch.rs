use crate::PushdownProjection;
use crate::join_keys::{KeyedScan, has_dynamic_filter, in_list_filter};
use crate::page_selection::{overlapping_pages, selected_ranges};
use crate::reader::ParquetMetadataFetcher;
use crate::scan::ParquetQuadScanExec;
use async_trait::async_trait;
use datafusion::common::internal_datafusion_err;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::physical_plan::parquet::{ParquetAccessPlan, RowGroupAccess};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::{SessionState, SessionStateBuilder, TaskContext};
use datafusion::logical_expr::Expr;
use datafusion::parquet::arrow::parquet_column;
use datafusion::parquet::file::metadata::{PageIndexPolicy, ParquetMetaData};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::metrics::Time;
use rdf_fusion_common::{DFResult, QuadComponent, RdfSortOrder};
use rdf_fusion_logical::quad_pattern::QuadPattern;
use rdf_fusion_storage::quad_tables::is_component_bound;
use std::cmp::Reverse;
use std::fmt::{Debug, Display, Formatter};
use std::sync::Arc;
use tokio::sync::OnceCell;
use tracing::debug;

/// The factor by which the alternative scan must read fewer pages than the planned scan.
///
/// The factor accounts for the inaccuracy of the estimates and for the cost of planning the
/// alternative scan at execution time.
const SWITCH_FACTOR: usize = 4;

/// The minimum number of pages of the planned scan for considering other quad tables.
///
/// Planning the alternative scan takes about as long as decoding 30 pages from the local disk. On
/// a remote object store, the pages of such a small scan are usually read with a single request,
/// which no lookup improves on.
const MIN_PLANNED_PAGES: usize = 32;

/// The minimum number of pages of the planned scan per value for considering other quad tables.
///
/// Usually, the alternative scan reads a page for every value. With fewer planned pages than this,
/// [`SWITCH_FACTOR`] requires that more than two values share a page on average. This is unlikely,
/// and planning the alternative scan gets more expensive with every value.
const MIN_PLANNED_PAGES_PER_VALUE: usize = 2;

/// The quad tables that a [`QuadTableSwitch`] can switch between. All quad tables contain the same
/// quads.
#[async_trait]
pub trait SwitchableQuadTables: Debug + Send + Sync {
    /// Returns the components by which the quads of each quad table are natively sorted, or
    /// [`None`] if the quad table is not natively sorted.
    fn native_sort_orders(&self) -> Vec<Option<Vec<QuadComponent>>>;

    /// Builds the scan of the `pattern` from the quad table at `idx`, applying the `filter` in
    /// addition to the filters of the pattern. The files are split into (at most)
    /// `num_partitions` groups. The scan must not switch itself, and it must be pruned eagerly
    /// (without edge page refinement and Bloom filters, as counting pages only needs page-index
    /// pruning).
    async fn build_scan(
        &self,
        idx: usize,
        pattern: &QuadPattern,
        projection: PushdownProjection,
        state: &SessionState,
        filter: Expr,
        num_partitions: usize,
    ) -> DFResult<Arc<dyn ExecutionPlan>>;
}

/// Allows a `ParquetQuadScanExec` to switch to another quad table at execution time.
///
/// # Decision
///
/// The decision is made once, on the first poll of any partition, and shared by all partitions:
///
/// 1. **Find a lookup.** The scan inspects the complete dynamic filters that have been pushed into
///    it. HashJoinExec (`CollectLeft` and `Partitioned`) completes its filter before it polls the
///    probe side, so the scan never waits for a filter. If a filter requires
///    `column IN (v1, ..., vk)` for a column that is not bound in the pattern, and another quad
///    table sorts this column right after the bound columns, this quad table can look up the `k`
///    values (see `Self::lookup_table`). If the planned quad table supports the lookup itself, the
///    scan already reads only the pages that may contain the values (see `KeyedScan`).
/// 2. **Count the planned pages.** The planned scan reads the pages of the lookup column that
///    overlap the rows selected by its pruning, including the pruning with the IN lists. If these
///    are fewer than `MIN_PLANNED_PAGES`, or fewer than `MIN_PLANNED_PAGES_PER_VALUE` for every
///    value of the lookup, planning another scan would likely take longer than it saves. Then, the
///    scan keeps the planned quad table without loading any metadata of the other quad table.
/// 3. **Count the alternative pages.** The alternative scan is planned with eager pruning, using
///    the IN lists of all columns as an additional filter (see `in_list_filter`). Its pruning
///    binary searches the values of the lookup column in the page index of the quad table.
///    Values that share a page count the page only once.
/// 4. **Compare.** The scan switches to the alternative scan if it reads `SWITCH_FACTOR` times
///    fewer pages than the planned scan.
///
/// Pages are compared instead of rows, as both scans decode entire pages. A lookup that selects a
/// single row of a page still decodes the page.
///
/// # Equivalence
///
/// The alternative scan uses the same pattern, projection, pushed-down filters, and number of
/// partitions. Partition `i` of the switched scan executes partition `i` of the alternative scan.
/// As the alternative scan may be ordered differently, a scan that declares an output ordering
/// never switches.
#[derive(Clone)]
pub struct QuadTableSwitch {
    quad_tables: Arc<dyn SwitchableQuadTables>,
    /// The index of the planned quad table in `quad_tables`.
    planned_table: usize,
    projection: PushdownProjection,
    decision: Arc<OnceCell<Arc<SwitchDecision>>>,
    /// The time spent making the decision.
    decision_time: Time,
}

/// A quad table that can look up the values of an IN list of a dynamic filter.
struct Lookup {
    component: QuadComponent,
    num_values: usize,
    /// The index of the quad table in [`QuadTableSwitch::quad_tables`].
    table: usize,
}

impl QuadTableSwitch {
    pub fn new(
        quad_tables: Arc<dyn SwitchableQuadTables>,
        planned_table: usize,
        projection: PushdownProjection,
    ) -> Self {
        Self {
            quad_tables,
            planned_table,
            projection,
            decision: Arc::new(OnceCell::new()),
            decision_time: Time::new(),
        }
    }

    /// Returns a copy without a decision, for a new instance of the scan.
    pub(crate) fn reset(&self) -> Self {
        Self {
            decision: Arc::new(OnceCell::new()),
            decision_time: Time::new(),
            ..self.clone()
        }
    }

    /// Returns the decision, if it has already been made.
    pub(crate) fn current_decision(&self) -> Option<&Arc<SwitchDecision>> {
        self.decision.get()
    }

    /// Returns the time spent making the decision.
    pub(crate) fn decision_time(&self) -> &Time {
        &self.decision_time
    }

    /// Returns the decision for the `planned` scan, making it if necessary.
    pub(crate) async fn decision(
        &self,
        planned: &ParquetQuadScanExec,
        keyed: Option<&KeyedScan>,
        context: &TaskContext,
    ) -> Arc<SwitchDecision> {
        let decision = self
            .decision
            .get_or_init(|| {
                Box::pin(async {
                    let timer = self.decision_time.timer();
                    let decision = self.decide(planned, keyed, context).await;
                    timer.done();
                    debug!(
                        "Quad table switch for [{}]: {decision}",
                        planned.quad_pattern().triple_pattern
                    );
                    Arc::new(decision)
                })
            })
            .await;
        Arc::clone(decision)
    }

    /// Decides to keep the planned scan, as its dynamic filters contain no join keys.
    ///
    /// In contrast to [`Self::decision`], this never waits for another partition.
    pub(crate) fn keep_without_join_keys(&self) {
        // This fails if another partition has already made the same decision.
        let _ = self.decision.set(Arc::new(SwitchDecision::kept(
            "the dynamic filter has no IN list",
        )));
    }

    async fn decide(
        &self,
        planned: &ParquetQuadScanExec,
        keyed: Option<&KeyedScan>,
        context: &TaskContext,
    ) -> SwitchDecision {
        let inner = planned.inner_scan();
        if !has_dynamic_filter(inner) {
            return SwitchDecision::NoDynamicFilter;
        }
        if inner.fetch().is_some() || planned.properties().output_ordering().is_some() {
            return SwitchDecision::kept("the scan has a limit or an output ordering");
        }

        // Step 1: Find a lookup.
        let pattern = planned.quad_pattern();
        let mut candidates = keyed
            .iter()
            .flat_map(|keyed| &keyed.conditions)
            .filter_map(|condition| {
                let component = component_of_column(&condition.column)?;
                let bound = is_component_bound(
                    component,
                    &pattern.active_graph,
                    &pattern.triple_pattern,
                    pattern.blank_node_mode,
                );
                (!bound).then_some((component, condition))
            })
            .collect::<Vec<_>>();
        let Some(keyed) = keyed.filter(|_| !candidates.is_empty()) else {
            return SwitchDecision::kept("the dynamic filter has no IN list");
        };
        // The fewest values promise the most selective lookup.
        candidates.sort_by_key(|(_, condition)| condition.values.len());
        let Some(lookup) = candidates.iter().find_map(|(component, condition)| {
            let table = self.lookup_table(pattern, *component)?;
            // The planned scan already reads only the pages that may contain the values.
            (table != self.planned_table).then_some(Lookup {
                component: *component,
                num_values: condition.values.len(),
                table,
            })
        }) else {
            return SwitchDecision::kept(
                "no other quad table supports lookups of the IN list",
            );
        };

        match self.try_switch(planned, keyed, context, lookup).await {
            Ok(decision) => decision,
            Err(error) => SwitchDecision::kept(format!(
                "planning the alternative scan failed: {error}"
            )),
        }
    }

    /// Performs steps 2 to 4 of the decision for the `lookup`.
    async fn try_switch(
        &self,
        planned: &ParquetQuadScanExec,
        keyed: &KeyedScan,
        context: &TaskContext,
        lookup: Lookup,
    ) -> DFResult<SwitchDecision> {
        let num_values = lookup.num_values;
        let column = lookup.component.column_name();

        // Step 2: Count the planned pages.
        let planned_pages = count_pages(context, &keyed.scan, column).await?;
        if planned_pages < MIN_PLANNED_PAGES {
            return Ok(SwitchDecision::kept(format!(
                "the planned scan reads only {planned_pages} pages"
            )));
        }
        if planned_pages < num_values.saturating_mul(MIN_PLANNED_PAGES_PER_VALUE) {
            return Ok(SwitchDecision::kept(format!(
                "the planned scan reads only {planned_pages} pages for {num_values} values"
            )));
        }

        // Step 3: Count the alternative pages.
        let state = session_state(context);
        let Some(alternative) = self
            .plan_alternative(
                planned,
                &state,
                lookup.table,
                in_list_filter(&keyed.conditions),
            )
            .await?
        else {
            return Ok(SwitchDecision::kept(
                "the alternative scan cannot push down the pattern or the pushdowns of the planned scan",
            ));
        };
        let pages = count_pages(context, alternative.inner_scan(), column).await?;

        // Step 4: Compare.
        // Only natively sorted quad tables support lookups (see `lookup_table`).
        let table = self.quad_tables.native_sort_orders()[lookup.table]
            .clone()
            .map(|components| RdfSortOrder::NativeOrder(components).to_string())
            .unwrap_or_default();
        if pages.saturating_mul(SWITCH_FACTOR) > planned_pages {
            return Ok(SwitchDecision::Kept {
                reason: format!(
                    "{table} reads {pages} pages for {num_values} values, which are not \
                     clearly fewer than {planned_pages} pages"
                ),
                alternative: Some(alternative),
            });
        }
        Ok(SwitchDecision::Switched(SwitchedScan {
            table,
            column,
            num_values,
            planned_pages,
            pages,
            scan: alternative,
        }))
    }

    /// Plans the scan of the planned scan's pattern from the quad table at `table`, with the
    /// `filter` of the lookup. Returns [`None`] if the filter cannot be pushed into the scan.
    ///
    /// The pushdowns into the planned scan (filters and projections) are replayed on the
    /// alternative scan, such that it has the same schema and filters. Dynamic filters (e.g., from
    /// the hash join that provided the lookup) are not re-applied. They never change the result
    /// of their parent operator, and the alternative scan already uses the values of the lookup
    /// for eager pruning and as its row filter. Re-applying them would only repeat this work: the
    /// Parquet source prunes with them again when opening a file and evaluates them for every row.
    async fn plan_alternative(
        &self,
        planned: &ParquetQuadScanExec,
        state: &SessionState,
        table: usize,
        filter: Expr,
    ) -> DFResult<Option<Arc<ParquetQuadScanExec>>> {
        let num_partitions = planned.properties().output_partitioning().partition_count();
        let alternative = self
            .quad_tables
            .build_scan(
                table,
                planned.quad_pattern(),
                self.projection.clone(),
                state,
                filter,
                num_partitions,
            )
            .await?;
        // If the filter cannot be pushed into the scan, the scan is wrapped (e.g., in a FilterExec).
        let Some(alternative) = alternative.downcast_ref::<ParquetQuadScanExec>() else {
            return Ok(None);
        };
        let pushdowns = planned
            .pushdowns()
            .iter()
            .filter(|pushdown| !pushdown.is_dynamic_filter())
            .cloned()
            .collect::<Vec<_>>();
        let Some(alternative) = Arc::new(alternative.clone())
            .apply_pushdowns(&pushdowns, state.config_options())?
        else {
            return Ok(None);
        };
        if alternative.schema() != planned.schema()
            || alternative
                .properties()
                .output_partitioning()
                .partition_count()
                > num_partitions
        {
            return Err(internal_datafusion_err!(
                "The alternative scan has a different schema or more partitions"
            ));
        }
        Ok(Some(alternative))
    }

    /// Returns the quad table that can look up values of the `component`, in addition to the bound
    /// components of the `pattern`. This is a natively sorted quad table whose sort order starts
    /// with bound components and the `component`. The quad table with the longest such prefix is
    /// chosen. On ties, the planned quad table is preferred, then the first quad table.
    fn lookup_table(
        &self,
        pattern: &QuadPattern,
        component: QuadComponent,
    ) -> Option<usize> {
        // The number of leading components of the sort order that are bound or the component, if
        // the component is among them.
        let lookup_prefix = |components: Option<&[QuadComponent]>| {
            let prefix = components?
                .iter()
                .take_while(|c| {
                    **c == component
                        || is_component_bound(
                            **c,
                            &pattern.active_graph,
                            &pattern.triple_pattern,
                            pattern.blank_node_mode,
                        )
                })
                .collect::<Vec<_>>();
            prefix.contains(&&component).then_some(prefix.len())
        };

        self.quad_tables
            .native_sort_orders()
            .into_iter()
            .enumerate()
            .filter_map(|(idx, components)| {
                let prefix = lookup_prefix(components.as_deref())?;
                Some((prefix, idx == self.planned_table, Reverse(idx)))
            })
            .max()
            .map(|(_, _, Reverse(idx))| idx)
    }
}

impl Debug for QuadTableSwitch {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QuadTableSwitch")
            .field("planned_table", &self.planned_table)
            .field("projection", &self.projection)
            .field("decision", &self.decision.get())
            .finish()
    }
}

/// Whether a scan switched to another quad table.
#[derive(Debug)]
pub enum SwitchDecision {
    /// The scan has no dynamic filter. Hence, the planned scan is used.
    NoDynamicFilter,
    /// The planned scan is used.
    Kept {
        reason: String,
        /// The alternative scan, if it has been planned. Its planning metrics are reported.
        alternative: Option<Arc<ParquetQuadScanExec>>,
    },
    /// The scan switched to another quad table.
    Switched(SwitchedScan),
}

impl SwitchDecision {
    fn kept(reason: impl Into<String>) -> Self {
        Self::Kept {
            reason: reason.into(),
            alternative: None,
        }
    }

    /// Returns the alternative scan, if it has been planned.
    pub(crate) fn alternative_scan(&self) -> Option<&Arc<ParquetQuadScanExec>> {
        match self {
            SwitchDecision::NoDynamicFilter => None,
            SwitchDecision::Kept { alternative, .. } => alternative.as_ref(),
            SwitchDecision::Switched(switched) => Some(&switched.scan),
        }
    }
}

impl Display for SwitchedScan {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "[{}]", self.table)
    }
}

impl Display for SwitchDecision {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            SwitchDecision::NoDynamicFilter => write!(f, "no dynamic filter"),
            SwitchDecision::Kept { reason, .. } => write!(f, "[kept: {reason}]"),
            SwitchDecision::Switched(switched) => {
                write!(
                    f,
                    "[switched to {} for {} values of {}, reading {} instead of {} pages]",
                    switched.table,
                    switched.num_values,
                    switched.column,
                    switched.pages,
                    switched.planned_pages,
                )
            }
        }
    }
}

/// A scan that switched to another quad table.
///
/// The display only shows the quad table (see [`SwitchDecision`] for the details).
#[derive(Debug)]
pub struct SwitchedScan {
    /// The name of the quad table (e.g., `Native(GSPO)`).
    table: String,
    /// The column that is looked up.
    column: &'static str,
    num_values: usize,
    /// The pages of the lookup column that the planned scan reads.
    planned_pages: usize,
    /// The pages of the lookup column that the alternative scan reads.
    pages: usize,
    /// The alternative scan.
    scan: Arc<ParquetQuadScanExec>,
}

impl SwitchedScan {
    /// Returns the scan that is executed instead of the planned scan. It has at most as many
    /// partitions as the planned scan. The remaining partitions are empty.
    pub(crate) fn scan(&self) -> &Arc<ParquetQuadScanExec> {
        &self.scan
    }
}

/// Creates a lightweight [`SessionState`] for planning the alternative scan during execution.
///
/// Scalar functions are omitted because quad pattern filters and lookup filters only use built-in
/// expressions (column comparisons, `IN` lists, and `get_field`).
fn session_state(context: &TaskContext) -> SessionState {
    SessionStateBuilder::new()
        .with_config(context.session_config().clone())
        .with_runtime_env(context.runtime_env())
        .build()
}

/// Returns the files of the `scan`.
fn planned_files(
    scan: &DataSourceExec,
) -> Vec<datafusion::datasource::listing::PartitionedFile> {
    scan.data_source()
        .downcast_ref::<FileScanConfig>()
        .map(|config| {
            config
                .file_groups
                .iter()
                .flat_map(|group| group.iter().cloned())
                .collect()
        })
        .unwrap_or_default()
}

fn component_of_column(column: &str) -> Option<QuadComponent> {
    QuadComponent::all()
        .into_iter()
        .find(|component| component.column_name() == column)
}

/// Returns the number of pages of the `column` that the `scan` reads.
///
/// The metadata of the files has been loaded while planning the scan, so it is usually served
/// from the metadata cache. The rows of each file are restricted by the access plan of its eager
/// pruning, if any.
async fn count_pages(
    context: &TaskContext,
    scan: &DataSourceExec,
    column: &str,
) -> DFResult<usize> {
    let config = scan
        .data_source()
        .downcast_ref::<FileScanConfig>()
        .ok_or_else(|| internal_datafusion_err!("Expected a FileScanConfig"))?;
    let store = context
        .runtime_env()
        .object_store(&config.object_store_url)?;
    let fetcher = ParquetMetadataFetcher::from_task_context(context, store);
    let schema = Arc::clone(config.file_schema());

    let mut pages = 0;
    for file in planned_files(scan) {
        let metadata = fetcher
            .fetch(&file.object_meta, PageIndexPolicy::Optional)
            .await?;
        pages += count_file_pages(
            &metadata,
            &schema,
            column,
            file.extension::<ParquetAccessPlan>(),
        );
    }
    Ok(pages)
}

/// Returns the number of pages of the `column` in a file that contain rows selected by the
/// `access_plan` (all rows if [`None`]). Without an offset index for the column, each row group
/// with selected rows counts as a single page.
#[expect(clippy::single_range_in_vec_init)]
fn count_file_pages(
    metadata: &ParquetMetaData,
    schema: &datafusion::arrow::datatypes::Schema,
    column: &str,
    access_plan: Option<&ParquetAccessPlan>,
) -> usize {
    let leaf = parquet_column(metadata.file_metadata().schema_descr(), schema, column)
        .map(|(idx, _)| idx);
    let mut pages = 0;
    for (rg_idx, row_group) in metadata.row_groups().iter().enumerate() {
        let num_rows = usize::try_from(row_group.num_rows()).unwrap_or(0);
        let selected = match access_plan.and_then(|plan| plan.inner().get(rg_idx)) {
            None | Some(RowGroupAccess::Scan) => vec![0..num_rows],
            Some(RowGroupAccess::Skip) => Vec::new(),
            Some(RowGroupAccess::Selection(selection)) => selected_ranges(selection),
        };
        if selected.is_empty() {
            continue;
        }
        let locations = leaf
            .and_then(|leaf| metadata.offset_index()?.get(rg_idx)?.get(leaf))
            .map(|offset_index| offset_index.page_locations().as_slice())
            .filter(|locations| !locations.is_empty());
        pages += match locations {
            Some(locations) => overlapping_pages(locations, num_rows, &selected).count(),
            None => 1,
        };
    }
    pages
}
