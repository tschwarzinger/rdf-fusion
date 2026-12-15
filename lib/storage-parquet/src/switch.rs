use crate::PushdownProjection;
use crate::reader::ParquetMetadataFetcher;
use crate::scan::ParquetQuadScanExec;
use async_trait::async_trait;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{ScalarValue, internal_datafusion_err};
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::physical_plan::parquet::{ParquetAccessPlan, RowGroupAccess};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::{SessionState, SessionStateBuilder, TaskContext};
use datafusion::logical_expr::{Expr, Operator, col, lit};
use datafusion::parquet::arrow::arrow_reader::RowSelection;
use datafusion::parquet::arrow::parquet_column;
use datafusion::parquet::file::metadata::{PageIndexPolicy, ParquetMetaData};
use datafusion::physical_expr::ScalarFunctionExpr;
use datafusion::physical_expr::expressions::{
    BinaryExpr, CaseExpr, Column, DynamicFilterPhysicalExpr, InListExpr, Literal,
};
use datafusion::physical_plan::metrics::Time;
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
use futures::FutureExt;
use rdf_fusion_common::{DFResult, QuadComponent, RdfSortOrder};
use rdf_fusion_logical::quad_pattern::QuadPattern;
use rdf_fusion_storage::quad_tables::is_component_bound;
use std::cmp::Reverse;
use std::collections::HashSet;
use std::fmt::{Debug, Display, Formatter};
use std::ops::Range;
use std::sync::Arc;
use tokio::sync::OnceCell;
use tracing::debug;

/// The factor by which the alternative scan must read fewer pages than the planned scan.
///
/// The factor accounts for the inaccuracy of the estimates and for the cost of planning the
/// alternative scan at execution time.
const SWITCH_FACTOR: usize = 4;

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
    /// (without key refinement, as counting pages only needs page-index pruning).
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
///    `column IN (v1, ..., vk)` for a column that is not bound in the pattern, and a quad table
///    sorts this column right after the bound columns, this quad table can look up the `k`
///    values (see `Self::lookup_table`). This may be the planned quad table itself, unless
///    DataFusion's pruning, which the planned scan applies when opening a file, already uses the
///    IN list. DataFusion's pruning ignores IN lists with more than
///    `execution.parquet.max_in_list_size` values and cannot use the IN lists of multi-column joins
///    (`struct(..) IN (..)`) or partitioned joins at all.
/// 2. **Count the planned pages.** The planned scan reads the pages of the lookup column that
///    overlap the rows selected by its eager pruning. If these are fewer than `SWITCH_FACTOR`,
///    no lookup can read clearly fewer pages, and the scan keeps the planned quad table without
///    loading any metadata of the other quad table.
/// 3. **Count the alternative pages.** The alternative scan is planned with eager pruning, using
///    the IN lists of all columns as an additional filter (see `lookup_filter`). Its pruning
///    binary searches the values of the lookup column in the page index of the quad table.
///    Values that share a page count the page only once.
/// 4. **Compare.** The scan switches to the alternative scan if it reads `SWITCH_FACTOR` times
///    fewer pages than the planned scan. If the alternative scan uses the planned quad table, it
///    is used if it reads fewer pages at all, as both scans read the same pages for the same
///    rows.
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
        context: &TaskContext,
    ) -> Arc<SwitchDecision> {
        let decision = self
            .decision
            .get_or_init(|| {
                Box::pin(async {
                    let timer = self.decision_time.timer();
                    let decision = self.decide(planned, context).await;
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

    async fn decide(
        &self,
        planned: &ParquetQuadScanExec,
        context: &TaskContext,
    ) -> SwitchDecision {
        let inner = planned.inner_scan();
        let filters = dynamic_filters(inner);
        if filters.is_empty() {
            return SwitchDecision::NoDynamicFilter;
        }
        if inner.fetch().is_some() || planned.properties().output_ordering().is_some() {
            return SwitchDecision::kept("the scan has a limit or an output ordering");
        }

        // Step 1: Find a lookup.
        let pattern = planned.quad_pattern();
        let max_in_list_size = context
            .session_config()
            .options()
            .execution
            .parquet
            .max_in_list_size;
        let mut candidates = filters
            .iter()
            .filter_map(|filter| filter.downcast_ref::<DynamicFilterPhysicalExpr>())
            // A complete filter does not change anymore. Waiting for an incomplete filter (e.g.,
            // from a TopK) could deadlock.
            .filter(|filter| filter.wait_complete().now_or_never().is_some())
            .filter_map(|filter| filter.current().ok())
            .flat_map(|filter| in_list_conditions(&filter, max_in_list_size))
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
        if candidates.is_empty() {
            return SwitchDecision::kept("the dynamic filter has no IN list");
        }
        // The fewest values promise the most selective lookup.
        candidates.sort_by_key(|(_, condition)| condition.values.len());
        let Some(lookup) = candidates.iter().find_map(|(component, condition)| {
            let table = self.lookup_table(pattern, *component)?;
            // The planned scan already prunes with this IN list when it opens a file. A lookup in
            // the planned quad table cannot read fewer pages.
            if table == self.planned_table && condition.pruned_on_open {
                return None;
            }
            Some(Lookup {
                component: *component,
                num_values: condition.values.len(),
                table,
            })
        }) else {
            return SwitchDecision::kept("no quad table supports lookups of the IN list");
        };
        let filter = lookup_filter(&candidates);

        match self.try_switch(planned, context, lookup, filter).await {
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
        context: &TaskContext,
        lookup: Lookup,
        filter: Expr,
    ) -> DFResult<SwitchDecision> {
        let num_values = lookup.num_values;
        let column = lookup.component.column_name();

        // Step 2: Count the planned pages.
        let planned_pages = count_pages(context, planned.inner_scan(), column).await?;
        if planned_pages < SWITCH_FACTOR {
            return Ok(SwitchDecision::kept(format!(
                "the planned scan reads only {planned_pages} pages"
            )));
        }

        // Step 3: Count the alternative pages.
        let state = session_state(context);
        let Some(alternative) = self
            .plan_alternative(planned, &state, lookup.table, filter)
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
        let reads_fewer_pages = if lookup.table == self.planned_table {
            pages < planned_pages
        } else {
            pages.saturating_mul(SWITCH_FACTOR) <= planned_pages
        };
        if !reads_fewer_pages {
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

/// Returns the dynamic filters that have been pushed into the Parquet source of the `scan`.
///
/// The filters are expressed in terms of the columns of the quad table, as the source maps the
/// pushed filters through its projection.
fn dynamic_filters(scan: &DataSourceExec) -> Vec<Arc<dyn PhysicalExpr>> {
    let Some(predicate) = scan
        .data_source()
        .downcast_ref::<FileScanConfig>()
        .and_then(|config| config.file_source().filter())
    else {
        return Vec::new();
    };

    let mut filters = Vec::new();
    // The closure never fails.
    let _ = predicate.apply(|expr| {
        if expr.is::<DynamicFilterPhysicalExpr>() {
            filters.push(Arc::clone(expr));
            return Ok(TreeNodeRecursion::Jump);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    filters
}

/// Returns the filter of a lookup: the conjunction of `conditions`, each restricting a column to
/// its values.
///
/// All conditions are used, not only the one of the lookup column, as the dynamic filters are not
/// re-applied to the alternative scan (see [`QuadTableSwitch::try_switch`]). For example, the IN
/// list of a multi-column join restricts each of its columns. The eager pruning of the alternative
/// scan supports `IN` lists of any size (see `sorted_pruning`), unlike DataFusion's pruning (see
/// `MAX_IN_LIST_SIZE`).
fn lookup_filter(conditions: &[(QuadComponent, InListCondition)]) -> Expr {
    conditions
        .iter()
        .map(|(component, InListCondition { values, .. })| {
            if values.is_empty() {
                return lit(false);
            }
            col(component.column_name())
                .in_list(values.iter().cloned().map(lit).collect(), false)
        })
        .reduce(Expr::and)
        .unwrap_or_else(|| lit(true))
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

/// A necessary condition `column IN (values)` of a filter.
#[derive(Debug, Clone, PartialEq)]
struct InListCondition {
    column: String,
    values: Vec<ScalarValue>,
    /// Whether DataFusion's pruning, which the planned scan applies when opening a file, uses this
    /// condition. This is the case for an IN list of a single column with at most
    /// `execution.parquet.max_in_list_size` values.
    pruned_on_open: bool,
}

/// Returns the conditions `column IN (values)` that every row matching `expr` fulfills.
///
/// HashJoinExec creates the following filters:
/// - `CollectLeft`: `col >= min AND col <= max AND col IN (SET) ([..])` (the IN list is missing if
///   the build side has too many distinct values). For a join on multiple columns, the IN list
///   contains tuples: `struct(col0, col1) IN (SET) ([{c0:..,c1:..}, ...])`. Each column is
///   restricted to the values of its field (see [`struct_in_list_conditions`]).
/// - `Partitioned`: `CASE hash(col) % n WHEN 0 THEN <filter of partition 0> ... ELSE false END`.
///   A row matches the filter of at most one partition. Hence, a column is restricted to the union
///   of the IN lists of all partitions, if each partition has an IN list for it.
fn in_list_conditions(
    expr: &Arc<dyn PhysicalExpr>,
    max_in_list_size: usize,
) -> Vec<InListCondition> {
    if let Some(binary) = expr.downcast_ref::<BinaryExpr>()
        && *binary.op() == Operator::And
    {
        let mut conditions = in_list_conditions(binary.left(), max_in_list_size);
        conditions.extend(in_list_conditions(binary.right(), max_in_list_size));
        return conditions;
    }

    if let Some(in_list) = expr.downcast_ref::<InListExpr>() {
        if in_list.negated() {
            return Vec::new();
        }
        let Some(values) = in_list
            .list()
            .iter()
            .map(|value| Some(value.downcast_ref::<Literal>()?.value().clone()))
            .collect::<Option<Vec<_>>>()
        else {
            return Vec::new();
        };
        if let Some(column) = in_list.expr().downcast_ref::<Column>() {
            return vec![InListCondition {
                column: column.name().to_owned(),
                pruned_on_open: values.len() <= max_in_list_size,
                // A null value never matches.
                values: values.into_iter().filter(|v| !v.is_null()).collect(),
            }];
        }
        if let Some(func) = in_list.expr().downcast_ref::<ScalarFunctionExpr>()
            && func.fun().name() == "struct"
        {
            return struct_in_list_conditions(func.args(), &values);
        }
        return Vec::new();
    }

    if let Some(case) = expr.downcast_ref::<CaseExpr>() {
        let branches = case
            .when_then_expr()
            .iter()
            .map(|(_, then)| then)
            .chain(case.else_expr())
            .filter(|branch| !is_false(branch))
            .map(|branch| in_list_conditions(branch, max_in_list_size))
            .collect::<Vec<_>>();
        let Some((first, rest)) = branches.split_first() else {
            // No row matches.
            return Vec::new();
        };
        return first
            .iter()
            .filter_map(|condition| {
                let mut values = condition.values.clone();
                for branch in rest {
                    let other = branch
                        .iter()
                        .find(|other| other.column == condition.column)?;
                    values.extend(other.values.iter().cloned());
                }
                dedup_preserve_order(&mut values);
                Some(InListCondition {
                    column: condition.column.clone(),
                    values,
                    pruned_on_open: false,
                })
            })
            .collect();
    }

    Vec::new()
}

/// Returns the conditions of `struct(fields) IN (values)`.
///
/// A row matches if its tuple of fields equals one of the tuples in `values`. Hence, each field
/// that is a column is restricted to the values of this field in the tuples. Fields that are not
/// columns are ignored.
///
/// A column with a null value in any tuple has no condition. Struct equality may consider null
/// fields equal, while an equality filter on the column never matches null.
fn struct_in_list_conditions(
    fields: &[Arc<dyn PhysicalExpr>],
    values: &[ScalarValue],
) -> Vec<InListCondition> {
    // The fields of each tuple. A null tuple never matches.
    let Some(tuples) = values
        .iter()
        .filter(|value| !value.is_null())
        .map(|value| match value {
            ScalarValue::Struct(array) if array.num_columns() == fields.len() => {
                Some(array.columns())
            }
            _ => None,
        })
        .collect::<Option<Vec<_>>>()
    else {
        return Vec::new();
    };

    fields
        .iter()
        .enumerate()
        .filter_map(|(idx, field)| {
            let column = field.downcast_ref::<Column>()?;
            let mut values = tuples
                .iter()
                .map(|tuple| ScalarValue::try_from_array(tuple[idx].as_ref(), 0).ok())
                .collect::<Option<Vec<_>>>()?;
            if values.iter().any(ScalarValue::is_null) {
                return None;
            }
            dedup_preserve_order(&mut values);
            Some(InListCondition {
                column: column.name().to_owned(),
                values,
                pruned_on_open: false,
            })
        })
        .collect()
}

fn dedup_preserve_order(values: &mut Vec<ScalarValue>) {
    let mut seen = HashSet::new();
    values.retain(|value| seen.insert(value.clone()));
}

fn is_false(expr: &Arc<dyn PhysicalExpr>) -> bool {
    expr.downcast_ref::<Literal>()
        .is_some_and(|literal| literal.value() == &ScalarValue::Boolean(Some(false)))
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
            Some(locations) => {
                let first_rows = locations
                    .iter()
                    .map(|l| usize::try_from(l.first_row_index).unwrap_or(0))
                    .collect::<Vec<_>>();
                count_overlapping_pages(&first_rows, num_rows, &selected)
            }
            None => 1,
        };
    }
    pages
}

/// Returns the (sorted, non-empty) row ranges selected by the `selection`.
fn selected_ranges(selection: &RowSelection) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let mut row = 0;
    for selector in selection.iter() {
        if !selector.skip && selector.row_count > 0 {
            ranges.push(row..row + selector.row_count);
        }
        row += selector.row_count;
    }
    ranges
}

/// Returns the number of pages that overlap with the (sorted, non-empty) `ranges`. The pages start
/// at the rows `first_rows` (sorted), and the last page ends at `num_rows`.
fn count_overlapping_pages(
    first_rows: &[usize],
    num_rows: usize,
    ranges: &[Range<usize>],
) -> usize {
    let mut count = 0;
    let mut range = 0;
    for (page, &start) in first_rows.iter().enumerate() {
        let end = first_rows.get(page + 1).copied().unwrap_or(num_rows);
        while range < ranges.len() && ranges[range].end <= start {
            range += 1;
        }
        if range < ranges.len() && ranges[range].start < end {
            count += 1;
        }
    }
    count
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sorted_pruning::SimpleFilter;
    use datafusion::arrow::array::{ArrayRef, StringArray, StructArray};
    use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema};
    use datafusion::config::ConfigOptions;
    use datafusion::functions::core::r#struct as struct_func;
    use datafusion::parquet::arrow::arrow_reader::RowSelector;
    use datafusion::physical_expr::expressions::{col, lit};

    fn schema() -> Schema {
        Schema::new(vec![
            Field::new("subject", DataType::Utf8, false),
            Field::new("object", DataType::Utf8, false),
        ])
    }

    fn in_list(column: &str, values: &[&str]) -> Arc<dyn PhysicalExpr> {
        let schema = schema();
        Arc::new(
            InListExpr::try_new(
                col(column, &schema).unwrap(),
                values.iter().map(|v| lit(*v)).collect(),
                false,
                &schema,
            )
            .unwrap(),
        )
    }

    fn condition(column: &str, values: &[&str]) -> InListCondition {
        InListCondition {
            column: column.to_owned(),
            values: values.iter().map(|v| ScalarValue::from(*v)).collect(),
            pruned_on_open: false,
        }
    }

    #[test]
    fn selected_ranges_skips_unselected_rows() {
        let selection = RowSelection::from(vec![
            RowSelector::skip(2),
            RowSelector::select(3),
            RowSelector::skip(1),
            RowSelector::select(0),
            RowSelector::select(4),
        ]);
        assert_eq!(selected_ranges(&selection), vec![2..5, 6..10]);
    }

    #[test]
    #[expect(clippy::single_range_in_vec_init)]
    fn counts_each_overlapping_page_once() {
        // Pages: 0..10, 10..20, 20..30, 30..35.
        let first_rows = [0, 10, 20, 30];
        assert_eq!(count_overlapping_pages(&first_rows, 35, &[0..35]), 4);
        // Two ranges in the same page.
        assert_eq!(count_overlapping_pages(&first_rows, 35, &[1..2, 5..6]), 1);
        // A range spanning two pages, and a range in the last page.
        assert_eq!(
            count_overlapping_pages(&first_rows, 35, &[9..11, 34..35]),
            3
        );
        // Ranges at the page boundaries.
        assert_eq!(count_overlapping_pages(&first_rows, 35, &[10..20]), 1);
        assert_eq!(count_overlapping_pages(&first_rows, 35, &[]), 0);
    }

    #[test]
    fn lookup_filter_is_a_simple_filter_for_many_values_and_columns() {
        let values = (0..40)
            .map(|i| ScalarValue::from(format!("v{i:02}")))
            .collect::<Vec<_>>();
        let objects = vec![ScalarValue::from("o1"), ScalarValue::from("o2")];
        let condition = |values| InListCondition {
            column: String::new(),
            values,
            pruned_on_open: false,
        };
        let filter = lookup_filter(&[
            (QuadComponent::Subject, condition(values)),
            (QuadComponent::Object, condition(objects)),
        ]);
        let filter = SimpleFilter::try_new(&filter, &schema()).expect("simple filter");
        assert!(!filter.has_residual());
        let mut sizes = filter
            .literal_guarantees()
            .iter()
            .map(|(_, values)| values.len())
            .collect::<Vec<_>>();
        sizes.sort_unstable();
        assert_eq!(sizes, [2, 40]);
    }

    #[test]
    fn extracts_in_list_from_conjunction() {
        let schema = schema();
        let bounds = Arc::new(BinaryExpr::new(
            col("subject", &schema).unwrap(),
            Operator::GtEq,
            lit("a"),
        ));
        let expr: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            bounds,
            Operator::And,
            in_list("subject", &["a", "b"]),
        ));
        assert_eq!(
            in_list_conditions(&expr, 20),
            vec![InListCondition {
                pruned_on_open: true,
                ..condition("subject", &["a", "b"])
            }]
        );
    }

    #[test]
    fn datafusion_does_not_prune_with_long_in_lists() {
        let max_in_list_size = 20;
        let values = (0..=max_in_list_size)
            .map(|i| format!("v{i:02}"))
            .collect::<Vec<_>>();
        let values = values.iter().map(String::as_str).collect::<Vec<_>>();
        assert_eq!(
            in_list_conditions(&in_list("subject", &values), max_in_list_size),
            vec![condition("subject", &values)]
        );
        assert_eq!(
            in_list_conditions(&in_list("subject", &values), max_in_list_size + 1),
            vec![InListCondition {
                pruned_on_open: true,
                ..condition("subject", &values)
            }]
        );
    }

    #[test]
    fn ignores_disjunctions_and_negations() {
        let expr: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            in_list("subject", &["a"]),
            Operator::Or,
            in_list("subject", &["b"]),
        ));
        assert_eq!(in_list_conditions(&expr, 20), vec![]);

        let schema = schema();
        let negated: Arc<dyn PhysicalExpr> = Arc::new(
            InListExpr::try_new(
                col("subject", &schema).unwrap(),
                vec![lit("a")],
                true,
                &schema,
            )
            .unwrap(),
        );
        assert_eq!(in_list_conditions(&negated, 20), vec![]);
    }

    #[test]
    fn unions_in_lists_of_partitioned_case() {
        let schema = schema();
        let case: Arc<dyn PhysicalExpr> = Arc::new(
            CaseExpr::try_new(
                Some(col("object", &schema).unwrap()),
                vec![
                    (lit(0u64), in_list("subject", &["a", "b"])),
                    (lit(1u64), lit(false)),
                    (lit(2u64), in_list("subject", &["c"])),
                ],
                Some(lit(false)),
            )
            .unwrap(),
        );
        assert_eq!(
            in_list_conditions(&case, 20),
            vec![condition("subject", &["a", "b", "c"])]
        );
    }

    #[test]
    fn partitioned_case_requires_in_list_in_every_partition() {
        let schema = schema();
        let case: Arc<dyn PhysicalExpr> = Arc::new(
            CaseExpr::try_new(
                Some(col("object", &schema).unwrap()),
                vec![
                    (lit(0u64), in_list("subject", &["a"])),
                    (lit(1u64), lit(true)),
                ],
                Some(lit(false)),
            )
            .unwrap(),
        );
        assert_eq!(in_list_conditions(&case, 20), vec![]);
    }

    fn struct_in_list(
        fields: Vec<Arc<dyn PhysicalExpr>>,
        rows: &[(&str, Option<&str>)],
    ) -> Arc<dyn PhysicalExpr> {
        let schema = schema();
        let struct_fields: Fields = (0..fields.len())
            .map(|i| Field::new(format!("c{i}"), DataType::Utf8, true))
            .collect();
        let return_field = Arc::new(Field::new(
            "struct",
            DataType::Struct(struct_fields.clone()),
            true,
        ));
        let struct_expr: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
            "struct",
            struct_func(),
            fields,
            return_field,
            Arc::new(ConfigOptions::default()),
        ));
        let c0: ArrayRef =
            Arc::new(StringArray::from_iter_values(rows.iter().map(|(a, _)| *a)));
        let c1: ArrayRef = Arc::new(StringArray::from_iter(rows.iter().map(|(_, b)| *b)));
        let struct_array: ArrayRef = Arc::new(StructArray::from(vec![
            (Arc::clone(&struct_fields[0]), c0),
            (Arc::clone(&struct_fields[1]), c1),
        ]));
        Arc::new(
            InListExpr::try_new_from_array(struct_expr, struct_array, false, &schema)
                .unwrap(),
        )
    }

    fn subject_object_in_list(rows: &[(&str, Option<&str>)]) -> Arc<dyn PhysicalExpr> {
        let schema = schema();
        struct_in_list(
            vec![
                col("subject", &schema).unwrap(),
                col("object", &schema).unwrap(),
            ],
            rows,
        )
    }

    #[test]
    fn extracts_in_list_from_struct() {
        let expr = subject_object_in_list(&[
            ("a", Some("x")),
            ("b", Some("x")),
            ("c", Some("y")),
        ]);
        assert_eq!(
            in_list_conditions(&expr, 20),
            vec![
                condition("subject", &["a", "b", "c"]),
                condition("object", &["x", "y"]),
            ]
        );
    }

    #[test]
    fn struct_in_list_ignores_non_columns_and_null_fields() {
        let with_null = subject_object_in_list(&[("a", Some("x")), ("b", None)]);
        assert_eq!(
            in_list_conditions(&with_null, 20),
            vec![condition("subject", &["a", "b"])]
        );

        let schema = schema();
        let with_literal = struct_in_list(
            vec![col("subject", &schema).unwrap(), lit("const")],
            &[("a", Some("const")), ("b", Some("const"))],
        );
        assert_eq!(
            in_list_conditions(&with_literal, 20),
            vec![condition("subject", &["a", "b"])]
        );
    }

    #[test]
    fn unions_struct_in_lists_of_partitioned_case() {
        let schema = schema();
        let case: Arc<dyn PhysicalExpr> = Arc::new(
            CaseExpr::try_new(
                Some(col("object", &schema).unwrap()),
                vec![
                    (
                        lit(0u64),
                        subject_object_in_list(&[("a", Some("x")), ("b", Some("x"))]),
                    ),
                    (lit(1u64), lit(false)),
                    (lit(2u64), subject_object_in_list(&[("c", Some("y"))])),
                ],
                Some(lit(false)),
            )
            .unwrap(),
        );
        assert_eq!(
            in_list_conditions(&case, 20),
            vec![
                condition("subject", &["a", "b", "c"]),
                condition("object", &["x", "y"]),
            ]
        );
    }
}
