//! Transfers filters to scans in other libraries.
//!
//! There are two formats:
//! - [`FilterFormat::Protobuf`] supports general expressions (via `datafusion-proto`), except for
//!   those that cannot be serialized (e.g., the hash table lookups of large hash joins).
//! - [`FilterFormat::Columns`] only contains what scans can use for pruning: IN lists and ranges
//!   as Arrow arrays. All other parts are dropped, so the filter is only a necessary condition.

use crate::data::FfiTypedArray;
use crate::ffi_object;
use crate::object::{FfiResult, export_future};
use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, StructArray, UInt64Array};
use arrow::compute::{concat, filter, take};
use arrow::datatypes::{Field, Fields, SchemaRef};
use async_ffi::FfiFuture;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{ScalarValue, exec_datafusion_err, plan_err};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr, CaseExpr, Column, DynamicFilterPhysicalExpr, InListExpr, Literal, lit,
};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{ScalarFunctionExpr, conjunction, split_conjunction};
use datafusion::physical_expr_common::physical_expr::{
    snapshot_generation, snapshot_physical_expr,
};
use datafusion::physical_plan::PhysicalExpr;
use datafusion_proto::physical_plan::DefaultPhysicalExtensionCodec;
use datafusion_proto::physical_plan::from_proto::parse_physical_expr;
use datafusion_proto::physical_plan::to_proto::serialize_physical_expr;
use datafusion_proto::protobuf::PhysicalExprNode;
use futures::FutureExt;
use futures::future::join_all;
use prost::Message;
use rdf_fusion_common::DFResult;
use stabby::vec::Vec as SVec;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

#[repr(u32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FilterFormat {
    Columns = 0,
    Protobuf = 1,
}

/// How a scan uses a filter.
#[repr(u32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FilterSupport {
    /// The scan ignores the filter.
    Unsupported = 0,
    /// The scan skips some rows that do not match.
    Pruning = 1,
    /// The scan returns only rows that match. The host does not evaluate the filter again.
    Exact = 2,
}

impl FilterSupport {
    pub fn from_u32(value: u32) -> Self {
        match value {
            2 => Self::Exact,
            1 => Self::Pruning,
            _ => Self::Unsupported,
        }
    }
}

/// A condition on one or multiple columns that all matching rows fulfill.
#[derive(Clone, Debug)]
pub enum ColumnFilter {
    /// `(columns) IN (values)`. The struct has one field per column. An empty list matches nothing.
    In {
        columns: Vec<usize>,
        values: StructArray,
    },
    /// `min <= column <= max`. Row 0 is the minimum and row 1 is the maximum. A null value is
    /// unbounded.
    Range { column: usize, min_max: ArrayRef },
}

/// A filter at one point in time.
#[derive(Clone, Debug)]
pub struct ColumnFilters {
    pub conditions: Vec<ColumnFilter>,
    /// Whether the conditions are equivalent to the original filter.
    pub exact: bool,
}

impl ColumnFilters {
    /// Extracts the conditions of `expr`, which refers to the columns of the scan.
    pub fn from_expr(expr: &Arc<dyn PhysicalExpr>) -> DFResult<Self> {
        let expr = snapshot_physical_expr(Arc::clone(expr))?;
        let mut result = Self {
            conditions: Vec::new(),
            exact: true,
        };
        for conjunct in split_conjunction(&expr) {
            result.add(conjunct)?;
        }
        result.merge_ranges()?;
        Ok(result)
    }

    fn add(&mut self, expr: &Arc<dyn PhysicalExpr>) -> DFResult<()> {
        if let Some(literal) = expr.downcast_ref::<Literal>() {
            match literal.value() {
                ScalarValue::Boolean(Some(true)) => {}
                _ => self.conditions.push(nothing()),
            }
            return Ok(());
        }
        if let Some(binary) = expr.downcast_ref::<BinaryExpr>()
            && let Some(column) = binary.left().downcast_ref::<Column>()
            && let Some(literal) = binary.right().downcast_ref::<Literal>()
        {
            let value = literal.value();
            if value.is_null() {
                // Comparisons with null never match.
                self.conditions.push(nothing());
                return Ok(());
            }
            let null = ScalarValue::try_from(value.data_type())?;
            let range = match binary.op() {
                Operator::GtEq => Some([value.clone(), null]),
                Operator::LtEq => Some([null, value.clone()]),
                Operator::Eq => Some([value.clone(), value.clone()]),
                // The bounds are inclusive, i.e., weaker than the filter.
                Operator::Gt => {
                    self.exact = false;
                    Some([value.clone(), null])
                }
                Operator::Lt => {
                    self.exact = false;
                    Some([null, value.clone()])
                }
                _ => None,
            };
            if let Some(range) = range {
                self.conditions.push(ColumnFilter::Range {
                    column: column.index(),
                    min_max: ScalarValue::iter_to_array(range)?,
                });
                return Ok(());
            }
        }
        if let Some(in_list) = expr.downcast_ref::<InListExpr>()
            && let Some(condition) = from_in_list(in_list)?
        {
            self.conditions.push(condition);
            return Ok(());
        }
        if let Some(case) = expr.downcast_ref::<CaseExpr>() {
            // A partitioned hash join: CASE hash % n WHEN 0 THEN <filter> ... ELSE false END.
            self.exact = false;
            self.conditions.extend(from_case(case)?);
            return Ok(());
        }
        self.exact = false;
        Ok(())
    }

    /// Merges `column >= min` and `column <= max` to one condition.
    fn merge_ranges(&mut self) -> DFResult<()> {
        let mut merged: Vec<ColumnFilter> = Vec::new();
        for condition in std::mem::take(&mut self.conditions) {
            if let ColumnFilter::Range { column, min_max } = &condition {
                let position = merged.iter().position(|other| {
                    matches!(other, ColumnFilter::Range { column: c, min_max: other }
                        if c == column
                            && !(0..2).any(|row| other.is_valid(row) && min_max.is_valid(row)))
                });
                if let Some(position) = position
                    && let ColumnFilter::Range { min_max: other, .. } = &merged[position]
                {
                    let pick =
                        |row: usize| if other.is_valid(row) { row } else { row + 2 };
                    let all = concat(&[other, min_max])?;
                    let indices = UInt64Array::from(vec![pick(0) as u64, pick(1) as u64]);
                    merged[position] = ColumnFilter::Range {
                        column: *column,
                        min_max: take(&all, &indices, None)?,
                    };
                    continue;
                }
            }
            merged.push(condition);
        }
        self.conditions = merged;
        Ok(())
    }

    /// Creates an expression on the columns of `schema`.
    pub fn to_expr(&self, schema: &SchemaRef) -> DFResult<Arc<dyn PhysicalExpr>> {
        let column = |idx: usize| -> DFResult<Arc<dyn PhysicalExpr>> {
            let field = schema
                .fields()
                .get(idx)
                .ok_or_else(|| exec_datafusion_err!("Unknown column {idx}"))?;
            Ok(Arc::new(Column::new(field.name(), idx)))
        };
        let mut exprs: Vec<Arc<dyn PhysicalExpr>> = Vec::new();
        for condition in &self.conditions {
            match condition {
                ColumnFilter::In { values, .. } if values.is_empty() => {
                    exprs.push(lit(false));
                }
                ColumnFilter::In { columns, values } if columns.len() == 1 => {
                    exprs.push(Arc::new(InListExpr::try_new_from_array(
                        column(columns[0])?,
                        Arc::clone(values.column(0)),
                        false,
                        schema,
                    )?));
                }
                ColumnFilter::In { columns, values } => {
                    // Struct IN lists use the same representation as DataFusion's hash join.
                    let args = columns
                        .iter()
                        .map(|idx| column(*idx))
                        .collect::<DFResult<Vec<_>>>()?;
                    let fields: Fields = (0..columns.len())
                        .map(|i| {
                            Field::new(
                                format!("c{i}"),
                                values.column(i).data_type().clone(),
                                true,
                            )
                        })
                        .collect();
                    let values = StructArray::try_new(
                        fields.clone(),
                        values.columns().to_vec(),
                        values.nulls().cloned(),
                    )?;
                    let row: Arc<dyn PhysicalExpr> =
                        Arc::new(ScalarFunctionExpr::try_new(
                            datafusion::functions::core::r#struct(),
                            args,
                            schema,
                            Arc::new(Default::default()),
                        )?);
                    exprs.push(Arc::new(InListExpr::try_new_from_array(
                        row,
                        Arc::new(values),
                        false,
                        schema,
                    )?));
                }
                ColumnFilter::Range {
                    column: idx,
                    min_max,
                } => {
                    for (row, op) in [(0, Operator::GtEq), (1, Operator::LtEq)] {
                        if min_max.is_valid(row) {
                            let value = ScalarValue::try_from_array(min_max, row)?;
                            exprs.push(Arc::new(BinaryExpr::new(
                                column(*idx)?,
                                op,
                                Arc::new(Literal::new(value)),
                            )));
                        }
                    }
                }
            }
        }
        Ok(conjunction(exprs))
    }

    /// The number of bytes of all values.
    pub fn size(&self) -> usize {
        self.conditions
            .iter()
            .map(|condition| match condition {
                ColumnFilter::In { values, .. } => values.get_array_memory_size(),
                ColumnFilter::Range { min_max, .. } => min_max.get_array_memory_size(),
            })
            .sum()
    }
}

/// A condition that matches no row.
fn nothing() -> ColumnFilter {
    ColumnFilter::In {
        columns: Vec::new(),
        values: StructArray::new_empty_fields(0, None),
    }
}

fn from_in_list(in_list: &InListExpr) -> DFResult<Option<ColumnFilter>> {
    if in_list.negated() {
        return Ok(None);
    }
    let Some(values) = in_list
        .list()
        .iter()
        .map(|value| Some(value.downcast_ref::<Literal>()?.value().clone()))
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    if values.is_empty() {
        return Ok(Some(nothing()));
    }
    let array = ScalarValue::iter_to_array(values)?;
    // A null value never matches.
    let array = filter(
        &array,
        &BooleanArray::from_iter((0..array.len()).map(|row| Some(array.is_valid(row)))),
    )?;

    if let Some(column) = in_list.expr().downcast_ref::<Column>() {
        let field = Field::new("c0", array.data_type().clone(), true);
        return Ok(Some(ColumnFilter::In {
            columns: vec![column.index()],
            values: StructArray::try_new(vec![field].into(), vec![array], None)?,
        }));
    }
    if let Some(function) = in_list.expr().downcast_ref::<ScalarFunctionExpr>()
        && function.fun().name() == "struct"
        && let Some(columns) = function
            .args()
            .iter()
            .map(|arg| Some(arg.downcast_ref::<Column>()?.index()))
            .collect::<Option<Vec<_>>>()
    {
        return Ok(Some(ColumnFilter::In {
            columns,
            values: array.as_struct().clone(),
        }));
    }
    Ok(None)
}

/// Creates the union of the IN lists of all partitions. The result is weaker than the filter.
fn from_case(case: &CaseExpr) -> DFResult<Vec<ColumnFilter>> {
    let mut branches = Vec::new();
    for branch in case
        .when_then_expr()
        .iter()
        .map(|(_, then)| then)
        .chain(case.else_expr())
    {
        let filters = ColumnFilters::from_expr(branch)?;
        let is_empty = filters.conditions.iter().any(
            |condition| matches!(condition, ColumnFilter::In { values, .. } if values.is_empty()),
        );
        if !is_empty {
            branches.push(filters.conditions);
        }
    }
    let Some((first, rest)) = branches.split_first() else {
        return Ok(vec![nothing()]);
    };

    let mut result = Vec::new();
    for condition in first {
        let ColumnFilter::In { columns, values } = condition else {
            continue;
        };
        let mut arrays: Vec<&dyn Array> = vec![values];
        for branch in rest {
            let other = branch.iter().find_map(|other| match other {
                ColumnFilter::In {
                    columns: other,
                    values,
                } if other == columns => Some(values),
                _ => None,
            });
            match other {
                Some(values) => arrays.push(values),
                None => break,
            }
        }
        if arrays.len() == branches.len() {
            result.push(ColumnFilter::In {
                columns: columns.clone(),
                values: concat(&arrays)?.as_struct().clone(),
            });
        }
    }
    Ok(result)
}

//
// FFI
//

#[repr(C)]
#[derive(Debug)]
pub struct FfiColumnFilter {
    /// 0: IN list, 1: range.
    kind: u32,
    columns: SVec<u32>,
    values: FfiTypedArray,
    /// A struct array without fields has no length in some implementations.
    is_empty: bool,
}

#[repr(C, u8)]
#[derive(Debug)]
pub enum FfiFilterSnapshot {
    Columns {
        conditions: SVec<FfiColumnFilter>,
        exact: bool,
    },
    Protobuf(SVec<u8>),
}

impl FfiFilterSnapshot {
    pub fn try_new(expr: &Arc<dyn PhysicalExpr>, format: FilterFormat) -> DFResult<Self> {
        match format {
            FilterFormat::Protobuf => {
                let expr = snapshot_physical_expr(Arc::clone(expr))?;
                let node =
                    serialize_physical_expr(&expr, &DefaultPhysicalExtensionCodec {})?;
                Ok(Self::Protobuf(node.encode_to_vec().as_slice().into()))
            }
            FilterFormat::Columns => Self::from_columns(&ColumnFilters::from_expr(expr)?),
        }
    }

    pub fn from_columns(filters: &ColumnFilters) -> DFResult<Self> {
        let conditions = filters
            .conditions
            .iter()
            .map(|condition| {
                let (kind, columns, values): (_, &[usize], ArrayRef) = match condition {
                    ColumnFilter::In { columns, values } => {
                        (0, columns, Arc::new(values.clone()))
                    }
                    ColumnFilter::Range { column, min_max } => {
                        (1, std::slice::from_ref(column), Arc::clone(min_max))
                    }
                };
                Ok(FfiColumnFilter {
                    kind,
                    columns: columns.iter().map(|idx| *idx as u32).collect(),
                    is_empty: values.is_empty(),
                    values: FfiTypedArray::try_new(&values)?,
                })
            })
            .collect::<DFResult<SVec<_>>>()?;
        Ok(Self::Columns {
            conditions,
            exact: filters.exact,
        })
    }

    pub fn into_columns(self) -> DFResult<Option<ColumnFilters>> {
        let Self::Columns { conditions, exact } = self else {
            return Ok(None);
        };
        let conditions = conditions
            .into_iter()
            .map(|condition| {
                let columns = condition
                    .columns
                    .iter()
                    .map(|idx| *idx as usize)
                    .collect::<Vec<_>>();
                if condition.kind == 0 && condition.is_empty {
                    return Ok(nothing());
                }
                let values = condition.values.into_array()?;
                match condition.kind {
                    0 => Ok(ColumnFilter::In {
                        columns,
                        values: values.as_struct().clone(),
                    }),
                    1 => Ok(ColumnFilter::Range {
                        column: columns[0],
                        min_max: values,
                    }),
                    kind => plan_err!("Unknown kind of column filter: {kind}"),
                }
            })
            .collect::<DFResult<Vec<_>>>()?;
        Ok(Some(ColumnFilters { conditions, exact }))
    }

    pub fn into_expr(self, schema: &SchemaRef) -> DFResult<Arc<dyn PhysicalExpr>> {
        match self {
            Self::Protobuf(bytes) => {
                let node = PhysicalExprNode::decode(bytes.as_slice())
                    .map_err(|error| exec_datafusion_err!("Invalid filter: {error}"))?;
                parse_physical_expr(
                    &node,
                    &task_context_with_struct(),
                    schema,
                    &DefaultPhysicalExtensionCodec {},
                )
            }
            columns => columns
                .into_columns()?
                .expect("Has the column format")
                .to_expr(schema),
        }
    }
}

/// Decoding `struct(a, b) IN (..)` requires the function `struct`.
fn task_context_with_struct() -> TaskContext {
    let function = datafusion::functions::core::r#struct();
    TaskContext::new(
        None,
        String::new(),
        Default::default(),
        [(function.name().to_owned(), function)].into(),
        Default::default(),
        Default::default(),
        Default::default(),
        Default::default(),
    )
}

/// A filter whose value may change while the scan is running.
#[derive(Debug)]
pub struct LiveFilter {
    expr: Arc<dyn PhysicalExpr>,
    dynamic_filters: Vec<Arc<dyn PhysicalExpr>>,
    format: FilterFormat,
    /// The number of fetched snapshots, for measurements.
    pub snapshots: AtomicU64,
}

impl LiveFilter {
    pub fn new(expr: Arc<dyn PhysicalExpr>, format: FilterFormat) -> Self {
        let dynamic_filters = find_dynamic_filters(&expr);
        Self {
            expr,
            dynamic_filters,
            format,
            snapshots: AtomicU64::new(0),
        }
    }

    /// The filter for a scan in the same library, which can use it directly.
    pub fn as_local(&self) -> ScanFilter {
        ScanFilter {
            expr: Arc::clone(&self.expr),
            live: None,
        }
    }

    pub fn is_dynamic(&self) -> bool {
        !self.dynamic_filters.is_empty()
    }

    pub fn is_complete(&self) -> bool {
        self.iter()
            .all(|filter| filter.wait_complete().now_or_never().is_some())
    }

    pub async fn wait_complete(&self) {
        join_all(self.iter().map(|filter| filter.wait_complete())).await;
    }

    fn iter(&self) -> impl Iterator<Item = &DynamicFilterPhysicalExpr> {
        self.dynamic_filters
            .iter()
            .filter_map(|filter| filter.downcast_ref())
    }
}

pub fn find_dynamic_filters(expr: &Arc<dyn PhysicalExpr>) -> Vec<Arc<dyn PhysicalExpr>> {
    let mut result = Vec::new();
    let _ = expr.apply(|expr| {
        if expr.is::<DynamicFilterPhysicalExpr>() {
            result.push(Arc::clone(expr));
            return Ok(TreeNodeRecursion::Jump);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    result
}

ffi_object! {
    /// A handle to a [`LiveFilter`] of the host.
    FfiLiveFilter for Arc<LiveFilter> {
        /// Changes whenever the filter changes. Must be cheap, as it is called for each batch.
        fn generation(this) -> u64 {
            // Completing a filter does not change its generation.
            snapshot_generation(&this.expr) << 1 | u64::from(this.is_complete())
        }
        fn snapshot(this) -> FfiResult<FfiFilterSnapshot> {
            this.snapshots.fetch_add(1, Ordering::Relaxed);
            FfiFilterSnapshot::try_new(&this.expr, this.format).into()
        }
        /// Waits until the filter does not change anymore.
        fn wait_complete(this) -> FfiFuture<FfiResult<()>> {
            let this = Arc::clone(this);
            export_future(async move {
                this.wait_complete().await;
                Ok(())
            })
        }
    }
}

/// A filter for [`Scan::bind`](crate::scan::Scan::bind).
#[repr(C)]
#[derive(Debug)]
pub struct FfiScanFilter {
    pub snapshot: FfiFilterSnapshot,
    /// The columns that the filter may use, now or later.
    pub columns: SVec<u32>,
    /// Whether the filter comes from another operator (e.g., a hash join), even if it does not change
    /// anymore. Scans use such filters more often, as the values are only known at runtime.
    pub is_dynamic: bool,
    /// Only set if the filter may still change.
    pub live: crate::data::FfiOption<FfiLiveFilter>,
}

impl FfiScanFilter {
    /// `live` determines whether the extension can observe later changes of the filter.
    pub fn try_new(filter: &Arc<LiveFilter>, live: bool) -> DFResult<Self> {
        let mut columns = collect_columns(&filter.expr)
            .into_iter()
            .map(|column| column.index() as u32)
            .collect::<Vec<_>>();
        columns.sort_unstable();
        // The order matters: the filter may be completed after the snapshot, but not before.
        let live = (live && !filter.is_complete())
            .then(|| FfiLiveFilter::new(Arc::clone(filter)));
        Ok(Self {
            snapshot: FfiFilterSnapshot::try_new(&filter.expr, filter.format)?,
            columns: columns.into_iter().collect(),
            is_dynamic: filter.is_dynamic(),
            live: live.into(),
        })
    }

    pub fn import(self, schema: &SchemaRef) -> DFResult<ScanFilter> {
        let Self {
            snapshot,
            columns,
            is_dynamic,
            live,
        } = self;
        let expr = snapshot.into_expr(schema)?;
        if !is_dynamic {
            return Ok(ScanFilter { expr, live: None });
        }
        let children = columns
            .iter()
            .map(|idx| {
                let idx = *idx as usize;
                Arc::new(Column::new(schema.field(idx).name(), idx)) as _
            })
            .collect();
        let mirror = Arc::new(DynamicFilterPhysicalExpr::new(children, expr));
        let Some(live) = Option::<FfiLiveFilter>::from(live) else {
            mirror.mark_complete();
            return Ok(ScanFilter {
                expr: mirror,
                live: None,
            });
        };
        Ok(ScanFilter {
            expr: Arc::clone(&mirror) as _,
            live: Some(Arc::new(FilterMirror {
                live,
                schema: Arc::clone(schema),
                mirror,
                // The first refresh always fetches a snapshot, as the filter may have changed
                // since the first snapshot.
                generation: Mutex::new(None),
            })),
        })
    }
}

/// The filter as the extension sees it.
#[derive(Clone, Debug)]
pub struct ScanFilter {
    /// Contains a [`DynamicFilterPhysicalExpr`] if the filter may change, such that scans that
    /// support the dynamic filters of DataFusion work without any changes.
    pub expr: Arc<dyn PhysicalExpr>,
    pub live: Option<Arc<FilterMirror>>,
}

/// Keeps a local [`DynamicFilterPhysicalExpr`] in sync with a filter of the host.
#[derive(Debug)]
pub struct FilterMirror {
    live: FfiLiveFilter,
    schema: SchemaRef,
    mirror: Arc<DynamicFilterPhysicalExpr>,
    generation: Mutex<Option<u64>>,
}

impl FilterMirror {
    /// Fetches a new snapshot if the filter has changed. Costs one call and one atomic load
    /// otherwise. Errors are ignored: an outdated filter is still correct.
    pub fn refresh(&self) {
        let generation = unsafe { (self.live.generation)(&self.live) };
        // Another partition that is updating the filter does not have to be awaited.
        let Ok(mut last) = self.generation.try_lock() else {
            return;
        };
        if *last == Some(generation) {
            return;
        }
        let snapshot = unsafe { (self.live.snapshot)(&self.live) }
            .into_result()
            .and_then(|snapshot| snapshot.into_expr(&self.schema));
        if let Ok(expr) = snapshot
            && self.mirror.update(expr).is_ok()
        {
            *last = Some(generation);
            if generation & 1 == 1 {
                self.mirror.mark_complete();
            }
        }
    }

    /// Waits until the filter of the host is complete.
    ///
    /// Only the first poll of a probe side is guaranteed to happen after the filter has been
    /// completed. Waiting for a filter that depends on the scan itself (e.g., of a TopK) is a
    /// deadlock, so scans must not wait without a timeout.
    pub async fn wait_complete(&self) -> DFResult<()> {
        let future = unsafe { (self.live.wait_complete)(&self.live) };
        future.await.into_result()?;
        self.refresh();
        Ok(())
    }
}
