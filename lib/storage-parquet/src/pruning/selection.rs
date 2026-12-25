//! Pruning for conjunctions of simple constraints on columns, which are the filters of most quad
//! patterns and of the lookups of `QuadTableSwitch`:
//! - `column = literal` and `column IS NULL`,
//! - `column IN (literals)` and disjunctions of equalities on the same column, and
//! - comparisons with literals (`<`, `<=`, `>`, `>=`).
//!
//! DataFusion's pruning evaluates a [`PruningPredicate`](datafusion::physical_optimizer::pruning::PruningPredicate)
//! against Arrow arrays built from the statistics of *every* row group and page. For the
//! selective lookups that are typical for RDF (e.g., a bound subject in `GSPO`), almost all of
//! this work is wasted: the matching rows are a small, contiguous range of a sorted file.
//!
//! [`SimpleFilter`] extracts these conjuncts from a filter. For a file that is sorted as a whole,
//! a [`SortedRowSelection`] then
//! 1. uses a binary search on the sort order prefix that is bound by the filter to find the row
//!    groups and the rows (via the page index) that may match,
//! 2. checks the bounds of each constrained column directly (without building Arrow arrays) for
//!    the remaining row groups and pages, which also covers constrained columns outside the sort
//!    order prefix, and
//! 3. optionally decodes the pages at the edges of the matching rows to select them exactly (see
//!    [`RowGroupEdges`]).
//!
//! An `IN` list in the prefix splits the search into one search per value. As the values are
//! sorted, each search starts where the previous one ended. A range ends the prefix, as the
//! columns after it are not sorted across the range.
//!
//! # Sort order
//!
//! The binary search over row groups and pages assumes that the file is sorted as a whole, not
//! only within each row group (which is all that the Parquet specification guarantees for
//! `sorting_columns`). This module does not know which files are sorted. The caller provides the
//! sort columns and must guarantee that the file is sorted by them (see
//! [`SortedRowSelection::new_unchecked`]). Only ascending columns with nulls first are
//! supported. Files without such a guarantee are pruned with DataFusion's pruning (see
//! [`SortedTablePruner`](super::SortedTablePruner)).
//!
//! # Null handling and constant columns
//!
//! `NULL` is the smallest value (nulls first). The statistics exclude nulls from the minimum and
//! maximum. Hence, the lower bound of a container with nulls is `NULL`. Patterns on the default
//! graph filter for `graph IS NULL`, which is a constraint like `graph = NULL`. If all quads of a
//! file are in the default graph, this conjunct is removed from the scan's filter. To still allow
//! a binary search, an unconstrained leading sort column that has the same value (or is null) in
//! every row of the file is treated as if it was constrained to that value.

use crate::page_selection::selected_ranges;
use datafusion::arrow::array::{ArrayRef, AsArray};
use datafusion::arrow::compute::{CastOptions, cast_with_options};
use datafusion::arrow::datatypes::{
    DataType, Int32Type, Int64Type, Schema, UInt32Type, UInt64Type,
};
use datafusion::common::stats::Precision;
use datafusion::common::{ScalarValue, Statistics};
use datafusion::datasource::physical_plan::parquet::{ParquetAccessPlan, RowGroupAccess};
use datafusion::logical_expr::utils::{
    conjunction, split_binary, split_conjunction, split_conjunction_owned,
};
use datafusion::logical_expr::{BinaryExpr, Expr, Operator, expr::InList};
use datafusion::parquet::arrow::arrow_reader::RowSelection;
use datafusion::parquet::arrow::parquet_column;
use datafusion::parquet::basic::{ColumnOrder, SortOrder, Type as PhysicalType};
use datafusion::parquet::file::metadata::{ParquetMetaData, RowGroupMetaData};
use datafusion::parquet::file::page_index::column_index::ColumnIndexMetaData;
use datafusion::parquet::file::page_index::offset_index::PageLocation;
use datafusion::parquet::file::statistics::Statistics as ParquetStatistics;
use std::cell::Cell;
use std::cmp::Ordering;
use std::collections::HashSet;
use std::ops::Range;

/// The constraint of a column. The literals are not null and have the type of the column.
#[derive(Debug, Clone, PartialEq)]
enum Constraint {
    /// `column IS NULL`
    IsNull,
    /// `column IN (values)` or `column = value`. The values are not empty.
    In(Vec<ScalarValue>),
    /// `lower <(=) column <(=) upper`, where the flag marks an inclusive bound. At least one bound
    /// is set.
    Range {
        lower: Option<(ScalarValue, bool)>,
        upper: Option<(ScalarValue, bool)>,
    },
}

impl Constraint {
    /// Combines two constraints on the same column. Returns [`None`] if the result cannot be
    /// represented.
    fn and(&self, other: &Self) -> Option<Self> {
        match (self, other) {
            (Self::In(values), Self::In(other)) => {
                let other = other.iter().collect::<HashSet<_>>();
                let values = values
                    .iter()
                    .filter(|value| other.contains(value))
                    .cloned()
                    .collect::<Vec<_>>();
                (!values.is_empty()).then_some(Self::In(values))
            }
            (
                Self::Range {
                    lower: Some(lower),
                    upper: None,
                },
                Self::Range {
                    lower: None,
                    upper: Some(upper),
                },
            )
            | (
                Self::Range {
                    lower: None,
                    upper: Some(upper),
                },
                Self::Range {
                    lower: Some(lower),
                    upper: None,
                },
            ) => Some(Self::Range {
                lower: Some(lower.clone()),
                upper: Some(upper.clone()),
            }),
            _ => None,
        }
    }

    /// Converts the constraint into a [`Target`] for a column of the given `kind`.
    fn resolve(&self, kind: ValueKind) -> Option<Target<'_>> {
        fn endpoint(
            kind: ValueKind,
            (value, inclusive): &(ScalarValue, bool),
        ) -> Option<Endpoint<'_>> {
            Some(Endpoint {
                bound: Bound::Value(kind.value_of(value)?),
                inclusive: *inclusive,
            })
        }
        Some(match self {
            Self::IsNull => Target::Null,
            Self::In(values) => {
                let mut values = values
                    .iter()
                    .map(|value| kind.value_of(value))
                    .collect::<Option<Vec<_>>>()?;
                values.sort_unstable_by(Value::cmp);
                values.dedup();
                Target::In(values)
            }
            Self::Range { lower, upper } => Target::Range {
                lower: match lower {
                    Some(lower) => endpoint(kind, lower)?,
                    // Larger than `NULL`, i.e., any value.
                    None => Endpoint {
                        bound: Bound::Null,
                        inclusive: false,
                    },
                },
                upper: match upper {
                    Some(upper) => endpoint(kind, upper)?,
                    None => Endpoint::at(Bound::Max),
                },
            },
        })
    }
}

/// A constraint on a column of the quad table.
#[derive(Debug, Clone)]
struct ColumnConstraint {
    column: String,
    /// The index of the column in the (Arrow) schema of the scan.
    index: usize,
    constraint: Constraint,
    /// Whether `constraint` represents all conjuncts on the column. Only then, the conjuncts can
    /// be removed from the filter if pruning proves the constraint (see
    /// [`SimpleFilter::remove_proven`]).
    complete: bool,
}

/// The conjuncts of a filter that are simple constraints on a column (see the module
/// documentation).
#[derive(Debug, Clone)]
pub struct SimpleFilter {
    /// At most one constraint per column.
    constraints: Vec<ColumnConstraint>,
    /// Whether the filter has conjuncts that are not represented by `constraints`. If so, the
    /// result of the pruning must be refined with DataFusion's pruning.
    has_residual: bool,
}

impl SimpleFilter {
    /// Extracts the simple conjuncts of `filter`. Returns [`None`] if there is none.
    pub fn try_new(filter: &Expr, schema: &Schema) -> Option<Self> {
        let mut constraints: Vec<ColumnConstraint> = Vec::new();
        let mut has_residual = false;
        for conjunct in split_conjunction(filter) {
            let Some((column, constraint)) = simple_constraint(conjunct, schema) else {
                has_residual = true;
                continue;
            };
            if let Some(existing) = constraints.iter_mut().find(|c| c.column == column) {
                // E.g., `a >= 1 AND a <= 2`.
                match existing.constraint.and(&constraint) {
                    Some(combined) => existing.constraint = combined,
                    None => {
                        existing.complete = false;
                        has_residual = true;
                    }
                }
                continue;
            }
            let Ok(index) = schema.index_of(&column) else {
                has_residual = true;
                continue;
            };
            constraints.push(ColumnConstraint {
                column,
                index,
                constraint,
                complete: true,
            });
        }
        (!constraints.is_empty()).then_some(Self {
            constraints,
            has_residual,
        })
    }

    /// Removes the conjuncts on the `proven` columns from `filter` (from which this filter was
    /// created). Returns [`None`] if no conjunct remains.
    pub fn remove_proven(
        filter: Expr,
        schema: &Schema,
        proven: &HashSet<String>,
    ) -> Option<Expr> {
        conjunction(
            split_conjunction_owned(filter)
                .into_iter()
                .filter(|conjunct| {
                    simple_constraint(conjunct, schema)
                        .is_none_or(|(column, _)| !proven.contains(&column))
                }),
        )
    }

    /// Returns true if the filter has conjuncts that are not handled by this filter.
    pub fn has_residual(&self) -> bool {
        self.has_residual
    }

    /// Returns the values that a column must have for the filter to match (for pruning with Bloom
    /// filters).
    pub fn literal_guarantees(&self) -> Vec<(String, HashSet<ScalarValue>)> {
        self.constraints
            .iter()
            .filter_map(|c| match &c.constraint {
                Constraint::In(values) => {
                    Some((c.column.clone(), values.iter().cloned().collect()))
                }
                Constraint::IsNull | Constraint::Range { .. } => None,
            })
            .collect()
    }

    /// Restricts the `access_plan` to the row groups and pages of a file that may contain matching
    /// rows, according to the bounds of each constrained column.
    ///
    /// Unlike [`SortedRowSelection`], this does not require that the file is sorted. Only the
    /// pages that the `access_plan` selects are checked. As the values of an `IN` list are sorted,
    /// the costs hardly depend on their number.
    pub(crate) fn prune_pages(
        &self,
        meta: &ParquetMetaData,
        schema: &Schema,
        access_plan: &mut ParquetAccessPlan,
    ) {
        let constraints = self.resolve(meta, schema);
        for rg in access_plan.row_group_indexes() {
            let row_group = meta.row_group(rg);
            let num_rows = usize::try_from(row_group.num_rows()).unwrap_or(0);
            if !constraints.iter().all(|c| {
                ColumnBounds::of_chunk(row_group, c.parquet_idx, c.kind)
                    .may_contain(&c.target)
            }) {
                access_plan.skip(rg);
                continue;
            }
            let Some(pages) = PageLookup::try_new(meta, rg) else {
                continue;
            };
            #[expect(clippy::single_range_in_vec_init)]
            let mut ranges = match &access_plan.inner()[rg] {
                RowGroupAccess::Selection(selection) => selected_ranges(selection),
                RowGroupAccess::Scan | RowGroupAccess::Skip => vec![0..num_rows],
            };
            for c in &constraints {
                if let Some(matching) = pages.matching_rows(c, &ranges, num_rows) {
                    ranges = intersect(&ranges, &matching);
                }
            }
            restrict_row_group(access_plan, rg, num_rows, ranges);
        }
    }

    /// Resolves the constraints against the Parquet schema of a file. Constraints on columns whose
    /// statistics cannot be compared are omitted.
    fn resolve<'a>(
        &'a self,
        meta: &ParquetMetaData,
        schema: &Schema,
    ) -> Vec<ResolvedConstraint<'a>> {
        let parquet_schema = meta.file_metadata().schema_descr();
        self.constraints
            .iter()
            .filter_map(|c| {
                let (parquet_idx, _) = parquet_column(parquet_schema, schema, &c.column)?;
                let kind = ValueKind::try_new(meta, parquet_idx)?;
                Some(ResolvedConstraint {
                    parquet_idx,
                    kind,
                    target: c.constraint.resolve(kind)?,
                    provable: c.complete.then_some(c.column.as_str()),
                })
            })
            .collect()
    }

    /// Returns whether a file with the given `statistics` may contain matching rows.
    ///
    /// Like `FileBoundStatistics` in `pruner`, inexact bounds are used as well, as they are bounds
    /// of the actual values.
    pub fn file_may_match(&self, statistics: &Statistics) -> bool {
        self.constraints.iter().all(|c| {
            let Some(column) = statistics.column_statistics.get(c.index) else {
                return true;
            };
            let all_null = match (statistics.num_rows, column.null_count) {
                (Precision::Exact(rows), Precision::Exact(nulls)) => nulls == rows,
                _ => false,
            };
            // Whether the maximum is at least `value` (or larger if not `inclusive`).
            let max_reaches = |value: &ScalarValue, inclusive: bool| {
                column.max_value.get_value().is_none_or(|max| {
                    max.partial_cmp(value).is_none_or(|o| {
                        o == Ordering::Greater || (inclusive && o == Ordering::Equal)
                    })
                })
            };
            // Whether the minimum is at most `value` (or smaller if not `inclusive`).
            let min_reaches = |value: &ScalarValue, inclusive: bool| {
                column.min_value.get_value().is_none_or(|min| {
                    min.partial_cmp(value).is_none_or(|o| {
                        o == Ordering::Less || (inclusive && o == Ordering::Equal)
                    })
                })
            };
            match &c.constraint {
                Constraint::IsNull => column.null_count != Precision::Exact(0),
                Constraint::In(values) => {
                    !all_null
                        && values
                            .iter()
                            .any(|v| max_reaches(v, true) && min_reaches(v, true))
                }
                Constraint::Range { lower, upper } => {
                    !all_null
                        && lower.as_ref().is_none_or(|(v, i)| max_reaches(v, *i))
                        && upper.as_ref().is_none_or(|(v, i)| min_reaches(v, *i))
                }
            }
        })
    }
}

/// Returns the column and its constraint if `expr` is a simple constraint (see the module
/// documentation). The literals are cast to the type of the column.
fn simple_constraint(expr: &Expr, schema: &Schema) -> Option<(String, Constraint)> {
    match expr {
        Expr::IsNull(inner) => match inner.as_ref() {
            Expr::Column(column) => Some((column.name.clone(), Constraint::IsNull)),
            _ => None,
        },
        Expr::BinaryExpr(BinaryExpr {
            op: Operator::Or, ..
        }) => {
            // A disjunction of equalities (or `IN` lists) on the same column.
            let mut column = None;
            let mut values = Vec::new();
            for disjunct in split_binary(expr, Operator::Or) {
                let (name, Constraint::In(disjunct_values)) =
                    simple_constraint(disjunct, schema)?
                else {
                    return None;
                };
                if column.get_or_insert_with(|| name.clone()) != &name {
                    return None;
                }
                values.extend(disjunct_values);
            }
            Some((column?, Constraint::In(values)))
        }
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
            let (column, value, op) = match (left.as_ref(), right.as_ref()) {
                (Expr::Column(column), Expr::Literal(value, _)) => (column, value, *op),
                (Expr::Literal(value, _), Expr::Column(column)) => {
                    (column, value, op.swap()?)
                }
                _ => return None,
            };
            let value = cast_literal(value, schema, &column.name)?;
            let constraint = match op {
                Operator::Eq => Constraint::In(vec![value]),
                Operator::Lt => Constraint::Range {
                    lower: None,
                    upper: Some((value, false)),
                },
                Operator::LtEq => Constraint::Range {
                    lower: None,
                    upper: Some((value, true)),
                },
                Operator::Gt => Constraint::Range {
                    lower: Some((value, false)),
                    upper: None,
                },
                Operator::GtEq => Constraint::Range {
                    lower: Some((value, true)),
                    upper: None,
                },
                _ => return None,
            };
            Some((column.name.clone(), constraint))
        }
        Expr::InList(InList {
            expr,
            list,
            negated: false,
        }) => {
            let Expr::Column(column) = expr.as_ref() else {
                return None;
            };
            let mut values = Vec::with_capacity(list.len());
            for item in list {
                let Expr::Literal(value, _) = item else {
                    return None;
                };
                // A null never matches.
                if !value.is_null() {
                    values.push(cast_literal(value, schema, &column.name)?);
                }
            }
            (!values.is_empty()).then(|| (column.name.clone(), Constraint::In(values)))
        }
        _ => None,
    }
}

/// Casts a non-null literal to the type of the column. Only lossless casts (e.g., Utf8 to
/// Utf8View) are allowed.
fn cast_literal(
    value: &ScalarValue,
    schema: &Schema,
    column: &str,
) -> Option<ScalarValue> {
    if value.is_null() {
        return None;
    }
    let data_type = schema.field_with_name(column).ok()?.data_type();
    if value.data_type() == *data_type {
        return Some(value.clone());
    }
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    let array = value.to_array().ok()?;
    let cast = cast_with_options(&array, data_type, &options).ok()?;
    let back = cast_with_options(&cast, &value.data_type(), &options).ok()?;
    (ScalarValue::try_from_array(&back, 0).ok()? == *value)
        .then(|| ScalarValue::try_from_array(&cast, 0).ok())
        .flatten()
}

/// How the values of a Parquet column are compared.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ValueKind {
    /// Unsigned byte-wise comparison (e.g., strings).
    Bytes,
    /// Signed integers.
    Int,
    /// Unsigned integers.
    UInt,
}

impl ValueKind {
    /// Returns how the statistics of the column are ordered, if they are supported.
    fn try_new(meta: &ParquetMetaData, parquet_idx: usize) -> Option<Self> {
        let ColumnOrder::TYPE_DEFINED_ORDER(order) =
            meta.file_metadata().column_order(parquet_idx)
        else {
            return None;
        };
        let physical_type = meta.file_metadata().schema_descr().column(parquet_idx);
        match (physical_type.physical_type(), order) {
            (
                PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY,
                SortOrder::UNSIGNED,
            ) => Some(Self::Bytes),
            (PhysicalType::INT32 | PhysicalType::INT64, SortOrder::SIGNED) => {
                Some(Self::Int)
            }
            (PhysicalType::INT32 | PhysicalType::INT64, SortOrder::UNSIGNED) => {
                Some(Self::UInt)
            }
            _ => None,
        }
    }

    /// Converts an `INT32` value of the Parquet statistics into a [`Value`] of this kind.
    fn of_i32<'a>(self, value: i32) -> Value<'a> {
        match self {
            Self::UInt => Value::UInt(u64::from(value.cast_unsigned())),
            _ => Value::Int(i64::from(value)),
        }
    }

    /// Converts an `INT64` value of the Parquet statistics into a [`Value`] of this kind.
    fn of_i64<'a>(self, value: i64) -> Value<'a> {
        match self {
            Self::UInt => Value::UInt(value.cast_unsigned()),
            _ => Value::Int(value),
        }
    }

    /// Converts the literal into a [`Value`] of this kind.
    fn value_of<'a>(&self, value: &'a ScalarValue) -> Option<Value<'a>> {
        match (self, value) {
            (
                Self::Bytes,
                ScalarValue::Utf8(Some(v))
                | ScalarValue::Utf8View(Some(v))
                | ScalarValue::LargeUtf8(Some(v)),
            ) => Some(Value::Bytes(v.as_bytes())),
            (
                Self::Bytes,
                ScalarValue::Binary(Some(v))
                | ScalarValue::BinaryView(Some(v))
                | ScalarValue::LargeBinary(Some(v))
                | ScalarValue::FixedSizeBinary(_, Some(v)),
            ) => Some(Value::Bytes(v)),
            (Self::Int, ScalarValue::Int8(Some(v))) => Some(Value::Int(i64::from(*v))),
            (Self::Int, ScalarValue::Int16(Some(v))) => Some(Value::Int(i64::from(*v))),
            (Self::Int, ScalarValue::Int32(Some(v))) => Some(Value::Int(i64::from(*v))),
            (Self::Int, ScalarValue::Int64(Some(v))) => Some(Value::Int(*v)),
            (Self::UInt, ScalarValue::UInt8(Some(v))) => Some(Value::UInt(u64::from(*v))),
            (Self::UInt, ScalarValue::UInt16(Some(v))) => {
                Some(Value::UInt(u64::from(*v)))
            }
            (Self::UInt, ScalarValue::UInt32(Some(v))) => {
                Some(Value::UInt(u64::from(*v)))
            }
            (Self::UInt, ScalarValue::UInt64(Some(v))) => Some(Value::UInt(*v)),
            _ => None,
        }
    }
}

/// A non-null value in the representation of the Parquet statistics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Value<'a> {
    Bytes(&'a [u8]),
    Int(i64),
    UInt(u64),
}

impl Value<'_> {
    /// Values of different kinds are never compared (each column has a single kind). For safety,
    /// they are considered equal, which never prunes anything.
    fn cmp(&self, other: &Value<'_>) -> Ordering {
        match (self, other) {
            (Value::Bytes(a), Value::Bytes(b)) => a.cmp(b),
            (Value::Int(a), Value::Int(b)) => a.cmp(b),
            (Value::UInt(a), Value::UInt(b)) => a.cmp(b),
            _ => Ordering::Equal,
        }
    }
}

/// A position in the sort order (nulls first, ascending).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Bound<'a> {
    Null,
    Value(Value<'a>),
    /// Larger than all values (e.g., an unknown upper bound).
    Max,
}

impl Bound<'_> {
    fn cmp(&self, other: &Bound<'_>) -> Ordering {
        let rank = |bound: &Bound<'_>| match bound {
            Bound::Null => 0,
            Bound::Value(_) => 1,
            Bound::Max => 2,
        };
        match (self, other) {
            (Bound::Value(a), Bound::Value(b)) => a.cmp(b),
            _ => rank(self).cmp(&rank(other)),
        }
    }
}

/// An endpoint of an interval in the sort order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Endpoint<'a> {
    bound: Bound<'a>,
    inclusive: bool,
}

impl<'a> Endpoint<'a> {
    const fn at(bound: Bound<'a>) -> Self {
        Self {
            bound,
            inclusive: true,
        }
    }

    /// Whether `bound` is not below this endpoint (as a lower endpoint).
    fn admits_above(&self, bound: Bound<'_>) -> bool {
        match bound.cmp(&self.bound) {
            Ordering::Greater => true,
            Ordering::Equal => self.inclusive,
            Ordering::Less => false,
        }
    }

    /// Whether `bound` is not above this endpoint (as an upper endpoint).
    fn admits_below(&self, bound: Bound<'_>) -> bool {
        match bound.cmp(&self.bound) {
            Ordering::Less => true,
            Ordering::Equal => self.inclusive,
            Ordering::Greater => false,
        }
    }
}

/// The values that a constraint requires.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Target<'a> {
    Null,
    /// One of the values (sorted, without duplicates, not empty).
    In(Vec<Value<'a>>),
    /// The non-null values between the endpoints.
    Range {
        lower: Endpoint<'a>,
        upper: Endpoint<'a>,
    },
}

impl<'a> Target<'a> {
    /// The number of intervals of the target (one per value of an `IN` list).
    fn num_intervals(&self) -> usize {
        match self {
            Target::In(values) => values.len(),
            Target::Null | Target::Range { .. } => 1,
        }
    }

    /// The endpoints of an interval of the target. The last interval is used for larger indexes,
    /// as the key of a search has at most one target with multiple intervals.
    fn interval(&self, index: usize) -> (Endpoint<'a>, Endpoint<'a>) {
        match self {
            Target::Null => (Endpoint::at(Bound::Null), Endpoint::at(Bound::Null)),
            Target::In(values) => {
                let value = Endpoint::at(Bound::Value(
                    values[index.min(values.len().saturating_sub(1))],
                ));
                (value, value)
            }
            Target::Range { lower, upper } => (*lower, *upper),
        }
    }
}

/// The statistics of a column chunk or of a page.
#[derive(Debug, Clone, Copy)]
struct ColumnBounds<'a> {
    /// The minimum of the non-null values.
    min: Option<Value<'a>>,
    /// The maximum of the non-null values.
    max: Option<Value<'a>>,
    /// Whether `min` and `max` are the actual minimum and maximum (and not truncated).
    exact: bool,
    /// Whether the container has nulls ([`None`] if unknown).
    has_nulls: Option<bool>,
    /// Whether all values are null ([`None`] if unknown).
    all_null: Option<bool>,
}

impl<'a> ColumnBounds<'a> {
    const UNKNOWN: Self = Self {
        min: None,
        max: None,
        exact: false,
        has_nulls: None,
        all_null: None,
    };

    fn of_chunk(
        row_group: &'a RowGroupMetaData,
        parquet_idx: usize,
        kind: ValueKind,
    ) -> Self {
        let Some(statistics) = row_group.column(parquet_idx).statistics() else {
            return Self::UNKNOWN;
        };
        let null_count = statistics.null_count_opt();
        let num_rows = u64::try_from(row_group.num_rows()).ok();
        let (min, max) = if statistics.is_min_max_deprecated() && kind != ValueKind::Int {
            // The deprecated statistics are ordered as signed values.
            (None, None)
        } else {
            chunk_min_max(statistics, kind)
        };
        Self {
            min,
            max,
            exact: statistics.min_is_exact() && statistics.max_is_exact(),
            has_nulls: null_count.map(|n| n > 0),
            all_null: null_count
                .zip(num_rows)
                .map(|(n, rows)| n == rows && rows > 0),
        }
    }

    fn of_page(index: &'a ColumnIndexMetaData, page: usize, kind: ValueKind) -> Self {
        let (min, max) = match (index, kind) {
            (ColumnIndexMetaData::BYTE_ARRAY(i), ValueKind::Bytes)
            | (ColumnIndexMetaData::FIXED_LEN_BYTE_ARRAY(i), ValueKind::Bytes) => (
                i.min_value(page).map(Value::Bytes),
                i.max_value(page).map(Value::Bytes),
            ),
            (ColumnIndexMetaData::INT32(i), ValueKind::Int | ValueKind::UInt) => (
                i.min_value(page).map(|v| kind.of_i32(*v)),
                i.max_value(page).map(|v| kind.of_i32(*v)),
            ),
            (ColumnIndexMetaData::INT64(i), ValueKind::Int | ValueKind::UInt) => (
                i.min_value(page).map(|v| kind.of_i64(*v)),
                i.max_value(page).map(|v| kind.of_i64(*v)),
            ),
            _ => return Self::UNKNOWN,
        };
        let null_page = index.is_null_page(page);
        Self {
            min,
            max,
            // Truncation is not recorded in the page index.
            exact: false,
            has_nulls: if null_page {
                Some(true)
            } else {
                index.null_count(page).map(|n| n > 0)
            },
            all_null: Some(null_page),
        }
    }

    /// A lower bound of the values (nulls first).
    fn lower(&self) -> Bound<'a> {
        match (self.has_nulls, self.min) {
            (Some(false), Some(min)) => Bound::Value(min),
            _ => Bound::Null,
        }
    }

    /// An upper bound of the values (nulls first).
    fn upper(&self) -> Bound<'a> {
        match (self.all_null, self.max) {
            (Some(true), _) => Bound::Null,
            (_, Some(max)) => Bound::Value(max),
            _ => Bound::Max,
        }
    }

    /// Returns whether the container may contain a value that matches the target.
    fn may_contain(&self, target: &Target<'_>) -> bool {
        match target {
            Target::Null => self.has_nulls != Some(false),
            _ if self.all_null == Some(true) => false,
            Target::In(values) => {
                let first = self.min.map_or(0, |min| {
                    values.partition_point(|v| v.cmp(&min) == Ordering::Less)
                });
                values.get(first).is_some_and(|value| {
                    self.max.is_none_or(|max| max.cmp(value) != Ordering::Less)
                })
            }
            Target::Range { lower, upper } => {
                lower.admits_above(self.max.map_or(Bound::Max, Bound::Value))
                    && upper.admits_below(self.min.map_or(Bound::Null, Bound::Value))
            }
        }
    }

    /// Returns whether all values of the container match the target.
    fn all_match(&self, target: &Target<'_>) -> bool {
        if *target == Target::Null {
            return self.all_null == Some(true);
        }
        let (true, Some(false), Some(min), Some(max)) =
            (self.exact, self.has_nulls, self.min, self.max)
        else {
            return false;
        };
        match target {
            Target::Null => false,
            Target::In(values) => {
                min.cmp(&max) == Ordering::Equal
                    && values.binary_search_by(|v| v.cmp(&min)).is_ok()
            }
            Target::Range { lower, upper } => {
                lower.admits_above(Bound::Value(min))
                    && upper.admits_below(Bound::Value(max))
            }
        }
    }
}

fn chunk_min_max<'a>(
    statistics: &'a ParquetStatistics,
    kind: ValueKind,
) -> (Option<Value<'a>>, Option<Value<'a>>) {
    match (statistics, kind) {
        (ParquetStatistics::ByteArray(s), ValueKind::Bytes) => (
            s.min_opt().map(|v| Value::Bytes(v.data())),
            s.max_opt().map(|v| Value::Bytes(v.data())),
        ),
        (ParquetStatistics::FixedLenByteArray(s), ValueKind::Bytes) => (
            s.min_opt().map(|v| Value::Bytes(v.data())),
            s.max_opt().map(|v| Value::Bytes(v.data())),
        ),
        (ParquetStatistics::Int32(s), ValueKind::Int | ValueKind::UInt) => (
            s.min_opt().map(|v| kind.of_i32(*v)),
            s.max_opt().map(|v| kind.of_i32(*v)),
        ),
        (ParquetStatistics::Int64(s), ValueKind::Int | ValueKind::UInt) => (
            s.min_opt().map(|v| kind.of_i64(*v)),
            s.max_opt().map(|v| kind.of_i64(*v)),
        ),
        _ => (None, None),
    }
}

/// A constraint resolved against the Parquet schema of a file.
#[derive(Debug, Clone)]
struct ResolvedConstraint<'a> {
    parquet_idx: usize,
    kind: ValueKind,
    target: Target<'a>,
    /// The column whose conjuncts are removed from the filter if all matching rows are selected
    /// exactly. [`None`] for constraints that are not conjuncts of the filter (constant columns)
    /// and for incomplete ones (see [`ColumnConstraint::complete`]).
    provable: Option<&'a str>,
}

/// Computes the key for the binary search: the constraints on the longest prefix of the sort
/// order. Returns an empty key if the prefix contains no explicit constraint, as the search would
/// not prune anything.
///
/// Unconstrained leading sort columns that are constant across the entire file (e.g., `graph` is
/// all `NULL` or a single named graph, or a single predicate spans the entire file) are included
/// in the prefix so that binary search can reach the next constrained sort column.
///
/// The key contains at most one `IN` list with multiple values (one search per value), and a
/// range ends it.
fn search_key<'a>(
    meta: &'a ParquetMetaData,
    sort_columns: &[usize],
    constraints: &[ResolvedConstraint<'a>],
) -> Vec<ResolvedConstraint<'a>> {
    let mut key = Vec::new();
    let mut has_explicit = false;
    let mut has_in_list = false;
    let mut all_preceding_constant = true;
    for &parquet_idx in sort_columns {
        let constant_target = if all_preceding_constant {
            ValueKind::try_new(meta, parquet_idx).and_then(|kind| {
                constant_column_target(meta, parquet_idx, kind).map(|t| (kind, t))
            })
        } else {
            None
        };
        if let Some(constraint) =
            constraints.iter().find(|c| c.parquet_idx == parquet_idx)
        {
            if constraint.target.num_intervals() > 1 {
                if has_in_list {
                    break;
                }
                has_in_list = true;
            }
            key.push(constraint.clone());
            has_explicit = true;
            if matches!(constraint.target, Target::Range { .. }) {
                break;
            }
            all_preceding_constant &= constant_target.is_some();
        } else if let Some((kind, target)) = constant_target {
            key.push(ResolvedConstraint {
                parquet_idx,
                kind,
                target,
                provable: None,
            });
        } else {
            break;
        }
    }
    if has_explicit { key } else { Vec::new() }
}

/// Returns the constant [`Target`] of a sort column if every row in the file has the exact same
/// value (or all rows are null).
///
/// Requires that all preceding sort columns are constant across the file, so this column is
/// globally monotonic across all row groups.
fn constant_column_target(
    meta: &ParquetMetaData,
    parquet_idx: usize,
    kind: ValueKind,
) -> Option<Target<'_>> {
    let first = meta.row_groups().first()?;
    let last = meta.row_groups().last()?;
    let first_bounds = ColumnBounds::of_chunk(first, parquet_idx, kind);
    let last_bounds = ColumnBounds::of_chunk(last, parquet_idx, kind);
    if first_bounds.all_null == Some(true) && last_bounds.all_null == Some(true) {
        return Some(Target::Null);
    }
    if first_bounds.exact
        && last_bounds.exact
        && first_bounds.has_nulls == Some(false)
        && last_bounds.has_nulls == Some(false)
        && let (Some(min), Some(max)) = (first_bounds.min, last_bounds.max)
        && min.cmp(&max) == Ordering::Equal
    {
        return Some(Target::In(vec![min]));
    }
    None
}

/// The endpoint of the key's intervals that a bound is compared with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Side {
    Lower,
    Upper,
}

/// Compares the bounds of the key columns with an endpoint of the `interval`'th interval of the
/// key, lexicographically. `bound` returns the bound of the key column at an index of `key`, or
/// [`None`] if the column is known to match the interval (e.g., all values are within the range
/// of the column's target).
fn compare_key<'a>(
    key: &[ResolvedConstraint<'_>],
    interval: usize,
    side: Side,
    bound: impl Fn(usize, &ResolvedConstraint<'_>) -> Option<Bound<'a>>,
) -> Ordering {
    for (idx, part) in key.iter().enumerate() {
        let Some(bound) = bound(idx, part) else {
            continue;
        };
        let (lower, upper) = part.target.interval(interval);
        let endpoint = match side {
            Side::Lower => lower,
            Side::Upper => upper,
        };
        match bound.cmp(&endpoint.bound) {
            Ordering::Equal if endpoint.inclusive => {}
            // The endpoint is excluded: a container that ends at the lower endpoint is before the
            // interval, and one that starts at the upper endpoint is after it.
            Ordering::Equal => {
                return match side {
                    Side::Lower => Ordering::Less,
                    Side::Upper => Ordering::Greater,
                };
            }
            ordering => return ordering,
        }
    }
    Ordering::Equal
}

/// Returns the first index in `lo..n` for which `before` is false.
fn search(mut lo: usize, n: usize, mut before: impl FnMut(usize) -> bool) -> usize {
    let mut hi = n;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if before(mid) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

/// Returns, for each interval of the `key`, the range of the `positions` (row groups, pages, or
/// rows in sort order) that may contain rows matching the interval. The ranges are sorted by their
/// start but may overlap or be empty. `bounds` returns the bounds of a key column at a position.
fn search_intervals<'a>(
    key: &[ResolvedConstraint<'_>],
    positions: Range<usize>,
    bounds: impl Fn(usize, &ResolvedConstraint<'_>) -> ColumnBounds<'a>,
) -> Vec<Range<usize>> {
    let num_intervals = key
        .iter()
        .map(|part| part.target.num_intervals())
        .max()
        .unwrap_or(1);
    let mut intervals = Vec::with_capacity(num_intervals);
    let mut start = positions.start;
    // The intervals are sorted. Hence, the positions of an interval do not start before those of
    // the previous one.
    //
    // The per-column bounds of a position are only a loose bound of its key if the key has more
    // than one column. Hence, `before` is not necessarily monotonic, and a binary search, which
    // probes the middle first, can skip positions with loose bounds that a galloping search from
    // `start` would stop at. Every skip remains correct, as a position whose (loose) upper bound
    // is before the interval is preceded by positions that are before it, too.
    for interval in 0..num_intervals {
        start = search(start, positions.end, |i| {
            compare_key(key, interval, Side::Lower, |_, part| {
                Some(bounds(i, part).upper())
            }) == Ordering::Less
        });
        let end = search(start, positions.end, |i| {
            compare_key(key, interval, Side::Upper, |_, part| {
                Some(bounds(i, part).lower())
            }) != Ordering::Greater
        });
        intervals.push(start..end);
    }
    intervals
}

/// Merges ranges that are sorted by their start into sorted, disjoint, non-empty ranges.
fn merge_ranges(ranges: impl IntoIterator<Item = Range<usize>>) -> Vec<Range<usize>> {
    let mut merged: Vec<Range<usize>> = Vec::new();
    for range in ranges {
        if range.is_empty() {
            continue;
        }
        match merged.last_mut() {
            Some(last) if last.end >= range.start => last.end = last.end.max(range.end),
            _ => merged.push(range),
        }
    }
    merged
}

/// A selection of the rows of a Parquet file that is sorted **as a whole** by `sort_columns`.
///
/// The selection starts with all rows. Each [`Self::filter`] narrows it with the simple conjuncts
/// of a filter:
/// 1. The constraints on the longest bound prefix of the sort order (the *key*) are binary
///    searched in the statistics of the row groups and, if the page index is loaded, of the pages.
/// 2. The bounds of every constrained column are checked for the remaining row groups and pages,
///    which also covers constrained columns after the prefix.
///
/// Afterward, [`Self::edge_pages`] and [`Self::refine`] narrow the selection to exactly the rows
/// that match the key by decoding the pages at the edges of each run of matching rows. Then, the
/// conjuncts of the key are proven for all selected rows (see [`Self::proven_columns`]) and need
/// not be evaluated by the scan.
///
/// # Validity
///
/// The Parquet specification only guarantees that the `sorting_columns` of a row group hold within
/// the row group. This selection assumes that the entire file is sorted by `sort_columns` (Parquet
/// leaf columns, ascending, nulls first), across row groups and pages. This cannot be verified
/// from the metadata. Hence, the selection can only be created with [`Self::new_unchecked`], and
/// the caller must ensure that the file is globally sorted, for example, from metadata that its
/// writer recorded. If the file is not sorted, the selection may skip matching rows.
pub struct SortedRowSelection<'a> {
    meta: &'a ParquetMetaData,
    sort_columns: Vec<usize>,
    /// The constraints of all filters.
    constraints: Vec<ResolvedConstraint<'a>>,
    /// The constraints on the sort order prefix, in the order of the sort order.
    key: Vec<ResolvedConstraint<'a>>,
    /// Whether all filters are entirely represented by `constraints`.
    is_complete: bool,
    access_plan: ParquetAccessPlan,
    /// The selected row groups (sorted) in which all rows match all constraints.
    fully_matched: Vec<usize>,
    /// Whether the selected rows are exactly the rows that match the key (see [`Self::refine`]).
    exact: bool,
}

impl<'a> SortedRowSelection<'a> {
    /// Selects all rows of a file that is sorted as a whole by `sort_columns` (Parquet leaf
    /// columns, ascending, nulls first). The page index is used if `meta` contains it.
    ///
    /// The caller must ensure that the file is globally sorted (see the type documentation). This
    /// is not checked.
    pub fn new_unchecked(meta: &'a ParquetMetaData, sort_columns: Vec<usize>) -> Self {
        let access_plan = ParquetAccessPlan::new_all(meta.num_row_groups());
        Self {
            meta,
            sort_columns,
            constraints: Vec::new(),
            key: Vec::new(),
            is_complete: true,
            access_plan,
            fully_matched: Vec::new(),
            exact: false,
        }
    }

    /// Returns true if `meta` has a page index for the leading sort column of every row group,
    /// according to the offsets in the footer (i.e., without loading the page index).
    pub fn has_page_index_offsets(
        meta: &ParquetMetaData,
        sort_columns: &[usize],
    ) -> bool {
        let Some(&leading) = sort_columns.first() else {
            return false;
        };
        meta.row_groups().iter().all(|row_group| {
            leading < row_group.num_columns()
                && row_group.column(leading).column_index_offset().is_some()
                && row_group.column(leading).offset_index_offset().is_some()
        })
    }

    /// Narrows the selection to the rows that may match the simple conjuncts of a filter. The
    /// conjuncts are resolved against the Parquet schema of the file. Conjuncts on columns whose
    /// statistics cannot be compared are ignored, and [`Self::is_complete`] returns false.
    pub fn filter(&mut self, simple: &'a SimpleFilter, schema: &Schema) -> &mut Self {
        let resolved = simple.resolve(self.meta, schema);
        self.is_complete &=
            resolved.len() == simple.constraints.len() && !simple.has_residual;
        self.constraints.extend(resolved);
        self.key = search_key(self.meta, &self.sort_columns, &self.constraints);
        self.exact = false;
        self.prune_row_groups();
        if self.has_page_index() {
            self.prune_pages();
        }
        self
    }

    /// Returns true if the filters are entirely represented by the selection. Otherwise, the
    /// selection must be refined with other means (e.g., DataFusion's pruning).
    pub fn is_complete(&self) -> bool {
        self.is_complete
    }

    /// Returns the currently selected rows.
    pub fn access_plan(&self) -> &ParquetAccessPlan {
        &self.access_plan
    }

    /// The selected rows, which may be narrowed further (e.g., with other pruning). Selecting
    /// additional rows is not allowed.
    pub fn access_plan_mut(&mut self) -> &mut ParquetAccessPlan {
        &mut self.access_plan
    }

    /// Returns the selected rows.
    pub fn into_access_plan(self) -> ParquetAccessPlan {
        self.access_plan
    }

    /// Returns true if loading the page index can narrow the selection, i.e., it is not loaded
    /// yet and some selected row group may contain rows that do not match.
    pub fn needs_page_index(&self) -> bool {
        !self.has_page_index()
            && self
                .access_plan
                .row_group_indexes()
                .iter()
                .any(|rg| self.fully_matched.binary_search(rg).is_err())
    }

    /// Replaces the metadata with `meta`, which must be the metadata of the same file with the
    /// page index loaded, and narrows the selection with the page index.
    pub fn with_page_index(&mut self, meta: &'a ParquetMetaData) {
        debug_assert_eq!(meta.num_row_groups(), self.meta.num_row_groups());
        self.meta = meta;
        if self.has_page_index() {
            self.prune_pages();
        }
    }

    /// Returns the columns whose conjuncts all selected rows match. These are only the columns of
    /// the key, after the selection has been refined to exactly its matching rows.
    pub fn proven_columns(&self) -> HashSet<String> {
        if !self.exact {
            return HashSet::new();
        }
        self.key
            .iter()
            .filter_map(|part| part.provable.map(str::to_owned))
            .collect()
    }

    fn has_page_index(&self) -> bool {
        self.meta.column_index().is_some() && self.meta.offset_index().is_some()
    }

    /// Skips the row groups that cannot contain matching rows and records the row groups in
    /// which all rows match the constraints.
    #[expect(clippy::single_range_in_vec_init)]
    fn prune_row_groups(&mut self) {
        let row_groups = self.meta.row_groups();
        let n = row_groups.len();
        let ranges = if self.key.is_empty() {
            vec![0..n]
        } else {
            merge_ranges(search_intervals(&self.key, 0..n, |rg, part| {
                ColumnBounds::of_chunk(&row_groups[rg], part.parquet_idx, part.kind)
            }))
        };

        let mut fully_matched = Vec::new();
        let mut next = 0;
        for range in ranges {
            for rg in next..range.start {
                self.access_plan.skip(rg);
            }
            next = range.end;
            for rg in range {
                if !self.access_plan.should_scan(rg) {
                    continue;
                }
                let row_group = &row_groups[rg];
                let mut all_match = true;
                for c in &self.constraints {
                    let bounds = ColumnBounds::of_chunk(row_group, c.parquet_idx, c.kind);
                    if !bounds.may_contain(&c.target) {
                        self.access_plan.skip(rg);
                        all_match = false;
                        break;
                    }
                    all_match &= bounds.all_match(&c.target);
                }
                if all_match {
                    fully_matched.push(rg);
                }
            }
        }
        for rg in next..n {
            self.access_plan.skip(rg);
        }
        self.fully_matched = fully_matched;
    }

    /// Returns the page index of a row group.
    fn pages(&self, rg: usize) -> Option<PageLookup<'a>> {
        PageLookup::try_new(self.meta, rg)
    }

    /// Restricts the selected row groups, except the fully matched ones, to the rows that may
    /// match according to the page index.
    fn prune_pages(&mut self) {
        for rg in self.access_plan.row_group_indexes() {
            if self.fully_matched.binary_search(&rg).is_ok() {
                continue;
            }
            let Some(pages) = self.pages(rg) else {
                continue;
            };
            let row_group = self.meta.row_group(rg);
            let num_rows = usize::try_from(row_group.num_rows()).unwrap_or(0);

            // The rows of the sort order prefix.
            let mut ranges = merge_ranges(
                key_intervals(&self.key, row_group, &pages, num_rows).intervals,
            );

            // The pages of each constrained column that may match (skipping columns already
            // guaranteed to match every row in this row group).
            for c in &self.constraints {
                if ranges.is_empty() {
                    break;
                }
                if ColumnBounds::of_chunk(row_group, c.parquet_idx, c.kind)
                    .all_match(&c.target)
                {
                    continue;
                }
                if let Some(matching) = pages.matching_rows(c, &ranges, num_rows) {
                    ranges = intersect(&ranges, &matching);
                }
            }
            ranges.retain(|range| !range.is_empty());
            restrict_row_group(&mut self.access_plan, rg, num_rows, ranges);
        }
    }

    /// Returns the pages that must be decoded to narrow the selection to exactly the rows that
    /// match the key (see [`EdgePages`] and [`Self::refine`]). Row groups that are fully matched or
    /// in which the key is constant need no decoding.
    ///
    /// Returns [`None`] if the matching rows cannot be selected exactly, for example, if there is
    /// no key or a key column has no page index.
    pub fn edge_pages(&self) -> Option<EdgePages<'a>> {
        if self.key.is_empty() {
            return None;
        }
        let mut row_groups = Vec::new();
        for rg in self.access_plan.row_group_indexes() {
            if self.fully_matched.binary_search(&rg).is_ok() {
                continue;
            }
            let row_group = self.meta.row_group(rg);
            if self.key.iter().all(|part| {
                ColumnBounds::of_chunk(row_group, part.parquet_idx, part.kind)
                    .all_match(&part.target)
            }) {
                continue;
            }
            let pages = self.pages(rg)?;
            let num_rows = usize::try_from(row_group.num_rows()).ok()?;
            let intervals = key_intervals(&self.key, row_group, &pages, num_rows);
            if !intervals.complete || intervals.active.is_empty() {
                return None;
            }
            row_groups.push(RowGroupEdges::new(
                rg,
                num_rows,
                intervals.active.to_vec(),
                intervals.intervals,
                row_group,
                &pages,
            )?);
        }
        Some(EdgePages { row_groups })
    }

    /// Narrows the selection to exactly the rows that match the key, given the decoded
    /// [`RowGroupEdges::columns`] of the [`RowGroupEdges::rows`] of each row group of `edges` (in
    /// the order of [`EdgePages::row_groups`]). Returns false (and leaves the selection unchanged)
    /// if the matching rows cannot be determined.
    pub fn refine(&mut self, edges: &EdgePages<'a>, decoded: &[Vec<ArrayRef>]) -> bool {
        if decoded.len() != edges.row_groups.len() {
            return false;
        }
        let mut selections = Vec::with_capacity(edges.row_groups.len());
        for (row_group, columns) in edges.row_groups.iter().zip(decoded) {
            let Some(rows) = row_group.exact_rows(columns) else {
                return false;
            };
            selections.push((row_group.row_group, row_group.num_rows, rows));
        }
        for (rg, num_rows, rows) in selections {
            restrict_row_group(&mut self.access_plan, rg, num_rows, rows);
        }
        self.exact = true;
        true
    }
}

/// Restricts the selected rows of the row group `rg` to `ranges` (sorted, disjoint, non-empty).
/// The row group is skipped if no selected row remains.
fn restrict_row_group(
    access_plan: &mut ParquetAccessPlan,
    rg: usize,
    num_rows: usize,
    ranges: Vec<Range<usize>>,
) {
    if ranges.len() == 1 && ranges[0] == (0..num_rows) {
        return;
    }
    let mut selection =
        RowSelection::from_consecutive_ranges(ranges.into_iter(), num_rows);
    if let RowGroupAccess::Selection(existing) = &access_plan.inner()[rg] {
        selection = existing.intersection(&selection);
    }
    if selection.row_count() == 0 {
        access_plan.skip(rg);
    } else {
        access_plan.scan_selection(rg, selection);
    }
}

/// The rows of a row group that may match each interval of the key, according to the page index.
struct KeyIntervals<'k, 'a> {
    /// The key columns that are not constant (matching their target) in the row group.
    active: &'k [ResolvedConstraint<'a>],
    /// Whether all `active` columns have a page index, such that `intervals` has one range per
    /// interval of `active`.
    complete: bool,
    /// See [`search_intervals`].
    intervals: Vec<Range<usize>>,
}

/// Returns the rows of the `row_group` that may match each interval of the `key`.
#[expect(clippy::single_range_in_vec_init)]
fn key_intervals<'k, 'a>(
    key: &'k [ResolvedConstraint<'a>],
    row_group: &RowGroupMetaData,
    pages: &PageLookup<'_>,
    num_rows: usize,
) -> KeyIntervals<'k, 'a> {
    // Skip leading key columns that are already constant (matching their target) in this row
    // group, and stop at the first column without a page index.
    let active_key_start = key
        .iter()
        .take_while(|part| {
            ColumnBounds::of_chunk(row_group, part.parquet_idx, part.kind)
                .all_match(&part.target)
        })
        .count();
    let active_key_end = active_key_start
        + key[active_key_start..]
            .iter()
            .take_while(|part| pages.has_page_index(part.parquet_idx))
            .count();
    let page_key = &key[active_key_start..active_key_end];

    // The leading key column is searched directly on its pages in O(log(num_pages)).
    let intervals = match page_key {
        [] => vec![0..num_rows],
        [part] => pages.search_page_intervals(part, num_rows),
        [first, ..] => {
            let first_intervals = pages.search_page_intervals(first, num_rows);
            let non_empty = first_intervals.iter().filter(|range| !range.is_empty());
            let hull = non_empty
                .clone()
                .map(|range| range.start)
                .min()
                .zip(non_empty.map(|range| range.end).max());
            match hull {
                Some((start, end)) => {
                    search_intervals(page_key, start..end, |row, part| {
                        pages.bounds(part, row)
                    })
                }
                None => Vec::new(),
            }
        }
    };
    KeyIntervals {
        active: &key[active_key_start..],
        complete: active_key_end == key.len(),
        intervals,
    }
}

/// The pages that must be decoded to narrow a [`SortedRowSelection`] to exactly the rows
/// that match its key.
pub struct EdgePages<'a> {
    row_groups: Vec<RowGroupEdges<'a>>,
}

impl<'a> EdgePages<'a> {
    /// The row groups whose edges must be decoded (sorted).
    pub fn row_groups(&self) -> &[RowGroupEdges<'a>] {
        &self.row_groups
    }
}

/// What is known about the values of a key column in a window, without decoding it.
#[derive(Debug, Clone, Copy)]
enum Known<'a> {
    /// All rows have this value.
    Value(Bound<'a>),
    /// All rows match the (range) target of the column.
    Matching,
}

/// The rows at the start or the end of a run of rows that may match an interval of the key.
#[derive(Debug, Clone)]
struct Window<'a> {
    rows: Range<usize>,
    /// For each active key column, what is known about its values in the window ([`None`] if it
    /// must be decoded).
    known: Vec<Option<Known<'a>>>,
}

/// The rows of a row group that must be decoded to select exactly the rows that match the key.
///
/// The rows that match an interval of the key are consecutive, as the file is sorted by the key.
/// The page index yields a run of rows that contains them. Hence, it suffices to decode the rows
/// at the start and the end of this run (the windows): the matching rows start at the first
/// matching row of the start window and end after the last matching row of the end window.
///
/// A window is a page of the first key column whose values in the window are not known from the
/// page index. A key column whose pages in the window only contain values that match its target
/// (e.g., a graph that is constant across the window) is not decoded: its value is either known,
/// or it always matches. Hence, an earlier key column is only decoded if its own edges are still
/// in question.
pub struct RowGroupEdges<'a> {
    row_group: usize,
    num_rows: usize,
    /// The key columns that are not constant in the row group.
    active: Vec<ResolvedConstraint<'a>>,
    /// The indices of the `active` columns that are decoded (sorted).
    decoded: Vec<usize>,
    /// The rows of each interval and the windows at its start and end.
    intervals: Vec<(Range<usize>, Window<'a>, Window<'a>)>,
    /// The rows to decode (sorted, disjoint).
    rows: Vec<Range<usize>>,
}

impl<'a> RowGroupEdges<'a> {
    fn new(
        row_group: usize,
        num_rows: usize,
        active: Vec<ResolvedConstraint<'a>>,
        intervals: Vec<Range<usize>>,
        row_group_meta: &RowGroupMetaData,
        pages: &PageLookup<'_>,
    ) -> Option<Self> {
        let locations = |c: &ResolvedConstraint<'_>| -> Option<&[PageLocation]> {
            pages
                .offset_index
                .get(c.parquet_idx)
                .map(|offsets| offsets.page_locations().as_slice())
        };
        for c in &active {
            if locations(c).is_none_or(<[_]>::is_empty) {
                return None;
            }
        }
        let first_row = |location: &PageLocation| {
            usize::try_from(location.first_row_index).unwrap_or(num_rows)
        };
        // The page of the column `c` that contains `row`, as a range of rows.
        let page_of = |c: &ResolvedConstraint<'_>, row: usize| {
            let locations = locations(c).unwrap_or_default();
            let page = locations
                .partition_point(|location| first_row(location) <= row)
                .saturating_sub(1);
            let start = locations.get(page).map_or(0, first_row);
            let end = locations.get(page + 1).map_or(num_rows, first_row);
            start..end
        };
        // Shrinks the window to the page (at its `anchor` row) of the first column that is not
        // known, until all columns before it are known.
        let window = |mut rows: Range<usize>, anchor: usize| loop {
            let known = active
                .iter()
                .map(|c| known_values(row_group_meta, pages, c, &rows, num_rows))
                .collect::<Vec<_>>();
            let Some(first) = known.iter().position(Option::is_none) else {
                return Window { rows, known };
            };
            let page = page_of(&active[first], anchor);
            let narrowed = rows.start.max(page.start)..rows.end.min(page.end);
            if narrowed == rows {
                return Window { rows, known };
            }
            rows = narrowed;
        };

        let intervals = intervals
            .into_iter()
            .map(|range| {
                if range.is_empty() {
                    let empty = Window {
                        rows: range.clone(),
                        known: vec![None; active.len()],
                    };
                    return (range, empty.clone(), empty);
                }
                let start = window(range.clone(), range.start);
                let end = window(range.clone(), range.end - 1);
                (range, start, end)
            })
            .collect::<Vec<_>>();
        let decoded = (0..active.len())
            .filter(|&idx| {
                intervals
                    .iter()
                    .filter(|(range, _, _)| !range.is_empty())
                    .any(|(_, start, end)| {
                        start.known[idx].is_none() || end.known[idx].is_none()
                    })
            })
            .collect::<Vec<_>>();
        let mut rows = intervals
            .iter()
            .flat_map(|(_, start, end)| [start.rows.clone(), end.rows.clone()])
            .collect::<Vec<_>>();
        rows.sort_unstable_by_key(|range| range.start);
        Some(Self {
            row_group,
            num_rows,
            active,
            decoded,
            intervals,
            rows: merge_ranges(rows),
        })
    }

    pub fn row_group(&self) -> usize {
        self.row_group
    }

    pub fn num_rows(&self) -> usize {
        self.num_rows
    }

    /// The Parquet leaf columns to decode. Empty if the values of all key columns in the windows
    /// are known from the statistics, such that nothing must be decoded.
    pub fn columns(&self) -> Vec<usize> {
        self.decoded
            .iter()
            .map(|idx| self.active[*idx].parquet_idx)
            .collect()
    }

    /// The rows to decode (sorted, disjoint).
    pub fn rows(&self) -> &[Range<usize>] {
        &self.rows
    }

    /// Returns the rows that match the key (sorted, disjoint), given the decoded [`Self::rows`] of
    /// the [`Self::columns`]. Returns [`None`] if they cannot be determined from the windows (e.g.,
    /// the page index is not tight), or if a column has an unsupported type.
    fn exact_rows(&self, columns: &[ArrayRef]) -> Option<Vec<Range<usize>>> {
        if columns.len() != self.decoded.len() {
            return None;
        }
        let mut offsets = Vec::with_capacity(self.rows.len());
        let mut offset = 0;
        for range in &self.rows {
            offsets.push(offset);
            offset += range.len();
        }
        // Without decoded columns, all values are known and `rows` are never accessed.
        if columns.iter().any(|column| column.len() != offset) {
            return None;
        }
        let unsupported = Cell::new(false);
        // The value of the `idx`'th active column at `row` of the `window` ([`None`] if it matches
        // any endpoint of its target).
        let bound = |window: &Window<'a>, row: usize, idx: usize| match window.known[idx]
        {
            Some(Known::Value(bound)) => Some(bound),
            Some(Known::Matching) => None,
            None => {
                let Ok(column) = self.decoded.binary_search(&idx) else {
                    unsupported.set(true);
                    return Some(Bound::Null);
                };
                let i = self.rows.partition_point(|range| range.end <= row);
                let position = offsets[i] + (row - self.rows[i].start);
                match value_at(&columns[column], self.active[idx].kind, position) {
                    Some(Some(value)) => Some(Bound::Value(value)),
                    Some(None) => Some(Bound::Null),
                    None => {
                        unsupported.set(true);
                        Some(Bound::Null)
                    }
                }
            }
        };
        // The rows of a window that match the interval. The window is sorted by the key. Hence,
        // the rows before the interval come first, followed by the matching rows and the rows
        // after the interval.
        let matching = |interval: usize, window: &Window<'a>, rows: Range<usize>| {
            let start = search(rows.start, rows.end, |row| {
                compare_key(&self.active, interval, Side::Lower, |idx, _| {
                    bound(window, row, idx)
                }) == Ordering::Less
            });
            let end = search(start, rows.end, |row| {
                compare_key(&self.active, interval, Side::Upper, |idx, _| {
                    bound(window, row, idx)
                }) != Ordering::Greater
            });
            start..end
        };

        let mut exact = Vec::new();
        for (interval, (range, start_window, end_window)) in
            self.intervals.iter().enumerate()
        {
            if range.is_empty() {
                continue;
            }
            if start_window.rows.end >= end_window.rows.start {
                // All rows of the interval are decoded. The rows of the start window are searched
                // with its known values, the remaining ones with those of the end window.
                let first = matching(interval, start_window, start_window.rows.clone());
                let rest =
                    matching(interval, end_window, start_window.rows.end..range.end);
                let rows = match (first.is_empty(), rest.is_empty()) {
                    (true, true) => continue,
                    (false, true) => first,
                    (true, false) => rest,
                    (false, false) => first.start..rest.end,
                };
                exact.push(rows);
                continue;
            }
            // If no row of the start window matches, the matching rows start in the end window if
            // its first row does not match. Likewise for their end.
            let first = matching(interval, start_window, start_window.rows.clone());
            let last = matching(interval, end_window, end_window.rows.clone());
            let start = if !first.is_empty() {
                first.start
            } else if !last.is_empty() && last.start > end_window.rows.start {
                last.start
            } else {
                return None;
            };
            let end = if !last.is_empty() {
                last.end
            } else if !first.is_empty() && first.end < start_window.rows.end {
                first.end
            } else {
                return None;
            };
            exact.push(start..end);
        }
        if unsupported.get() {
            return None;
        }
        exact.sort_unstable_by_key(|range| range.start);
        Some(merge_ranges(exact))
    }
}

/// Returns what is known about the values of the key column `c` in `rows` from the statistics of
/// its column chunk or pages, or [`None`] if the rows may have values that do not match its target.
fn known_values<'a>(
    row_group: &RowGroupMetaData,
    pages: &PageLookup<'_>,
    c: &ResolvedConstraint<'a>,
    rows: &Range<usize>,
    num_rows: usize,
) -> Option<Known<'a>> {
    // The value of a container in which all values match the target.
    let known = |bounds: &ColumnBounds<'_>| match &c.target {
        Target::Null => {
            (bounds.all_null == Some(true)).then_some(Known::Value(Bound::Null))
        }
        Target::In(values) => {
            // A container whose minimum equals its maximum (and that has no nulls) contains a
            // single value. Truncated bounds of the page index are never equal: a truncated
            // minimum is a prefix of the actual minimum, while a truncated maximum is larger than
            // the actual maximum.
            let (Some(false), Some(min), Some(max)) =
                (bounds.has_nulls, bounds.min, bounds.max)
            else {
                return None;
            };
            if min.cmp(&max) != Ordering::Equal {
                return None;
            }
            let idx = values.binary_search_by(|v| v.cmp(&min)).ok()?;
            Some(Known::Value(Bound::Value(values[idx])))
        }
        Target::Range { .. } => bounds.all_match(&c.target).then_some(Known::Matching),
    };
    if let Some(value) = known(&ColumnBounds::of_chunk(row_group, c.parquet_idx, c.kind))
    {
        return Some(value);
    }

    let index = pages.column_index.get(c.parquet_idx)?;
    let locations = pages.offset_index.get(c.parquet_idx)?.page_locations();
    let first_row = |page: usize| {
        usize::try_from(locations[page].first_row_index).unwrap_or(num_rows)
    };
    let mut page = locations
        .partition_point(|location| {
            usize::try_from(location.first_row_index).unwrap_or(num_rows) <= rows.start
        })
        .saturating_sub(1);
    let mut value = None;
    while page < locations.len() && first_row(page) < rows.end {
        let page_value = known(&ColumnBounds::of_page(index, page, c.kind))?;
        match (value, page_value) {
            (None, _) => value = Some(page_value),
            (Some(Known::Value(a)), Known::Value(b)) if a.cmp(&b) == Ordering::Equal => {}
            (Some(Known::Matching), Known::Matching) => {}
            _ => return None,
        }
        page += 1;
    }
    value
}

/// Returns the value of a decoded column in the representation of the statistics (`Some(None)` for
/// null). Returns [`None`] for unsupported types.
fn value_at(array: &ArrayRef, kind: ValueKind, row: usize) -> Option<Option<Value<'_>>> {
    if array.is_null(row) {
        return Some(None);
    }
    let value = match (kind, array.data_type()) {
        (ValueKind::Bytes, DataType::Utf8) => {
            Value::Bytes(array.as_string::<i32>().value(row).as_bytes())
        }
        (ValueKind::Bytes, DataType::LargeUtf8) => {
            Value::Bytes(array.as_string::<i64>().value(row).as_bytes())
        }
        (ValueKind::Bytes, DataType::Utf8View) => {
            Value::Bytes(array.as_string_view().value(row).as_bytes())
        }
        (ValueKind::Bytes, DataType::Binary) => {
            Value::Bytes(array.as_binary::<i32>().value(row))
        }
        (ValueKind::Bytes, DataType::LargeBinary) => {
            Value::Bytes(array.as_binary::<i64>().value(row))
        }
        (ValueKind::Bytes, DataType::BinaryView) => {
            Value::Bytes(array.as_binary_view().value(row))
        }
        (ValueKind::Bytes, DataType::FixedSizeBinary(_)) => {
            Value::Bytes(array.as_fixed_size_binary().value(row))
        }
        (ValueKind::Int, DataType::Int32) => {
            Value::Int(i64::from(array.as_primitive::<Int32Type>().value(row)))
        }
        (ValueKind::Int, DataType::Int64) => {
            Value::Int(array.as_primitive::<Int64Type>().value(row))
        }
        (ValueKind::UInt, DataType::UInt32) => {
            Value::UInt(u64::from(array.as_primitive::<UInt32Type>().value(row)))
        }
        (ValueKind::UInt, DataType::UInt64) => {
            Value::UInt(array.as_primitive::<UInt64Type>().value(row))
        }
        _ => return None,
    };
    Some(Some(value))
}

/// The page index of a row group.
struct PageLookup<'a> {
    column_index: &'a [ColumnIndexMetaData],
    offset_index:
        &'a [datafusion::parquet::file::page_index::offset_index::OffsetIndexMetaData],
}

impl<'a> PageLookup<'a> {
    /// Returns the page index of a row group, or [`None`] if it is not loaded.
    fn try_new(meta: &'a ParquetMetaData, rg: usize) -> Option<Self> {
        Some(Self {
            column_index: meta.column_index()?.get(rg)?,
            offset_index: meta.offset_index()?.get(rg)?,
        })
    }

    /// Returns true if the column has both a column index and a non-empty offset index.
    fn has_page_index(&self, parquet_idx: usize) -> bool {
        let Some(index) = self.column_index.get(parquet_idx) else {
            return false;
        };
        if matches!(index, ColumnIndexMetaData::NONE) {
            return false;
        }
        self.offset_index
            .get(parquet_idx)
            .is_some_and(|o| !o.page_locations().is_empty())
    }

    /// Binary searches the pages of a single sorted column `c` and returns the rows of the pages
    /// that may match each interval of `c` (see [`search_intervals`]).
    fn search_page_intervals(
        &self,
        c: &ResolvedConstraint<'_>,
        num_rows: usize,
    ) -> Vec<Range<usize>> {
        let (Some(index), Some(offsets)) = (
            self.column_index.get(c.parquet_idx),
            self.offset_index.get(c.parquet_idx),
        ) else {
            return vec![0..num_rows; c.target.num_intervals()];
        };
        let locations = offsets.page_locations();
        let num_pages = locations.len();
        if num_pages == 0 {
            return vec![0..num_rows; c.target.num_intervals()];
        }
        let page_start = |page: usize| {
            if page < num_pages {
                usize::try_from(locations[page].first_row_index).unwrap_or(num_rows)
            } else {
                num_rows
            }
        };
        search_intervals(std::slice::from_ref(c), 0..num_pages, |page, part| {
            ColumnBounds::of_page(index, page, part.kind)
        })
        .into_iter()
        .map(|pages| page_start(pages.start)..page_start(pages.end))
        .collect()
    }

    /// The bounds of the page of the constrained column that contains `row`.
    fn bounds(&self, c: &ResolvedConstraint<'_>, row: usize) -> ColumnBounds<'a> {
        let (Some(index), Some(offsets)) = (
            self.column_index.get(c.parquet_idx),
            self.offset_index.get(c.parquet_idx),
        ) else {
            return ColumnBounds::UNKNOWN;
        };
        let locations = offsets.page_locations();
        let page = locations
            .partition_point(|l| usize::try_from(l.first_row_index).unwrap_or(0) <= row)
            .saturating_sub(1);
        if page >= locations.len() {
            return ColumnBounds::UNKNOWN;
        }
        ColumnBounds::of_page(index, page, c.kind)
    }

    /// Returns the (sorted) row ranges of the pages of the constrained column that overlap with
    /// `ranges` and may match. Returns [`None`] if the column has no page index.
    fn matching_rows(
        &self,
        c: &ResolvedConstraint<'_>,
        ranges: &[Range<usize>],
        num_rows: usize,
    ) -> Option<Vec<Range<usize>>> {
        let index = self.column_index.get(c.parquet_idx)?;
        if matches!(index, ColumnIndexMetaData::NONE) {
            return None;
        }
        let locations = self.offset_index.get(c.parquet_idx)?.page_locations();
        let page_start =
            |page: usize| usize::try_from(locations[page].first_row_index).unwrap_or(0);
        let page_end = |page: usize| {
            if page + 1 < locations.len() {
                page_start(page + 1)
            } else {
                num_rows
            }
        };

        let mut result: Vec<Range<usize>> = Vec::new();
        for range in ranges {
            let mut page = locations
                .partition_point(|l| {
                    usize::try_from(l.first_row_index).unwrap_or(0) <= range.start
                })
                .saturating_sub(1);
            while page < locations.len() && page_start(page) < range.end {
                if ColumnBounds::of_page(index, page, c.kind).may_contain(&c.target) {
                    let (start, end) = (page_start(page), page_end(page));
                    match result.last_mut() {
                        Some(last) if last.end >= start => last.end = last.end.max(end),
                        _ => result.push(start..end),
                    }
                }
                page += 1;
            }
        }
        Some(result)
    }
}

/// Intersects two sorted lists of disjoint ranges.
fn intersect(a: &[Range<usize>], b: &[Range<usize>]) -> Vec<Range<usize>> {
    let mut result = Vec::new();
    let (mut i, mut j) = (0, 0);
    while i < a.len() && j < b.len() {
        let start = a[i].start.max(b[j].start);
        let end = a[i].end.min(b[j].end);
        if start < end {
            result.push(start..end);
        }
        if a[i].end < b[j].end {
            i += 1;
        } else {
            j += 1;
        }
    }
    result
}

#[cfg(test)]
#[expect(clippy::single_range_in_vec_init)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use datafusion::arrow::compute::concat_batches;
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::datasource::physical_plan::parquet::RowGroupAccess;
    use datafusion::logical_expr::{Expr, col, lit};
    use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use datafusion::parquet::arrow::{ArrowWriter, ProjectionMask};
    use datafusion::parquet::file::metadata::{
        PageIndexPolicy, ParquetMetaDataReader, SortingColumn,
    };
    use datafusion::parquet::file::properties::{EnabledStatistics, WriterProperties};
    use std::sync::Arc;

    #[test]
    fn intersects_ranges() {
        assert_eq!(intersect(&[0..10, 20..30], &[5..25]), vec![5..10, 20..25]);
        assert_eq!(intersect(&[0..10], &[10..20]), Vec::<Range<usize>>::new());
        assert_eq!(intersect(&[0..10, 12..14], &[0..100]), vec![0..10, 12..14]);
    }

    #[test]
    fn search_skips_only_proven_prefix() {
        let before = [true, true, false, true, false];
        assert_eq!(search(0, before.len(), |i| before[i]), 2);
        assert_eq!(search(0, 0, |_| true), 0);
        assert_eq!(search(0, 3, |_| true), 3);
    }

    #[test]
    fn bounds_treat_null_as_smallest() {
        let with_nulls = ColumnBounds {
            min: Some(Value::Bytes(b"b")),
            max: Some(Value::Bytes(b"d")),
            exact: true,
            has_nulls: Some(true),
            all_null: Some(false),
        };
        assert!(matches!(with_nulls.lower(), Bound::Null));
        assert!(with_nulls.may_contain(&Target::Null));
        assert!(with_nulls.may_contain(&Target::In(vec![Value::Bytes(b"c")])));
        assert!(!with_nulls.may_contain(&Target::In(vec![Value::Bytes(b"e")])));
        assert!(!with_nulls.all_match(&Target::Null));

        let all_null = ColumnBounds {
            min: None,
            max: None,
            exact: true,
            has_nulls: Some(true),
            all_null: Some(true),
        };
        assert!(matches!(all_null.upper(), Bound::Null));
        assert!(all_null.all_match(&Target::Null));
        assert!(!all_null.may_contain(&Target::In(vec![Value::Bytes(b"a")])));

        let unknown = ColumnBounds::UNKNOWN;
        assert!(matches!(unknown.lower(), Bound::Null));
        assert!(matches!(unknown.upper(), Bound::Max));
        assert!(unknown.may_contain(&Target::Null));
        assert!(unknown.may_contain(&Target::In(vec![Value::Int(1)])));
    }

    /// Writes `batch` as an in-memory Parquet file sorted by all columns in order, with page
    /// statistics and the given row group / page row limits.
    fn write_parquet(
        batch: &RecordBatch,
        row_group_size: usize,
        page_rows: usize,
    ) -> (Arc<ParquetMetaData>, bytes::Bytes) {
        let sorting_columns = (0..batch.num_columns())
            .map(|i| SortingColumn {
                column_idx: i as i32,
                descending: false,
                nulls_first: true,
            })
            .collect();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(row_group_size))
            .set_data_page_row_count_limit(page_rows)
            .set_write_batch_size(1)
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_sorting_columns(Some(sorting_columns))
            .build();
        let mut buffer = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut buffer, batch.schema(), Some(props)).unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();

        let buffer = bytes::Bytes::from(buffer);
        let meta = ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .parse_and_finish(&buffer)
            .unwrap();
        (Arc::new(meta), buffer)
    }

    /// 3 row groups of 4 rows (2 pages of 2 rows each), sorted by `[graph, subject, predicate, object]`:
    /// - RG 0: P0 `(None, s1, p1, 10), (None, s1, p2, 20)` | P1 `(None, s2, p1, 10), (None, s3, p1, 10)`
    /// - RG 1: P0 `(None, s3, p2, 20), (None, s3, p3, 30)` | P1 `(None, s3, p4, 40), (None, s3, p5, 50)`
    /// - RG 2: P0 `(None, s5, p1, 10), (None, s5, p2, 20)` | P1 `(g1,   s1, p1, 10), (g1,   s2, p1, 10)`
    fn create_test_file() -> (Arc<Schema>, Arc<ParquetMetaData>) {
        let (schema, meta, _) = create_test_file_with_bytes();
        (schema, meta)
    }

    fn create_test_file_with_bytes() -> (Arc<Schema>, Arc<ParquetMetaData>, bytes::Bytes)
    {
        let schema = Arc::new(Schema::new(vec![
            Field::new("graph", DataType::Utf8, true),
            Field::new("subject", DataType::Utf8, false),
            Field::new("predicate", DataType::Utf8, false),
            Field::new("object", DataType::Int64, false),
        ]));
        let rows: &[(Option<&str>, &str, &str, i64)] = &[
            (None, "s1", "p1", 10),
            (None, "s1", "p2", 20),
            (None, "s2", "p1", 10),
            (None, "s3", "p1", 10),
            (None, "s3", "p2", 20),
            (None, "s3", "p3", 30),
            (None, "s3", "p4", 40),
            (None, "s3", "p5", 50),
            (None, "s5", "p1", 10),
            (None, "s5", "p2", 20),
            (Some("g1"), "s1", "p1", 10),
            (Some("g1"), "s2", "p1", 10),
        ];
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(rows.iter().map(|r| r.0).collect::<StringArray>()),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.2))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.3))),
            ],
        )
        .unwrap();
        let (meta, buffer) = write_parquet(&batch, 4, 2);
        assert_eq!(meta.num_row_groups(), 3);
        (schema, meta, buffer)
    }

    /// Decodes the requested edge-page columns for every row group in `edges`.
    fn decode_edges(
        meta: &ParquetMetaData,
        buffer: &bytes::Bytes,
        edges: &EdgePages<'_>,
    ) -> Vec<Vec<ArrayRef>> {
        edges
            .row_groups()
            .iter()
            .map(|rg| {
                if rg.columns().is_empty() {
                    return Vec::new();
                }
                let mask = ProjectionMask::leaves(
                    meta.file_metadata().schema_descr(),
                    rg.columns(),
                );
                let batches = ParquetRecordBatchReaderBuilder::try_new(buffer.clone())
                    .unwrap()
                    .with_projection(mask)
                    .with_row_groups(vec![rg.row_group()])
                    .with_row_selection(RowSelection::from_consecutive_ranges(
                        rg.rows().iter().cloned(),
                        rg.num_rows(),
                    ))
                    .build()
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();
                concat_batches(&batches[0].schema(), &batches)
                    .unwrap()
                    .columns()
                    .to_vec()
            })
            .collect()
    }

    /// Prunes like [`prune`] and refines the key. Returns the exact rows per refined row group.
    fn refine(filter: &Expr) -> Option<Vec<(usize, Vec<Range<usize>>)>> {
        let (schema, meta, buffer) = create_test_file_with_bytes();
        refine_file(filter, &schema, &meta, &buffer)
    }

    /// Like [`refine`], for the given file.
    fn refine_file(
        filter: &Expr,
        schema: &Schema,
        meta: &ParquetMetaData,
        buffer: &bytes::Bytes,
    ) -> Option<Vec<(usize, Vec<Range<usize>>)>> {
        let simple = SimpleFilter::try_new(filter, schema).unwrap();
        let selection = select(&simple, schema, meta);
        let edges = selection.edge_pages()?;
        let decoded = decode_edges(meta, buffer, &edges);
        edges
            .row_groups()
            .iter()
            .zip(&decoded)
            .map(|(rg, cols)| Some((rg.row_group(), rg.exact_rows(cols)?)))
            .collect()
    }

    #[test]
    fn refines_key_with_boundary_pages() {
        let default_graph = || col("graph").is_null();

        // s3 is in RG 0 Page 1 (rows 2..4, only row 3 matches) and all of RG 1 (fully matched).
        let filter = default_graph().and(col("subject").eq(lit("s3")));
        assert_eq!(refine(&filter), Some(vec![(0, vec![3..4])]));

        // One interval per value. In RG 2, graph is not constant and part of the refined key.
        let filter = default_graph()
            .and(col("subject").in_list(vec![lit("s1"), lit("s5")], false));
        assert_eq!(
            refine(&filter),
            Some(vec![(0, vec![0..2]), (2, vec![0..2])])
        );

        // The composite key (s1, p2) only matches row 1.
        let filter = default_graph()
            .and(col("subject").eq(lit("s1")))
            .and(col("predicate").eq(lit("p2")));
        assert_eq!(refine(&filter), Some(vec![(0, vec![1..2])]));

        // A key value between the rows of a page: no row matches.
        let filter = default_graph().and(col("subject").eq(lit("s25")));
        assert_eq!(refine(&filter), Some(vec![(0, vec![])]));

        // Without a key, nothing can be refined.
        let filter = col("object").eq(lit(10i64));
        assert_eq!(refine(&filter), None);
    }

    #[test]
    fn refines_key_with_multi_row_pages() {
        // Subject i has (i % 7) + 1 rows, such that the runs of subjects start and end in the
        // middle of pages (4 rows) and span multiple pages and row groups (16 rows).
        let subjects = (0..40)
            .flat_map(|i| (0..=i % 7).map(move |p| (format!("s{i:03}"), p)))
            .collect::<Vec<_>>();
        let schema = Arc::new(Schema::new(vec![
            Field::new("graph", DataType::Utf8, true),
            Field::new("subject", DataType::Utf8, false),
            Field::new("predicate", DataType::Utf8, false),
            Field::new("object", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::new_null(subjects.len())),
                Arc::new(
                    subjects
                        .iter()
                        .map(|(s, _)| Some(s.as_str()))
                        .collect::<StringArray>(),
                ),
                Arc::new(StringArray::from(vec!["p"; subjects.len()])),
                Arc::new(subjects.iter().map(|(_, p)| *p).collect::<Int64Array>()),
            ],
        )
        .unwrap();
        let (meta, buffer) = write_parquet(&batch, 16, 4);

        // The exact rows of each refined row group must be the rows of the subjects.
        let check = |values: &[&str]| {
            let filter = col("graph").is_null().and(
                col("subject").in_list(values.iter().map(|v| lit(*v)).collect(), false),
            );
            let refined = refine_file(&filter, &schema, &meta, &buffer)
                .expect("the key can be refined");
            assert!(!refined.is_empty());
            for (rg, rows) in refined {
                let first = 16 * rg;
                let expected = merge_ranges(
                    (first..(first + 16).min(subjects.len()))
                        .filter(|&row| values.contains(&subjects[row].0.as_str()))
                        .map(|row| row - first..row - first + 1),
                );
                assert_eq!(rows, expected, "row group {rg} for {values:?}");
            }
        };
        check(&["s006"]);
        check(&["s013", "s014"]);
        check(&["s001", "s010", "s020", "s027", "s034"]);
        check(&["s005", "s0055", "s039"]);
    }

    fn prune(
        filter: &Expr,
        schema: &Schema,
        meta: &ParquetMetaData,
    ) -> (ParquetAccessPlan, Vec<usize>) {
        let simple = SimpleFilter::try_new(filter, schema).expect("valid simple filter");
        let selection = select(&simple, schema, meta);
        let fully_matched = selection.fully_matched.clone();
        (selection.into_access_plan(), fully_matched)
    }

    /// The selection of the rows of a test file (sorted by all columns in order) that may match
    /// `simple`.
    fn select<'a>(
        simple: &'a SimpleFilter,
        schema: &Schema,
        meta: &'a ParquetMetaData,
    ) -> SortedRowSelection<'a> {
        let num_columns = meta.file_metadata().schema_descr().num_columns();
        let mut selection =
            SortedRowSelection::new_unchecked(meta, (0..num_columns).collect());
        selection.filter(simple, schema);
        selection
    }

    fn selected_rows(meta: &ParquetMetaData, plan: &ParquetAccessPlan) -> Vec<usize> {
        let mut selected = Vec::new();
        let mut current_row = 0;
        for (rg, access) in plan.inner().iter().enumerate() {
            let n = usize::try_from(meta.row_group(rg).num_rows()).unwrap();
            match access {
                RowGroupAccess::Skip => {}
                RowGroupAccess::Scan => {
                    selected.extend(current_row..current_row + n);
                }
                RowGroupAccess::Selection(selection) => {
                    let mut offset = current_row;
                    for selector in selection.iter() {
                        if !selector.skip {
                            selected.extend(offset..offset + selector.row_count);
                        }
                        offset += selector.row_count;
                    }
                }
            }
            current_row += n;
        }
        selected
    }

    #[test]
    fn edge_cases_pruning() {
        let (schema, meta) = create_test_file();

        // 1. Target strictly before file minimum -> all skipped
        let filter = col("graph").is_null().and(col("subject").eq(lit("s0")));
        let (plan, fully_matched) = prune(&filter, &schema, &meta);
        assert_eq!(selected_rows(&meta, &plan), Vec::<usize>::new());
        assert!(fully_matched.is_empty());

        // 2. Target strictly after default-graph maximum -> all skipped
        let filter = col("graph").is_null().and(col("subject").eq(lit("s9")));
        let (plan, fully_matched) = prune(&filter, &schema, &meta);
        assert_eq!(selected_rows(&meta, &plan), Vec::<usize>::new());
        assert!(fully_matched.is_empty());

        // 3. Target in gap between row groups ("s4" between "s3" in RG1 and "s5" in RG2)
        let filter = col("graph").is_null().and(col("subject").eq(lit("s4")));
        let (plan, fully_matched) = prune(&filter, &schema, &meta);
        assert_eq!(selected_rows(&meta, &plan), Vec::<usize>::new());
        assert!(fully_matched.is_empty());

        // 4. Target within single page (subject = "s2" in RG 0 Page 1: rows 2..4)
        let filter = col("graph").is_null().and(col("subject").eq(lit("s2")));
        let (plan, fully_matched) = prune(&filter, &schema, &meta);
        assert_eq!(selected_rows(&meta, &plan), vec![2, 3]);
        assert!(fully_matched.is_empty());

        // 5. Target in Page 0 of RG 0 (subject = "s1" -> rows 0..2)
        let filter = col("graph").is_null().and(col("subject").eq(lit("s1")));
        let (plan, fully_matched) = prune(&filter, &schema, &meta);
        assert_eq!(selected_rows(&meta, &plan), vec![0, 1]);
        assert!(fully_matched.is_empty());

        // 6. Target spanning across row group boundary:
        // "s3" is in RG 0 Page 1 (row 3) and all of RG 1 (rows 4..8).
        // RG 1 is fully matched!
        let filter = col("graph").is_null().and(col("subject").eq(lit("s3")));
        let (plan, fully_matched) = prune(&filter, &schema, &meta);
        assert_eq!(selected_rows(&meta, &plan), vec![2, 3, 4, 5, 6, 7]);
        assert!(fully_matched.contains(&1));

        // 7. Composite prefix: graph = NULL AND subject = "s1" AND predicate = "p2"
        // Matches row 1 in RG 0 Page 0. Page 0 has rows 0..2.
        let filter = col("graph")
            .is_null()
            .and(col("subject").eq(lit("s1")))
            .and(col("predicate").eq(lit("p2")));
        let (plan, _) = prune(&filter, &schema, &meta);
        assert_eq!(selected_rows(&meta, &plan), vec![0, 1]);

        // 8. Residual column pruning:
        // subject = "s1" selects RG 0 Page 0 (object bounds: [10, 20]).
        // object = 99 is pruned by page-level residual statistics!
        let filter = col("graph")
            .is_null()
            .and(col("subject").eq(lit("s1")))
            .and(col("object").eq(lit(99i64)));
        let (plan, _) = prune(&filter, &schema, &meta);
        assert_eq!(selected_rows(&meta, &plan), Vec::<usize>::new());

        // 9. Residual column matching:
        // object = 20 is within [10, 20] -> Page 0 is retained.
        let filter = col("graph")
            .is_null()
            .and(col("subject").eq(lit("s1")))
            .and(col("object").eq(lit(20i64)));
        let (plan, _) = prune(&filter, &schema, &meta);
        assert_eq!(selected_rows(&meta, &plan), vec![0, 1]);

        // 10. Named graph prefix:
        // graph = "g1" AND subject = "s1" -> matches RG 2 Page 1 (rows 10..12).
        let filter = col("graph").eq(lit("g1")).and(col("subject").eq(lit("s1")));
        let (plan, _) = prune(&filter, &schema, &meta);
        assert_eq!(selected_rows(&meta, &plan), vec![10, 11]);
    }

    #[test]
    fn in_lists_search_each_value() {
        let (schema, meta) = create_test_file();
        let default_graph = || col("graph").is_null();

        // s1 is in RG 0 Page 0 (rows 0..2), s5 in RG 2 Page 0 (rows 8..10). RG 1 is skipped.
        let filter = default_graph()
            .and(col("subject").in_list(vec![lit("s5"), lit("s1")], false));
        let (plan, _) = prune(&filter, &schema, &meta);
        assert_eq!(selected_rows(&meta, &plan), vec![0, 1, 8, 9]);
        assert!(matches!(plan.inner()[1], RowGroupAccess::Skip));

        // A disjunction of equalities is an IN list. s4 does not exist.
        let filter = default_graph().and(
            col("subject")
                .eq(lit("s4"))
                .or(col("subject").eq(lit("s2")))
                .or(col("subject").eq(lit("s1"))),
        );
        let (plan, _) = prune(&filter, &schema, &meta);
        assert_eq!(selected_rows(&meta, &plan), vec![0, 1, 2, 3]);

        // The IN list is part of the prefix: subject IN (s1, s3) AND predicate = p1 binary
        // searches (s1, p1) and (s3, p1). The latter only matches row 3 (RG 0 Page 1).
        let filter = default_graph()
            .and(col("subject").in_list(vec![lit("s1"), lit("s3")], false))
            .and(col("predicate").eq(lit("p1")));
        let simple = SimpleFilter::try_new(&filter, &schema).unwrap();
        assert_eq!(select(&simple, &schema, &meta).key.len(), 3);
        let (plan, _) = prune(&filter, &schema, &meta);
        assert_eq!(selected_rows(&meta, &plan), vec![0, 1, 2, 3]);

        // IN lists on named graphs.
        let filter = col("graph").in_list(vec![lit("g1"), lit("g2")], false);
        let (plan, fully_matched) = prune(&filter, &schema, &meta);
        assert_eq!(selected_rows(&meta, &plan), vec![10, 11]);
        assert!(fully_matched.is_empty());
    }

    #[test]
    fn ranges_end_the_prefix() {
        let (schema, meta) = create_test_file();
        let default_graph = || col("graph").is_null();

        // s3 is excluded: RG 0 Page 1 ends with s3 and RG 1 only contains s3.
        let filter = default_graph()
            .and(col("subject").gt(lit("s3")))
            .and(col("subject").lt_eq(lit("s5")));
        let simple = SimpleFilter::try_new(&filter, &schema).unwrap();
        assert!(!simple.has_residual());
        let (plan, _) = prune(&filter, &schema, &meta);
        assert_eq!(selected_rows(&meta, &plan), vec![8, 9]);

        // Without an upper bound, the named graph rows are excluded by `graph IS NULL`.
        let filter = default_graph().and(lit("s3").lt(col("subject")));
        let (plan, _) = prune(&filter, &schema, &meta);
        assert_eq!(selected_rows(&meta, &plan), vec![8, 9]);

        // A range after the prefix: s3 with object >= 40 is in RG 1 Page 1 only.
        let filter = default_graph()
            .and(col("subject").eq(lit("s3")))
            .and(col("object").gt_eq(lit(40i64)));
        let (plan, _) = prune(&filter, &schema, &meta);
        assert_eq!(selected_rows(&meta, &plan), vec![6, 7]);

        // A range never matches null.
        let filter = col("graph").gt_eq(lit("a"));
        let (plan, _) = prune(&filter, &schema, &meta);
        assert_eq!(selected_rows(&meta, &plan), vec![10, 11]);

        // An empty range.
        let filter = default_graph()
            .and(col("subject").gt(lit("s1")))
            .and(col("subject").lt(lit("s2")));
        let (plan, _) = prune(&filter, &schema, &meta);
        assert_eq!(selected_rows(&meta, &plan), Vec::<usize>::new());
    }

    #[test]
    fn combines_constraints_on_the_same_column() {
        let schema = Schema::new(vec![
            Field::new("subject", DataType::Utf8, false),
            Field::new("object", DataType::Utf8, false),
        ]);
        let filter = col("subject")
            .in_list(vec![lit("a"), lit("b"), lit("c")], false)
            .and(col("subject").eq(lit("b")).or(col("subject").eq(lit("d"))));
        let simple = SimpleFilter::try_new(&filter, &schema).unwrap();
        assert!(!simple.has_residual());
        assert_eq!(
            simple.constraints[0].constraint,
            Constraint::In(vec![ScalarValue::from("b")])
        );

        // Two lower bounds are not combined.
        let filter = col("subject").gt(lit("a")).and(col("subject").gt(lit("b")));
        assert!(
            SimpleFilter::try_new(&filter, &schema)
                .unwrap()
                .has_residual()
        );

        // Disjunctions over different columns, negated IN lists, and IN lists of only nulls are
        // not simple.
        let filter = col("subject").eq(lit("a")).or(col("object").eq(lit("b")));
        assert!(SimpleFilter::try_new(&filter, &schema).is_none());
        let filter = col("subject").in_list(vec![lit("a")], true);
        assert!(SimpleFilter::try_new(&filter, &schema).is_none());
        let filter = col("subject").in_list(vec![lit(ScalarValue::Utf8(None))], false);
        assert!(SimpleFilter::try_new(&filter, &schema).is_none());
    }

    #[test]
    fn casts_only_lossless_literals() {
        let schema = Schema::new(vec![Field::new("object", DataType::Int32, false)]);
        let filter = col("object").eq(lit(1i64));
        assert!(SimpleFilter::try_new(&filter, &schema).is_some());
        let filter = col("object").eq(lit(1.5f64));
        assert!(SimpleFilter::try_new(&filter, &schema).is_none());
    }

    #[test]
    fn file_constant_null_graph_is_part_of_prefix() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("graph", DataType::Utf8, true),
            Field::new("subject", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::new_null(3)),
                Arc::new(StringArray::from(vec!["s1", "s2", "s3"])),
            ],
        )
        .unwrap();
        let (meta, _) = write_parquet(&batch, 3, 3);

        let filter = col("subject").eq(lit("s2"));
        let simple = SimpleFilter::try_new(&filter, &schema).unwrap();
        let selection = select(&simple, &schema, &meta);
        assert_eq!(selection.key.len(), 2);
        assert_eq!(selection.key[0].target, Target::Null);

        // With named graphs present in the file, subject alone cannot form prefix.
        let (schema_with_named, meta_with_named) = create_test_file();
        let selection = select(&simple, &schema_with_named, &meta_with_named);
        assert!(selection.key.is_empty());
    }

    #[test]
    fn other_conjuncts_are_residual() {
        let schema = Schema::new(vec![
            Field::new("subject", DataType::Utf8, false),
            Field::new("object", DataType::Utf8, false),
        ]);
        let filter = col("subject")
            .eq(lit("a"))
            .and(col("subject").eq(col("object")));
        let simple = SimpleFilter::try_new(&filter, &schema).unwrap();
        assert!(simple.has_residual());
        assert_eq!(simple.constraints.len(), 1);

        let filter = col("subject").eq(col("object"));
        assert!(SimpleFilter::try_new(&filter, &schema).is_none());
    }

    #[test]
    fn file_constant_non_null_leading_columns_extend_prefix() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("graph", DataType::Utf8, true),
            Field::new("predicate", DataType::Utf8, false),
            Field::new("object", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![Some("g1"), Some("g1"), Some("g1")])),
                Arc::new(StringArray::from(vec!["p1", "p1", "p1"])),
                Arc::new(StringArray::from(vec!["o1", "o2", "o3"])),
            ],
        )
        .unwrap();
        let (meta, _) = write_parquet(&batch, 3, 3);

        // Both graph ("g1") and predicate ("p1") are constant across the file, so a filter on
        // object alone can binary search using the full prefix [g1, p1, o2].
        let filter = col("object").eq(lit("o2"));
        let simple = SimpleFilter::try_new(&filter, &schema).unwrap();
        let selection = select(&simple, &schema, &meta);
        assert_eq!(selection.key.len(), 3);
        assert_eq!(
            selection.key[0].target,
            Target::In(vec![Value::Bytes(b"g1")])
        );
        assert_eq!(
            selection.key[1].target,
            Target::In(vec![Value::Bytes(b"p1")])
        );
        assert_eq!(
            selection.key[2].target,
            Target::In(vec![Value::Bytes(b"o2")])
        );
    }

    #[test]
    fn page_index_offsets_are_read_from_the_footer() {
        let (_, meta) = create_test_file();
        assert!(SortedRowSelection::has_page_index_offsets(&meta, &[0, 1]));
        assert!(!SortedRowSelection::has_page_index_offsets(&meta, &[]));
        assert!(!SortedRowSelection::has_page_index_offsets(&meta, &[42]));
    }

    #[test]
    fn filters_narrow_the_selection_incrementally() {
        let (schema, meta) = create_test_file();
        let first = col("graph")
            .is_null()
            .and(col("subject").in_list(vec![lit("s1"), lit("s3")], false));
        let second = col("predicate").eq(lit("p1"));
        let first = SimpleFilter::try_new(&first, &schema).unwrap();
        let second = SimpleFilter::try_new(&second, &schema).unwrap();
        let mut selection = select(&first, &schema, &meta);
        assert_eq!(
            selected_rows(&meta, &selection.access_plan),
            vec![0, 1, 2, 3, 4, 5, 6, 7]
        );
        selection.filter(&second, &schema);
        assert_eq!(selection.key.len(), 3);

        // The same rows as a single filter with all conjuncts.
        let combined = col("graph")
            .is_null()
            .and(col("subject").in_list(vec![lit("s1"), lit("s3")], false))
            .and(col("predicate").eq(lit("p1")));
        let (plan, _) = prune(&combined, &schema, &meta);
        assert_eq!(
            selected_rows(&meta, &selection.access_plan),
            selected_rows(&meta, &plan)
        );
    }

    #[test]
    fn edges_only_decode_columns_in_question() {
        let (schema, meta) = create_test_file();
        // s3 starts in RG 0 Page 1 (s2, s3): the subject is decoded, while the graph is null in
        // all of RG 0 (and not part of its active key). RG 1 only contains s3 and is fully
        // matched. In RG 2, graph is not constant (null in page 0, g1 in page 1), but the rows
        // of s5 are in page 0, where all graphs are null and all subjects are s5. Hence, nothing
        // is decoded for RG 2.
        let filter = col("graph")
            .is_null()
            .and(col("subject").in_list(vec![lit("s3"), lit("s5")], false));
        let simple = SimpleFilter::try_new(&filter, &schema).unwrap();
        let selection = select(&simple, &schema, &meta);
        let edges = selection.edge_pages().unwrap();
        let columns = edges
            .row_groups()
            .iter()
            .map(|edges| (edges.row_group(), edges.columns()))
            .collect::<Vec<_>>();
        assert_eq!(columns, vec![(0, vec![1]), (2, vec![])]);
    }

    #[test]
    fn refinement_proves_the_key() {
        let (schema, meta, buffer) = create_test_file_with_bytes();
        let filter = col("graph")
            .is_null()
            .and(col("subject").eq(lit("s3")))
            .and(col("object").eq(lit(10i64)));
        let simple = SimpleFilter::try_new(&filter, &schema).unwrap();
        let mut selection = select(&simple, &schema, &meta);
        assert!(selection.proven_columns().is_empty());

        let edges = selection.edge_pages().unwrap();
        let decoded = decode_edges(&meta, &buffer, &edges);
        assert!(selection.refine(&edges, &decoded));

        // `object` is not part of the key (the prefix ends at predicate, which is unbound).
        assert_eq!(
            selection.proven_columns(),
            HashSet::from(["graph".to_owned(), "subject".to_owned()])
        );
        // RG 1 only has s3, but `object = 10` prunes it (its objects start at 20).
        assert_eq!(selected_rows(&meta, &selection.access_plan), vec![3]);
    }
}
