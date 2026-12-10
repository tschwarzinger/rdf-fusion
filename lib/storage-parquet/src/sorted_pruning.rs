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
//! [`SimpleFilter`] instead
//! 1. uses a binary search on the sort order prefix that is bound by the filter to find the row
//!    groups and the rows (via the page index) that may match, and
//! 2. checks the bounds of each constrained column directly (without building Arrow arrays) for
//!    the remaining row groups and pages, which also covers constrained columns outside the sort
//!    order prefix.
//!
//! An `IN` list in the prefix splits the search into one search per value. As the values are
//! sorted, each search starts where the previous one started. A range ends the prefix, as the
//! columns after it are not sorted across the range.
//!
//! # Sort order
//!
//! The sort order is taken from the `sorting_columns` of the first row group. Only ascending
//! columns with nulls first are used. The binary search over row groups assumes that the file is
//! sorted as a whole, not only within each row group (which is all that the Parquet specification
//! guarantees for `sorting_columns`). Hence, it is only used for files whose footer declares a
//! native RDF Fusion sort order (see `file_sort_order`). For other files (unsorted or in SPARQL
//! order), the bounds of each constrained column are still checked directly (step 2 above).
//!
//! # Null handling and constant columns
//!
//! `NULL` is the smallest value (nulls first). The statistics exclude nulls from the minimum and
//! maximum. Hence, the lower bound of a container with nulls is `NULL`. Patterns on the default
//! graph filter for `graph IS NULL`, which is a constraint like `graph = NULL`. If all quads of a
//! file are in the default graph, this conjunct is removed from the scan's filter. To still allow
//! a binary search, an unconstrained leading sort column that has the same value (or is null) in
//! every row of the file is treated as if it was constrained to that value.

use crate::writer_properties::file_sort_order;
use datafusion::arrow::array::{ArrayRef, AsArray};
use datafusion::arrow::compute::{CastOptions, cast_with_options};
use datafusion::arrow::datatypes::{
    DataType, Int32Type, Int64Type, Schema, UInt32Type, UInt64Type,
};
use datafusion::common::stats::Precision;
use datafusion::common::{ScalarValue, Statistics};
use datafusion::datasource::physical_plan::parquet::ParquetAccessPlan;
use datafusion::logical_expr::utils::{
    conjunction, split_binary, split_conjunction, split_conjunction_owned,
};
use datafusion::logical_expr::{BinaryExpr, Expr, Operator, expr::InList};
use datafusion::parquet::arrow::arrow_reader::RowSelection;
use datafusion::parquet::arrow::parquet_column;
use datafusion::parquet::basic::{ColumnOrder, SortOrder, Type as PhysicalType};
use datafusion::parquet::file::metadata::{ParquetMetaData, RowGroupMetaData};
use datafusion::parquet::file::page_index::column_index::ColumnIndexMetaData;
use datafusion::parquet::file::statistics::Statistics as ParquetStatistics;
use rdf_fusion_common::RdfSortOrder;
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
pub(crate) struct SimpleFilter {
    /// At most one constraint per column.
    constraints: Vec<ColumnConstraint>,
    /// Whether the filter has conjuncts that are not represented by `constraints`. If so, the
    /// result of the pruning must be refined with DataFusion's pruning.
    has_residual: bool,
}

impl SimpleFilter {
    /// Extracts the simple conjuncts of `filter`. Returns [`None`] if there is none.
    pub(crate) fn try_new(filter: &Expr, schema: &Schema) -> Option<Self> {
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
    pub(crate) fn remove_proven(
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
    pub(crate) fn has_residual(&self) -> bool {
        self.has_residual
    }

    /// Returns the values that a column must have for the filter to match (for pruning with Bloom
    /// filters).
    pub(crate) fn literal_guarantees(&self) -> Vec<(String, HashSet<ScalarValue>)> {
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

    /// Returns whether a file with the given `statistics` may contain matching rows.
    ///
    /// Like [`super::scan_builder`]'s `FileBoundStatistics`, inexact bounds are used as well, as
    /// they are bounds of the actual values.
    pub(crate) fn file_may_match(&self, statistics: &Statistics) -> bool {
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

    /// Resolves the constraints against the Parquet schema of a file. Constraints on columns whose
    /// statistics cannot be compared are dropped, and [`FilePruning::is_complete`] returns false.
    pub(crate) fn for_file<'a>(
        &'a self,
        schema: &Schema,
        meta: &'a ParquetMetaData,
    ) -> Option<FilePruning<'a>> {
        let is_natively_sorted =
            matches!(file_sort_order(meta), Some(RdfSortOrder::NativeOrder(_)));

        let parquet_schema = meta.file_metadata().schema_descr();
        let mut constraints = Vec::with_capacity(self.constraints.len());
        for c in &self.constraints {
            let Some((parquet_idx, _)) =
                parquet_column(parquet_schema, schema, &c.column)
            else {
                continue;
            };
            let Some(kind) = ValueKind::try_new(meta, parquet_idx) else {
                continue;
            };
            let Some(target) = c.constraint.resolve(kind) else {
                continue;
            };
            constraints.push(ResolvedConstraint {
                parquet_idx,
                kind,
                target,
                provable: c.complete.then_some(c.column.as_str()),
            });
        }
        if constraints.is_empty() {
            return None;
        }
        let is_complete =
            !self.has_residual && constraints.len() == self.constraints.len();
        let key = if is_natively_sorted {
            search_key(meta, &constraints)
        } else {
            Vec::new()
        };
        Some(FilePruning {
            meta,
            constraints,
            key,
            is_complete,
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
    constraints: &[ResolvedConstraint<'a>],
) -> Vec<ResolvedConstraint<'a>> {
    let Some(sorting_columns) = meta
        .row_groups()
        .first()
        .and_then(|rg| rg.sorting_columns())
    else {
        return Vec::new();
    };
    let mut key = Vec::new();
    let mut has_explicit = false;
    let mut has_in_list = false;
    let mut all_preceding_constant = true;
    for sorting_column in sorting_columns {
        if sorting_column.descending || !sorting_column.nulls_first {
            break;
        }
        let Ok(parquet_idx) = usize::try_from(sorting_column.column_idx) else {
            break;
        };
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
/// key, lexicographically. `bound` returns the bound of the key column at an index of `key`.
fn compare_key<'a>(
    key: &[ResolvedConstraint<'_>],
    interval: usize,
    side: Side,
    bound: impl Fn(usize, &ResolvedConstraint<'_>) -> Bound<'a>,
) -> Ordering {
    for (idx, part) in key.iter().enumerate() {
        let (lower, upper) = part.target.interval(interval);
        let endpoint = match side {
            Side::Lower => lower,
            Side::Upper => upper,
        };
        match bound(idx, part).cmp(&endpoint.bound) {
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
    for interval in 0..num_intervals {
        start = search(start, positions.end, |i| {
            compare_key(key, interval, Side::Lower, |_, part| {
                bounds(i, part).upper()
            }) == Ordering::Less
        });
        let end = search(start, positions.end, |i| {
            compare_key(key, interval, Side::Upper, |_, part| {
                bounds(i, part).lower()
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

/// The pruning of a single file.
pub(crate) struct FilePruning<'a> {
    meta: &'a ParquetMetaData,
    constraints: Vec<ResolvedConstraint<'a>>,
    /// The constraints on the sort order prefix, in the order of the sort order.
    key: Vec<ResolvedConstraint<'a>>,
    is_complete: bool,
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

impl<'a> FilePruning<'a> {
    /// Returns true if the pruning handles the entire filter. Otherwise, the result must be
    /// refined with DataFusion's pruning.
    pub(crate) fn is_complete(&self) -> bool {
        self.is_complete
    }

    /// Returns the columns whose conjuncts can be removed from the filter if the rows matching the
    /// key are selected exactly (see [`Self::key_refinements`]).
    pub(crate) fn provable_columns(&self) -> HashSet<String> {
        self.key
            .iter()
            .filter_map(|part| part.provable.map(str::to_owned))
            .collect()
    }

    /// Skips the row groups that cannot contain matching rows. Returns the (sorted) row groups in
    /// which all rows match the constraints.
    #[expect(clippy::single_range_in_vec_init)]
    pub(crate) fn prune_row_groups(
        &self,
        access_plan: &mut ParquetAccessPlan,
    ) -> Vec<usize> {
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
                access_plan.skip(rg);
            }
            next = range.end;
            for rg in range {
                let row_group = &row_groups[rg];
                let mut all_match = true;
                for c in &self.constraints {
                    let bounds = ColumnBounds::of_chunk(row_group, c.parquet_idx, c.kind);
                    if !bounds.may_contain(&c.target) {
                        access_plan.skip(rg);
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
            access_plan.skip(rg);
        }
        fully_matched
    }

    /// Returns the rows of the `row_group` that may match each interval of the key.
    #[expect(clippy::single_range_in_vec_init)]
    fn key_intervals<'k>(
        &'k self,
        row_group: &RowGroupMetaData,
        pages: &PageLookup<'_>,
        num_rows: usize,
    ) -> KeyIntervals<'k, 'a> {
        // Skip leading key columns that are already constant (matching their target) in this
        // row group, and stop at the first column without a page index.
        let active_key_start = self
            .key
            .iter()
            .take_while(|part| {
                ColumnBounds::of_chunk(row_group, part.parquet_idx, part.kind)
                    .all_match(&part.target)
            })
            .count();
        let active_key_end = active_key_start
            + self.key[active_key_start..]
                .iter()
                .take_while(|part| pages.has_page_index(part.parquet_idx))
                .count();
        let page_key = &self.key[active_key_start..active_key_end];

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
            active: &self.key[active_key_start..],
            complete: active_key_end == self.key.len(),
            intervals,
        }
    }

    /// Restricts the row groups in `access_plan`, except `fully_matched` (sorted), to the rows that
    /// may match according to the page index of `meta` (which must be the metadata of this file
    /// with the page index loaded).
    pub(crate) fn prune_pages(
        &self,
        meta: &ParquetMetaData,
        access_plan: &mut ParquetAccessPlan,
        fully_matched: &[usize],
    ) {
        let (Some(column_index), Some(offset_index)) =
            (meta.column_index(), meta.offset_index())
        else {
            return;
        };
        for rg in access_plan.row_group_indexes() {
            if fully_matched.binary_search(&rg).is_ok() {
                continue;
            }
            let (Some(column_index), Some(offset_index)) =
                (column_index.get(rg), offset_index.get(rg))
            else {
                continue;
            };
            let row_group = meta.row_group(rg);
            let num_rows = usize::try_from(row_group.num_rows()).unwrap_or(0);
            let pages = PageLookup {
                column_index,
                offset_index,
            };

            // The rows of the sort order prefix.
            let mut ranges =
                merge_ranges(self.key_intervals(row_group, &pages, num_rows).intervals);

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
            if ranges.is_empty() {
                access_plan.skip(rg);
            } else if !(ranges.len() == 1 && ranges[0] == (0..num_rows)) {
                access_plan.scan_selection(
                    rg,
                    RowSelection::from_consecutive_ranges(ranges.into_iter(), num_rows),
                );
            }
        }
    }

    /// Returns the rows that must be decoded to select exactly the rows that match the key in the
    /// row groups of `access_plan` (see [`KeyRefinement`]). Row groups in `fully_matched` (sorted)
    /// and row groups in which the key is constant need no refinement.
    ///
    /// Returns [`None`] if the matching rows cannot be selected exactly, for example, if the file is
    /// not natively sorted or a key column has no page index. `meta` must be the metadata of this
    /// file, with the page index loaded if the access plan has row groups that need refinement.
    pub(crate) fn key_refinements(
        &self,
        meta: &ParquetMetaData,
        access_plan: &ParquetAccessPlan,
        fully_matched: &[usize],
    ) -> Option<Vec<KeyRefinement<'_, 'a>>> {
        if self.key.is_empty() {
            return None;
        }
        let mut refinements = Vec::new();
        for rg in access_plan.row_group_indexes() {
            if fully_matched.binary_search(&rg).is_ok() {
                continue;
            }
            let row_group = meta.row_group(rg);
            if self.key.iter().all(|part| {
                ColumnBounds::of_chunk(row_group, part.parquet_idx, part.kind)
                    .all_match(&part.target)
            }) {
                continue;
            }
            let column_index = meta.column_index()?.get(rg)?;
            let offset_index = meta.offset_index()?.get(rg)?;
            let num_rows = usize::try_from(row_group.num_rows()).ok()?;
            let pages = PageLookup {
                column_index,
                offset_index,
            };
            let intervals = self.key_intervals(row_group, &pages, num_rows);
            if !intervals.complete || intervals.active.is_empty() {
                return None;
            }

            // The windows are the pages of the leading active key column that contain the first
            // and the last row of an interval.
            let locations = offset_index
                .get(intervals.active[0].parquet_idx)?
                .page_locations();
            let page_start = |page: usize| {
                locations.get(page).map_or(num_rows, |location| {
                    usize::try_from(location.first_row_index).unwrap_or(num_rows)
                })
            };
            let page_of = |row: usize| {
                locations
                    .partition_point(|l| {
                        usize::try_from(l.first_row_index).unwrap_or(0) <= row
                    })
                    .saturating_sub(1)
            };
            let windows = intervals
                .intervals
                .into_iter()
                .map(|range| {
                    if range.is_empty() {
                        return (range.clone(), range.clone(), range);
                    }
                    let start_window =
                        range.start..page_start(page_of(range.start) + 1).min(range.end);
                    let end_window =
                        page_start(page_of(range.end - 1)).max(range.start)..range.end;
                    (range, start_window, end_window)
                })
                .collect::<Vec<_>>();
            let mut rows = windows
                .iter()
                .flat_map(|(_, start, end)| [start.clone(), end.clone()])
                .collect::<Vec<_>>();
            rows.sort_unstable_by_key(|range| range.start);
            refinements.push(KeyRefinement {
                row_group: rg,
                num_rows,
                active: intervals.active,
                intervals: windows,
                rows: merge_ranges(rows),
            });
        }
        Some(refinements)
    }
}

/// The rows of a row group that must be decoded to select exactly the rows that match the key.
///
/// The rows that match an interval of the key are consecutive, as the file is sorted by the key.
/// The page index yields a range of pages that contains them. Hence, it suffices to decode the key
/// columns of the first and the last page (the windows) of this range: the matching rows start at
/// the first matching row of the first window and end after the last matching row of the last
/// window.
pub(crate) struct KeyRefinement<'k, 'a> {
    row_group: usize,
    num_rows: usize,
    /// The key columns that are not constant in the row group.
    active: &'k [ResolvedConstraint<'a>],
    /// The rows of each interval and the windows at its start and end.
    intervals: Vec<(Range<usize>, Range<usize>, Range<usize>)>,
    /// The rows to decode (sorted, disjoint).
    rows: Vec<Range<usize>>,
}

impl KeyRefinement<'_, '_> {
    pub(crate) fn row_group(&self) -> usize {
        self.row_group
    }

    pub(crate) fn num_rows(&self) -> usize {
        self.num_rows
    }

    /// The Parquet leaf columns to decode.
    pub(crate) fn columns(&self) -> Vec<usize> {
        self.active.iter().map(|part| part.parquet_idx).collect()
    }

    /// The rows to decode (sorted, disjoint).
    pub(crate) fn rows(&self) -> &[Range<usize>] {
        &self.rows
    }

    /// Returns the rows that match the key (sorted, disjoint), given the decoded [`Self::rows`] of
    /// the [`Self::columns`]. Returns [`None`] if they cannot be determined from the windows (e.g.,
    /// the page index is not tight), or if a column has an unsupported type.
    pub(crate) fn exact_rows(&self, columns: &[ArrayRef]) -> Option<Vec<Range<usize>>> {
        if columns.len() != self.active.len() {
            return None;
        }
        let mut offsets = Vec::with_capacity(self.rows.len());
        let mut offset = 0;
        for range in &self.rows {
            offsets.push(offset);
            offset += range.len();
        }
        if columns.iter().any(|column| column.len() != offset) {
            return None;
        }
        let unsupported = Cell::new(false);
        let bound = |row: usize, idx: usize| {
            let i = self.rows.partition_point(|range| range.end <= row);
            let position = offsets[i] + (row - self.rows[i].start);
            match value_at(&columns[idx], self.active[idx].kind, position) {
                Some(Some(value)) => Bound::Value(value),
                Some(None) => Bound::Null,
                None => {
                    unsupported.set(true);
                    Bound::Null
                }
            }
        };
        // The rows of a window that match the interval. The window is sorted by the key. Hence,
        // the rows before the interval come first, followed by the matching rows and the rows
        // after the interval.
        let matching = |interval: usize, window: &Range<usize>| {
            let start = search(window.start, window.end, |row| {
                compare_key(self.active, interval, Side::Lower, |idx, _| bound(row, idx))
                    == Ordering::Less
            });
            let end = search(start, window.end, |row| {
                compare_key(self.active, interval, Side::Upper, |idx, _| bound(row, idx))
                    != Ordering::Greater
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
            if start_window.end >= end_window.start {
                // All rows of the interval are decoded.
                let rows = matching(interval, range);
                if !rows.is_empty() {
                    exact.push(rows);
                }
                continue;
            }
            // If no row of the first window matches, the matching rows start in the last window
            // if its first row does not match. Likewise for their end.
            let first = matching(interval, start_window);
            let last = matching(interval, end_window);
            let start = if !first.is_empty() {
                first.start
            } else if !last.is_empty() && last.start > end_window.start {
                last.start
            } else {
                return None;
            };
            let end = if !last.is_empty() {
                last.end
            } else if !first.is_empty() && first.end < start_window.end {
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
    use crate::writer_properties::PARQUET_FILE_SORT_ORDER_KEY;
    use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use datafusion::arrow::compute::concat_batches;
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::datasource::physical_plan::parquet::RowGroupAccess;
    use datafusion::logical_expr::{Expr, col, lit};
    use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use datafusion::parquet::arrow::{ArrowWriter, ProjectionMask};
    use datafusion::parquet::file::metadata::{
        KeyValue, PageIndexPolicy, ParquetMetaDataReader, SortingColumn,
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

    /*
     * Fixed test dataset layout:
     * 3 row groups of 4 rows each = 12 rows total.
     * Page row count limit = 2 -> 2 pages per row group.
     * Sort order: [graph (nulls first), subject, predicate, object]
     *
     *  +-----------------------------------------------------------------------------------------------+
     *  | Row Group 0 (rows 0..4)                                                                       |
     *  |   Page 0 (rows 0..2): [Row 0: (None, "s1", "p1", 10), Row 1: (None, "s1", "p2", 20)]          |
     *  |   Page 1 (rows 2..4): [Row 2: (None, "s2", "p1", 10), Row 3: (None, "s3", "p1", 10)]          |
     *  +-----------------------------------------------------------------------------------------------+
     *  | Row Group 1 (rows 4..8)                                                                       |
     *  |   Page 0 (rows 4..6): [Row 4: (None, "s3", "p2", 20), Row 5: (None, "s3", "p3", 30)]          |
     *  |   Page 1 (rows 6..8): [Row 6: (None, "s3", "p4", 40), Row 7: (None, "s3", "p5", 50)]          |
     *  +-----------------------------------------------------------------------------------------------+
     *  | Row Group 2 (rows 8..12)                                                                      |
     *  |   Page 0 (rows 8..10):  [Row 8: (None, "s5", "p1", 10),  Row 9: (None, "s5", "p2", 20)]       |
     *  |   Page 1 (rows 10..12): [Row 10: ("g1", "s1", "p1", 10), Row 11: ("g1", "s2", "p1", 10)]      |
     *  +-----------------------------------------------------------------------------------------------+
     */
    fn create_test_file(with_metadata: bool) -> (Arc<Schema>, Arc<ParquetMetaData>) {
        let (schema, meta, _) = create_test_file_with_bytes(with_metadata);
        (schema, meta)
    }

    fn create_test_file_with_bytes(
        with_metadata: bool,
    ) -> (Arc<Schema>, Arc<ParquetMetaData>, bytes::Bytes) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("graph", DataType::Utf8, true),
            Field::new("subject", DataType::Utf8, false),
            Field::new("predicate", DataType::Utf8, false),
            Field::new("object", DataType::Int64, false),
        ]));

        let rows: Vec<(Option<&str>, &str, &str, i64)> = vec![
            // RG 0, Page 0
            (None, "s1", "p1", 10),
            (None, "s1", "p2", 20),
            // RG 0, Page 1
            (None, "s2", "p1", 10),
            (None, "s3", "p1", 10),
            // RG 1, Page 0
            (None, "s3", "p2", 20),
            (None, "s3", "p3", 30),
            // RG 1, Page 1
            (None, "s3", "p4", 40),
            (None, "s3", "p5", 50),
            // RG 2, Page 0
            (None, "s5", "p1", 10),
            (None, "s5", "p2", 20),
            // RG 2, Page 1
            (Some("g1"), "s1", "p1", 10),
            (Some("g1"), "s2", "p1", 10),
        ];

        let graph = rows.iter().map(|(g, _, _, _)| *g).collect::<StringArray>();
        let subject = rows
            .iter()
            .map(|(_, s, _, _)| Some(*s))
            .collect::<StringArray>();
        let predicate = rows
            .iter()
            .map(|(_, _, p, _)| Some(*p))
            .collect::<StringArray>();
        let object = rows.iter().map(|(_, _, _, o)| *o).collect::<Int64Array>();

        let columns: Vec<ArrayRef> = vec![
            Arc::new(graph),
            Arc::new(subject),
            Arc::new(predicate),
            Arc::new(object),
        ];
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();

        let sorting_columns = vec![
            SortingColumn {
                column_idx: 0,
                descending: false,
                nulls_first: true,
            },
            SortingColumn {
                column_idx: 1,
                descending: false,
                nulls_first: true,
            },
            SortingColumn {
                column_idx: 2,
                descending: false,
                nulls_first: true,
            },
            SortingColumn {
                column_idx: 3,
                descending: false,
                nulls_first: true,
            },
        ];

        let mut builder = WriterProperties::builder()
            .set_max_row_group_row_count(Some(4))
            .set_data_page_row_count_limit(2)
            .set_write_batch_size(1)
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_sorting_columns(Some(sorting_columns));

        if with_metadata {
            builder = builder.set_key_value_metadata(Some(vec![KeyValue {
                key: PARQUET_FILE_SORT_ORDER_KEY.to_owned(),
                value: Some("Native(GSPO)".to_owned()),
            }]));
        }

        let props = builder.build();
        let mut buffer = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut buffer, Arc::clone(&schema), Some(props)).unwrap();
        for chunk in 0..3 {
            let slice = batch.slice(chunk * 4, 4);
            writer.write(&slice).unwrap();
        }
        writer.close().unwrap();

        let buffer = bytes::Bytes::from(buffer);
        let meta = ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .parse_and_finish(&buffer)
            .unwrap();

        assert_eq!(meta.num_row_groups(), 3);
        (schema, Arc::new(meta), buffer)
    }

    /// Prunes like [`prune`] and refines the key. Returns the exact rows per refined row group.
    fn refine(filter: &Expr) -> Option<Vec<(usize, Vec<Range<usize>>)>> {
        let (schema, meta, buffer) = create_test_file_with_bytes(true);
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
        let pruning = simple.for_file(schema, meta).unwrap();
        let mut plan = ParquetAccessPlan::new_all(meta.num_row_groups());
        let fully_matched = pruning.prune_row_groups(&mut plan);
        pruning.prune_pages(meta, &mut plan, &fully_matched);
        let refinements = pruning.key_refinements(meta, &plan, &fully_matched)?;
        let mut result = Vec::new();
        for refinement in &refinements {
            let mask = ProjectionMask::leaves(
                meta.file_metadata().schema_descr(),
                refinement.columns(),
            );
            let batches = ParquetRecordBatchReaderBuilder::try_new(buffer.clone())
                .unwrap()
                .with_projection(mask)
                .with_row_groups(vec![refinement.row_group()])
                .with_row_selection(RowSelection::from_consecutive_ranges(
                    refinement.rows().iter().cloned(),
                    refinement.num_rows(),
                ))
                .build()
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            let batch = concat_batches(&batches[0].schema(), &batches).unwrap();
            result.push((
                refinement.row_group(),
                refinement.exact_rows(batch.columns())?,
            ));
        }
        Some(result)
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
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(16))
            .set_data_page_row_count_limit(4)
            .set_write_batch_size(1)
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_sorting_columns(Some(
                (0..4)
                    .map(|column_idx| SortingColumn {
                        column_idx,
                        descending: false,
                        nulls_first: true,
                    })
                    .collect(),
            ))
            .set_key_value_metadata(Some(vec![KeyValue {
                key: PARQUET_FILE_SORT_ORDER_KEY.to_owned(),
                value: Some("Native(GSPO)".to_owned()),
            }]))
            .build();
        let mut buffer = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut buffer, Arc::clone(&schema), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let buffer = bytes::Bytes::from(buffer);
        let meta = ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .parse_and_finish(&buffer)
            .unwrap();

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
        let pruning = simple
            .for_file(schema, meta)
            .expect("valid pruning for file");
        let mut plan = ParquetAccessPlan::new_all(meta.num_row_groups());
        let fully_matched = pruning.prune_row_groups(&mut plan);
        pruning.prune_pages(meta, &mut plan, &fully_matched);
        (plan, fully_matched)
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
        let (schema, meta) = create_test_file(true);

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
        let (schema, meta) = create_test_file(true);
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
        assert_eq!(simple.for_file(&schema, &meta).unwrap().key.len(), 3);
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
        let (schema, meta) = create_test_file(true);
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
        // When graph is constant NULL across the entire file,
        // a query on subject automatically includes graph = NULL in prefix.
        let schema = Arc::new(Schema::new(vec![
            Field::new("graph", DataType::Utf8, true),
            Field::new("subject", DataType::Utf8, false),
        ]));
        let rows: Vec<(Option<&str>, &str)> =
            vec![(None, "s1"), (None, "s2"), (None, "s3")];
        let graph = rows.iter().map(|(g, _)| *g).collect::<StringArray>();
        let subject = rows.iter().map(|(_, s)| Some(*s)).collect::<StringArray>();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(graph), Arc::new(subject)],
        )
        .unwrap();
        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_sorting_columns(Some(vec![
                SortingColumn {
                    column_idx: 0,
                    descending: false,
                    nulls_first: true,
                },
                SortingColumn {
                    column_idx: 1,
                    descending: false,
                    nulls_first: true,
                },
            ]))
            .set_key_value_metadata(Some(vec![KeyValue {
                key: PARQUET_FILE_SORT_ORDER_KEY.to_owned(),
                value: Some("Native(GS)".to_owned()),
            }]))
            .build();
        let mut buffer = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut buffer, Arc::clone(&schema), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let meta = ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .parse_and_finish(&bytes::Bytes::from(buffer))
            .unwrap();

        let filter = col("subject").eq(lit("s2"));
        let simple = SimpleFilter::try_new(&filter, &schema).unwrap();
        let pruning = simple.for_file(&schema, &meta).unwrap();
        assert_eq!(pruning.key.len(), 2);
        assert_eq!(pruning.key[0].target, Target::Null);

        // With named graphs present in the file, subject alone cannot form prefix
        let (schema_with_named, meta_with_named) = create_test_file(true);
        let pruning = simple
            .for_file(&schema_with_named, &meta_with_named)
            .unwrap();
        assert!(pruning.key.is_empty());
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
    fn uses_direct_bound_pruning_without_sort_order_metadata() {
        let (schema, meta) = create_test_file(false);
        let filter = col("subject").eq(lit("s1"));
        let simple = SimpleFilter::try_new(&filter, &schema).unwrap();
        let pruning = simple.for_file(&schema, &meta).unwrap();
        assert!(pruning.key.is_empty());
        assert!(pruning.is_complete());
    }

    #[test]
    fn uses_direct_bound_pruning_for_sparql_sort_order() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "subject",
            DataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringArray::from(vec!["s1"]))],
        )
        .unwrap();
        let props = WriterProperties::builder()
            .set_key_value_metadata(Some(vec![KeyValue {
                key: PARQUET_FILE_SORT_ORDER_KEY.to_owned(),
                value: Some("S".to_owned()),
            }]))
            .build();
        let mut buffer = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut buffer, Arc::clone(&schema), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let meta = ParquetMetaDataReader::new()
            .parse_and_finish(&bytes::Bytes::from(buffer))
            .unwrap();

        let filter = col("subject").eq(lit("s1"));
        let simple = SimpleFilter::try_new(&filter, &schema).unwrap();
        let pruning = simple.for_file(&schema, &meta).unwrap();
        assert!(pruning.key.is_empty());
        assert!(pruning.is_complete());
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
        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_sorting_columns(Some(vec![
                SortingColumn {
                    column_idx: 0,
                    descending: false,
                    nulls_first: true,
                },
                SortingColumn {
                    column_idx: 1,
                    descending: false,
                    nulls_first: true,
                },
                SortingColumn {
                    column_idx: 2,
                    descending: false,
                    nulls_first: true,
                },
            ]))
            .set_key_value_metadata(Some(vec![KeyValue {
                key: PARQUET_FILE_SORT_ORDER_KEY.to_owned(),
                value: Some("Native(GPO)".to_owned()),
            }]))
            .build();
        let mut buffer = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut buffer, Arc::clone(&schema), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let meta = ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .parse_and_finish(&bytes::Bytes::from(buffer))
            .unwrap();

        // Both graph ("g1") and predicate ("p1") are constant across the file, so a filter on
        // object alone can binary search using the full prefix [g1, p1, o2].
        let filter = col("object").eq(lit("o2"));
        let simple = SimpleFilter::try_new(&filter, &schema).unwrap();
        let pruning = simple.for_file(&schema, &meta).unwrap();
        assert_eq!(pruning.key.len(), 3);
        assert_eq!(pruning.key[0].target, Target::In(vec![Value::Bytes(b"g1")]));
        assert_eq!(pruning.key[1].target, Target::In(vec![Value::Bytes(b"p1")]));
        assert_eq!(pruning.key[2].target, Target::In(vec![Value::Bytes(b"o2")]));
    }
}
