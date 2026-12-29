//! Extraction of `IN` list conditions from dynamic filters.

use datafusion::common::ScalarValue;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr, CaseExpr, Column, InListExpr, Literal,
};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use std::collections::HashSet;
use std::sync::Arc;

/// A necessary condition `column IN (values)` of a filter.
#[derive(Debug, Clone, PartialEq)]
pub struct InListCondition {
    /// The name of the column.
    pub column: String,
    /// The index of the column in the input schema.
    pub column_index: usize,
    /// The distinct, non-null values of the `IN` list.
    pub values: Vec<ScalarValue>,
    /// Whether DataFusion's Parquet pruning, which a scan applies when opening a file, uses this
    /// condition. This is the case for an `IN` list of a single column with at most
    /// `max_in_list_size` values.
    pub pruned_on_open: bool,
}

/// Returns the conditions `column IN (values)` that every row matching `expr` fulfills.
///
/// HashJoinExec creates the following filters:
/// - `CollectLeft`: `col >= min AND col <= max AND col IN (SET) ([..])` (the IN list is missing if
///   the build side has too many distinct values). For a join on multiple columns, the IN list
///   contains tuples: `struct(col0, col1) IN (SET) ([{c0:..,c1:..}, ...])`. Each column is
///   restricted to the values of its field (see `struct_in_list_conditions`).
/// - `Partitioned`: `CASE hash(col) % n WHEN 0 THEN <filter of partition 0> ... ELSE false END`.
///   A row matches the filter of at most one partition. Hence, a column is restricted to the union
///   of the IN lists of all partitions, if each partition has an IN list for it.
pub fn in_list_conditions(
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
            let pruned_on_open = values.len() <= max_in_list_size;
            // A null value never matches.
            let mut values = values
                .into_iter()
                .filter(|v| !v.is_null())
                .collect::<Vec<_>>();
            dedup_preserve_order(&mut values);
            return vec![InListCondition {
                column: column.name().to_owned(),
                column_index: column.index(),
                values,
                pruned_on_open,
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
                    column_index: condition.column_index,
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
                column_index: column.index(),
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

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, StringArray, StructArray};
    use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema};
    use datafusion::config::ConfigOptions;
    use datafusion::functions::core::r#struct as struct_func;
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

    fn condition(column: &str, column_index: usize, values: &[&str]) -> InListCondition {
        InListCondition {
            column: column.to_owned(),
            column_index,
            values: values.iter().map(|v| ScalarValue::from(*v)).collect(),
            pruned_on_open: false,
        }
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
                ..condition("subject", 0, &["a", "b"])
            }]
        );
    }

    #[test]
    fn deduplicates_single_column_in_list() {
        let expr = in_list("subject", &["b", "a", "b", "c", "a"]);
        assert_eq!(
            in_list_conditions(&expr, 20),
            vec![InListCondition {
                pruned_on_open: true,
                ..condition("subject", 0, &["b", "a", "c"])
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
            vec![condition("subject", 0, &values)]
        );
        assert_eq!(
            in_list_conditions(&in_list("subject", &values), max_in_list_size + 1),
            vec![InListCondition {
                pruned_on_open: true,
                ..condition("subject", 0, &values)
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
            vec![condition("subject", 0, &["a", "b", "c"])]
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
                condition("subject", 0, &["a", "b", "c"]),
                condition("object", 1, &["x", "y"]),
            ]
        );
    }

    #[test]
    fn struct_in_list_ignores_non_columns_and_null_fields() {
        let with_null = subject_object_in_list(&[("a", Some("x")), ("b", None)]);
        assert_eq!(
            in_list_conditions(&with_null, 20),
            vec![condition("subject", 0, &["a", "b"])]
        );

        let schema = schema();
        let with_literal = struct_in_list(
            vec![col("subject", &schema).unwrap(), lit("const")],
            &[("a", Some("const")), ("b", Some("const"))],
        );
        assert_eq!(
            in_list_conditions(&with_literal, 20),
            vec![condition("subject", 0, &["a", "b"])]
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
                condition("subject", 0, &["a", "b", "c"]),
                condition("object", 1, &["x", "y"]),
            ]
        );
    }
}
