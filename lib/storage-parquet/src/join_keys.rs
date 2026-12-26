//! Scanning with the join keys that a hash join pushes down (see [`KeyedScan`]).

use crate::pruned_predicate::PrunedPredicateExpr;
use crate::pruning::SimpleFilter;
use crate::reader::ParquetMetadataFetcher;
use datafusion::common::ScalarValue;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::{ParquetAccessPlan, RowGroupAccess};
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfig, FileScanConfigBuilder, ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::DataFusionError;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, Operator, col as logical_col, lit as logical_lit};
use datafusion::parquet::file::metadata::PageIndexPolicy;
use datafusion::physical_expr::ScalarFunctionExpr;
use datafusion::physical_expr::expressions::{
    BinaryExpr, CaseExpr, Column, DynamicFilterPhysicalExpr, InListExpr, Literal, lit,
};
use datafusion::physical_expr::utils::{conjunction, split_conjunction};
use datafusion::physical_plan::PhysicalExpr;
use futures::{FutureExt, StreamExt, TryStreamExt};
use rdf_fusion_common::DFResult;
use std::collections::HashSet;
use std::fmt::{Display, Formatter};
use std::sync::Arc;

/// The maximum number of keys that are checked against Bloom filters.
///
/// A row group is only skipped if its Bloom filter contains none of the keys. With more keys, it
/// becomes likely that the row group contains one of them, or that there is a false positive.
const MAX_BLOOM_FILTER_KEYS: usize = 8;

/// The minimum number of rows to scan per row group for checking Bloom filters.
///
/// Reading a Bloom filter takes a request to the object store (about 64 KiB per row group with
/// the default options). For fewer rows, scanning them is as cheap as checking the filter.
const MIN_BLOOM_FILTER_ROWS: usize = 64 * 1024;

/// A scan that uses the join keys of its dynamic filters.
///
/// If the build side of a hash join has few distinct keys, HashJoinExec pushes `column IN (keys)`
/// into the scan of the probe side. DataFusion's Parquet source uses this list inefficiently:
/// - It expands the list into a comparison with the statistics for every key. This expansion is
///   evaluated for the row groups and again for every row group that is checked against Bloom
///   filters. For 100 keys, this takes longer than scanning 100,000 rows.
/// - It checks the Bloom filters of all row groups, no matter how many keys there are, and how
///   few rows are left to scan.
/// - It does not prune pages with more than 20 keys (regardless of `max_in_list_size`).
/// - The list contains the join column of *every* row of the build side. For example, 43 distinct
///   keys may result in a list of 65,000 values, all of which are visited multiple times.
///
/// Hence, this scan prunes the files with the distinct keys itself, by searching the bounds of
/// the remaining row groups and pages in the sorted keys. Then, the lists are hidden from the
/// Parquet source, which only evaluates them for the rows. The exception are lists for which
/// checking Bloom filters is worthwhile (see `use_bloom_filters`).
///
/// The result of the join does not depend on its dynamic filter. Hence, it does not matter that
/// the new filter may be weaker, e.g., as it filters each column of a multi-column join separately.
#[derive(Debug)]
pub(crate) struct KeyedScan {
    /// The necessary conditions of the dynamic filters.
    pub(crate) conditions: Vec<InListCondition>,
    /// The scan with the pruned files and the new filter.
    pub(crate) scan: Arc<DataSourceExec>,
    selected: SelectedRows,
}

/// For example, `[3 values of subject, scanning 300 rows in 3 row groups]`.
impl Display for KeyedScan {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "[")?;
        for condition in &self.conditions {
            write!(
                f,
                "{} values of {}, ",
                condition.values.len(),
                condition.column
            )?;
        }
        let SelectedRows { rows, row_groups } = self.selected;
        write!(f, "scanning {rows} rows in {row_groups} row groups]")
    }
}

/// The join keys in the dynamic filters of a scan.
#[derive(Debug)]
pub(crate) struct JoinKeys {
    /// The necessary conditions of the dynamic filters with a list of keys.
    conditions: Vec<InListCondition>,
    /// The conjuncts of the predicate that are not covered by the `conditions`.
    other_conjuncts: Vec<Arc<dyn PhysicalExpr>>,
}

impl JoinKeys {
    /// Returns the join keys in the current dynamic filters of `scan`. Returns [`None`] if there is
    /// no dynamic filter with a list of keys.
    ///
    /// This must be called after the join has completed its filter, i.e., on the first poll of the
    /// probe side. Incomplete dynamic filters (e.g., from a TopK) are left unchanged.
    pub(crate) fn find(scan: &DataSourceExec) -> Option<Self> {
        let config = scan.data_source().downcast_ref::<FileScanConfig>()?;
        config.file_source().downcast_ref::<ParquetSource>()?;
        let predicate = config.file_source().filter()?;

        let mut conditions: Vec<InListCondition> = Vec::new();
        let mut other_conjuncts = Vec::new();
        for conjunct in split_conjunction(&predicate) {
            let from_conjunct = complete_dynamic_filter(conjunct)
                .map(|filter| in_list_conditions(&filter))
                .unwrap_or_default();
            if from_conjunct.is_empty() {
                other_conjuncts.push(Arc::clone(conjunct));
            }
            conditions.extend(from_conjunct);
        }
        (!conditions.is_empty()).then_some(Self {
            conditions,
            other_conjuncts,
        })
    }
}

impl KeyedScan {
    /// Creates the scan that uses the join `keys` of `scan`. Returns [`None`] if `scan` does not
    /// read Parquet files.
    pub(crate) async fn try_new(
        scan: &DataSourceExec,
        keys: &JoinKeys,
        context: &TaskContext,
    ) -> DFResult<Option<Self>> {
        let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() else {
            return Ok(None);
        };
        let Some(source) = config.file_source().downcast_ref::<ParquetSource>() else {
            return Ok(None);
        };
        let JoinKeys {
            conditions,
            other_conjuncts,
        } = keys;

        let (file_groups, selected) = prune_files(config, conditions, context).await?;
        let bloom_filters_enabled =
            source.table_parquet_options().global.bloom_filter_on_read;
        let schema = config.file_schema();
        let filters = conditions
            .iter()
            .map(|condition| {
                let filter = condition.to_physical_expr(schema)?;
                let visible = bloom_filters_enabled
                    && use_bloom_filters(condition.values.len(), &selected);
                Ok(if visible {
                    filter
                } else {
                    PrunedPredicateExpr::wrap_conjuncts(&filter)
                })
            })
            .collect::<DFResult<Vec<_>>>()?;
        let predicate = conjunction(other_conjuncts.iter().cloned().chain(filters));

        let config = FileScanConfigBuilder::from(config.clone())
            .with_source(Arc::new(source.with_predicate(predicate)))
            .with_file_groups(file_groups)
            .build();
        Ok(Some(Self {
            conditions: conditions.clone(),
            scan: DataSourceExec::from_data_source(config),
            selected,
        }))
    }
}

/// Returns whether checking `num_keys` keys against Bloom filters is likely to be cheaper than
/// scanning the `selected` rows.
fn use_bloom_filters(num_keys: usize, selected: &SelectedRows) -> bool {
    num_keys <= MAX_BLOOM_FILTER_KEYS
        && selected.rows >= selected.row_groups.saturating_mul(MIN_BLOOM_FILTER_ROWS)
}

/// The rows that remain after pruning.
#[derive(Debug, Clone, Copy, Default)]
struct SelectedRows {
    rows: usize,
    row_groups: usize,
}

/// Restricts the access plans of the files to the pages that may contain matching rows. Files
/// without any such pages are removed.
async fn prune_files(
    config: &FileScanConfig,
    conditions: &[InListCondition],
    context: &TaskContext,
) -> DFResult<(Vec<FileGroup>, SelectedRows)> {
    let store = context
        .runtime_env()
        .object_store(&config.object_store_url)?;
    let fetcher = &ParquetMetadataFetcher::from_task_context(context, store);
    let options = context.session_config().options();
    let page_index_policy = if options.execution.parquet.enable_page_index {
        PageIndexPolicy::Optional
    } else {
        PageIndexPolicy::Skip
    };
    let schema = config.file_schema();
    let filter = &SimpleFilter::try_new(&in_list_filter(conditions), schema);

    let files = config
        .file_groups
        .iter()
        .enumerate()
        .flat_map(|(group, files)| files.iter().map(move |file| (group, file.clone())))
        .collect::<Vec<_>>();
    let pruned: Vec<(usize, PartitionedFile, SelectedRows)> =
        futures::stream::iter(files)
            .map(|(group, file)| async move {
                let meta = fetcher.fetch(&file.object_meta, page_index_policy).await?;
                let mut access_plan = file
                    .extension::<ParquetAccessPlan>()
                    .cloned()
                    .unwrap_or_else(|| ParquetAccessPlan::new_all(meta.num_row_groups()));
                if let Some(filter) = filter {
                    filter.prune_pages(&meta, schema, &mut access_plan);
                }
                let row_groups = access_plan.row_group_indexes();
                let rows = row_groups
                    .iter()
                    .map(|&idx| match &access_plan.inner()[idx] {
                        RowGroupAccess::Skip => 0,
                        RowGroupAccess::Scan => {
                            usize::try_from(meta.row_group(idx).num_rows()).unwrap_or(0)
                        }
                        RowGroupAccess::Selection(selection) => selection.row_count(),
                    })
                    .sum();
                let selected = SelectedRows {
                    rows,
                    row_groups: row_groups.len(),
                };
                let file = file.with_extension(access_plan);
                Ok::<_, DataFusionError>((group, file, selected))
            })
            .buffered(options.execution.meta_fetch_concurrency.get())
            .try_collect()
            .await?;

    let mut groups = vec![Vec::new(); config.file_groups.len()];
    let mut total = SelectedRows::default();
    for (group, file, selected) in pruned {
        if selected.row_groups > 0 {
            groups[group].push(file);
            total.rows += selected.rows;
            total.row_groups += selected.row_groups;
        }
    }
    Ok((groups.into_iter().map(FileGroup::new).collect(), total))
}

/// Returns the current expression of a dynamic filter that does not change anymore.
pub(crate) fn complete_dynamic_filter(
    expr: &Arc<dyn PhysicalExpr>,
) -> Option<Arc<dyn PhysicalExpr>> {
    let filter = expr.downcast_ref::<DynamicFilterPhysicalExpr>()?;
    // Waiting for an incomplete filter (e.g., from a TopK) could deadlock.
    filter.wait_complete().now_or_never()?;
    filter.current().ok()
}

/// Returns whether the `scan` has a dynamic filter.
pub(crate) fn has_dynamic_filter(scan: &DataSourceExec) -> bool {
    let Some(predicate) = scan
        .data_source()
        .downcast_ref::<FileScanConfig>()
        .and_then(|config| config.file_source().filter())
    else {
        return false;
    };
    let mut found = false;
    // The closure never fails.
    let _ = predicate.apply(|expr| {
        found |= expr.is::<DynamicFilterPhysicalExpr>();
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    });
    found
}

/// Returns the conjunction of the `conditions`.
pub(crate) fn in_list_filter(conditions: &[InListCondition]) -> Expr {
    conditions
        .iter()
        .map(|InListCondition { column, values }| {
            if values.is_empty() {
                return logical_lit(false);
            }
            logical_col(column.as_str())
                .in_list(values.iter().cloned().map(logical_lit).collect(), false)
        })
        .reduce(Expr::and)
        .unwrap_or_else(|| logical_lit(true))
}

/// A necessary condition `column IN (values)` of a filter.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct InListCondition {
    pub(crate) column: String,
    /// The distinct, non-null values.
    pub(crate) values: Vec<ScalarValue>,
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
fn in_list_conditions(expr: &Arc<dyn PhysicalExpr>) -> Vec<InListCondition> {
    if let Some(binary) = expr.downcast_ref::<BinaryExpr>()
        && *binary.op() == Operator::And
    {
        let mut conditions = in_list_conditions(binary.left());
        conditions.extend(in_list_conditions(binary.right()));
        return conditions;
    }

    if let Some(in_list) = expr.downcast_ref::<InListExpr>() {
        if in_list.negated() {
            return Vec::new();
        }
        // DataFusion pushes the entire column of the build side, including duplicates. As there
        // may be many of them, they are removed before copying the values.
        let mut seen = HashSet::new();
        let mut previous = None;
        let mut values = Vec::new();
        for value in in_list.list() {
            let Some(value) = value.downcast_ref::<Literal>().map(Literal::value) else {
                return Vec::new();
            };
            // Equal keys are often next to each other. Comparing them is cheaper than hashing.
            // A null value never matches.
            if previous != Some(value) && !value.is_null() && seen.insert(value) {
                values.push(value.clone());
            }
            previous = Some(value);
        }
        if let Some(column) = in_list.expr().downcast_ref::<Column>() {
            return vec![InListCondition {
                column: column.name().to_owned(),
                values,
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
            .map(in_list_conditions)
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

impl InListCondition {
    /// Returns the condition as an expression over the `schema`.
    fn to_physical_expr(
        &self,
        schema: &datafusion::arrow::datatypes::Schema,
    ) -> DFResult<Arc<dyn PhysicalExpr>> {
        if self.values.is_empty() {
            return Ok(lit(false));
        }
        Ok(Arc::new(InListExpr::try_new_from_array(
            Arc::new(Column::new_with_schema(&self.column, schema)?),
            ScalarValue::iter_to_array(self.values.iter().cloned())?,
            false,
            schema,
        )?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pruning::SimpleFilter;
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

    fn condition(column: &str, values: &[&str]) -> InListCondition {
        InListCondition {
            column: column.to_owned(),
            values: values.iter().map(|v| ScalarValue::from(*v)).collect(),
        }
    }

    #[test]
    fn filter_is_a_simple_filter_for_many_values_and_columns() {
        let subjects = (0..40).map(|i| format!("v{i:02}")).collect::<Vec<_>>();
        let subjects = subjects.iter().map(String::as_str).collect::<Vec<_>>();
        let filter = in_list_filter(&[
            condition("subject", &subjects),
            condition("object", &["o1", "o2"]),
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
            in_list_conditions(&expr),
            vec![condition("subject", &["a", "b"])]
        );
    }

    #[test]
    fn removes_duplicates_and_nulls() {
        let schema = schema();
        let in_list = InListExpr::try_new(
            col("subject", &schema).unwrap(),
            vec![lit("b"), lit("a"), lit(ScalarValue::Utf8(None)), lit("b")],
            false,
            &schema,
        )
        .unwrap();
        let expr: Arc<dyn PhysicalExpr> = Arc::new(in_list);
        assert_eq!(
            in_list_conditions(&expr),
            vec![condition("subject", &["b", "a"])]
        );
    }

    #[test]
    fn ignores_disjunctions_and_negations() {
        let expr: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            in_list("subject", &["a"]),
            Operator::Or,
            in_list("subject", &["b"]),
        ));
        assert_eq!(in_list_conditions(&expr), vec![]);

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
        assert_eq!(in_list_conditions(&negated), vec![]);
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
            in_list_conditions(&case),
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
        assert_eq!(in_list_conditions(&case), vec![]);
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
            in_list_conditions(&expr),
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
            in_list_conditions(&with_null),
            vec![condition("subject", &["a", "b"])]
        );

        let schema = schema();
        let with_literal = struct_in_list(
            vec![col("subject", &schema).unwrap(), lit("const")],
            &[("a", Some("const")), ("b", Some("const"))],
        );
        assert_eq!(
            in_list_conditions(&with_literal),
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
            in_list_conditions(&case),
            vec![
                condition("subject", &["a", "b", "c"]),
                condition("object", &["x", "y"]),
            ]
        );
    }

    #[test]
    fn bloom_filters_require_few_keys_and_many_rows() {
        let selected = |rows, row_groups| SelectedRows { rows, row_groups };
        let rows = 2 * MIN_BLOOM_FILTER_ROWS;
        assert!(use_bloom_filters(MAX_BLOOM_FILTER_KEYS, &selected(rows, 2)));
        assert!(!use_bloom_filters(1, &selected(rows, 3)));
        assert!(!use_bloom_filters(
            MAX_BLOOM_FILTER_KEYS + 1,
            &selected(rows, 2)
        ));
    }
}
