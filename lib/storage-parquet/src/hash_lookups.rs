//! Pruning with the hash table lookups that a hash join pushes down, without evaluating them for
//! every row (see [`skip_hash_lookups`]).

use crate::join_keys::complete_dynamic_filter;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::datasource::physical_plan::{
    FileScanConfig, FileScanConfigBuilder, ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::utils::split_conjunction;
use datafusion::physical_plan::PhysicalExpr;
use datafusion::physical_plan::joins::HashTableLookupExpr;
use std::sync::Arc;

/// Returns the scan to execute instead of `scan`, if its predicate only consists of dynamic filters
/// with a hash table lookup. The returned scan uses them for pruning, but does not evaluate them
/// for every row. Otherwise, returns [`None`].
///
/// If the build side of a hash join has many distinct keys, HashJoinExec pushes
/// `<bounds> AND hash_lookup` into the scan of the probe side. Evaluating the lookup for every row
/// repeats the work of the join, and often filters too few rows to skip any page of the other
/// columns. The bounds may still skip row groups and pages. The join checks every row again. Hence,
/// the filter does not have to be evaluated for the rows.
///
/// A predicate with any other conjunct is not changed. The scan has promised to apply the static
/// filters it accepted during planning. As it must filter the rows anyway, additionally checking
/// the lookup is usually cheaper than decoding the other columns of more rows, especially if they
/// contain strings.
///
/// This must be called after the join has completed its filter, i.e., on the first poll of the
/// probe side. All partitions must execute the same returned scan. They distribute its files among
/// each other at execution time, so a copy for each partition would return duplicate rows.
pub(crate) fn skip_hash_lookups(scan: &DataSourceExec) -> Option<Arc<DataSourceExec>> {
    let config = scan.data_source().downcast_ref::<FileScanConfig>()?;
    let source = config.file_source().downcast_ref::<ParquetSource>()?;
    let predicate = config.file_source().filter()?;
    let only_hash_lookups = split_conjunction(&predicate).into_iter().all(|conjunct| {
        complete_dynamic_filter(conjunct)
            .is_some_and(|filter| contains_hash_lookup(&filter))
    });
    if !only_hash_lookups {
        return None;
    }

    let config = FileScanConfigBuilder::from(config.clone())
        .with_source(Arc::new(source.clone().with_pushdown_filters(false)))
        .build();
    Some(DataSourceExec::from_data_source(config))
}

fn contains_hash_lookup(expr: &Arc<dyn PhysicalExpr>) -> bool {
    let mut found = false;
    // The closure never fails.
    let _ = expr.apply(|expr| {
        found |= expr.is::<HashTableLookupExpr>();
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    });
    found
}
