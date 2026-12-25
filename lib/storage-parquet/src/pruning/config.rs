//! Configuration and filter compilation for [`SortedTablePruner`](super::SortedTablePruner).

use crate::pruning::selection::SimpleFilter;
use datafusion::arrow::datatypes::Schema;
use datafusion::common::{DFSchemaRef, ScalarValue};
use datafusion::datasource::physical_plan::parquet::PagePruningAccessPlanFilter;
use datafusion::execution::SessionState;
use datafusion::execution::context::ExecutionProps;
use datafusion::logical_expr::expr::BinaryExpr;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{Expr, Operator};
use datafusion::physical_expr::create_physical_expr;
use datafusion::physical_expr::utils::Guarantee;
use datafusion::physical_optimizer::pruning::{
    PruningPredicate, PruningPredicateBuilder,
};
use rdf_fusion_common::DFResult;
use std::collections::HashSet;
use std::sync::{Arc, OnceLock};

/// Configuration and compiled filters for eager pruning of a sorted Parquet table.
pub struct SortedPruningConfig {
    /// The conjuncts of the filter that can be evaluated without DataFusion's pruning (see
    /// [`SimpleFilter`]).
    simple: Option<SimpleFilter>,
    /// Whether row groups should be pruned based on Bloom filters (`bloom_filter_on_read`).
    bloom_filter: bool,
    /// The filter from which the DataFusion filters are built.
    logical_filter: Option<Expr>,
    schema: DFSchemaRef,
    execution_props: ExecutionProps,
    /// Whether the page index is used for pruning (`enable_page_index`).
    enable_page_index: bool,
    /// Whether edge data pages are decoded to refine the row selection to exact key matches.
    edge_page_refinement: bool,
    /// DataFusion's pruning predicates. They are only built if a file requires them, as building
    /// them is more expensive than pruning a file with the simple filter.
    datafusion: OnceLock<DataFusionFilters>,
}

impl SortedPruningConfig {
    /// Creates a new pruning configuration from the `session_state`, table `schema`, and optional
    /// `logical_filter`.
    ///
    /// Edge page refinement is enabled by default (see [`Self::with_edge_page_refinement`]). Bloom
    /// filter and page index pruning follow the Parquet options in `session_state`.
    pub fn new(
        session_state: &SessionState,
        schema: DFSchemaRef,
        logical_filter: Option<Expr>,
    ) -> Self {
        let simple = logical_filter
            .as_ref()
            .and_then(|filter| SimpleFilter::try_new(filter, schema.inner()));
        let parquet_options = &session_state.table_options().parquet.global;
        Self {
            simple,
            bloom_filter: parquet_options.bloom_filter_on_read,
            logical_filter,
            schema,
            execution_props: session_state.execution_props().clone(),
            enable_page_index: parquet_options.enable_page_index,
            edge_page_refinement: true,
            datafusion: OnceLock::new(),
        }
    }

    /// Configures whether edge data pages are decoded to refine the row selection to exact key
    /// matches.
    pub fn with_edge_page_refinement(mut self, edge_page_refinement: bool) -> Self {
        self.edge_page_refinement = edge_page_refinement;
        self
    }

    /// Configures whether Bloom filters are checked. They are never checked if
    /// `bloom_filter_on_read` is disabled.
    pub fn with_bloom_filter_pruning(mut self, bloom_filter_pruning: bool) -> Self {
        self.bloom_filter &= bloom_filter_pruning;
        self
    }

    /// Returns the Arrow schema of the table being pruned.
    pub fn schema(&self) -> &Schema {
        self.schema.inner().as_ref()
    }

    /// Returns the simple conjuncts extracted from the logical filter, if any.
    pub fn simple_filter(&self) -> Option<&SimpleFilter> {
        self.simple.as_ref()
    }

    /// Returns whether edge page refinement is enabled.
    pub fn edge_page_refinement(&self) -> bool {
        self.edge_page_refinement
    }

    pub(super) fn bloom_filter(&self) -> bool {
        self.bloom_filter
    }

    pub(super) fn enable_page_index(&self) -> bool {
        self.enable_page_index
    }

    pub(super) fn logical_filter(&self) -> Option<&Expr> {
        self.logical_filter.as_ref()
    }

    /// Returns the guarantees of `simple` for pruning with Bloom filters.
    pub(super) fn simple_guarantees(&self) -> Vec<(String, HashSet<ScalarValue>)> {
        self.simple
            .as_ref()
            .map(SimpleFilter::literal_guarantees)
            .unwrap_or_default()
    }

    /// Returns DataFusion's pruning predicates, building them on the first call.
    pub(super) fn datafusion(&self) -> DFResult<&DataFusionFilters> {
        if let Some(filters) = self.datafusion.get() {
            return Ok(filters);
        }
        let filters = self.build_datafusion()?;
        Ok(self.datafusion.get_or_init(|| filters))
    }

    fn build_datafusion(&self) -> DFResult<DataFusionFilters> {
        let Some(logical_expr) = &self.logical_filter else {
            return Ok(DataFusionFilters::default());
        };
        let schema = &self.schema;
        let phys_expr = create_physical_expr(
            logical_expr,
            schema.as_ref(),
            &self.execution_props,
            &PhysicalPlanningContext::default(),
        )?;

        let row_group = PruningPredicateBuilder::new()
            .with_file_schema(Arc::clone(schema.inner()))
            .build(Arc::clone(&phys_expr));

        let page = self
            .enable_page_index
            .then(|| {
                PagePruningAccessPlanFilter::new(&phys_expr, Arc::clone(schema.inner()))
            })
            .filter(|page_filter| page_filter.filter_number() > 0);

        // The full match predicate is only required for page pruning.
        let full_match = match (&page, negate_filter(logical_expr)) {
            (Some(_), Some(negated)) => {
                let negated = create_physical_expr(
                    &negated,
                    schema.as_ref(),
                    &self.execution_props,
                    &PhysicalPlanningContext::default(),
                )?;
                PruningPredicateBuilder::new()
                    .with_file_schema(Arc::clone(schema.inner()))
                    .build(negated)
            }
            _ => None,
        };

        let guarantees = row_group
            .as_deref()
            .map(in_list_guarantees)
            .unwrap_or_default();
        Ok(DataFusionFilters {
            row_group,
            guarantees,
            page,
            full_match,
        })
    }
}

/// DataFusion's pruning predicates. If a predicate is not present, DataFusion does not prune on
/// that level.
#[derive(Default)]
pub(super) struct DataFusionFilters {
    /// Prunes row groups based on the statistics in the footer. Also used for pruning row groups
    /// based on Bloom filters.
    pub(super) row_group: Option<Arc<PruningPredicate>>,
    /// The `column IN (..)` guarantees of `row_group`, for pruning with Bloom filters.
    pub(super) guarantees: Vec<(String, HashSet<ScalarValue>)>,
    /// Prunes pages based on the page index. If not present (e.g., the page index is disabled or
    /// no page-level pruning is possible), the page index is not loaded for DataFusion.
    pub(super) page: Option<PagePruningAccessPlanFilter>,
    /// The negation of the filter. A row group that is pruned by this predicate only contains
    /// rows that match the filter. Hence, the page index cannot prune any of its pages.
    ///
    /// Only present if `page` is present, as it is only used for page pruning. If `page` is
    /// present but this is not (i.e., the filter cannot be negated), the page index is loaded and
    /// evaluated for every remaining row group.
    pub(super) full_match: Option<Arc<PruningPredicate>>,
}

/// Returns the `column IN (..)` guarantees of the predicate, which can be checked with Bloom
/// filters.
fn in_list_guarantees(
    predicate: &PruningPredicate,
) -> Vec<(String, HashSet<ScalarValue>)> {
    predicate
        .literal_guarantees()
        .iter()
        .filter(|guarantee| guarantee.guarantee == Guarantee::In)
        .map(|guarantee| (guarantee.column.name.clone(), guarantee.literals.clone()))
        .collect()
}

/// Negates a conjunction of (in)equality and null checks, such that a row matches the result if
/// it does not match `expr`. Returns [`None`] for unsupported expressions.
///
/// SQL's three-valued logic is considered: `a = v` is negated to `a != v OR a IS NULL`, as a row
/// with a null `a` does not match `a = v`.
fn negate_filter(expr: &Expr) -> Option<Expr> {
    match expr {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::And,
            right,
        }) => Some(negate_filter(left)?.or(negate_filter(right)?)),
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Eq,
            right,
        }) => {
            let value = match (left.as_ref(), right.as_ref()) {
                (value, Expr::Literal(..)) | (Expr::Literal(..), value) => value,
                _ => return None,
            };
            Some(
                left.as_ref()
                    .clone()
                    .not_eq(right.as_ref().clone())
                    .or(value.clone().is_null()),
            )
        }
        Expr::IsNull(inner) => Some(inner.as_ref().clone().is_not_null()),
        Expr::IsNotNull(inner) => Some(inner.as_ref().clone().is_null()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::logical_expr::{col, lit};

    #[test]
    fn negates_filter() {
        let filter = col("a").eq(lit(1)).and(col("b").is_null());
        assert_eq!(
            negate_filter(&filter),
            Some(
                col("a")
                    .not_eq(lit(1))
                    .or(col("a").is_null())
                    .or(col("b").is_not_null())
            )
        );
    }

    #[test]
    fn negate_filter_rejects_unsupported_expressions() {
        assert_eq!(negate_filter(&col("a").eq(col("b"))), None);
        assert_eq!(negate_filter(&col("a").in_list(vec![lit(1)], false)), None);
        assert_eq!(
            negate_filter(&col("a").eq(lit(1)).and(col("b").gt(lit(1)))),
            None
        );
    }
}
