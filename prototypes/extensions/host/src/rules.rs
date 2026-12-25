//! Runs the logical rules of extensions.

use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, internal_datafusion_err, plan_err};
use datafusion::logical_expr::utils::expr_to_columns;
use datafusion::logical_expr::{Expr, Extension, LogicalPlan};
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};
use rdf_fusion_common::DFResult;
use rdf_fusion_encoding::RdfFusionEncodings;
use rdf_fusion_ext_sdk::codec::ExtensionScanNode;
use rdf_fusion_ext_sdk::rules::{
    BgpReplacement, BgpRule, BgpView, PlanRule, as_quad_pattern,
};
use rdf_fusion_logical::bgp::BgpNode;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Applies the [`BgpRule`]s to all basic graph patterns.
#[derive(Debug)]
pub struct HostBgpRules {
    pub rules: Vec<(String, Arc<dyn BgpRule>)>,
    pub encodings: RdfFusionEncodings,
}

impl OptimizerRule for HostBgpRules {
    fn name(&self) -> &str {
        "extension_bgp_rules"
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _: &dyn OptimizerConfig,
    ) -> DFResult<Transformed<LogicalPlan>> {
        plan.transform_down(|plan| {
            // The builder only creates a BGP for multiple patterns.
            let single;
            let bgp = match as_bgp(&plan) {
                Some(bgp) => bgp,
                None => match single_pattern(&plan)? {
                    Some(bgp) => {
                        single = bgp;
                        &single
                    }
                    None => return Ok(Transformed::no(plan)),
                },
            };
            let mut current: Option<BgpNode> = None;
            for (_, rule) in &self.rules {
                let bgp = current.as_ref().unwrap_or(bgp);
                if let Some(rewritten) = self.apply(rule.as_ref(), bgp)? {
                    current = Some(rewritten);
                }
            }
            // The children of a BGP are its patterns, which must not be visited again.
            let is_bgp = as_bgp(&plan).is_some();
            Ok(match current {
                None if is_bgp => Transformed::new(plan, false, TreeNodeRecursion::Jump),
                None => Transformed::no(plan),
                Some(bgp) => {
                    let plan = LogicalPlan::Extension(Extension {
                        node: Arc::new(bgp),
                    });
                    Transformed::new(plan, true, TreeNodeRecursion::Jump)
                }
            })
        })
    }
}

fn as_bgp(plan: &LogicalPlan) -> Option<&BgpNode> {
    match plan {
        LogicalPlan::Extension(extension) => extension.node.as_any().downcast_ref(),
        _ => None,
    }
}

/// Returns a BGP for a single quad pattern with an optional filter.
fn single_pattern(plan: &LogicalPlan) -> DFResult<Option<BgpNode>> {
    let (pattern, filters) = match plan {
        LogicalPlan::Filter(filter) => {
            (filter.input.as_ref(), vec![filter.predicate.clone()])
        }
        plan => (plan, Vec::new()),
    };
    if as_quad_pattern(pattern).is_none() {
        return Ok(None);
    }
    let projection = plan.schema().columns();
    let bgp =
        BgpNode::try_new(vec![pattern.clone()], filters, Some(projection), Vec::new())?;
    Ok(Some(bgp))
}

impl HostBgpRules {
    fn apply(&self, rule: &dyn BgpRule, bgp: &BgpNode) -> DFResult<Option<BgpNode>> {
        let (view, conjuncts) = BgpView::from_node(bgp, &self.encodings);
        if view
            .patterns
            .iter()
            .all(|pattern| pattern.pattern.is_none())
        {
            return Ok(None);
        }
        let replacements = rule.rewrite(&view)?;
        if replacements.is_empty() {
            return Ok(None);
        }

        let mut patterns = bgp.patterns.iter().cloned().map(Some).collect::<Vec<_>>();
        let mut filters = conjuncts.into_iter().map(Some).collect::<Vec<_>>();
        let mut scans = Vec::new();
        for replacement in replacements {
            let scan = replace(&replacement, &mut patterns, &mut filters)?;
            scans.push(scan);
        }
        let patterns = patterns.into_iter().flatten().collect::<Vec<_>>();
        let filters = filters.into_iter().flatten().collect::<Vec<_>>();

        // A variable that is used elsewhere must be returned by the scan. Otherwise, the query would
        // silently return wrong results.
        let mut used = HashSet::new();
        for pattern in &patterns {
            used.extend(names(pattern.schema()));
        }
        for filter in &filters {
            let mut columns = HashSet::new();
            expr_to_columns(filter, &mut columns)?;
            used.extend(columns.into_iter().map(|column| column.name));
        }
        used.extend(names(&bgp.schema));
        for (idx, scan) in scans.iter().enumerate() {
            let others = scans
                .iter()
                .enumerate()
                .filter(|(other, _)| *other != idx)
                .flat_map(|(_, scan)| &scan.replaced);
            for name in &scan.replaced {
                let is_used = used.contains(name) || others.clone().any(|v| v == name);
                if is_used && !names(&scan.node.schema).any(|v| v == *name) {
                    return plan_err!(
                        "The scan '{}' does not return the variable ?{name}",
                        scan.node.source
                    );
                }
            }
        }

        let scans = scans.into_iter().map(|scan| {
            LogicalPlan::Extension(Extension {
                node: Arc::new(scan.node),
            })
        });
        // Without a projection, the BGP would no longer return the same columns.
        let projection = bgp.schema.columns();
        let patterns = scans.chain(patterns).collect();
        Ok(Some(BgpNode::try_new(
            patterns,
            filters,
            Some(projection),
            bgp.columns_to_decode.clone(),
        )?))
    }
}

fn names(schema: &DFSchema) -> impl Iterator<Item = String> + '_ {
    schema.fields().iter().map(|field| field.name().clone())
}

struct Replaced {
    node: ExtensionScanNode,
    /// All variables of the replaced patterns.
    replaced: HashSet<String>,
}

fn replace(
    replacement: &BgpReplacement,
    patterns: &mut [Option<LogicalPlan>],
    filters: &mut [Option<Expr>],
) -> DFResult<Replaced> {
    let invalid = || internal_datafusion_err!("The extension replaced an invalid index");
    let replaced = replacement
        .patterns
        .iter()
        .map(|idx| patterns.get_mut(*idx as usize)?.take())
        .collect::<Option<Vec<_>>>()
        .ok_or_else(invalid)?;
    let covered = replacement
        .filters
        .iter()
        .map(|idx| filters.get_mut(*idx as usize)?.take())
        .collect::<Option<Vec<_>>>()
        .ok_or_else(invalid)?;

    let fields = replaced
        .iter()
        .flat_map(|pattern| pattern.schema().iter())
        .map(|(_, field)| (field.name().clone(), Arc::clone(field)))
        .collect::<HashMap<_, _>>();
    let fields = replacement
        .variables
        .iter()
        .map(|variable| Some((None, Arc::clone(fields.get(variable)?))))
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| {
            internal_datafusion_err!("The extension returns an unknown variable")
        })?;
    let schema = Arc::new(DFSchema::new_with_metadata(fields, HashMap::new())?);

    let names = replaced.iter().flat_map(|p| names(p.schema())).collect();
    // The fallback must return the same columns.
    let projection = replacement
        .variables
        .iter()
        .map(Column::new_unqualified)
        .collect();
    let fallback = BgpNode::try_new(replaced, covered, Some(projection), Vec::new())?;
    let fallback = Arc::new(LogicalPlan::Extension(Extension {
        node: Arc::new(fallback),
    }));
    let node = ExtensionScanNode {
        source: replacement.source.clone(),
        payload: replacement.payload.clone(),
        schema,
        fallback: (!replacement.required).then_some(fallback),
    };
    Ok(Replaced {
        node,
        replaced: names,
    })
}

/// Applies a [`PlanRule`] once to the entire plan.
#[derive(Debug)]
pub struct HostPlanRule {
    pub name: String,
    pub rule: Arc<dyn PlanRule>,
}

impl OptimizerRule for HostPlanRule {
    fn name(&self) -> &str {
        &self.name
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _: &dyn OptimizerConfig,
    ) -> DFResult<Transformed<LogicalPlan>> {
        let schema = Arc::clone(plan.schema());
        let result = self.rule.rewrite(plan)?;
        if result.transformed && result.data.schema().as_arrow() != schema.as_arrow() {
            return plan_err!("The rule '{}' changed the schema of the plan", self.name);
        }
        Ok(result)
    }
}
