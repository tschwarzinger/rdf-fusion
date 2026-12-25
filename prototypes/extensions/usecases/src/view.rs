//! Use case 2: a materialized view of the path `?a <p1> ?b . ?b <p2> ?c`.
//!
//! The same rewrite is implemented with both interfaces: [`ViewRule`] sees quad patterns and filters
//! ([`BgpRule`]), and [`ViewPlanRule`] sees the entire plan as protobuf ([`PlanRule`]). The view does
//! not support incremental changes and is therefore rebuilt after each change.

use crate::index::{
    SimplePattern, Table, TableScan, Terms, Triples, Versions, batches, simple_patterns,
};
use arrow::array::{ArrayRef, RecordBatch};
use arrow::row::OwnedRow;
use async_trait::async_trait;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{
    Column, DFSchema, ExprSchema, exec_datafusion_err, plan_datafusion_err,
};
use datafusion::logical_expr::{Extension, LogicalPlan};
use rdf_fusion_common::DFResult;
use rdf_fusion_encoding::QuadStorageEncoding;
use rdf_fusion_ext_sdk::codec::{ExtensionScanNode, PatternMessage};
use rdf_fusion_ext_sdk::context::{Environment, HostServices};
use rdf_fusion_ext_sdk::extension::Registrar;
use rdf_fusion_ext_sdk::index::{Index, IndexFactory};
use rdf_fusion_ext_sdk::rules::{
    BgpReplacement, BgpRule, BgpView, PatternView, PlanRule, as_quad_pattern,
};
use rdf_fusion_logical::bgp::BgpNode;
use std::collections::HashMap;
use std::sync::Arc;

/// The predicates of the view that [`ViewPlanRule`] uses.
const PLAN_RULE_VARIABLE: &str = "RDF_FUSION_EXT_VIEW";

pub fn register(registrar: &mut Registrar, _: Arc<dyn HostServices>) -> DFResult<()> {
    let uses_plan = std::env::var(PLAN_RULE_VARIABLE).ok();
    let factory = Arc::new(ViewFactory {
        uses_bgp_rule: uses_plan.is_none(),
    });
    registrar.indexes.push(("path-view".to_owned(), factory));
    if let Some(config) = uses_plan {
        let rule: Arc<dyn PlanRule> = Arc::new(ViewPlanRule(ViewRule::new(&config)?));
        registrar.plan_rules.push((
            "path-view".to_owned(),
            Arc::new(move |_| Ok(Arc::clone(&rule))),
        ));
    }
    Ok(())
}

struct ViewFactory {
    uses_bgp_rule: bool,
}

#[async_trait]
impl IndexFactory for ViewFactory {
    async fn create(
        &self,
        _: Environment,
        encoding: QuadStorageEncoding,
        config: &str,
    ) -> DFResult<Index> {
        let versions = Arc::new(Versions::<ViewTable>::try_new(encoding, config)?);
        let rule: Arc<dyn BgpRule> = match self.uses_bgp_rule {
            true => Arc::new(ViewRule::new(config)?),
            false => Arc::new(NoRule),
        };
        Ok(Index {
            maintainer: Arc::clone(&versions) as _,
            source: versions,
            rule,
        })
    }
}

#[derive(Debug)]
struct NoRule;

impl BgpRule for NoRule {
    fn rewrite(&self, _: &BgpView) -> DFResult<Vec<BgpReplacement>> {
        Ok(Vec::new())
    }
}

struct ViewTable {
    columns: [ArrayRef; 3],
}

#[async_trait]
impl Table for ViewTable {
    const NAME: &'static str = "PathView";

    async fn build(terms: &Terms, config: &str, quads: Vec<Triples>) -> DFResult<Self> {
        let rule = ViewRule::new(config)?;
        let first = terms.constant(&rule.predicates[0]).await?;
        let second = terms.constant(&rule.predicates[1]).await?;
        let mut left: Vec<(OwnedRow, OwnedRow)> = Vec::new();
        let mut right: HashMap<OwnedRow, Vec<OwnedRow>> = HashMap::new();
        for triples in quads {
            let triples = triples
                .subjects
                .into_iter()
                .zip(triples.predicates)
                .zip(triples.objects);
            for ((subject, predicate), object) in triples {
                if second.as_ref() == Some(&predicate) {
                    right
                        .entry(subject.clone())
                        .or_default()
                        .push(object.clone());
                }
                if first.as_ref() == Some(&predicate) {
                    left.push((subject, object));
                }
            }
        }
        let mut rows: [Vec<&OwnedRow>; 3] = Default::default();
        for (a, b) in &left {
            for c in right.get(b).into_iter().flatten() {
                rows[0].push(a);
                rows[1].push(b);
                rows[2].push(c);
            }
        }
        let [a, b, c] = rows;
        Ok(Self {
            columns: [terms.to_array(a)?, terms.to_array(b)?, terms.to_array(c)?],
        })
    }

    async fn update(
        &self,
        _: &Terms,
        _: &str,
        _: Vec<Triples>,
        _: Vec<Triples>,
    ) -> DFResult<Option<Self>> {
        Ok(None)
    }

    /// The payload contains the names of the three variables.
    async fn scan(self: Arc<Self>, terms: &Terms, payload: &[u8]) -> DFResult<TableScan> {
        let names = String::from_utf8_lossy(payload)
            .split(' ')
            .map(str::to_owned)
            .collect::<Vec<_>>();
        if names.len() != 3 {
            return Err(exec_datafusion_err!("Invalid payload"));
        }
        let schema = terms.schema(&names);
        let run_schema = Arc::clone(&schema);
        Ok(TableScan {
            description: format!("PathView: {names:?}"),
            schema,
            rows: self.columns[0].len(),
            batch_size: 0,
            lookup_column: None,
            run: Arc::new(move |batch_size, _| {
                let (columns, schema) = (self.columns.clone(), Arc::clone(&run_schema));
                Ok(batches(columns[0].len(), batch_size, move |range| {
                    let columns = columns
                        .iter()
                        .map(|column| column.slice(range.start, range.len()))
                        .collect();
                    Ok(RecordBatch::try_new(Arc::clone(&schema), columns)?)
                }))
            }),
        })
    }
}

#[derive(Debug)]
struct ViewRule {
    predicates: [String; 2],
}

impl ViewRule {
    fn new(config: &str) -> DFResult<Self> {
        let predicates = config
            .split_whitespace()
            .map(|iri| format!("<{iri}>"))
            .collect::<Vec<_>>();
        let predicates = predicates
            .try_into()
            .map_err(|_| plan_datafusion_err!("The view requires two predicates"))?;
        Ok(Self { predicates })
    }

    /// Returns the two patterns that the view answers.
    fn find(&self, bgp: &BgpView) -> Option<(SimplePattern, SimplePattern)> {
        let patterns = simple_patterns(bgp);
        let is_variable = |term: &String| term.starts_with('?');
        for first in &patterns {
            for second in &patterns {
                let matches = first.predicate == self.predicates[0]
                    && second.predicate == self.predicates[1]
                    && first.object == second.subject
                    && first.idx != second.idx
                    && first.subject != second.object
                    && [&first.subject, &first.object, &second.object]
                        .into_iter()
                        .all(is_variable);
                if matches {
                    return Some((first.clone(), second.clone()));
                }
            }
        }
        None
    }
}

fn variables(first: &SimplePattern, second: &SimplePattern) -> Vec<String> {
    [&first.subject, &first.object, &second.object]
        .into_iter()
        .map(|variable| variable[1..].to_owned())
        .collect()
}

impl BgpRule for ViewRule {
    fn rewrite(&self, bgp: &BgpView) -> DFResult<Vec<BgpReplacement>> {
        let Some((first, second)) = self.find(bgp) else {
            return Ok(Vec::new());
        };
        let variables = variables(&first, &second);
        Ok(vec![BgpReplacement {
            patterns: vec![first.idx, second.idx],
            filters: Vec::new(),
            source: "path-view".to_owned(),
            payload: variables.join(" ").into_bytes(),
            variables,
            required: false,
        }])
    }
}

/// The rule has to deal with projections, filters, schemas, and the nodes of RDF Fusion itself.
#[derive(Debug)]
struct ViewPlanRule(ViewRule);

impl PlanRule for ViewPlanRule {
    fn rewrite(&self, plan: LogicalPlan) -> DFResult<Transformed<LogicalPlan>> {
        plan.transform_up(|plan| {
            let LogicalPlan::Extension(extension) = &plan else {
                return Ok(Transformed::no(plan));
            };
            let Some(bgp) = extension.node.as_any().downcast_ref::<BgpNode>() else {
                return Ok(Transformed::no(plan));
            };
            let view = BgpView {
                patterns: bgp
                    .patterns
                    .iter()
                    .map(|pattern| PatternView {
                        pattern: as_quad_pattern(pattern)
                            .map(|node| PatternMessage::from(node.quad_pattern())),
                    })
                    .collect(),
                filters: Vec::new(),
            };
            let Some((first, second)) = self.0.find(&view) else {
                return Ok(Transformed::no(plan));
            };
            let names = variables(&first, &second);
            let replaced = [first.idx as usize, second.idx as usize];
            let fields = names
                .iter()
                .map(|name| {
                    let column = Column::new_unqualified(name);
                    let field = replaced.iter().find_map(|idx| {
                        bgp.patterns[*idx].schema().field_from_column(&column).ok()
                    });
                    let field = field
                        .ok_or_else(|| plan_datafusion_err!("Unknown variable {name}"))?;
                    Ok((None, Arc::clone(field)))
                })
                .collect::<DFResult<Vec<_>>>()?;
            let projection = names.iter().map(Column::new_unqualified).collect();
            let fallback = BgpNode::try_new(
                replaced
                    .iter()
                    .map(|idx| bgp.patterns[*idx].clone())
                    .collect(),
                Vec::new(),
                Some(projection),
                Vec::new(),
            )?;
            let scan = ExtensionScanNode {
                source: "path-view".to_owned(),
                payload: names.join(" ").into_bytes(),
                schema: Arc::new(DFSchema::new_with_metadata(fields, HashMap::new())?),
                fallback: Some(Arc::new(extension_plan(fallback))),
            };
            let patterns = std::iter::once(extension_plan(scan))
                .chain(
                    bgp.patterns
                        .iter()
                        .enumerate()
                        .filter(|(idx, _)| !replaced.contains(idx))
                        .map(|(_, pattern)| pattern.clone()),
                )
                .collect();
            let bgp = BgpNode::try_new(
                patterns,
                bgp.filters.clone(),
                Some(bgp.schema.columns()),
                bgp.columns_to_decode.clone(),
            )?;
            Ok(Transformed::yes(extension_plan(bgp)))
        })
    }
}

fn extension_plan(
    node: impl datafusion::logical_expr::UserDefinedLogicalNode + 'static,
) -> LogicalPlan {
    LogicalPlan::Extension(Extension {
        node: Arc::new(node),
    })
}
