//! Evaluates topological relations that are used as predicates (e.g., `?a geo:sfWithin ?b`).

use crate::options::GeoSparqlOptions;
use crate::relation::Relation;
use crate::vocab::{AS_GML, AS_WKT, GEO, GEOF, HAS_DEFAULT_GEOMETRY};
use datafusion::arrow::datatypes::{Field, Fields};
use datafusion::common::{Column, DFSchema};
use datafusion::logical_expr::{Expr, Extension, LogicalPlan, LogicalPlanBuilder, lit};
use rdf_fusion_common::{
    BlankNodeMatchingMode, DFResult, NamedNode, NamedNodePattern, QuadPattern,
    TermPattern, TriplePattern, Variable, blank_node_column_name,
};
use rdf_fusion_encoding::QuadStorageEncoding;
use rdf_fusion_encoding::TermEncoding;
use rdf_fusion_encoding::object_id::is_object_id_data_type;
use rdf_fusion_encoding::plain_term::PLAIN_TERM_ENCODING;
use rdf_fusion_extensions::functions::FunctionName;
use rdf_fusion_logical::RdfFusionLogicalPlanBuilderContext;
use rdf_fusion_logical::bgp::{
    BgpExtraction, BgpExtractionContext, BgpNode, BgpReplacement, ExtractableBgp,
};
use rdf_fusion_logical::quad_pattern::QuadPatternNode;
use std::collections::HashMap;
use std::sync::Arc;

/// The variables of the created patterns. Colons are not allowed in the names of other variables.
const GEOMETRY: &str = "geosparql:geometry";
const LITERALS: [&str; 2] = ["geosparql:lhs", "geosparql:rhs"];

/// Implements the query rewrite extension of GeoSPARQL.
///
/// A pattern `?a geo:<relation> ?b` is replaced with the distinct union of
///
/// - the triples that exist in the active graph, and
/// - all pairs of spatial objects for which `geof:<relation>` holds. The serializations of an object are
///   its own (`geo:asWKT` or `geo:asGML`) and those of its default geometry (`geo:hasDefaultGeometry`).
///
/// The second part contains a filter with a `geof:` function, for which the
/// [`SpatialJoinExtraction`](crate::join::SpatialJoinExtraction) creates a spatial join.
///
/// Other patterns of the BGP that only restrict `?a` or `?b` (e.g., `?a a ex:City`) are also part of the
/// second part, such that it does not have to compute the relation for all objects in the store.
///
/// # Explicit Triples
///
/// Only patterns with [`BlankNodeMatchingMode::Variable`] are replaced, which is the mode of patterns in
/// SPARQL queries. The mode [`BlankNodeMatchingMode::Filter`] is used for accessing the triples in a store
/// directly. The first part of the union also has this mode and is thus not replaced again.
#[derive(Debug)]
pub struct TopologicalPropertyExtraction;

impl BgpExtraction for TopologicalPropertyExtraction {
    fn name(&self) -> &str {
        "topological_property"
    }

    fn try_extract(
        &self,
        bgp: &ExtractableBgp<'_>,
        context: &BgpExtractionContext<'_>,
    ) -> DFResult<Option<BgpReplacement>> {
        let options = context.config().options();
        let options = options.extensions.get::<GeoSparqlOptions>();
        if !options.is_some_and(|options| options.query_rewriting) {
            return Ok(None);
        }

        let Some((idx, property)) =
            bgp.patterns().iter().enumerate().find_map(|(idx, plan)| {
                Some((idx, TopologicalProperty::try_new(as_quad_pattern(plan)?)?))
            })
        else {
            return Ok(None);
        };
        let restrictions = bgp
            .patterns()
            .iter()
            .filter(|plan| property.is_restricted_by(plan))
            .cloned()
            .collect();
        let claim = bgp.claim([idx], [])?;
        let context = RdfFusionLogicalPlanBuilderContext::new(context.view().clone());
        let plan = property.create_plan(&context, restrictions)?;
        Ok(Some(claim.replace_with(plan)))
    }
}

fn as_quad_pattern(plan: &LogicalPlan) -> Option<&QuadPatternNode> {
    match plan {
        LogicalPlan::Extension(Extension { node }) => node.as_any().downcast_ref(),
        _ => None,
    }
}

/// A pattern whose predicate is a topological relation.
struct TopologicalProperty<'a> {
    encoding: &'a QuadStorageEncoding,
    pattern: &'a QuadPattern,
    relation: Relation,
    /// The columns of the pattern without a projection.
    columns: Vec<Column>,
}

impl<'a> TopologicalProperty<'a> {
    /// Returns [None] for all other patterns.
    fn try_new(node: &'a QuadPatternNode) -> Option<Self> {
        let pattern = node.quad_pattern();
        let NamedNodePattern::NamedNode(predicate) = &pattern.triple_pattern.predicate
        else {
            return None;
        };
        let name = predicate.as_str().strip_prefix(GEO)?;
        let relation = Relation::ALL.into_iter().find(|r| r.name() == name)?;
        let is_supported = |term: &TermPattern| {
            matches!(
                term,
                TermPattern::NamedNode(_)
                    | TermPattern::BlankNode(_)
                    | TermPattern::Variable(_)
            )
        };
        if pattern.blank_node_mode != BlankNodeMatchingMode::Variable
            || !is_supported(&pattern.triple_pattern.subject)
            || !is_supported(&pattern.triple_pattern.object)
        {
            return None;
        }

        let unprojected = QuadPatternNode::new(
            node.storage_encoding().clone(),
            pattern.active_graph.clone(),
            pattern.graph_variable.clone(),
            pattern.triple_pattern.clone(),
        );
        let columns = LogicalPlan::Extension(Extension {
            node: Arc::new(unprojected),
        })
        .schema()
        .columns();
        Some(Self {
            encoding: node.storage_encoding(),
            pattern,
            relation,
            columns,
        })
    }

    fn objects(&self) -> [&TermPattern; 2] {
        let pattern = &self.pattern.triple_pattern;
        [&pattern.subject, &pattern.object]
    }

    /// Returns whether `plan` is a quad pattern whose only variable is the subject or the object of this
    /// pattern.
    ///
    /// Such patterns can be evaluated in addition: the BGP only has solutions for which they match.
    fn is_restricted_by(&self, plan: &LogicalPlan) -> bool {
        let columns = plan.schema().columns();
        let [column] = columns.as_slice() else {
            return false;
        };
        self.objects()
            .into_iter()
            .filter_map(column_name)
            .any(|name| name == column.name)
            && as_quad_pattern(plan)
                .is_some_and(|node| TopologicalProperty::try_new(node).is_none())
    }

    fn create_plan(
        &self,
        context: &RdfFusionLogicalPlanBuilderContext,
        restrictions: Vec<LogicalPlan>,
    ) -> DFResult<LogicalPlan> {
        let explicit = LogicalPlanBuilder::from(self.explicit_triples());
        let derived =
            LogicalPlanBuilder::from(self.derived_triples(context, restrictions)?);

        let mut columns = self
            .columns
            .iter()
            .map(|c| Expr::Column(c.clone()))
            .collect::<Vec<_>>();
        let has_columns = !columns.is_empty();
        if !has_columns {
            // Removing duplicates requires a column.
            columns.push(lit(true).alias("geosparql:exists"));
        }
        let union = explicit
            .project(columns.clone())?
            .union(derived.project(columns)?.build()?)?;

        // The optimizer rule for `Distinct` has already been applied.
        let columns = union.schema().columns().into_iter().map(Expr::Column);
        let columns = columns.collect::<Vec<_>>();
        let distinct = union.aggregate(columns, Vec::<Expr>::new())?;
        if has_columns {
            distinct.build()
        } else {
            distinct.project(Vec::<Expr>::new())?.build()
        }
    }

    /// Matches the triples in the store.
    fn explicit_triples(&self) -> LogicalPlan {
        let pattern = &self.pattern.triple_pattern;
        self.create_pattern(TriplePattern {
            subject: self.replace_blank_node(&pattern.subject),
            predicate: pattern.predicate.clone(),
            object: self.replace_blank_node(&pattern.object),
        })
    }

    /// Creates pairs of spatial objects for which the relation holds. The result can contain
    /// duplicates.
    fn derived_triples(
        &self,
        context: &RdfFusionLogicalPlanBuilderContext,
        restrictions: Vec<LogicalPlan>,
    ) -> DFResult<LogicalPlan> {
        let [lhs, rhs] = self.objects();
        let mut patterns = vec![
            self.serializations(lhs, LITERALS[0])?,
            self.serializations(rhs, LITERALS[1])?,
        ];
        // The filter refers to the decoded literals.
        let mut columns_to_decode = Vec::new();
        let mut literals = Vec::new();
        for (plan, name) in patterns.iter().zip(LITERALS) {
            let mut data_type =
                plan.schema().field_with_unqualified_name(name)?.data_type();
            if is_object_id_data_type(data_type) {
                columns_to_decode.push(Column::new_unqualified(name));
                data_type = PLAIN_TERM_ENCODING.data_type();
            }
            literals.push(Field::new(name, data_type.clone(), true));
        }
        let filter = self.create_filter(context, Fields::from(literals))?;
        patterns.extend(restrictions);

        // Keep at least one column such that the number of rows is well-defined.
        let mut projection = self.columns.clone();
        if projection.is_empty() {
            projection.push(Column::new_unqualified(LITERALS[0]));
        }
        let bgp =
            BgpNode::try_new(patterns, vec![filter], Some(projection), columns_to_decode)
                .map_err(|err| {
                    datafusion::error::DataFusionError::External(Box::new(err))
                })?;
        Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(bgp),
        }))
    }

    /// Creates the filter `geof:<relation>(?lhs, ?rhs)`.
    fn create_filter(
        &self,
        context: &RdfFusionLogicalPlanBuilderContext,
        literals: Fields,
    ) -> DFResult<Expr> {
        let schema = DFSchema::from_unqualified_fields(literals, HashMap::new())?;
        let function = format!("{GEOF}{}", self.relation.name());
        let function = FunctionName::Custom(NamedNode::new_unchecked(function));
        let args = LITERALS
            .map(|name| Expr::Column(Column::new_unqualified(name)))
            .to_vec();
        context
            .expr_builder_context_with_schema(&schema)
            .try_create_builder_for_udf(&function, args)?
            .build_effective_boolean_value()
    }

    /// Returns all serializations of a spatial object. The columns are those of the object, the graph
    /// variable, and the `literal`.
    fn serializations(
        &self,
        object: &TermPattern,
        literal: &str,
    ) -> DFResult<LogicalPlan> {
        let object = self.replace_blank_node(object);
        let geometry = TermPattern::Variable(Variable::new_unchecked(GEOMETRY));
        let pattern = |subject: &TermPattern, predicate: &str, object: &TermPattern| {
            self.create_pattern(TriplePattern {
                subject: subject.clone(),
                predicate: NamedNode::new_unchecked(predicate).into(),
                object: object.clone(),
            })
        };
        let literal = TermPattern::Variable(Variable::new_unchecked(literal));

        let mut result = None::<LogicalPlanBuilder>;
        for predicate in [AS_WKT, AS_GML] {
            // The object is a geometry.
            let own = pattern(&object, predicate, &literal);
            let columns = own.schema().columns();

            // The object is a feature.
            let patterns = vec![
                pattern(&object, HAS_DEFAULT_GEOMETRY, &geometry),
                pattern(&geometry, predicate, &literal),
            ];
            let default = BgpNode::try_new(patterns, vec![], Some(columns), vec![])
                .map_err(|err| {
                    datafusion::error::DataFusionError::External(Box::new(err))
                })?;
            let default = LogicalPlan::Extension(Extension {
                node: Arc::new(default),
            });

            let union = LogicalPlanBuilder::from(own).union(default)?;
            result = Some(match result {
                Some(result) => result.union(union.build()?)?,
                None => union,
            });
        }
        match result {
            Some(result) => result.build(),
            None => datafusion::common::internal_err!("There are two serializations"),
        }
    }

    /// Creates a pattern that is evaluated on the same graph and that is not replaced again.
    fn create_pattern(&self, pattern: TriplePattern) -> LogicalPlan {
        let node = QuadPatternNode::new_with_blank_nodes_as_filter(
            self.encoding.clone(),
            self.pattern.active_graph.clone(),
            self.pattern.graph_variable.clone(),
            pattern,
        );
        LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        })
    }

    /// Replaces a blank node with a variable for the same column.
    fn replace_blank_node(&self, term: &TermPattern) -> TermPattern {
        match (term, column_name(term)) {
            (TermPattern::BlankNode(_), Some(name)) => {
                TermPattern::Variable(Variable::new_unchecked(name))
            }
            _ => term.clone(),
        }
    }
}

/// Returns the name of the column for the term if it is not a constant.
fn column_name(term: &TermPattern) -> Option<String> {
    match term {
        TermPattern::Variable(variable) => Some(variable.as_str().to_owned()),
        TermPattern::BlankNode(node) => Some(blank_node_column_name(node.as_ref())),
        _ => None,
    }
}
