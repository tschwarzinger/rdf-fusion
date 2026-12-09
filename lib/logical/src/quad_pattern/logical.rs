use crate::ActiveGraph;
use crate::quad_pattern::{QuadPattern, compute_quad_pattern_schema};
use datafusion::arrow::datatypes::Fields;
use datafusion::common::{DFSchema, DFSchemaRef, plan_err};
use datafusion::logical_expr::{Expr, LogicalPlan, UserDefinedLogicalNodeCore};
use rdf_fusion_common::quads::{COL_GRAPH, COL_OBJECT, COL_PREDICATE, COL_SUBJECT};
use rdf_fusion_common::{
    BlankNodeMatchingMode, DFResult, GraphName, MaybePlaceholder, NamedNodePattern, Term,
    TermPattern, TriplePattern, Variable,
};
use rdf_fusion_encoding::QuadStorageEncoding;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt;
use std::fmt::Formatter;
use std::sync::Arc;

/// The active graph of a [`ParameterizedQuadPattern`], where named graphs in a union may be
/// [`QueryParameter`](rdf_fusion_common::QueryParameter) placeholders.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ParameterizedActiveGraph {
    DefaultGraph,
    AllGraphs,
    Union(Vec<MaybePlaceholder<GraphName>>),
    AnyNamedGraph,
}

impl From<ActiveGraph> for ParameterizedActiveGraph {
    fn from(active_graph: ActiveGraph) -> Self {
        match active_graph {
            ActiveGraph::DefaultGraph => Self::DefaultGraph,
            ActiveGraph::AllGraphs => Self::AllGraphs,
            ActiveGraph::Union(graphs) => {
                Self::Union(graphs.into_iter().map(MaybePlaceholder::Value).collect())
            }
            ActiveGraph::AnyNamedGraph => Self::AnyNamedGraph,
        }
    }
}

impl fmt::Display for ParameterizedActiveGraph {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::DefaultGraph => write!(f, "Default Graph"),
            Self::AllGraphs => write!(f, "All Graphs"),
            Self::Union(graphs) => {
                if graphs.len() == 1 {
                    write!(f, "{}", graphs[0])
                } else {
                    write!(f, "Union of [")?;
                    for (i, graph) in graphs.iter().enumerate() {
                        if i > 0 {
                            write!(f, ", ")?;
                        }
                        write!(f, "{graph}")?;
                    }
                    write!(f, "]")
                }
            }
            Self::AnyNamedGraph => write!(f, "Any Named Graph"),
        }
    }
}

/// A triple pattern whose constant terms may be replaced by
/// [`QueryParameter`](rdf_fusion_common::QueryParameter) placeholders.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ParameterizedTriplePattern {
    pub subject: MaybePlaceholder<TermPattern>,
    pub predicate: MaybePlaceholder<NamedNodePattern>,
    pub object: MaybePlaceholder<TermPattern>,
}

impl fmt::Display for ParameterizedTriplePattern {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{} {} {}", self.subject, self.predicate, self.object)
    }
}

/// A quad pattern whose constant terms or active graphs may be replaced by
/// [`QueryParameter`](rdf_fusion_common::QueryParameter) placeholders.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ParameterizedQuadPattern {
    pub active_graph: ParameterizedActiveGraph,
    pub graph_variable: Option<Variable>,
    pub triple_pattern: ParameterizedTriplePattern,
    pub blank_node_mode: BlankNodeMatchingMode,
}

/// Either a concrete [`QuadPattern`] ready for physical planning, or a
/// [`ParameterizedQuadPattern`] containing [`QueryParameter`](rdf_fusion_common::QueryParameter)
/// placeholders for the logical plan cache.
#[derive(PartialEq, Eq, Clone, Hash)]
enum QuadPatternSpec {
    Bound(QuadPattern),
    Parameterized(ParameterizedQuadPattern),
}

impl QuadPatternSpec {
    fn graph_variable(&self) -> Option<&Variable> {
        match self {
            Self::Bound(pattern) => pattern.graph_variable.as_ref(),
            Self::Parameterized(pattern) => pattern.graph_variable.as_ref(),
        }
    }

    fn blank_node_mode(&self) -> BlankNodeMatchingMode {
        match self {
            Self::Bound(pattern) => pattern.blank_node_mode,
            Self::Parameterized(pattern) => pattern.blank_node_mode,
        }
    }
}

/// A logical node that represents a scan of quads matching a pattern.
///
/// This node is the main entry point for accessing RDF data in the query plan.
/// It is responsible for retrieving quads from the underlying storage that match
/// the given `active_graph` and `pattern`.
///
/// ### Blank Node Matching
///
/// The `blank_node_mode` determines how blank nodes in the pattern are handled.
/// See [BlankNodeMatchingMode] for more details.
///
/// ### Planning [QuadPatternNode]
///
/// Planning the [QuadPatternNode] requires users to define a specialized planner for the used
/// storage layer. This is because the planner should consider storage-specific problems like
/// sharing a snapshot across multiple scans of the quads table in a single query. The built-in
/// storage layers of RDF Fusion provide examples.
#[derive(PartialEq, Eq, Clone)]
pub struct QuadPatternNode {
    /// The encoding of the storage layer.
    storage_encoding: QuadStorageEncoding,
    /// The pattern to match (concrete or parameterized).
    pattern: QuadPatternSpec,
    /// The schema of the result.
    schema: DFSchemaRef,
    /// The projection to apply.
    pub projection: Option<Vec<usize>>,
}

// The schema is derived from the other fields. Hence, we do not hash it as hashing the (nested)
// schema is expensive and DataFusion hashes the plan in every optimizer pass.
impl std::hash::Hash for QuadPatternNode {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.storage_encoding.hash(state);
        self.pattern.hash(state);
        self.projection.hash(state);
    }
}

impl QuadPatternNode {
    /// Creates a new [QuadPatternNode].
    pub fn new(
        storage_encoding: QuadStorageEncoding,
        active_graph: ActiveGraph,
        graph_variable: Option<Variable>,
        pattern: TriplePattern,
    ) -> Self {
        let pattern = QuadPattern::new(
            active_graph,
            graph_variable,
            pattern,
            BlankNodeMatchingMode::Variable,
        );
        let schema = compute_quad_pattern_schema(&pattern, &storage_encoding);
        Self {
            storage_encoding,
            pattern: QuadPatternSpec::Bound(pattern),
            schema,
            projection: None,
        }
    }

    /// Creates a new [QuadPatternNode].
    ///
    /// Contrary to [Self::new], blank nodes are not treated as a variable. They are used for
    /// filtering the quad set.
    pub fn new_with_blank_nodes_as_filter(
        storage_encoding: QuadStorageEncoding,
        active_graph: ActiveGraph,
        graph_variable: Option<Variable>,
        pattern: TriplePattern,
    ) -> Self {
        let pattern = QuadPattern::new(
            active_graph,
            graph_variable,
            pattern,
            BlankNodeMatchingMode::Filter,
        );
        let schema = compute_quad_pattern_schema(&pattern, &storage_encoding);
        Self {
            storage_encoding,
            pattern: QuadPatternSpec::Bound(pattern),
            schema,
            projection: None,
        }
    }

    /// Creates a new [QuadPatternNode] that returns all quads in `active_graph` using the default
    /// quads schema.
    pub fn new_all_quads(
        storage_encoding: QuadStorageEncoding,
        active_graph: ActiveGraph,
    ) -> Self {
        let pattern = QuadPattern::new(
            active_graph,
            Some(Variable::new_unchecked(COL_GRAPH)),
            TriplePattern {
                subject: TermPattern::Variable(Variable::new_unchecked(COL_SUBJECT)),
                predicate: NamedNodePattern::Variable(Variable::new_unchecked(
                    COL_PREDICATE,
                )),
                object: TermPattern::Variable(Variable::new_unchecked(COL_OBJECT)),
            },
            BlankNodeMatchingMode::Filter, // Doesn't matter here
        );
        let schema = storage_encoding.quad_schema();
        Self {
            storage_encoding,
            pattern: QuadPatternSpec::Bound(pattern),
            schema,
            projection: None,
        }
    }

    /// Returns a new [QuadPatternNode] with the given projection.
    pub fn with_projection(&self, projection: Vec<usize>) -> DFResult<Self> {
        let mut fields = Vec::new();
        let arrow_schema = self.schema.as_arrow();
        for &i in &projection {
            fields.push(arrow_schema.field(i).clone());
        }
        let fields = Fields::from(fields);
        let projected_schema = DFSchema::from_unqualified_fields(fields, HashMap::new())?;

        Ok(Self {
            storage_encoding: self.storage_encoding.clone(),
            pattern: self.pattern.clone(),
            schema: Arc::new(projected_schema),
            projection: Some(projection),
        })
    }

    /// Returns a new [QuadPatternNode] in which the variables of the triple pattern are replaced by
    /// their terms in `bindings`. Bound variables are removed from the schema.
    ///
    /// Bound blank nodes match exactly their label (see [`BlankNodeMatchingMode::Filter`]). Hence,
    /// they are only bound if the pattern does not use blank nodes as variables. Only IRIs are
    /// bound in the predicate position.
    ///
    /// Returns `None` if no variable is bound or if all projected variables are bound.
    pub fn bind_variables(
        &self,
        bindings: &HashMap<String, Term>,
    ) -> DFResult<Option<Self>> {
        let quad_pattern = self.quad_pattern()?;
        let triple = &quad_pattern.triple_pattern;
        let has_blank_node_variables = quad_pattern.blank_node_mode
            == BlankNodeMatchingMode::Variable
            && [&triple.subject, &triple.object]
                .iter()
                .any(|term| matches!(term, TermPattern::BlankNode(_)));

        let bind = |pattern: &TermPattern| match pattern {
            TermPattern::Variable(variable) => match bindings.get(variable.as_str()) {
                Some(Term::NamedNode(node)) => Some(TermPattern::NamedNode(node.clone())),
                Some(Term::BlankNode(node)) if !has_blank_node_variables => {
                    Some(TermPattern::BlankNode(node.clone()))
                }
                Some(Term::Literal(literal)) => {
                    Some(TermPattern::Literal(literal.clone()))
                }
                _ => None,
            },
            _ => None,
        };
        let bind_predicate = |pattern: &NamedNodePattern| match pattern {
            NamedNodePattern::Variable(variable) => match bindings.get(variable.as_str())
            {
                Some(Term::NamedNode(node)) => {
                    Some(NamedNodePattern::NamedNode(node.clone()))
                }
                _ => None,
            },
            NamedNodePattern::NamedNode(_) => None,
        };

        let subject = bind(&triple.subject);
        let predicate = bind_predicate(&triple.predicate);
        let object = bind(&triple.object);
        if subject.is_none() && predicate.is_none() && object.is_none() {
            return Ok(None);
        }

        let pattern = QuadPattern {
            triple_pattern: TriplePattern {
                subject: subject.unwrap_or_else(|| triple.subject.clone()),
                predicate: predicate.unwrap_or_else(|| triple.predicate.clone()),
                object: object.unwrap_or_else(|| triple.object.clone()),
            },
            blank_node_mode: match has_blank_node_variables {
                true => BlankNodeMatchingMode::Variable,
                false => BlankNodeMatchingMode::Filter,
            },
            ..quad_pattern.clone()
        };
        let unprojected = Self {
            storage_encoding: self.storage_encoding.clone(),
            schema: compute_quad_pattern_schema(&pattern, &self.storage_encoding),
            pattern: QuadPatternSpec::Bound(pattern),
            projection: None,
        };

        // Retain the projected variables that are still unbound (in their order).
        let projection = self
            .schema
            .fields()
            .iter()
            .filter_map(|field| {
                unprojected
                    .schema
                    .index_of_column_by_name(None, field.name())
            })
            .collect::<Vec<_>>();
        if projection.is_empty() {
            return Ok(None);
        }
        unprojected.with_projection(projection).map(Some)
    }

    /// Returns a new [QuadPatternNode] whose constants have been replaced by placeholders in
    /// `active_graph` and `triple_pattern`. The schema and projection are kept.
    pub fn with_parameterized_pattern(
        &self,
        active_graph: ParameterizedActiveGraph,
        triple_pattern: ParameterizedTriplePattern,
    ) -> Self {
        let pattern = ParameterizedQuadPattern {
            active_graph,
            graph_variable: self.pattern.graph_variable().cloned(),
            triple_pattern,
            blank_node_mode: self.pattern.blank_node_mode(),
        };
        Self {
            storage_encoding: self.storage_encoding.clone(),
            pattern: QuadPatternSpec::Parameterized(pattern),
            schema: Arc::clone(&self.schema),
            projection: self.projection.clone(),
        }
    }

    /// Returns a new bound [QuadPatternNode] with `active_graph` and `triple_pattern` (e.g., when
    /// binding placeholders back to concrete terms). The schema and projection are kept.
    pub fn with_bound_pattern(
        &self,
        active_graph: ActiveGraph,
        triple_pattern: TriplePattern,
    ) -> Self {
        let pattern = QuadPattern::new(
            active_graph,
            self.pattern.graph_variable().cloned(),
            triple_pattern,
            self.pattern.blank_node_mode(),
        );
        Self {
            storage_encoding: self.storage_encoding.clone(),
            pattern: QuadPatternSpec::Bound(pattern),
            schema: Arc::clone(&self.schema),
            projection: self.projection.clone(),
        }
    }

    /// The storage encoding of the [QuadPatternNode].
    pub fn storage_encoding(&self) -> &QuadStorageEncoding {
        &self.storage_encoding
    }

    /// Returns the concrete [`QuadPattern`], or an error if the node still contains unbound
    /// [`QueryParameter`](rdf_fusion_common::QueryParameter) placeholders.
    pub fn quad_pattern(&self) -> DFResult<&QuadPattern> {
        match &self.pattern {
            QuadPatternSpec::Bound(pattern) => Ok(pattern),
            QuadPatternSpec::Parameterized(_) => {
                plan_err!("Query parameters must be bound before physical planning")
            }
        }
    }

    /// Returns the [`ParameterizedQuadPattern`] if this node contains parameter placeholders.
    pub fn parameterized_pattern(&self) -> Option<&ParameterizedQuadPattern> {
        match &self.pattern {
            QuadPatternSpec::Bound(_) => None,
            QuadPatternSpec::Parameterized(pattern) => Some(pattern),
        }
    }
}

impl fmt::Debug for QuadPatternNode {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        UserDefinedLogicalNodeCore::fmt_for_explain(self, f)
    }
}

impl PartialOrd for QuadPatternNode {
    fn partial_cmp(&self, _other: &Self) -> Option<Ordering> {
        None
    }
}

impl UserDefinedLogicalNodeCore for QuadPatternNode {
    fn name(&self) -> &str {
        "QuadPattern"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "QuadPattern: ")?;

        if let Some(graph_variable) = self.pattern.graph_variable() {
            write!(f, "graph_variable={graph_variable} ")?;
        }
        match &self.pattern {
            QuadPatternSpec::Bound(pattern) => {
                write!(f, "triple_pattern=[{}]", pattern.triple_pattern)?;
                if pattern.active_graph != ActiveGraph::DefaultGraph {
                    write!(f, ", active_graph: {} ", pattern.active_graph)?;
                }
            }
            QuadPatternSpec::Parameterized(pattern) => {
                write!(f, "triple_pattern=[{}]", pattern.triple_pattern)?;
                if pattern.active_graph != ParameterizedActiveGraph::DefaultGraph {
                    write!(f, ", active_graph: {} ", pattern.active_graph)?;
                }
            }
        }

        if let Some(projection) = &self.projection {
            write!(f, ", projection={projection:?}")?;
        }

        Ok(())
    }

    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        inputs: Vec<LogicalPlan>,
    ) -> DFResult<Self> {
        if !inputs.is_empty() {
            return plan_err!("QuadPatternNode has no inputs, got {}.", inputs.len());
        }

        if !exprs.is_empty() {
            return plan_err!("QuadPatternNode has no expressions, got {}.", exprs.len());
        }

        Ok(Self {
            storage_encoding: self.storage_encoding.clone(),
            pattern: self.pattern.clone(),
            schema: Arc::clone(&self.schema),
            projection: self.projection.clone(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rdf_fusion_common::{BlankNode, Literal, NamedNode};

    /// The pattern `?s ?p ?o`.
    fn spo() -> QuadPatternNode {
        QuadPatternNode::new(
            QuadStorageEncoding::String,
            ActiveGraph::DefaultGraph,
            None,
            TriplePattern {
                subject: Variable::new_unchecked("s").into(),
                predicate: Variable::new_unchecked("p").into(),
                object: Variable::new_unchecked("o").into(),
            },
        )
    }

    fn iri(iri: &str) -> Term {
        NamedNode::new_unchecked(iri).into()
    }

    /// Binds the variables in `node` and returns the bound triple pattern and its schema.
    fn bind<'a>(
        node: &QuadPatternNode,
        bindings: impl IntoIterator<Item = (&'a str, Term)>,
    ) -> Option<(String, Vec<String>)> {
        let bindings = bindings
            .into_iter()
            .map(|(name, term)| (name.to_owned(), term))
            .collect();
        let bound = node.bind_variables(&bindings).unwrap()?;
        let fields = bound.schema().fields().iter().map(|f| f.name().clone());
        Some((
            bound.quad_pattern().unwrap().triple_pattern.to_string(),
            fields.collect(),
        ))
    }

    #[test]
    fn test_bind_variables() {
        let bound = bind(
            &spo(),
            [
                ("p", iri("http://example.com/p")),
                ("o", Literal::new_simple_literal("o").into()),
            ],
        );
        let expected = ("?s <http://example.com/p> \"o\"", vec!["s"]);
        assert_eq!(bound, Some((expected.0.into(), to_strings(&expected.1))));
    }

    #[test]
    fn test_bind_variables_retains_projection() {
        let node = spo().with_projection(vec![2, 0]).unwrap(); // [o, s]
        let bound = bind(&node, [("s", iri("http://example.com/s"))]);
        let expected = ("<http://example.com/s> ?p ?o", vec!["o"]);
        assert_eq!(bound, Some((expected.0.into(), to_strings(&expected.1))));
    }

    #[test]
    fn test_bind_variables_without_bound_variable() {
        assert_eq!(bind(&spo(), [("x", iri("http://example.com/x"))]), None);
    }

    #[test]
    fn test_bind_variables_with_all_projected_variables_bound() {
        let node = spo().with_projection(vec![0]).unwrap(); // [s]
        assert_eq!(bind(&node, [("s", iri("http://example.com/s"))]), None);
    }

    #[test]
    fn test_bind_variables_ignores_literal_predicates() {
        assert_eq!(bind(&spo(), [("p", Literal::from(1).into())]), None);
    }

    #[test]
    fn test_bind_variables_binds_blank_nodes_as_filter() {
        let blank_node = BlankNode::new_unchecked("b1");
        let bound = spo()
            .bind_variables(&HashMap::from([("s".to_owned(), blank_node.into())]))
            .unwrap()
            .unwrap();

        let pattern = bound.quad_pattern().unwrap();
        assert_eq!(pattern.triple_pattern.to_string(), "_:b1 ?p ?o");
        assert_eq!(pattern.blank_node_mode, BlankNodeMatchingMode::Filter);
    }

    #[test]
    fn test_bind_variables_ignores_blank_nodes_if_blank_nodes_are_variables() {
        // The pattern `_:x ?p ?o`, in which `_:x` acts as a variable.
        let node = QuadPatternNode::new(
            QuadStorageEncoding::String,
            ActiveGraph::DefaultGraph,
            None,
            TriplePattern {
                subject: BlankNode::new_unchecked("x").into(),
                predicate: Variable::new_unchecked("p").into(),
                object: Variable::new_unchecked("o").into(),
            },
        );
        let bound = bind(&node, [("o", BlankNode::new_unchecked("b1").into())]);
        assert_eq!(bound, None);
    }

    #[test]
    fn test_parameterize_and_bind_quad_pattern_node() {
        use rdf_fusion_common::QueryParameter;

        let p = NamedNode::new_unchecked("http://example.com/p");
        let o = Literal::new_simple_literal("Alice");
        let g = NamedNode::new_unchecked("http://example.com/g");
        let node = QuadPatternNode::new(
            QuadStorageEncoding::String,
            ActiveGraph::Union(vec![g.clone().into()]),
            None,
            TriplePattern {
                subject: Variable::new_unchecked("s").into(),
                predicate: p.clone().into(),
                object: o.clone().into(),
            },
        )
        .with_projection(vec![0])
        .unwrap();

        let parameterized = node.with_parameterized_pattern(
            ParameterizedActiveGraph::Union(vec![MaybePlaceholder::Placeholder(
                QueryParameter(2),
            )]),
            ParameterizedTriplePattern {
                subject: MaybePlaceholder::Value(Variable::new_unchecked("s").into()),
                predicate: MaybePlaceholder::Placeholder(QueryParameter(0)),
                object: MaybePlaceholder::Placeholder(QueryParameter(1)),
            },
        );
        assert!(parameterized.quad_pattern().is_err());
        assert!(parameterized.parameterized_pattern().is_some());
        assert_eq!(parameterized.schema(), node.schema());
        assert_eq!(parameterized.projection, node.projection);
        assert_eq!(
            format!("{parameterized:?}"),
            "QuadPattern: triple_pattern=[?s $param0 $param1], active_graph: $param2 , projection=[0]"
        );

        let rebound = parameterized.with_bound_pattern(
            ActiveGraph::Union(vec![g.into()]),
            TriplePattern {
                subject: Variable::new_unchecked("s").into(),
                predicate: p.into(),
                object: o.into(),
            },
        );
        assert_eq!(rebound, node);
    }

    fn to_strings(values: &[&str]) -> Vec<String> {
        values.iter().map(|v| (*v).to_owned()).collect()
    }
}
