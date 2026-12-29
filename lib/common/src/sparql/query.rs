use datafusion::logical_expr::LogicalPlan;
use std::fmt;

/// Defines the output type of an [`RdfFusionQuery`].
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum QueryOutputType {
    /// The plan returns SPARQL solution mappings (used by `SELECT` queries).
    Solutions,
    /// The plan returns the (distinct) triples of the graph as `subject`, `predicate`, and `object`
    /// (used by `CONSTRUCT` and `DESCRIBE` queries).
    Graph,
    /// The plan returns whether at least one solution exists (used by `ASK` queries).
    Boolean,
}

impl fmt::Display for QueryOutputType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Solutions => f.write_str("Solutions"),
            Self::Graph => f.write_str("Graph"),
            Self::Boolean => f.write_str("Boolean"),
        }
    }
}

/// Represents a parsed SPARQL Query that can be executed by RDF Fusion.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RdfFusionQuery {
    plan: LogicalPlan,
    output_type: QueryOutputType,
}

impl RdfFusionQuery {
    /// Creates a new [`RdfFusionQuery`].
    pub fn new(plan: LogicalPlan, output_type: QueryOutputType) -> Self {
        Self { plan, output_type }
    }

    /// Returns a reference to the inner [`LogicalPlan`].
    pub fn logical_plan(&self) -> &LogicalPlan {
        &self.plan
    }

    /// Returns the output type of this query.
    pub fn output_type(&self) -> QueryOutputType {
        self.output_type
    }
}

impl fmt::Display for RdfFusionQuery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "OutputType: {}", self.output_type)?;
        write!(f, "{}", self.plan.display_indent())
    }
}
