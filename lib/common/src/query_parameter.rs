use std::fmt;

/// A placeholder for a constant RDF term in a query plan.
///
/// Parameters are introduced by the logical plan cache, which replaces the constants of a query
/// with parameters such that queries that only differ in their constants share the same
/// (optimized) logical plan. Parameters must be bound before physical planning.
///
/// The parameter only stores its index. The kind of term it stands for (e.g., the datatype of a
/// literal) is part of the key of the plan cache and not of the parameter itself.
#[derive(Eq, PartialEq, Debug, Clone, Copy, Hash, PartialOrd, Ord)]
pub struct QueryParameter(pub u32);

impl QueryParameter {
    /// The prefix of the identifier of a DataFusion placeholder expression that refers to a query
    /// parameter.
    pub const PLACEHOLDER_PREFIX: &'static str = "$rdf_fusion_param_";

    /// Returns the index of the parameter.
    pub fn index(self) -> usize {
        self.0 as usize
    }

    /// Returns the identifier of the DataFusion placeholder expression for this parameter.
    pub fn placeholder_id(self) -> String {
        format!("{}{}", Self::PLACEHOLDER_PREFIX, self.0)
    }

    /// Parses the identifier of a DataFusion placeholder expression created by
    /// [`Self::placeholder_id`].
    pub fn from_placeholder_id(id: &str) -> Option<Self> {
        id.strip_prefix(Self::PLACEHOLDER_PREFIX)?
            .parse()
            .ok()
            .map(Self)
    }
}

impl fmt::Display for QueryParameter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "$param{}", self.0)
    }
}

/// Either a concrete value `T` or a [`QueryParameter`] placeholder that must be bound before
/// physical planning.
#[derive(Eq, PartialEq, Debug, Clone, Hash, PartialOrd, Ord)]
pub enum MaybePlaceholder<T> {
    /// A concrete value.
    Value(T),
    /// A query parameter placeholder.
    Placeholder(QueryParameter),
}

impl<T> From<T> for MaybePlaceholder<T> {
    fn from(value: T) -> Self {
        Self::Value(value)
    }
}

impl<T: fmt::Display> fmt::Display for MaybePlaceholder<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Value(value) => value.fmt(f),
            Self::Placeholder(parameter) => parameter.fmt(f),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_query_parameter_placeholder_id_roundtrip() {
        let parameter = QueryParameter(42);
        let id = parameter.placeholder_id();
        assert_eq!(id, "$rdf_fusion_param_42");
        assert_eq!(QueryParameter::from_placeholder_id(&id), Some(parameter));
        assert_eq!(QueryParameter::from_placeholder_id("$other_42"), None);
        assert_eq!(
            QueryParameter::from_placeholder_id("$rdf_fusion_param_x"),
            None
        );
    }
}
