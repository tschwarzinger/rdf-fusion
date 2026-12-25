//! Conversions between the data model of RDF Fusion and the protobuf messages.
//!
//! The conversions do not validate terms (e.g., IRIs), as the plans were valid when they were
//! serialized.

use crate::models as pb;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, plan_datafusion_err, plan_err};
use rdf_fusion_common::{
    ActiveGraph, BlankNode, BlankNodeMatchingMode, DFResult, GraphName, Literal,
    NamedNode, NamedNodePattern, PropertyPathExpression, QuadPattern, TermPattern,
    TriplePattern, Variable,
};
use rdf_fusion_encoding::QuadStorageEncoding;
use rdf_fusion_encoding::object_id::ObjectIdDataType;

/// Returns the `value` of a required field.
pub(crate) fn required<T>(value: Option<T>, field: &str) -> DFResult<T> {
    value.ok_or_else(|| plan_datafusion_err!("Missing protobuf field '{field}'"))
}

/// Decodes a protobuf message.
pub(crate) fn decode_message<T: prost::Message + Default>(buf: &[u8]) -> DFResult<T> {
    T::decode(buf)
        .map_err(|err| plan_datafusion_err!("Error decoding protobuf message: {err}"))
}

pub(crate) fn to_usize(value: u64) -> DFResult<usize> {
    usize::try_from(value).map_err(|err| DataFusionError::External(Box::new(err)))
}

pub(crate) fn indices_to_proto(indices: &[usize]) -> pb::Indices {
    pb::Indices {
        indices: indices.iter().map(|idx| *idx as u64).collect(),
    }
}

pub(crate) fn indices_from_proto(indices: pb::Indices) -> DFResult<Vec<usize>> {
    indices.indices.into_iter().map(to_usize).collect()
}

fn term(kind: pb::TermKind) -> pb::Term {
    pb::Term { kind: Some(kind) }
}

fn literal_to_proto(literal: &Literal) -> pb::Literal {
    let language = literal.language().map(ToOwned::to_owned);
    pb::Literal {
        value: literal.value().to_owned(),
        datatype: language
            .is_none()
            .then(|| literal.datatype().as_str().to_owned()),
        language,
    }
}

fn literal_from_proto(literal: pb::Literal) -> DFResult<Literal> {
    let pb::Literal {
        value,
        language,
        datatype,
    } = literal;
    Ok(match (language, datatype) {
        (Some(language), None) => {
            Literal::new_language_tagged_literal_unchecked(value, language)
        }
        (None, Some(datatype)) => {
            Literal::new_typed_literal(value, NamedNode::new_unchecked(datatype))
        }
        _ => return plan_err!("A literal must either have a language or a datatype"),
    })
}

pub(crate) fn term_pattern_to_proto(pattern: &TermPattern) -> pb::Term {
    term(match pattern {
        TermPattern::NamedNode(node) => pb::TermKind::NamedNode(node.as_str().to_owned()),
        TermPattern::BlankNode(node) => pb::TermKind::BlankNode(node.as_str().to_owned()),
        TermPattern::Literal(literal) => pb::TermKind::Literal(literal_to_proto(literal)),
        TermPattern::Variable(var) => pb::TermKind::Variable(var.as_str().to_owned()),
    })
}

pub(crate) fn term_pattern_from_proto(term: pb::Term) -> DFResult<TermPattern> {
    Ok(match required(term.kind, "Term.kind")? {
        pb::TermKind::NamedNode(iri) => NamedNode::new_unchecked(iri).into(),
        pb::TermKind::BlankNode(id) => BlankNode::new_unchecked(id).into(),
        pb::TermKind::Literal(literal) => literal_from_proto(literal)?.into(),
        pb::TermKind::Variable(name) => Variable::new_unchecked(name).into(),
        pb::TermKind::DefaultGraph(_) => {
            return plan_err!("The default graph is not a valid term pattern");
        }
    })
}

fn named_node_pattern_from_proto(term: pb::Term) -> DFResult<NamedNodePattern> {
    match term_pattern_from_proto(term)? {
        TermPattern::NamedNode(node) => Ok(node.into()),
        TermPattern::Variable(var) => Ok(var.into()),
        other => plan_err!("{other} is not a valid named node pattern"),
    }
}

pub(crate) fn graph_name_to_proto(graph: &GraphName) -> pb::Term {
    term(match graph {
        GraphName::NamedNode(node) => pb::TermKind::NamedNode(node.as_str().to_owned()),
        GraphName::BlankNode(node) => pb::TermKind::BlankNode(node.as_str().to_owned()),
        GraphName::DefaultGraph => pb::TermKind::DefaultGraph(pb::Empty {}),
    })
}

pub(crate) fn graph_name_from_proto(term: pb::Term) -> DFResult<GraphName> {
    Ok(match required(term.kind, "Term.kind")? {
        pb::TermKind::NamedNode(iri) => NamedNode::new_unchecked(iri).into(),
        pb::TermKind::BlankNode(id) => BlankNode::new_unchecked(id).into(),
        pb::TermKind::DefaultGraph(_) => GraphName::DefaultGraph,
        other => return plan_err!("{other:?} is not a valid graph name"),
    })
}

pub(crate) fn active_graph_to_proto(graph: &ActiveGraph) -> pb::ActiveGraph {
    let (kind, graphs) = match graph {
        ActiveGraph::DefaultGraph => (pb::ActiveGraphKind::DefaultGraph, vec![]),
        ActiveGraph::AllGraphs => (pb::ActiveGraphKind::AllGraphs, vec![]),
        ActiveGraph::Union(graphs) => (
            pb::ActiveGraphKind::Union,
            graphs.iter().map(graph_name_to_proto).collect(),
        ),
        ActiveGraph::AnyNamedGraph => (pb::ActiveGraphKind::AnyNamedGraph, vec![]),
    };
    pb::ActiveGraph {
        kind: kind.into(),
        graphs,
    }
}

pub(crate) fn active_graph_from_proto(graph: pb::ActiveGraph) -> DFResult<ActiveGraph> {
    Ok(match graph.kind() {
        pb::ActiveGraphKind::Unspecified => return plan_err!("Unknown active graph"),
        pb::ActiveGraphKind::DefaultGraph => ActiveGraph::DefaultGraph,
        pb::ActiveGraphKind::AllGraphs => ActiveGraph::AllGraphs,
        pb::ActiveGraphKind::Union => ActiveGraph::Union(
            graph
                .graphs
                .into_iter()
                .map(graph_name_from_proto)
                .collect::<DFResult<_>>()?,
        ),
        pb::ActiveGraphKind::AnyNamedGraph => ActiveGraph::AnyNamedGraph,
    })
}

pub(crate) fn quad_pattern_to_proto(pattern: &QuadPattern) -> pb::QuadPattern {
    let QuadPattern {
        active_graph,
        graph_variable,
        triple_pattern,
        blank_node_mode,
    } = pattern;
    pb::QuadPattern {
        active_graph: Some(active_graph_to_proto(active_graph)),
        graph_variable: graph_variable.as_ref().map(|v| v.as_str().to_owned()),
        subject: Some(term_pattern_to_proto(&triple_pattern.subject)),
        predicate: Some(term_pattern_to_proto(
            &triple_pattern.predicate.clone().into(),
        )),
        object: Some(term_pattern_to_proto(&triple_pattern.object)),
        blank_nodes_as_filter: *blank_node_mode == BlankNodeMatchingMode::Filter,
    }
}

pub(crate) fn quad_pattern_from_proto(pattern: pb::QuadPattern) -> DFResult<QuadPattern> {
    let triple_pattern = TriplePattern {
        subject: term_pattern_from_proto(required(pattern.subject, "subject")?)?,
        predicate: named_node_pattern_from_proto(required(
            pattern.predicate,
            "predicate",
        )?)?,
        object: term_pattern_from_proto(required(pattern.object, "object")?)?,
    };
    Ok(QuadPattern::new(
        active_graph_from_proto(required(pattern.active_graph, "active_graph")?)?,
        pattern.graph_variable.map(Variable::new_unchecked),
        triple_pattern,
        match pattern.blank_nodes_as_filter {
            true => BlankNodeMatchingMode::Filter,
            false => BlankNodeMatchingMode::Variable,
        },
    ))
}

pub(crate) fn path_to_proto(path: &PropertyPathExpression) -> pb::Path {
    let boxed = |path: &PropertyPathExpression| Box::new(path_to_proto(path));
    let pair = |lhs: &PropertyPathExpression, rhs: &PropertyPathExpression| {
        Box::new(pb::PathPair {
            lhs: Some(boxed(lhs)),
            rhs: Some(boxed(rhs)),
        })
    };
    let kind = match path {
        PropertyPathExpression::NamedNode(node) => {
            pb::PathKind::NamedNode(node.as_str().to_owned())
        }
        PropertyPathExpression::Reverse(path) => pb::PathKind::Reverse(boxed(path)),
        PropertyPathExpression::Sequence(lhs, rhs) => {
            pb::PathKind::Sequence(pair(lhs, rhs))
        }
        PropertyPathExpression::Alternative(lhs, rhs) => {
            pb::PathKind::Alternative(pair(lhs, rhs))
        }
        PropertyPathExpression::ZeroOrMore(path) => pb::PathKind::ZeroOrMore(boxed(path)),
        PropertyPathExpression::OneOrMore(path) => pb::PathKind::OneOrMore(boxed(path)),
        PropertyPathExpression::ZeroOrOne(path) => pb::PathKind::ZeroOrOne(boxed(path)),
        PropertyPathExpression::NegatedPropertySet(nodes) => {
            pb::PathKind::NegatedPropertySet(pb::NamedNodes {
                iris: nodes.iter().map(|n| n.as_str().to_owned()).collect(),
            })
        }
    };
    pb::Path { kind: Some(kind) }
}

pub(crate) fn path_from_proto(path: pb::Path) -> DFResult<PropertyPathExpression> {
    let boxed = |path: Box<pb::Path>| path_from_proto(*path).map(Box::new);
    let pair = |pair: Box<pb::PathPair>| {
        Ok::<_, DataFusionError>((
            boxed(required(pair.lhs, "PathPair.lhs")?)?,
            boxed(required(pair.rhs, "PathPair.rhs")?)?,
        ))
    };
    Ok(match required(path.kind, "Path.kind")? {
        pb::PathKind::NamedNode(iri) => {
            PropertyPathExpression::NamedNode(NamedNode::new_unchecked(iri))
        }
        pb::PathKind::Reverse(path) => PropertyPathExpression::Reverse(boxed(path)?),
        pb::PathKind::Sequence(paths) => {
            let (lhs, rhs) = pair(paths)?;
            PropertyPathExpression::Sequence(lhs, rhs)
        }
        pb::PathKind::Alternative(paths) => {
            let (lhs, rhs) = pair(paths)?;
            PropertyPathExpression::Alternative(lhs, rhs)
        }
        pb::PathKind::ZeroOrMore(path) => {
            PropertyPathExpression::ZeroOrMore(boxed(path)?)
        }
        pb::PathKind::OneOrMore(path) => PropertyPathExpression::OneOrMore(boxed(path)?),
        pb::PathKind::ZeroOrOne(path) => PropertyPathExpression::ZeroOrOne(boxed(path)?),
        pb::PathKind::NegatedPropertySet(nodes) => {
            PropertyPathExpression::NegatedPropertySet(
                nodes
                    .iris
                    .into_iter()
                    .map(NamedNode::new_unchecked)
                    .collect(),
            )
        }
    })
}

pub(crate) fn storage_encoding_to_proto(
    encoding: &QuadStorageEncoding,
) -> DFResult<pb::StorageEncoding> {
    let kind = match encoding {
        QuadStorageEncoding::PlainTerm => {
            pb::StorageEncodingKind::PlainTerm(pb::Empty {})
        }
        QuadStorageEncoding::String => pb::StorageEncodingKind::String(pb::Empty {}),
        QuadStorageEncoding::ObjectId(encoding) => pb::StorageEncodingKind::ObjectId(
            (&encoding.object_id_data_type().term_type()).try_into()?,
        ),
    };
    Ok(pb::StorageEncoding { kind: Some(kind) })
}

/// Object id encodings are resolved by the encoding of the current storage.
pub(crate) fn storage_encoding_from_proto(
    encoding: pb::StorageEncoding,
    storage: &QuadStorageEncoding,
) -> DFResult<QuadStorageEncoding> {
    Ok(match required(encoding.kind, "StorageEncoding.kind")? {
        pb::StorageEncodingKind::PlainTerm(_) => QuadStorageEncoding::PlainTerm,
        pb::StorageEncodingKind::String(_) => QuadStorageEncoding::String,
        pb::StorageEncodingKind::ObjectId(data_type) => {
            let data_type = DataType::try_from(&data_type)?;
            match storage {
                QuadStorageEncoding::ObjectId(encoding)
                    if encoding.object_id_data_type().term_type() == data_type =>
                {
                    storage.clone()
                }
                _ => {
                    return plan_err!(
                        "The plan requires a storage with object ids of type {data_type}, but the storage uses the encoding {storage}"
                    );
                }
            }
        }
    })
}

pub(crate) fn object_id_type_from_arrow(
    data_type: &DataType,
) -> DFResult<ObjectIdDataType> {
    match data_type {
        DataType::Int32 => Ok(ObjectIdDataType::Int32),
        DataType::Int64 => Ok(ObjectIdDataType::Int64),
        DataType::FixedSizeBinary(size) => Ok(ObjectIdDataType::FixedSizeBinary(*size)),
        other => plan_err!("{other} is not a valid object id type"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    fn iri(suffix: &str) -> NamedNode {
        NamedNode::new_unchecked(format!("http://example.com/{suffix}"))
    }

    fn terms() -> Vec<TermPattern> {
        vec![
            iri("a").into(),
            BlankNode::new_unchecked("b").into(),
            Variable::new_unchecked("v").into(),
            Literal::new_simple_literal("").into(),
            Literal::new_simple_literal("simple \"\n\u{1F600}").into(),
            Literal::new_language_tagged_literal_unchecked("tagged", "en").into(),
            Literal::new_typed_literal("01", iri("datatype")).into(),
            Literal::from(1).into(),
        ]
    }

    #[test]
    fn quad_patterns_round_trip() {
        let active_graphs = [
            ActiveGraph::DefaultGraph,
            ActiveGraph::AllGraphs,
            ActiveGraph::AnyNamedGraph,
            ActiveGraph::Union(vec![]),
            ActiveGraph::Union(vec![
                GraphName::DefaultGraph,
                iri("g").into(),
                BlankNode::new_unchecked("g").into(),
            ]),
        ];
        let predicates = [
            NamedNodePattern::from(iri("p")),
            Variable::new_unchecked("p").into(),
        ];
        let modes = [
            BlankNodeMatchingMode::Filter,
            BlankNodeMatchingMode::Variable,
        ];
        for active_graph in &active_graphs {
            for graph_variable in [None, Some(Variable::new_unchecked("g"))] {
                for predicate in &predicates {
                    for term in terms() {
                        for mode in modes {
                            let pattern = QuadPattern::new(
                                active_graph.clone(),
                                graph_variable.clone(),
                                TriplePattern::new(
                                    term.clone(),
                                    predicate.clone(),
                                    term.clone(),
                                ),
                                mode,
                            );
                            let bytes = quad_pattern_to_proto(&pattern).encode_to_vec();
                            let decoded = decode_message(&bytes).unwrap();
                            assert_eq!(
                                quad_pattern_from_proto(decoded).unwrap(),
                                pattern
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn property_paths_round_trip() {
        use PropertyPathExpression as P;
        let node = || Box::new(P::NamedNode(iri("p")));
        let paths = [
            P::NamedNode(iri("p")),
            P::Reverse(node()),
            P::Sequence(node(), Box::new(P::Reverse(node()))),
            P::Alternative(Box::new(P::ZeroOrOne(node())), node()),
            P::ZeroOrMore(Box::new(P::Sequence(node(), node()))),
            P::OneOrMore(node()),
            P::ZeroOrOne(node()),
            P::NegatedPropertySet(vec![]),
            P::NegatedPropertySet(vec![iri("a"), iri("b")]),
        ];
        for path in paths {
            let bytes = path_to_proto(&path).encode_to_vec();
            let decoded = decode_message(&bytes).unwrap();
            assert_eq!(path_from_proto(decoded).unwrap(), path);
        }
    }

    #[test]
    fn invalid_messages_are_rejected() {
        assert!(quad_pattern_from_proto(pb::QuadPattern::default()).is_err());
        assert!(path_from_proto(pb::Path::default()).is_err());
        assert!(active_graph_from_proto(pb::ActiveGraph::default()).is_err());
        assert!(graph_name_from_proto(term(pb::TermKind::Variable("g".into()))).is_err());
        assert!(decode_message::<pb::QuadPattern>(&[0xff]).is_err());
    }

    #[test]
    fn object_id_encoding_requires_matching_storage() {
        let encoding = pb::StorageEncoding {
            kind: Some(pb::StorageEncodingKind::ObjectId(
                (&DataType::Int32).try_into().unwrap(),
            )),
        };
        let err = storage_encoding_from_proto(encoding, &QuadStorageEncoding::String)
            .unwrap_err();
        assert!(err.to_string().contains("requires a storage"), "{err}");
    }
}
