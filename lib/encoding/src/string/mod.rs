mod array;
mod encoding;
mod quads;
mod scalar;

pub use array::*;
use datafusion::common::{DataFusionError, exec_err};
pub use encoding::*;
pub use quads::*;
use rdf_fusion_common::vocab::xsd;
use rdf_fusion_common::{BlankNode, DFResult, Literal, NamedNode, Term};
pub use scalar::*;

/// Parses a term of the [`StringEncoding`] (e.g., `<http://example.com>` or `"a"@en`).
///
/// The parts of the term (IRIs, blank node ids, and language tags) are validated. Use
/// [`parse_turtle_term_unchecked`] for strings that are known to come from valid terms.
pub fn parse_turtle_term(s: &str) -> DFResult<Term> {
    parse_turtle_term_impl(s, true)
}

/// Parses a term of the [`StringEncoding`] without validating its parts (IRIs, blank node ids,
/// and language tags).
///
/// The caller must ensure that `s` was created from a valid term (e.g., by the
/// [`StringEncoding`]). This avoids the cost of validating every term again when decoding many
/// terms. The structure of the term is still checked, and invalid structures return an error.
pub fn parse_turtle_term_unchecked(s: &str) -> DFResult<Term> {
    parse_turtle_term_impl(s, false)
}

fn parse_turtle_term_impl(s: &str, validate: bool) -> DFResult<Term> {
    if s.is_empty() {
        return exec_err!("Empty string is not a valid RDF term");
    }

    if s.starts_with('<') && s.ends_with('>') {
        let iri = &s[1..s.len() - 1];
        return Ok(Term::NamedNode(named_node(iri, s, validate)?));
    }

    if let Some(stripped) = s.strip_prefix("_:") {
        let bn = if validate {
            BlankNode::new(stripped).map_err(|e| {
                DataFusionError::Execution(format!("Invalid BlankNode '{s}': {e}"))
            })?
        } else {
            BlankNode::new_unchecked(stripped)
        };
        return Ok(Term::BlankNode(bn));
    }

    if s.starts_with('"') {
        let last_quote = s.rfind('"').ok_or_else(|| {
            DataFusionError::Execution(format!("Invalid literal format: {s}"))
        })?;
        if last_quote == 0 {
            return exec_err!("Invalid literal format: {s}");
        }
        let value = &s[1..last_quote];
        // Basic unescaping (simplified for Turtle requirements in prompt)
        let unescaped_value = unescape_turtle(value)?;

        let suffix = &s[last_quote + 1..];
        if suffix.is_empty() {
            return Ok(Term::Literal(Literal::new_simple_literal(unescaped_value)));
        } else if let Some(stripped) = suffix.strip_prefix('@') {
            let lit = if validate {
                Literal::new_language_tagged_literal(unescaped_value, stripped).map_err(
                    |e| {
                        DataFusionError::Execution(format!(
                            "Invalid language tag in '{s}': {e}"
                        ))
                    },
                )?
            } else {
                Literal::new_language_tagged_literal_unchecked(unescaped_value, stripped)
            };
            return Ok(Term::Literal(lit));
        } else if let Some(datatype_str) = suffix.strip_prefix("^^") {
            let datatype_iri =
                if datatype_str.starts_with('<') && datatype_str.ends_with('>') {
                    &datatype_str[1..datatype_str.len() - 1]
                } else if datatype_str == "xsd::integer" {
                    xsd::INTEGER.as_str()
                } else if datatype_str == "xsd::string" {
                    xsd::STRING.as_str()
                } else {
                    return exec_err!("Unsupported datatype format: {datatype_str}");
                };

            return Ok(Term::Literal(Literal::new_typed_literal(
                unescaped_value,
                named_node(datatype_iri, s, validate)?,
            )));
        }
    }

    exec_err!("Failed to parse Turtle term: {s}")
}

/// Creates the [`NamedNode`] for the `iri` of the `term`, validating it if `validate` is set.
fn named_node(iri: &str, term: &str, validate: bool) -> DFResult<NamedNode> {
    if validate {
        NamedNode::new(iri).map_err(|e| {
            DataFusionError::Execution(format!("Invalid IRI in '{term}': {e}"))
        })
    } else {
        Ok(NamedNode::new_unchecked(iri))
    }
}

fn unescape_turtle(s: &str) -> DFResult<String> {
    let mut result = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some('t') => result.push('\t'),
                Some('b') => result.push('\u{0008}'),
                Some('n') => result.push('\n'),
                Some('r') => result.push('\r'),
                Some('f') => result.push('\u{000c}'),
                Some('"') => result.push('"'),
                Some('\'') => result.push('\''),
                Some('\\') => result.push('\\'),
                Some('u') => {
                    let hex: String = chars.by_ref().take(4).collect();
                    let code = u32::from_str_radix(&hex, 16).map_err(|e| {
                        DataFusionError::Execution(format!("Invalid \\u escape: {e}"))
                    })?;
                    let c = std::char::from_u32(code).ok_or_else(|| {
                        DataFusionError::Execution("Invalid Unicode escape".to_string())
                    })?;
                    result.push(c);
                }
                Some('U') => {
                    let hex: String = chars.by_ref().take(8).collect();
                    let code = u32::from_str_radix(&hex, 16).map_err(|e| {
                        DataFusionError::Execution(format!("Invalid \\U escape: {e}"))
                    })?;
                    let c = std::char::from_u32(code).ok_or_else(|| {
                        DataFusionError::Execution("Invalid Unicode escape".to_string())
                    })?;
                    result.push(c);
                }
                Some(other) => result.push(other),
                None => return exec_err!("Trailing backslash in literal"),
            }
        } else {
            result.push(c);
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_turtle_term_validates_parts() {
        assert!(parse_turtle_term("<not an iri>").is_err());
        assert!(parse_turtle_term("_:not a blank node").is_err());
        assert!(parse_turtle_term("\"a\"@not a language tag").is_err());
        assert!(parse_turtle_term("\"a\"^^<not an iri>").is_err());
    }

    #[test]
    fn parse_turtle_term_rejects_unterminated_literals() {
        assert!(parse_turtle_term_unchecked("\"").is_err());
    }

    #[test]
    fn parse_turtle_term_unchecked_skips_validation() {
        assert_eq!(
            parse_turtle_term_unchecked("<not an iri>").unwrap(),
            Term::NamedNode(NamedNode::new_unchecked("not an iri"))
        );
        assert!(parse_turtle_term_unchecked("_:not a blank node").is_ok());
        assert!(parse_turtle_term_unchecked("\"a\"@not a language tag").is_ok());
        assert!(parse_turtle_term_unchecked("\"a\"^^<not an iri>").is_ok());
    }

    #[test]
    fn parse_turtle_term_unchecked_rejects_invalid_structure() {
        assert!(parse_turtle_term_unchecked("").is_err());
        assert!(parse_turtle_term_unchecked("not a term").is_err());
        assert!(parse_turtle_term_unchecked("\"a\"^^unknown").is_err());
    }
}
