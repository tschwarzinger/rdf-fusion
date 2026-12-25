//! Loads malformed RDF documents.

use crate::case::{Minimize, Part, write_section};
use crate::engine::EngineSpec;
use crate::extension::Extensions;
use crate::failure::{Failure, FailureKind};
use crate::generate::data::Vocabulary;
use crate::rng::Rng;
use crate::targets::internal_error;
use datafusion::object_store::{ObjectStoreExt, PutPayload};
use object_store::memory::InMemory;
use oxigraph::model::Quad;
use oxrdfio::{RdfFormat, RdfParser, RdfSerializer};
use rdf_fusion::error::LoaderError;
use rdf_fusion::storage::rdf_files::RdfFileScanOptions;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fmt::{Display, Formatter};
use std::io::Cursor;
use std::sync::Arc;
use url::Url;

const FORMATS: &[RdfFormat] = &[
    RdfFormat::NTriples,
    RdfFormat::NQuads,
    RdfFormat::Turtle,
    RdfFormat::TriG,
    RdfFormat::RdfXml,
];

/// Fragments that are inserted into documents.
const FRAGMENTS: &[&str] = &[
    ".",
    ";",
    ",",
    "\"",
    "'",
    "<",
    ">",
    "_:",
    "_:b",
    "^^",
    "@",
    "@en",
    "{",
    "}",
    "[",
    "]",
    "(",
    ")",
    "#",
    "\n",
    "\r",
    "\r\n",
    "\\",
    "\\u",
    "\\uD800",
    "\\U00110000",
    "\0",
    "\u{FEFF}",
    "&",
    "&amp;",
    "&#0;",
    "<!--",
    "]]>",
    "<?xml",
    "a",
    "true",
    "1.",
    "1e",
    "@prefix",
    "@base <x> .",
    "BASE",
    "PREFIX : <",
    "GRAPH",
    "<a b>",
    "<http://[>",
    "\u{1F600}",
];

/// An RDF document that may be malformed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RdfCase {
    /// The file extension of the format.
    pub format: String,
    pub document: Vec<u8>,
    /// Whether the document is read from an object store. Line-based formats are then split into
    /// chunks that are parsed in parallel.
    pub from_file: bool,
}

impl RdfCase {
    /// Generates a case.
    pub fn generate(rng: &mut Rng, extensions: &Extensions) -> Self {
        let format = *rng.pick(FORMATS);
        let quads = Vocabulary::new(extensions).dataset(rng);
        let mut serializer = RdfSerializer::from_format(format).for_writer(Vec::new());
        for quad in quads {
            // The error only occurs for named graphs, as writing to a vector cannot fail.
            let _ = if format.supports_datasets() {
                serializer.serialize_quad(&quad)
            } else {
                serializer.serialize_triple(quad.as_ref())
            };
        }
        let mut document = serializer.finish().unwrap_or_default();
        if rng.chance(85) {
            for _ in 0..rng.between(1, 4) {
                mutate_bytes(rng, &mut document);
            }
        }
        Self {
            format: format.file_extension().to_owned(),
            document,
            from_file: rng.chance(50),
        }
    }

    /// Runs the case.
    pub async fn run(&self, extensions: &Extensions) -> Result<(), Failure> {
        let format = RdfFormat::from_extension(&self.format)
            .ok_or_else(|| internal_error("format", "unknown format"))?;
        let expected = RdfParser::from_format(format)
            .for_slice(&self.document)
            .collect::<Result<Vec<_>, _>>();

        let mut engine = EngineSpec::memory();
        if self.from_file {
            engine.partitions = 3;
        }
        let object_store = Arc::new(InMemory::new());
        let existing: Quad = crate::generate::data::parse_quad(
            "<http://example.org/existing> <http://example.org/p> <http://example.org/o> .",
        );
        let store = engine
            .create_store(std::slice::from_ref(&existing), extensions)
            .await
            .map_err(|e| internal_error("create store", format!("{e:#}")))?;
        let options = RdfFileScanOptions::with_format(format);
        let actual = if self.from_file {
            object_store
                .put(&"document".into(), PutPayload::from(self.document.clone()))
                .await
                .map_err(|e| internal_error("put", e))?;
            let url = Url::parse("fuzz://files/").expect("The URL is valid");
            let context = store.context().session_context();
            context.register_object_store(&url, object_store);
            let url = url.join("document").expect("The URL is valid");
            store.load_from_url(url, options).await
        } else {
            store
                .load_from_reader(Cursor::new(self.document.clone()), options)
                .await
        };

        let quads = store
            .stream()
            .await
            .map_err(|e| internal_error("stream", e))?
            .try_collect_to_vec()
            .await
            .map_err(|e| internal_error("stream", e))?;
        match (expected, actual) {
            (Ok(mut expected), Ok(())) => {
                expected.push(existing);
                // The labels of blank nodes are renamed.
                let expected = normalize(&expected);
                let actual = normalize(&quads);
                if expected != actual {
                    return Err(Failure::new(
                        FailureKind::WrongResult,
                        "load",
                        format!(
                            "missing: {:?}\nunexpected: {:?}",
                            expected.difference(&actual).collect::<Vec<_>>(),
                            actual.difference(&expected).collect::<Vec<_>>()
                        ),
                    ));
                }
                Ok(())
            }
            (Err(_), Err(LoaderError::Parsing(_))) => {
                if quads.len() == 1 {
                    Ok(())
                } else {
                    Err(Failure::new(
                        FailureKind::WrongResult,
                        "atomicity",
                        "a failed load changed the store",
                    ))
                }
            }
            (Err(expected), Err(error)) => Err(internal_error(
                "error type",
                format!("expected a syntax error ({expected}), but got {error:?}"),
            )),
            (Err(error), Ok(())) => Err(Failure::new(
                FailureKind::Acceptance,
                "invalid",
                format!("loaded an invalid document: {error}"),
            )),
            (Ok(_), Err(error)) => Err(Failure::new(
                FailureKind::Acceptance,
                "valid",
                format!("rejected a valid document: {error}"),
            )),
        }
    }
}

fn normalize(quads: &[Quad]) -> BTreeSet<String> {
    quads
        .iter()
        .map(|quad| {
            quad.to_string()
                .split(' ')
                .map(|token| {
                    if token.starts_with("_:") {
                        "_:b"
                    } else {
                        token
                    }
                })
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect()
}

/// Applies a random mutation.
pub fn mutate_bytes(rng: &mut Rng, bytes: &mut Vec<u8>) {
    if bytes.is_empty() {
        bytes.push(rng.next_u64() as u8);
        return;
    }
    let position = rng.below(bytes.len());
    match rng.below(7) {
        0 => bytes.truncate(position),
        1 => drop(bytes.remove(position)),
        2 => bytes[position] = rng.next_u64() as u8,
        3 => bytes[position] ^= 1 << rng.below(8),
        4 => {
            let end = (position + rng.between(1, 40)).min(bytes.len());
            let copy = bytes[position..end].to_vec();
            let target = rng.below(bytes.len());
            bytes.splice(target..target, copy);
        }
        5 => {
            let end = (position + rng.between(1, 40)).min(bytes.len());
            bytes.drain(position..end);
        }
        _ => {
            let fragment = rng.pick(FRAGMENTS).bytes();
            bytes.splice(position..position, fragment);
        }
    }
}

impl Minimize for RdfCase {
    fn parts(&self) -> Vec<Part> {
        // Bytes are not always valid UTF-8, so they are represented by characters up to U+00FF.
        vec![Part::Text(
            self.document.iter().map(|b| char::from(*b)).collect(),
        )]
    }

    fn with_part(&self, _index: usize, part: Part) -> Option<Self> {
        let Part::Text(text) = part else {
            return None;
        };
        let mut result = self.clone();
        result.document = text.chars().map(|c| c as u8).collect();
        Some(result)
    }
}

impl Display for RdfCase {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let kind = if self.from_file { "File" } else { "Stream" };
        write_section(
            f,
            &format!("{kind} ({})", self.format),
            [self.document.escape_ascii()],
        )
    }
}
