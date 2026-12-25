//! Use case 4: full-text search as `?subject ext:search "words"`.
//!
//! Neither a new logical node nor a physical planner is required: the rule recognizes the special
//! predicate and replaces it by a scan of the index.

use crate::functions::NAMESPACE;
use crate::geometry_index::literal;
use crate::index::{
    Table, TableScan, Terms, Triples, Versions, batches, literal_values, simple_patterns,
};
use arrow::array::RecordBatch;
use arrow::row::OwnedRow;
use async_trait::async_trait;
use rdf_fusion_common::DFResult;
use rdf_fusion_encoding::QuadStorageEncoding;
use rdf_fusion_ext_sdk::context::{Environment, HostServices};
use rdf_fusion_ext_sdk::extension::Registrar;
use rdf_fusion_ext_sdk::index::{Index, IndexFactory};
use rdf_fusion_ext_sdk::rules::{BgpReplacement, BgpRule, BgpView};
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

pub fn register(registrar: &mut Registrar, _: Arc<dyn HostServices>) -> DFResult<()> {
    registrar
        .indexes
        .push(("text-index".to_owned(), Arc::new(TextFactory)));
    Ok(())
}

struct TextFactory;

#[async_trait]
impl IndexFactory for TextFactory {
    /// The configuration is the predicate whose values are indexed.
    async fn create(
        &self,
        _: Environment,
        encoding: QuadStorageEncoding,
        config: &str,
    ) -> DFResult<Index> {
        let versions = Arc::new(Versions::<TextTable>::try_new(encoding, config)?);
        Ok(Index {
            maintainer: Arc::clone(&versions) as _,
            source: versions,
            rule: Arc::new(TextRule),
        })
    }
}

#[derive(Clone, Default)]
struct TextTable {
    /// The subject and the text of all documents that contain the word.
    words: HashMap<String, BTreeSet<(OwnedRow, OwnedRow)>>,
}

fn words(text: &str) -> BTreeSet<String> {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|word| !word.is_empty())
        .map(str::to_lowercase)
        .collect()
}

impl TextTable {
    async fn change(
        &mut self,
        terms: &Terms,
        config: &str,
        changes: Vec<Triples>,
        is_insert: bool,
    ) -> DFResult<()> {
        let Some(predicate) = terms.constant(&format!("<{}>", config.trim())).await?
        else {
            return Ok(());
        };
        for triples in changes {
            let documents = triples
                .subjects
                .into_iter()
                .zip(triples.predicates)
                .zip(triples.objects)
                .filter(|((_, p), _)| *p == predicate)
                .map(|((subject, _), object)| (subject, object))
                .collect::<Vec<_>>();
            if documents.is_empty() {
                continue;
            }
            let objects = terms.to_array(documents.iter().map(|(_, object)| object))?;
            let texts = literal_values(&terms.to_plain(&objects).await?)?;
            for (document, text) in documents.into_iter().zip(texts) {
                for word in words(&text.unwrap_or_default()) {
                    if is_insert {
                        self.words.entry(word).or_default().insert(document.clone());
                    } else if let Some(documents) = self.words.get_mut(&word) {
                        documents.remove(&document);
                    }
                }
            }
        }
        Ok(())
    }
}

#[async_trait]
impl Table for TextTable {
    const NAME: &'static str = "TextIndex";

    async fn build(terms: &Terms, config: &str, quads: Vec<Triples>) -> DFResult<Self> {
        let mut table = Self::default();
        table.change(terms, config, quads, true).await?;
        Ok(table)
    }

    async fn update(
        &self,
        terms: &Terms,
        config: &str,
        removed: Vec<Triples>,
        inserted: Vec<Triples>,
    ) -> DFResult<Option<Self>> {
        let mut table = self.clone();
        table.change(terms, config, removed, false).await?;
        table.change(terms, config, inserted, true).await?;
        Ok(Some(table))
    }

    async fn scan(self: Arc<Self>, terms: &Terms, payload: &[u8]) -> DFResult<TableScan> {
        let payload = String::from_utf8_lossy(payload).into_owned();
        let (variable, query) = payload.split_once(' ').unwrap_or((&payload, ""));
        let mut result: Option<BTreeSet<_>> = None;
        for word in words(query) {
            let documents = self.words.get(&word).cloned().unwrap_or_default();
            result = Some(match result {
                None => documents,
                Some(result) => result.intersection(&documents).cloned().collect(),
            });
        }
        // A subject with multiple matching texts is returned once.
        let subjects = result
            .unwrap_or_default()
            .into_iter()
            .map(|(subject, _)| subject)
            .collect::<BTreeSet<_>>();
        let array = terms.to_array(&subjects)?;
        let schema = terms.schema([&variable.to_owned()]);
        let run_schema = Arc::clone(&schema);
        Ok(TableScan {
            description: format!("TextIndex: query={query:?}"),
            schema,
            rows: subjects.len(),
            batch_size: 0,
            lookup_column: None,
            run: Arc::new(move |batch_size, _| {
                let (array, schema) = (Arc::clone(&array), Arc::clone(&run_schema));
                Ok(batches(array.len(), batch_size, move |range| {
                    let array = array.slice(range.start, range.len());
                    Ok(RecordBatch::try_new(Arc::clone(&schema), vec![array])?)
                }))
            }),
        })
    }
}

#[derive(Debug)]
struct TextRule;

impl BgpRule for TextRule {
    fn rewrite(&self, bgp: &BgpView) -> DFResult<Vec<BgpReplacement>> {
        let search = format!("<{NAMESPACE}search>");
        Ok(simple_patterns(bgp)
            .into_iter()
            .filter(|pattern| {
                pattern.predicate == search && pattern.subject.starts_with('?')
            })
            .filter_map(|pattern| {
                let variable = pattern.subject[1..].to_owned();
                let query = literal(&pattern.object)?;
                Some(BgpReplacement {
                    patterns: vec![pattern.idx],
                    filters: Vec::new(),
                    source: String::new(),
                    payload: format!("{variable} {query}").into_bytes(),
                    variables: vec![variable],
                    required: true,
                })
            })
            .collect())
    }
}
