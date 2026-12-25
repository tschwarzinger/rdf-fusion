//! Use case 10: a table with one row per subject and one column per configured predicate.
//!
//! The configuration is a list of predicates separated by spaces. A cell contains all values of the
//! predicate, so the table also supports missing and multiple values.

use crate::index::{
    SimplePattern, Table, TableScan, Terms, Triples, Versions, batches, simple_patterns,
};
use arrow::array::{ArrayRef, RecordBatch, RecordBatchOptions, UInt32Array};
use arrow::compute::take;
use arrow::row::OwnedRow;
use async_trait::async_trait;
use rdf_fusion_common::DFResult;
use rdf_fusion_encoding::QuadStorageEncoding;
use rdf_fusion_ext_sdk::context::{Environment, HostServices};
use rdf_fusion_ext_sdk::extension::Registrar;
use rdf_fusion_ext_sdk::index::{Index, IndexFactory};
use rdf_fusion_ext_sdk::rules::{BgpReplacement, BgpRule, BgpView};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

pub fn register(registrar: &mut Registrar, _: Arc<dyn HostServices>) -> DFResult<()> {
    registrar
        .indexes
        .push(("property-table".to_owned(), Arc::new(PropertyTableFactory)));
    Ok(())
}

struct PropertyTableFactory;

#[async_trait]
impl IndexFactory for PropertyTableFactory {
    async fn create(
        &self,
        _: Environment,
        encoding: QuadStorageEncoding,
        config: &str,
    ) -> DFResult<Index> {
        let versions = Arc::new(Versions::<PropertyTable>::try_new(encoding, config)?);
        Ok(Index {
            maintainer: Arc::clone(&versions) as _,
            source: versions,
            rule: Arc::new(PropertyTableRule {
                predicates: predicates(config),
            }),
        })
    }
}

fn predicates(config: &str) -> Vec<String> {
    config
        .split_whitespace()
        .map(|iri| format!("<{iri}>"))
        .collect()
}

type Cells = Vec<BTreeSet<OwnedRow>>;

struct PropertyTable {
    rows: BTreeMap<OwnedRow, Cells>,
    /// The position of each subject.
    positions: HashMap<OwnedRow, u32>,
    subjects: ArrayRef,
    columns: Vec<Column>,
}

/// The values of row `i` are at `offsets[i]..offsets[i + 1]`.
struct Column {
    offsets: Vec<u32>,
    values: ArrayRef,
    rows: Vec<OwnedRow>,
}

impl PropertyTable {
    fn new(
        terms: &Terms,
        rows: BTreeMap<OwnedRow, Cells>,
        columns: usize,
    ) -> DFResult<Self> {
        let columns = (0..columns)
            .map(|column| {
                let mut offsets = vec![0];
                let mut values = Vec::new();
                for cells in rows.values() {
                    values.extend(cells[column].iter().cloned());
                    offsets.push(values.len() as u32);
                }
                Ok(Column {
                    offsets,
                    values: terms.to_array(&values)?,
                    rows: values,
                })
            })
            .collect::<DFResult<_>>()?;
        Ok(Self {
            subjects: terms.to_array(rows.keys())?,
            positions: rows.keys().cloned().zip(0..).collect(),
            columns,
            rows,
        })
    }
}

async fn change(
    terms: &Terms,
    config: &str,
    rows: &mut BTreeMap<OwnedRow, Cells>,
    changes: Vec<Triples>,
    is_insert: bool,
) -> DFResult<()> {
    let mut columns = HashMap::new();
    let predicates = predicates(config);
    for (idx, predicate) in predicates.iter().enumerate() {
        if let Some(predicate) = terms.constant(predicate).await? {
            columns.insert(predicate, idx);
        }
    }
    for triples in changes {
        let triples = triples
            .subjects
            .into_iter()
            .zip(triples.predicates)
            .zip(triples.objects);
        for ((subject, predicate), object) in triples {
            let Some(column) = columns.get(&predicate) else {
                continue;
            };
            if is_insert {
                let cells = rows
                    .entry(subject)
                    .or_insert_with(|| vec![BTreeSet::new(); predicates.len()]);
                cells[*column].insert(object);
            } else if let Some(cells) = rows.get_mut(&subject) {
                cells[*column].remove(&object);
                if cells.iter().all(BTreeSet::is_empty) {
                    rows.remove(&subject);
                }
            }
        }
    }
    Ok(())
}

#[derive(Debug, Serialize, Deserialize)]
struct StarScan {
    /// Variables start with a question mark.
    subject: String,
    /// The column of the table and the variable.
    columns: Vec<(usize, String)>,
}

#[async_trait]
impl Table for PropertyTable {
    const NAME: &'static str = "PropertyTable";

    async fn build(terms: &Terms, config: &str, quads: Vec<Triples>) -> DFResult<Self> {
        let mut rows = BTreeMap::new();
        change(terms, config, &mut rows, quads, true).await?;
        Self::new(terms, rows, predicates(config).len())
    }

    async fn update(
        &self,
        terms: &Terms,
        config: &str,
        removed: Vec<Triples>,
        inserted: Vec<Triples>,
    ) -> DFResult<Option<Self>> {
        let mut rows = self.rows.clone();
        change(terms, config, &mut rows, removed, false).await?;
        change(terms, config, &mut rows, inserted, true).await?;
        Self::new(terms, rows, self.columns.len()).map(Some)
    }

    async fn scan(self: Arc<Self>, terms: &Terms, payload: &[u8]) -> DFResult<TableScan> {
        let star: StarScan = serde_json::from_slice(payload)
            .map_err(|error| datafusion::common::exec_datafusion_err!("{error}"))?;
        let subject_name = star.subject.strip_prefix('?').map(str::to_owned);
        let constant = match &subject_name {
            Some(_) => None,
            None => Some(terms.constant(&star.subject).await?),
        };
        let names = subject_name
            .iter()
            .cloned()
            .chain(star.columns.iter().map(|(_, name)| name[1..].to_owned()))
            .collect::<Vec<_>>();
        let schema = terms.schema(&names);
        let rows = match &constant {
            Some(_) => 1,
            None => star
                .columns
                .iter()
                .map(|(column, _)| self.columns[*column].rows.len())
                .min()
                .unwrap_or(0),
        };
        let description = format!(
            "PropertyTable: subject={}, columns={:?}",
            star.subject,
            star.columns
                .iter()
                .map(|(_, name)| name)
                .collect::<Vec<_>>()
        );
        let run_schema = Arc::clone(&schema);
        let lookup_terms = terms.clone();
        Ok(TableScan {
            description,
            schema,
            rows,
            batch_size: 0,
            lookup_column: subject_name.is_some().then_some(0),
            run: Arc::new(move |batch_size, lookup| {
                let positions = match (&constant, lookup) {
                    (Some(subject), _) => subject
                        .iter()
                        .filter_map(|subject| self.positions.get(subject).copied())
                        .collect(),
                    (None, Some(subjects)) => {
                        let unique: BTreeSet<u32> = lookup_terms
                            .rows(&subjects)?
                            .iter()
                            .filter_map(|subject| self.positions.get(subject).copied())
                            .collect();
                        unique.into_iter().collect::<Vec<_>>()
                    }
                    (None, None) => (0..self.subjects.len() as u32).collect(),
                };
                let (subjects, values) = self.join(&star, &positions);
                let table = Arc::clone(&self);
                let columns = star.columns.iter().map(|(column, _)| *column);
                let columns = columns.collect::<Vec<_>>();
                let schema = Arc::clone(&run_schema);
                let has_subject = constant.is_none();
                Ok(batches(subjects.len(), batch_size, move |range| {
                    let mut arrays = Vec::new();
                    if has_subject {
                        let indices = UInt32Array::from(subjects[range.clone()].to_vec());
                        arrays.push(take(&table.subjects, &indices, None)?);
                    }
                    for (column, indices) in columns.iter().zip(&values) {
                        let indices = UInt32Array::from(indices[range.clone()].to_vec());
                        arrays.push(take(
                            &table.columns[*column].values,
                            &indices,
                            None,
                        )?);
                    }
                    let options =
                        RecordBatchOptions::new().with_row_count(Some(range.len()));
                    Ok(RecordBatch::try_new_with_options(
                        Arc::clone(&schema),
                        arrays,
                        &options,
                    )?)
                }))
            }),
        })
    }
}

impl PropertyTable {
    /// Returns the indices of the subjects and of the values of each column. A subject without a
    /// value has no result and multiple values are combined.
    fn join(&self, star: &StarScan, positions: &[u32]) -> (Vec<u32>, Vec<Vec<u32>>) {
        let mut subjects = Vec::new();
        let mut values = vec![Vec::new(); star.columns.len()];
        for position in positions {
            let row = *position as usize;
            let ranges = star
                .columns
                .iter()
                .map(|(column, _)| {
                    let offsets = &self.columns[*column].offsets;
                    offsets[row]..offsets[row + 1]
                })
                .collect::<Vec<_>>();
            let total: usize = ranges.iter().map(|range| range.len()).product();
            for combination in 0..total {
                let mut rest = combination;
                for (range, values) in ranges.iter().zip(&mut values) {
                    values.push(range.start + (rest % range.len()) as u32);
                    rest /= range.len();
                }
                subjects.push(*position);
            }
        }
        (subjects, values)
    }
}

/// Uses the table for each subject with at least two patterns on indexed predicates.
///
/// Patterns with a constant object are not replaced: the quad tables answer them with a lookup, and
/// the resulting subjects are then looked up in the table (see `lookup_column`).
#[derive(Debug)]
struct PropertyTableRule {
    predicates: Vec<String>,
}

impl BgpRule for PropertyTableRule {
    fn rewrite(&self, bgp: &BgpView) -> DFResult<Vec<BgpReplacement>> {
        let mut stars: BTreeMap<String, Vec<(usize, SimplePattern)>> = BTreeMap::new();
        for pattern in simple_patterns(bgp) {
            let column = self.predicates.iter().position(|p| *p == pattern.predicate);
            if let Some(column) = column
                && pattern.object.starts_with('?')
            {
                stars
                    .entry(pattern.subject.clone())
                    .or_default()
                    .push((column, pattern));
            }
        }
        let mut result = Vec::new();
        for (subject, mut patterns) in stars {
            // The same variable cannot be returned twice.
            let mut objects = HashSet::new();
            patterns.retain(|(_, pattern)| objects.insert(pattern.object.clone()));
            if patterns.len() < 2 {
                continue;
            }
            let variables = std::iter::once(&subject)
                .chain(patterns.iter().map(|(_, pattern)| &pattern.object))
                .filter_map(|term| term.strip_prefix('?'))
                .map(str::to_owned)
                .collect();
            let star = StarScan {
                subject,
                columns: patterns
                    .iter()
                    .map(|(column, pattern)| (*column, pattern.object.clone()))
                    .collect(),
            };
            result.push(BgpReplacement {
                patterns: patterns.iter().map(|(_, pattern)| pattern.idx).collect(),
                filters: Vec::new(),
                source: String::new(),
                payload: serde_json::to_vec(&star).unwrap_or_default(),
                variables,
                required: false,
            });
        }
        Ok(result)
    }
}
