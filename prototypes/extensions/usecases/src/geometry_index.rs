//! Use case 10: a table with parsed geometries, sorted by one coordinate.
//!
//! The configuration is the predicate that connects a feature with its geometry. The index answers
//! - `FILTER(ext:distance(?geometry, "POINT(x y)"^^geo:wktLiteral) < r)` and
//! - `?feature ext:nearest "x y k"`, which returns the `k` nearest features (use case 4).

use crate::functions::NAMESPACE;
use crate::geo::parse_point;
use crate::index::{
    SimplePattern, Table, TableScan, Terms, Triples, Versions, batches, literal_values,
    simple_patterns,
};
use arrow::array::{ArrayRef, RecordBatch, UInt32Array};
use arrow::compute::take;
use arrow::row::OwnedRow;
use async_trait::async_trait;
use datafusion::common::exec_datafusion_err;
use rdf_fusion_common::{DFResult, Term};
use rdf_fusion_encoding::QuadStorageEncoding;
use rdf_fusion_ext_sdk::context::{Environment, HostServices};
use rdf_fusion_ext_sdk::extension::Registrar;
use rdf_fusion_ext_sdk::index::{Index, IndexFactory};
use rdf_fusion_ext_sdk::rules::{
    BgpReplacement, BgpRule, BgpView, FilterKind, FilterView,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::Arc;

pub fn register(registrar: &mut Registrar, _: Arc<dyn HostServices>) -> DFResult<()> {
    registrar
        .indexes
        .push(("geometry-index".to_owned(), Arc::new(GeometryFactory)));
    Ok(())
}

struct GeometryFactory;

#[async_trait]
impl IndexFactory for GeometryFactory {
    async fn create(
        &self,
        _: Environment,
        encoding: QuadStorageEncoding,
        config: &str,
    ) -> DFResult<Index> {
        let versions = Arc::new(Versions::<GeometryTable>::try_new(encoding, config)?);
        Ok(Index {
            maintainer: Arc::clone(&versions) as _,
            source: versions,
            rule: Arc::new(GeometryRule {
                predicate: format!("<{}>", config.trim()),
            }),
        })
    }
}

struct GeometryTable {
    points: BTreeMap<(OwnedRow, OwnedRow), (f64, f64)>,
    /// Sorted by `x`.
    x: Vec<f64>,
    y: Vec<f64>,
    subjects: ArrayRef,
    geometries: ArrayRef,
}

#[derive(Debug, Serialize, Deserialize)]
struct GeometryScan {
    query: GeometryQuery,
    variables: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
enum GeometryQuery {
    Within { x: f64, y: f64, radius: f64 },
    Nearest { x: f64, y: f64, k: usize },
}

impl GeometryTable {
    fn new(
        terms: &Terms,
        points: BTreeMap<(OwnedRow, OwnedRow), (f64, f64)>,
    ) -> DFResult<Self> {
        let mut sorted = points.iter().collect::<Vec<_>>();
        sorted.sort_by(|lhs, rhs| lhs.1.0.total_cmp(&rhs.1.0));
        Ok(Self {
            x: sorted.iter().map(|(_, point)| point.0).collect(),
            y: sorted.iter().map(|(_, point)| point.1).collect(),
            subjects: terms.to_array(sorted.iter().map(|(key, _)| &key.0))?,
            geometries: terms.to_array(sorted.iter().map(|(key, _)| &key.1))?,
            points,
        })
    }

    fn search(&self, query: &GeometryQuery) -> Vec<u32> {
        let distance =
            |row: usize, x: f64, y: f64| (self.x[row] - x).hypot(self.y[row] - y);
        match *query {
            GeometryQuery::Within { x, y, radius } => {
                let start = self.x.partition_point(|value| *value < x - radius);
                let end = self.x.partition_point(|value| *value <= x + radius);
                (start..end.max(start))
                    .filter(|row| distance(*row, x, y) < radius)
                    .map(|row| row as u32)
                    .collect()
            }
            GeometryQuery::Nearest { x, y, k } => {
                let mut rows = (0..self.x.len() as u32).collect::<Vec<_>>();
                rows.sort_by(|lhs, rhs| {
                    distance(*lhs as usize, x, y).total_cmp(&distance(
                        *rhs as usize,
                        x,
                        y,
                    ))
                });
                rows.truncate(k);
                rows
            }
        }
    }
}

async fn change(
    terms: &Terms,
    config: &str,
    points: &mut BTreeMap<(OwnedRow, OwnedRow), (f64, f64)>,
    changes: Vec<Triples>,
    is_insert: bool,
) -> DFResult<()> {
    let Some(predicate) = terms.constant(&format!("<{}>", config.trim())).await? else {
        return Ok(());
    };
    for triples in changes {
        let keys = triples
            .subjects
            .into_iter()
            .zip(triples.predicates)
            .zip(triples.objects)
            .filter(|((_, p), _)| *p == predicate)
            .map(|((subject, _), object)| (subject, object))
            .collect::<Vec<_>>();
        if keys.is_empty() {
            continue;
        }
        let objects = terms.to_array(keys.iter().map(|(_, object)| object))?;
        let values = literal_values(&terms.to_plain(&objects).await?)?;
        for (key, value) in keys.into_iter().zip(values) {
            // Invalid geometries never fulfill the filters.
            if let Some(point) = value.as_deref().and_then(parse_point) {
                if is_insert {
                    points.insert(key, point);
                } else {
                    points.remove(&key);
                }
            }
        }
    }
    Ok(())
}

#[async_trait]
impl Table for GeometryTable {
    const NAME: &'static str = "GeometryTable";

    async fn build(terms: &Terms, config: &str, quads: Vec<Triples>) -> DFResult<Self> {
        let mut points = BTreeMap::new();
        change(terms, config, &mut points, quads, true).await?;
        Self::new(terms, points)
    }

    async fn update(
        &self,
        terms: &Terms,
        config: &str,
        removed: Vec<Triples>,
        inserted: Vec<Triples>,
    ) -> DFResult<Option<Self>> {
        let mut points = self.points.clone();
        change(terms, config, &mut points, removed, false).await?;
        change(terms, config, &mut points, inserted, true).await?;
        Self::new(terms, points).map(Some)
    }

    async fn scan(self: Arc<Self>, terms: &Terms, payload: &[u8]) -> DFResult<TableScan> {
        let scan: GeometryScan = serde_json::from_slice(payload)
            .map_err(|error| exec_datafusion_err!("{error}"))?;
        // The number of rows is known exactly, as the search is cheap.
        let rows = self.search(&scan.query);
        let schema = terms.schema(&scan.variables);
        let run_schema = Arc::clone(&schema);
        Ok(TableScan {
            description: format!("GeometryTable: {:?}", scan.query),
            schema,
            rows: rows.len(),
            batch_size: 0,
            lookup_column: None,
            run: Arc::new(move |batch_size, _| {
                let table = Arc::clone(&self);
                let schema = Arc::clone(&run_schema);
                let rows = rows.clone();
                Ok(batches(rows.len(), batch_size, move |range| {
                    let indices = UInt32Array::from(rows[range].to_vec());
                    let arrays = [&table.subjects, &table.geometries]
                        .into_iter()
                        .take(schema.fields().len())
                        .map(|column| take(column, &indices, None))
                        .collect::<Result<Vec<_>, _>>()?;
                    Ok(RecordBatch::try_new(Arc::clone(&schema), arrays)?)
                }))
            }),
        })
    }
}

#[derive(Debug)]
struct GeometryRule {
    predicate: String,
}

impl BgpRule for GeometryRule {
    fn rewrite(&self, bgp: &BgpView) -> DFResult<Vec<BgpReplacement>> {
        let mut result = Vec::new();
        let nearest = format!("<{NAMESPACE}nearest>");
        for pattern in simple_patterns(bgp) {
            if !pattern.subject.starts_with('?') {
                continue;
            }
            if pattern.predicate == nearest {
                if let Some(query) = parse_nearest(&pattern.object) {
                    let variables = vec![pattern.subject[1..].to_owned()];
                    result.push(replacement(&pattern, Vec::new(), query, variables));
                }
            } else if pattern.predicate == self.predicate
                && pattern.object.starts_with('?')
            {
                let filter = bgp.filters.iter().enumerate().find_map(|(idx, filter)| {
                    Some((idx as u32, parse_within(filter, &pattern.object[1..])?))
                });
                if let Some((filter, query)) = filter {
                    let variables = vec![
                        pattern.subject[1..].to_owned(),
                        pattern.object[1..].to_owned(),
                    ];
                    result.push(replacement(&pattern, vec![filter], query, variables));
                }
            }
        }
        Ok(result)
    }
}

fn replacement(
    pattern: &SimplePattern,
    filters: Vec<u32>,
    query: GeometryQuery,
    variables: Vec<String>,
) -> BgpReplacement {
    let scan = GeometryScan {
        query,
        variables: variables.clone(),
    };
    BgpReplacement {
        patterns: vec![pattern.idx],
        filters,
        source: String::new(),
        payload: serde_json::to_vec(&scan).unwrap_or_default(),
        variables,
        required: matches!(scan.query, GeometryQuery::Nearest { .. }),
    }
}

pub fn literal(term: &str) -> Option<String> {
    match Term::from_str(term).ok()? {
        Term::Literal(literal) => Some(literal.value().to_owned()),
        _ => None,
    }
}

fn parse_nearest(term: &str) -> Option<GeometryQuery> {
    let value = literal(term)?;
    let mut parts = value.split_whitespace();
    Some(GeometryQuery::Nearest {
        x: parts.next()?.parse().ok()?,
        y: parts.next()?.parse().ok()?,
        k: parts.next()?.parse().ok()?,
    })
}

/// Matches `ext:distance(?variable, <constant>) < <constant>`.
fn parse_within(filter: &FilterView, variable: &str) -> Option<GeometryQuery> {
    let Some(FilterKind::Call(comparison)) = &filter.kind else {
        return None;
    };
    if !matches!(comparison.function.as_str(), "LT" | "<") {
        return None;
    }
    let [distance, radius] = comparison.args.as_slice() else {
        return None;
    };
    let (Some(FilterKind::Call(distance)), Some(FilterKind::Term(radius))) =
        (&distance.kind, &radius.kind)
    else {
        return None;
    };
    if !distance.function.contains(&format!("{NAMESPACE}distance")) {
        return None;
    }
    let [geometry, center] = distance.args.as_slice() else {
        return None;
    };
    match (&geometry.kind, &center.kind) {
        (Some(FilterKind::Variable(name)), Some(FilterKind::Term(center)))
            if name == variable =>
        {
            let (x, y) = parse_point(&literal(center)?)?;
            let radius = literal(radius)?.parse().ok()?;
            Some(GeometryQuery::Within { x, y, radius })
        }
        _ => None,
    }
}
