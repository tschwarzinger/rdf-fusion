//! Generates queries and updates with Oxigraph's [`sparql_smith`].
//!
//! Its queries follow the grammar much more closely than the ones of
//! [`QueryGenerator`](crate::generate::query::QueryGenerator) (e.g., nested blank node property
//! lists), but most of them do not have any results.

use crate::rng::Rng;
use arbitrary::{Arbitrary, Unstructured};

/// Generates a query.
pub fn query(rng: &mut Rng) -> Option<String> {
    generate::<sparql_smith::Query>(rng)
}

/// Generates an update.
pub fn update(rng: &mut Rng) -> Option<String> {
    generate::<sparql_smith::Update>(rng)
}

fn generate<T: for<'a> Arbitrary<'a> + ToString>(rng: &mut Rng) -> Option<String> {
    // Larger inputs result in huge queries that are slow and hard to understand.
    let len = rng.between(20, 250);
    let bytes = rng.bytes(len);
    let text = T::arbitrary(&mut Unstructured::new(&bytes))
        .ok()?
        .to_string();
    (text.len() < 2_000).then_some(text)
}
