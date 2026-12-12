//! Measures how inserting new terms into the local object id dictionary scales with its size.
//!
//! Each commit inserts `RDF_FUSION_DICT_BENCH_BATCH_SIZE` (default 1M) new terms in random
//! order, as when loading a big graph. `RDF_FUSION_DICT_BENCH_NUM_TERMS` (default 20M) sets the
//! final size of the dictionary. The dictionary is stored in a temporary directory in
//! `RDF_FUSION_DICT_BENCH_DIR` (default: the crate directory).
//! `RDF_FUSION_DICT_BENCH_BLOCK_SIZE` (bytes) and `RDF_FUSION_DICT_BENCH_REDB_CACHE_MIB` override
//! the target block size and redb's cache size. Run with
//! `cargo bench -p rdf-fusion-storage-deltalake --bench local_object_id_growth`.
//!
//! After 1M, 10M, and 20M terms, the benchmark also decodes 1M random ids (in batches of 8192),
//! as when querying.

use datafusion::arrow::array::Int64Array;
use datafusion::common::instant::Instant;
use rdf_fusion_common::{Literal, NamedNode, Term};
use rdf_fusion_encoding::plain_term::{PlainTermArray, PlainTermArrayElementBuilder};
use rdf_fusion_storage_deltalake::local_object_ids::{
    DEFAULT_REDB_CACHE_SIZE, DEFAULT_TARGET_BLOCK_SIZE, LocalDictionaryBuilder,
    LocalObjectIdDictionary, StaticObjectIdClaimer,
};
use std::sync::Arc;

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// Generates `len` distinct terms (IRIs and literals) in random order.
fn generate_terms(seed: u64, len: usize) -> PlainTermArray {
    let mut builder = PlainTermArrayElementBuilder::with_capacity(len);
    for i in 0..len as u64 {
        // A bijective mix of `seed` and `i`, such that all terms are distinct and random.
        let x = (seed << 32 | i)
            .wrapping_mul(0x9E37_79B9_7F4A_7C15)
            .rotate_left(29)
            ^ 0xD6E8_FEB8_6659_FD93;
        let term = match x % 4 {
            0 | 1 => Term::NamedNode(NamedNode::new_unchecked(format!(
                "http://example.org/resource/{x:016x}"
            ))),
            2 => Term::Literal(Literal::new_simple_literal(format!("label {x:x}"))),
            _ => Term::Literal(Literal::new_typed_literal(
                format!("{}", x >> 8),
                NamedNode::new_unchecked("http://www.w3.org/2001/XMLSchema#integer"),
            )),
        };
        builder.append_term(term.as_ref());
    }
    builder.finish()
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let batch_size = env_usize("RDF_FUSION_DICT_BENCH_BATCH_SIZE", 1_000_000);
    let num_terms = env_usize("RDF_FUSION_DICT_BENCH_NUM_TERMS", 20_000_000);
    let block_size = env_usize(
        "RDF_FUSION_DICT_BENCH_BLOCK_SIZE",
        DEFAULT_TARGET_BLOCK_SIZE,
    );
    let redb_cache_mib = env_usize(
        "RDF_FUSION_DICT_BENCH_REDB_CACHE_MIB",
        DEFAULT_REDB_CACHE_SIZE / (1024 * 1024),
    );
    let dir = tempfile::tempdir_in(
        std::env::var("RDF_FUSION_DICT_BENCH_DIR").unwrap_or_else(|_| ".".to_owned()),
    )
    .unwrap();

    // No object id cache, such that only the storage engine is measured.
    let dictionary = LocalDictionaryBuilder::new_on_disk(dir.path().join("dictionary"))
        .with_target_block_size(block_size)
        .with_redb_cache_size(redb_cache_mib * 1024 * 1024)
        .with_claimer(Some(Arc::new(StaticObjectIdClaimer)))
        .finish()
        .unwrap();

    println!("# block_size={block_size} redb_cache_mib={redb_cache_mib}");
    let mut all_ids = Vec::<i64>::with_capacity(num_terms);
    println!("terms_before,encode_ms,commit_ms,file_mib");
    for (batch, start) in (0..num_terms).step_by(batch_size).enumerate() {
        let terms = generate_terms(batch as u64, batch_size.min(num_terms - start));

        let encode_start = Instant::now();
        let mut txn = dictionary.transaction().await.unwrap();
        let ids = txn.encode_array(&terms).await.unwrap();
        all_ids.extend(ids.values().iter());
        let encode = encode_start.elapsed();

        let commit_start = Instant::now();
        txn.commit(batch as u64 + 1).await.unwrap();
        let commit = commit_start.elapsed();

        let file_mib = dir_size(dir.path()) / (1024 * 1024);
        println!(
            "{start},{},{},{file_mib}",
            encode.as_millis(),
            commit.as_millis()
        );

        let num_terms_now = all_ids.len();
        if [1_000_000, 10_000_000, 20_000_000].contains(&num_terms_now) {
            let decode_start = Instant::now();
            let snapshot = dictionary.snapshot().await.unwrap();
            let mut x = num_terms_now as u64;
            for _ in 0..(1_000_000 / 8192) {
                let ids = (0..8192)
                    .map(|_| {
                        x = x
                            .wrapping_mul(6364136223846793005)
                            .wrapping_add(1442695040888963407);
                        all_ids[(x >> 33) as usize % num_terms_now]
                    })
                    .collect::<Int64Array>();
                std::hint::black_box(snapshot.resolve_plain_terms(&ids).await.unwrap());
            }
            println!(
                "# decode 1M random ids at {num_terms_now} terms: {} ms",
                decode_start.elapsed().as_millis()
            );
        }
    }
}

fn dir_size(path: &std::path::Path) -> u64 {
    std::fs::read_dir(path)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let metadata = entry.metadata().unwrap();
            if metadata.is_dir() {
                dir_size(&entry.path())
            } else {
                metadata.len()
            }
        })
        .sum()
}
