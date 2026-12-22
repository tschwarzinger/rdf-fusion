//! Measures the performance of adding and removing triples on a large Delta Quads table.
//!
//! Generates a synthetic base dataset, loads and optimizes it into an on-disk `DeltaQuadsStorage`,
//! and then benchmarks adding and removing deltas (transaction commit + `optimize()`).
//!
//! The following environment variables configure the benchmark:
//! - `RDF_FUSION_BENCH_BASE_SIZE`: number of triples in the base dataset (default: `10m`).
//!   Supports `k` and `m` suffixes (e.g., `100k`, `1m`, `10m`).
//! - `RDF_FUSION_BENCH_DELTA_SIZES`: comma-separated delta sizes to benchmark (default: `1,1m`).
//! - `RDF_FUSION_BENCH_ENCODINGS`: comma-separated encodings (`string`, `object_id`, `plain_term`,
//!   default: `string`).
//! - `RDF_FUSION_BENCH_PARTITIONS`: comma-separated target partition counts (default: `4`).
//! - `RDF_FUSION_BENCH_QUAD_TABLES`: comma-separated quad tables (default: `GSPO,GPOS,GOSP`).

mod utils;

use crate::utils::{
    UpdateOp, apply_delta_and_optimize, build_delta_batches, clone_delta_dir,
    create_base_dataset, create_runtime, env_list, env_size, format_size, load_store,
    parse_encoding, parse_quad_table, parse_size,
};
use criterion::{Criterion, criterion_group, criterion_main};
use datafusion::common::instant::Instant;
use std::sync::Arc;

fn bench_delta_quads_updates(c: &mut Criterion) {
    let base_size = env_size("RDF_FUSION_BENCH_BASE_SIZE", 10_000_000);
    let delta_sizes = env_list("RDF_FUSION_BENCH_DELTA_SIZES", "1,1m")
        .into_iter()
        .map(|s| parse_size(&s))
        .collect::<Vec<_>>();
    let encodings = env_list("RDF_FUSION_BENCH_ENCODINGS", "string")
        .into_iter()
        .map(|s| parse_encoding(&s))
        .collect::<Vec<_>>();
    let partitions = env_list("RDF_FUSION_BENCH_PARTITIONS", "4")
        .into_iter()
        .map(|p| p.parse::<usize>().expect("Invalid number of partitions"))
        .collect::<Vec<_>>();
    let quad_tables = env_list("RDF_FUSION_BENCH_QUAD_TABLES", "GSPO,GPOS,GOSP")
        .into_iter()
        .map(|s| parse_quad_table(&s))
        .collect::<Vec<_>>();

    let mut group = c.benchmark_group("DeltaQuads Updates");

    for &encoding in &encodings {
        for &target_partitions in &partitions {
            let runtime = create_runtime(target_partitions);

            eprintln!(
                "Preparing base DeltaQuads dataset: base_size={base_size}, encoding={encoding}, partitions={target_partitions}, quad_tables={quad_tables:?} ..."
            );
            let base_dir = runtime.block_on(create_base_dataset(
                base_size,
                encoding,
                target_partitions,
                &quad_tables,
            ));

            for op in [UpdateOp::Add, UpdateOp::Remove] {
                for &delta_size in &delta_sizes {
                    if matches!(op, UpdateOp::Remove) && delta_size > base_size {
                        eprintln!(
                            "Skipping remove {delta_size} (exceeds base_size={base_size})."
                        );
                        continue;
                    }

                    let delta_batches =
                        Arc::new(build_delta_batches(op, base_size, delta_size));

                    let bench_name = format!(
                        "{} {} (base={}, encoding={}, partitions={})",
                        op.label(),
                        format_size(delta_size),
                        format_size(base_size),
                        encoding,
                        target_partitions,
                    );

                    group.bench_function(bench_name, |b| {
                        b.iter_custom(|iters| {
                            runtime.block_on(async {
                                let mut total = std::time::Duration::ZERO;
                                for _ in 0..iters {
                                    let iter_dir = tempfile::tempdir().unwrap();
                                    clone_delta_dir(base_dir.path(), iter_dir.path())
                                        .unwrap();
                                    let loaded = load_store(
                                        iter_dir,
                                        encoding,
                                        target_partitions,
                                        &quad_tables,
                                    )
                                    .await;

                                    let batches = (*delta_batches).clone();
                                    let start = Instant::now();
                                    apply_delta_and_optimize(
                                        &loaded.session_ctx,
                                        &loaded.storage,
                                        op,
                                        batches,
                                    )
                                    .await;
                                    total += start.elapsed();
                                    drop(loaded);
                                }
                                total
                            })
                        });
                    });
                }
            }
        }
    }

    group.finish();
}

criterion_group!(
    name = benches;
    config = Criterion::default().sample_size(10);
    targets = bench_delta_quads_updates
);
criterion_main!(benches);
