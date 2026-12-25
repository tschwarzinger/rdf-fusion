# RDF Fusion Fuzzer

Generates random inputs for RDF Fusion and reports panics, crashes, hangs, internal errors, and wrong
results. The crate is not published. It runs on stable Rust.

```bash
just fuzz                                                   # All targets for five minutes
just fuzz --target query,update --seed 42 --cases 10000     # A reproducible run
just fuzz --seconds 3600 --jobs 4                           # A long run
```

A short run with fixed seeds is part of `just test` (`fuzz/tests/smoke.rs`).

## Targets

| Target        | Input                                                | Oracle                                                                         |
|---------------|------------------------------------------------------|--------------------------------------------------------------------------------|
| `parser`      | Arbitrary, mutated, and deeply nested SPARQL         | Oxigraph's parser; the pretty-printed text must have the same meaning          |
| `query`       | Small datasets and valid queries                     | Oxigraph; all storages, encodings, optimization levels, before/after compaction |
| `metamorphic` | Queries with an equivalent query                     | Both queries must have the same results                                        |
| `update`      | Updates, compactions, optimizations, and reopening   | A set of quads that is updated by Oxigraph                                     |
| `rdf`         | Malformed RDF documents                              | Errors must be syntax errors, and the store must not change                    |
| `http`        | Malformed HTTP requests                              | Status codes below 500                                                         |
| `corruption`  | Truncated and corrupt storage files                  | An error or the correct results                                                |
| `cli`         | Files and queries for the real `rdf-fusion` binary   | Oxigraph                                                                       |

Queries come from two generators: our own (`generate/query.rs`), whose vocabulary matches the data, and
[`sparql-smith`](https://crates.io/crates/sparql-smith), the generator of Oxigraph's fuzzer.

Results are compared as multisets. The labels of generated blank nodes, the choice of a `LIMIT` without a
total order, `SAMPLE`, and the formatting of numbers may differ. Oxigraph stores the values of literals and
not their lexical forms, so it is only used if this cannot change the results.

Oxigraph is a reference and not the truth. The SPARQL specification decides who is right.

## Findings

Every finding is minimized, printed, and written to `target/fuzz-findings`. Findings with the same root cause
are only reported once per run, as far as their messages allow to detect this.

```bash
target/fuzz/rdf-fusion-fuzz seed query 7179163421162001120   # Generates the case of a seed and runs it
target/fuzz/rdf-fusion-fuzz check target/fuzz-findings/Query-7179163421162001120.json
```

A seed is only valid for the version of the generator that reported it. The JSON file is always valid.

Add a regression test to the test suite for every fixed bug. If a bug cannot be reproduced without the fuzzer
(e.g., damaged storage files), add the JSON file to `tests/findings`.

Issues that are not fixed yet, bugs in dependencies, and disputed cases are listed in `src/known.rs`. They are
counted but not reported. A pattern must match as few cases as possible. Otherwise, it hides new bugs.
`rdf-fusion-fuzz known` prints the list, and [`FINDINGS.md`](./FINDINGS.md) summarizes the results. Use `run --report-known <id>` to review the cases of an issue.

## Extensions

Implement `FuzzExtension` to fuzz extensions such as GeoSPARQL. An extension provides literals for its
datatypes, the signatures of its functions, and the registration of the functions. A reference implementation
for Oxigraph is optional. Without it, the functions are only tested by comparing RDF Fusion with itself.
`tests/extension.rs` contains an example.
