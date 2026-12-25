# Cost-based join optimizer for BGPs

Status: implemented. The evaluation is recorded at the end.

## Problem

`BgpPlanner` orders the patterns of a BGP by the estimated scan bytes and greedily joins the first
connected pattern. It never estimates the cardinality of a join. Therefore, it cannot tell a join
that keeps 10 rows from one that multiplies the rows by 1000, and it always builds the hash table
from the intermediate result, even if the next pattern is much smaller.

What already works well and must stay:

- Scans prune eagerly while planning. The number of rows of a *single* pattern with a bound prefix
  of a sort order is (almost) exact. Statistics are mainly needed for *distinct counts* and overlaps.
- Small scans are executed while planning (`MaterializedQuadPatternExec`), and patterns with a
  single row bind their variables in the other patterns.
- Hash joins push the build side's keys into the probe side (dynamic filters), and a scan may switch
  to another quad table to look them up (`QuadTableSwitch`). This is sideways information passing
  (SIP): the cost of a probe-side scan depends on the build side.

## Statistics

### Content

One `QuadStatistics` value describes a multiset of quads:

- Totals: quads and quads per graph (top graphs).
- Per predicate: quads, a sketch of the subjects, a sketch of the objects, and the 32 most frequent
  objects with their counts. Objects with at least 64 quads also have a sketch of their subjects.
- A remainder bucket (`other`) for the predicates that do not fit the size limit.

Terms are represented by a stable 64-bit hash of their *encoded* value (object id, string, or plain
term). Hence, all entries have a fixed size, and the statistics of files with the same encoding can
be merged. Hash collisions only distort estimates.

### Sketches

HyperLogLog with 1024 registers (standard error 3.25%). Merging is the register-wise maximum, i.e.,
commutative, associative, and idempotent. Small sets are stored sparsely (2 bytes per non-zero
register), others take 1 KiB in memory and 768 bytes on disk.

Two sketches also estimate the *overlap* of two term sets. This tells apart predicates whose
subjects never meet (products vs. reviews) and works for star joins (subject-subject) *and* chains
(object-subject). Inclusion-exclusion (`|A| + |B| - |A ∪ B|`) is useless if the sizes of the sets
differ, as its error is relative to the larger set. Instead, the estimate is derived from the number
of registers that the smaller set increases in the larger one: none if it is contained, and a
predictable number if the sets are disjoint. If the smaller set is too small for any evidence, the
optimizer falls back to the containment assumption. Overlaps below the noise are bounded from below
instead of becoming 0.

### Characteristic sets

Characteristic sets count the subjects per set of predicates. They capture correlations between
more than two predicates but (a) a subject's quads can be split across files (always, for `GPOS`),
such that merging per-file sets is wrong, (b) an incremental insert of a single quad moves a subject
to another set, and (c) their number is unbounded for heterogeneous data.

Decision: **not added**. The subject sketches of frequent objects capture the most important
correlation (class vs. predicates), are mergeable, and also work for chains. Exact characteristic
sets of the entire dataset (an upper bound for what could be stored) are not clearly better, see the
evaluation.

### Placement: footer metadata vs. blob in the body

| | Key-value metadata in the footer | Blob in the body, referenced from the footer |
| --- | --- | --- |
| Encoding | UTF-8 string, i.e., base64 (+33%) | raw bytes |
| Read cost | parsed with *every* footer access | one ranged read, only by the optimizer |
| Memory | stays in DataFusion's (limited) metadata cache | decoded once, then cached |
| Remote files | larger footers miss the size hint, causing an extra request | footer stays small |
| Writer | trivial if known before closing | needs access to the raw output |

Decision: **blob in the body**, written after the last row group. The footer has the entry
`rdf_fusion.parquet.quad_statistics = "v1;offset=..;length=.."`. The blob contains a checksum. Other
readers ignore the bytes, just like they ignore unknown indexes.

- Bounded: at most 256 KiB per file. If the statistics are larger, the predicates with the fewest
  quads are moved to the remainder bucket.
- Versioned: the version is part of the footer entry and the blob. Unknown versions, invalid
  ranges, and checksum mismatches are treated like missing statistics, never as an error.
- Files without statistics: if any active file has none, the merged statistics would silently
  underestimate. The snapshot then has no statistics, and the planner uses the current heuristic.

### Collection

The collector consumes the encoded batches while they are written. It works on any sort order and
exploits runs: equal neighboring values are hashed once, and runs of equal objects within a
predicate (`GPOS`) are counted exactly. For other orders, the most frequent objects are found with a
bounded counter (Misra-Gries) that reports lower bounds, and the subjects are only collected once an
object is known to be frequent. Every file of every quad table gets
statistics, such that a table can be used on its own. The planner reads those of *one* table, since
all tables store the same quads (it prefers a table that clusters by predicate, then object).

### Writers

Checked early: **`DeltaWriter` (deltalake 1.1.4) cannot add metadata after the data is written.** The
key-value metadata is part of the `WriterProperties` passed on creation; the `AsyncArrowWriter` is
private, finished in a background task, and `close` only returns the `Add` actions. The same holds
for DataFusion's `ParquetSink`. Alternatives:

1. `Add.tags` in the Delta log. No writer change, but the blob is stored in the JSON log and is
   parsed with each table load. It is lost outside of Delta and is not part of the Parquet file.
2. Sidecar files. They need their own lifecycle (vacuum, orphaned files), and are not in the file.
3. Appending a new footer to finished files. Object stores cannot append, so this rewrites files.
4. Collecting in a first pass. This doubles the cost of sorting.
5. **Own file writer** based on parquet-rs' `ArrowWriter`. It can flush the last row group, write
   the blob, add the footer entry, and finish.

Decision: 5, shared by the loader and Delta. For Delta, the writer also has to roll over at the
target file size and create the `Add` actions including `minValues`/`maxValues`/`nullCount`. The log
and the dictionary keep using `DeltaWriter`, as they do not store plain quads.

## Maintenance

Files are immutable, so their statistics are immutable as well. The statistics of a snapshot are
the merge of its *active* files:

- Append (`incremental_add`): the new files are deduplicated against the active ones, so counts add
  up and sketches unite.
- Removals (`full_rewrite`): all files are replaced, the new ones carry fresh statistics.
- Compaction: inputs drop out, and outputs are recomputed while merging.
- Nothing is ever subtracted from a sketch.

Decoded statistics are cached per file, the merged result is cached per version of the quad table.

**Operations in the log that are not in the quad tables.** Added quads are treated like another
file: statistics are collected from the changeset (cached per version range) and merged. For removed
quads and cleared graphs, only the *counts* are reduced. Distinct counts are capped by the counts
but otherwise remain upper bounds. Large lazy changesets are not materialized for planning; in this
case, the snapshot has no statistics and the planner uses the heuristic.

## Optimizer

### Cardinality estimation

- Patterns: the row count of the scan if it is exact (pruning or materialization), otherwise the
  statistics: predicate count, bound object via the most frequent values or a uniform remainder,
  bound subject via the average fan-out, repeated variables, and the share of the active graph.
- Each variable has a distinct count and, if it is a plain predicate position, a sketch.
- Joins: `|L ⋈ R| = |L| * |R| * Π sel(v)`, where `sel(v) = overlap(v) / (d_L(v) * d_R(v))`. The
  overlap comes from the sketches and defaults to the containment assumption (`min(d_L, d_R)`).
- Filters: fixed selectivities for equality, range, and other filters.

### Enumeration

Dynamic programming over connected subsets (bushy) for up to 8 patterns, greedy operator ordering
beyond. For 10 patterns with a common variable, the enumeration would take 4 ms.
Disconnected components are optimized separately. If the heuristic's plan is estimated to be cheap,
the enumeration is skipped, so that short queries do not pay for it. The heuristic's plan is also kept
unless the new plan is estimated to be at least 20% and about 0.2 ms cheaper.

### Cost model

Rows read from scans + rows inserted into hash tables (weighted) + probed rows + output rows. The
following choices are part of the model:

- **Build side.** Both orientations are considered for each join.
- **Sort order / SIP.** The engine pushes the join keys of the build side into the scans of the probe
  side as a list if there are at most 150 distinct values. The probe side is then looked up if a sort
  order starts with the bound columns followed by the join column (`QuadTableSwitch`). The model
  mirrors this decision but cannot influence it. Pushing a list is not free: pruning and evaluating
  it takes about 40 µs *per value*, as much as scanning 4000 rows of object ids. Hence, a plan that
  passes 100 keys through 10 joins is slower than one that scans 10 small predicates.
- **Encoding.** Processing a row of strings is far more expensive than a row of object ids, while the
  cost of pushing values is similar. The cost per row is 20 times higher without object ids.
- **Filters.** With object ids, filters on values are evaluated after all joins, as the terms must be
  decoded first. They do not reduce the intermediate results in the model.
- **Join algorithm.** Hash joins (`CollectLeft` vs. `Partitioned`) and nested loop joins for
  patterns that are only connected by a filter. Sort-merge joins need both inputs ordered by the
  join key. With `GSPO`, `GPOS`, and `GOSP`, this is only the case for `?s <p1> <o1> . ?s <p2> <o2>`,
  whose inputs are typically small. Merge joins also do not pass information sideways. Hence, they
  are not considered.

### Existing special cases

Materialized patterns, single-row binding, and small patterns joined via a filter are retained: they
provide exact input to the model. The heuristic remains the fallback without statistics and if the
optimizer is disabled via `rdf_fusion.execution.join_optimizer`.

### Alternatives based on sideways information passing

- Dynamic filters + `QuadTableSwitch` (existing): one-directional, from build to probe side.
- Predicate transfer / Yannakakis-style semi-join reduction: a Bloom filter pass over all patterns
  before joining. Makes the plan robust against bad orders, but reads the inputs before joining.
- Worst-case optimal joins (leapfrog triejoin): need all orders (`GOPS`, `GPSO`, ... are missing).

The first is part of the cost model. The others are discussed below.

## Evaluation

Measured with `cargo run --profile profiling-nonlto --example join_optimizer` (in `bench`) on 4 cores.
*Off* is the heuristic and *on* the optimizer, both on the same files. Off and on are executed
alternately. The numbers are sums of the medians over all queries.

### Execution and planning time

| Benchmark | Storage | Repetitions | Off (ms) | On (ms) | Changed join orders |
| --- | --- | ---: | ---: | ---: | --- |
| BSBM explore, 1000 products | Delta | 11 | 142.5 | 138.1 | 9, 0.85x to 1.05x |
| BSBM BI, 1000 products | Delta | 11 | 125.5 | 122.6 | 3, 0.91x to 0.95x |
| BSBM explore, 10,000 products | Delta | 11 | 116.0 | 116.2 | 5, 0.92x to 1.06x |
| BSBM BI, 10,000 products | Delta | 5 | 396.3 | 393.6 | none |
| Ontology (one query) | Delta | 3 | 748.9 | 751.5 | none |
| Skewed | Delta | 11 | 135.7 | 99.0 | 5, 0.37x to 0.80x |
| BSBM explore, BSBM BI, skewed | Parquet | 3 | 3237.7 | 3262.1 | none |

| Skewed query | Planning off / on (ms) | Execution off / on (ms) | Total |
| --- | ---: | ---: | ---: |
| LargeBgp | 3.60 / 3.66 | 37.51 / 11.47 | 0.37x |
| RareObject | 1.52 / 1.64 | 9.86 / 4.05 | 0.50x |
| ChainHub | 1.56 / 1.69 | 5.85 / 3.15 | 0.65x |
| StarDisjoint | 1.43 / 1.59 | 2.35 / 1.01 | 0.69x |
| StarLarge | 1.95 / 2.32 | 10.08 / 7.33 | 0.80x |

**Where it does not pay off:**

- BSBM is neutral. The scan size is a good proxy for its uniform data. The gains at 1000 products
  mostly come from avoiding the per-value cost of pushed lists and shrink with 10,000 products.
- The ontology query: the join order of the heuristic is kept.
- The plain Parquet storage (strings, a single sort order): no plan changes. Patterns without a bound
  subject read the entire file, which dominates the estimated cost of all join orders.
- Planning takes 0 to 0.7 ms longer (up to about 10%) if the optimizer runs. Queries that read less
  than 4096 rows skip it. In the worst case, Q4 of BSBM explore becomes 3% to 6% slower.
- BI Q5 reads more bytes (4.5 MB instead of 2.6 MB in `bench/tests/parquet/scanned_bytes.rs` for
  `String(POS)`), as it prefers scans over lookups. This may matter for remote object stores, whose
  latency is not part of the model.

### Real data: Wikidata and DBLP

Measured with the `workload` command of the same tool: Delta storage, 3 repetitions, 4 cores, 6 GiB
memory limit.

- **Wikidata**: the first 3, 12, and 35.5 million direct (`wdt:`) triples of the truthy dump. A
  prefix of the dump over-represents old entities, so the selectivities differ from full Wikidata.
- **WDBench**: the 681 "multiple BGPs", which stem from the Wikidata query log, with `LIMIT 100000`
  as in the benchmark, and the 106 connected ones with at least 3 patterns as `COUNT(*)` without
  limit.
- **DBLP**: 10 million triples (publications of 1/12 of the venues and their authors, dump of 2022)
  with 160 queries from DBLP-QuAD (24 of them are rejected by the parser) and 12 analytical queries
  written for this evaluation.

Sums of the medians in ms, without queries that fail in at least one variant. *No lists* sets
`hash_join_inlist_pushdown_max_distinct_values` to 0:

| Workload | Queries | Off | On | No lists, off | No lists, on |
| --- | ---: | ---: | ---: | ---: | ---: |
| WDBench with limit, 12M | 677 | 10,975 | 10,565 | 10,561 | 10,387 |
| WDBench `COUNT`, 3M | 106 | 564 | 542 | 475 | 476 |
| WDBench `COUNT`, 12M | 106 | 1786 | 1338 | 1577 | 1308 |
| WDBench `COUNT`, 35.5M | 105 | 4453 | 3133 | 4252 | 2960 |
| DBLP, 10M | 148 | 1022 | 1003 | 1072 | 1058 |

- **The gain comes from a few queries.** At 35.5M, the six queries that profit most save 1325 ms and
  the other 99 together lose 6 ms. One query (pairs of people with the same school, 1254 to 221 ms)
  accounts for 1033 ms. The others that profit are also mostly many-to-many joins, for which the
  heuristic creates millions of intermediate rows (e.g., 83 to 22 ms).
- **The gain grows with the data.** There is none at 3M (without lists), 17% at 12M, and 30% at 35.5M.
  In contrast to the synthetic benchmarks, it does not depend on the cost of pushed lists.
- **There are regressions.** At 35.5M, 12 queries are more than 20% faster and 7 are more than 25%
  slower. The worst one (36 to 115 ms) only occurs with lists. The others lose 1 to 11 ms.
- **Lookups and small analytical queries** (DBLP) are neutral. One of the 12 analytical queries has
  another join order (33 to 21 ms).
- **Failures:** with limit, 4 queries exceed the memory limit without and 3 with the optimizer.
  All of them contain Cartesian products. At 35.5M, one query times out (20 s) in all variants.
- All variants that succeed return the same number of results.

### Statistics from the page index

Can the metadata that Parquet stores anyway replace the sketches? An experiment (not part of the code)
executed the same optimizer with less information. The variants without sketches assume unique
subjects and that the smaller set of terms is contained in the larger one. Sums of the medians in ms
(Delta storage, default settings, 3 repetitions, 7 for skewed and BSBM):

| Information per predicate | Format change | WDBench `COUNT`, 35.5M | DBLP, 10M | Skewed | BSBM, 1000 products |
| --- | --- | ---: | ---: | ---: | ---: |
| None (heuristic) | | 5539 | 1096 | 179 | 255 |
| Row counts | no | 5410 | 1057 | 174 | 256 |
| Min/max of the object pages | no | 3547 | 1083 | 146 | 269 |
| Page sizes, best estimate | no | 4260 | 1106 | 147 | 259 |
| Page sizes, lower end | no | 3464 | 1056 | 141 | 250 |
| Skew-adjusted number of objects | one number | 3475 | 1069 | 145 | 250 |
| Distinct subjects and objects | sketches | 4062 | 1071 | 141 | 251 |
| Full statistics | sketches | 3915 | 1058 | 140 | 245 |

- **Min/max** of the object pages (`GPOS`) only detects objects that fill entire pages (4096 rows). As
  a distinct count, the geometric mean of its bounds is off by a factor of 45 (median).
- **Page sizes** close this gap. Object ids are delta encoded, so a miniblock (64 values) without a
  change needs no space. The size of a page in the offset index thus reveals the number of
  miniblocks with changes. For predicates with at least 5 pages, the median error is 2.0 (p90: 4.4
  for Wikidata, for which the threshold was chosen, and 4.5 for DBLP). If almost all miniblocks
  contain changes, the page may have between `rows / 64` and `rows` distinct objects.
- **The distinct count is the wrong target.** The size of a many-to-many join depends on the sum of
  the squared frequencies. `rows² / sum(count²)` is the number of equally frequent objects that would
  have the same self-join size. For example, `wdt:P166` has 152,568 distinct objects but only 2972
  after this adjustment. This one number per predicate is better than the full statistics for Wikidata
  and equal within the noise for the other datasets.
- The lower end of the estimate from the page sizes is as good, probably because it is pessimistic
  about many-to-many joins. This choice was made after seeing the results for Wikidata.
- The regressions remain. The worst one (WDBench 17: 56 to 145–173 ms with min/max, page sizes, and
  the skew-adjusted number) disappears without `IN` lists.
- **Not covered:** the row count per predicate was exact. In practice, it is known up to the pages at
  the boundaries. The files were sorted and compacted (one file per sort order). Many small files,
  string columns, and correlated subjects are open.

**DataFusion** (55.3) reads the `distinct_count` of the column chunks and uses it as
`|L| * |R| / max(distinct)`. The Arrow writer does not write this value. It would not help either: it
refers to a row group instead of a predicate, and the maximum over all row groups is used. However,
the scans could report the estimate for their pattern as `ColumnStatistics::distinct_count`.

### Loading and file size

| Dataset | Storage | Load off / on | Size of the quad tables off / on |
| --- | --- | ---: | ---: |
| BSBM, 1000 products (375k triples) | Parquet | 624 / 650 ms (+4.1%) | 10.42 / 10.66 MB (+2.3%) |
| BSBM, 10,000 products (3.6M triples) | Parquet | 4782 / 5002 ms (+4.6%) | 101.0 / 101.8 MB (+0.8%) |
| Skewed | Parquet | 495 / 522 ms (+5.4%) | 4.73 / 4.83 MB (+2.2%) |
| BSBM, 1000 products | Delta | 3470 / 3602 ms (+3.8%) | 2.84 / 3.26 MB (+14.8%) |
| BSBM, 10,000 products | Delta | 38.5 / 35.6 s (2 repetitions, noise) | 27.1 / 27.8 MB (+2.8%) |

The size of the statistics depends on the number of predicates and is at most 256 KiB per file.
Hence, the relative overhead is large for small files with object ids.

### Q-error

`max(estimate / actual, actual / estimate)` for all connected subsets with up to 4 patterns and the
entire BGPs, with values below 1 replaced by 1. Tables sorted by `GPOS` and `GSPO`:

| Benchmark | Shape | Subsets | Median | p90 | p95 | Max |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| BSBM explore | all | 798 | 1.56 | 6.0 | 10.6 | 992 |
| | pair | 16 | 1.04 | 25.6 | 25.6 | 973 |
| | chain | 19 | 1.17 | 2.1 | 873 | 918 |
| | star | 192 | 1.17 | 6.2 | 7.0 | 11.7 |
| | star (characteristic sets) | 192 | 1.20 | 5.5 | 7.0 | 11.8 |
| BSBM BI | all | 84 | 1.12 | 24.3 | 33.3 | 40.4 |
| | chain | 22 | 3.79 | 33.3 | 34.4 | 40.4 |
| | star | 11 | 1.06 | 24.3 | 24.3 | 24.3 |
| | star (characteristic sets) | 11 | 1.00 | 5.2 | 5.2 | 5.2 |
| Skewed | all | 515 | 1.02 | 4.0 | 25.1 | 733 |
| | chain | 86 | 1.02 | 3.0 | 7.9 | 332 |
| | star | 220 | 1.04 | 4.0 | 707 | 733 |
| | star (characteristic sets) | 220 | 1.00 | 3.8 | 4.0 | 14,829 |
| Ontology | all | 13 | 1.00 | 1.1 | 1.1 | 14.2 |

With the default order of the Parquet storage, the subjects of an object are only sketched if it is
very frequent. The chains of BSBM BI then have a median of 22 and a maximum of 921.

- The largest errors are joins without results, whose estimate is the noise of the sketches
  (StarDisjoint, explore Q7), and hubs that are correlated with a rare property (ChainHub).
- Classes with fewer than 64 instances have no subject sketch. Their correlations are missed
  (BSBM BI Q4 and Q5, factor 24 to 38).
- Characteristic sets have the same median. They avoid some of the large errors for stars but add
  others (`14,829`) and do not help for chains. This does not justify a format that cannot be merged.

### Sideways information passing

Reading and joining fewer rows does not make the queries faster in the current engine. For LargeBgp,
a plan that reads 1978 rows took 54 ms, the heuristic read 121,619 rows in 41 ms, and the chosen plan
reads 512,258 rows in 11 ms. A join that passes about 110 keys to a scan takes 3 to 5 ms, mostly for
opening the file (pruning with a list of values), while scanning 60,000 rows takes 1 to 2 ms.

- **Cheaper pruning for lists** speeds up the heuristic and the optimizer alike. About half of the
  cost of a list is reading and checking Bloom filters in the Parquet opener of DataFusion. Without
  lists, the heuristic needs 84.3 ms for the skewed benchmark and the optimizer 84.8 ms (135.7 and
  99.0 ms with lists). Hence, the gain on the skewed benchmark is mostly the avoided cost of lists.
  `PUSHED_VALUE_COST` would have to be calibrated again. Lists should not simply be disabled, as they
  enable lookups that avoid large scans, which matters for remote stores.
- **Predicate transfer / Yannakakis**: not implemented. It reads all inputs before joining to protect
  against exploding intermediate results. In these benchmarks the scans dominate, and the join order
  already avoids such results. It becomes interesting for cyclic queries or bad estimates, e.g., as a
  Bloom filter pass over the patterns that are scanned completely anyway.
- **Worst-case optimal joins**: not implemented. Only cyclic queries (Triangle) benefit, and they need
  sort orders that are not stored.
