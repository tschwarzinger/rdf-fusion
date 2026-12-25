# Cost-based join optimizer for BGPs

Status: draft. The evaluation and the deviations from this plan are recorded at the end.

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

- Totals: quads, distinct subjects and objects (sketches), and quads per graph (top graphs).
- Per predicate: quads, a sketch of the subjects, a sketch of the objects, and the most frequent
  objects with their counts.
- A remainder bucket (`other`) for the predicates that do not fit the size limit.

Terms are represented by a stable 64-bit hash of their *encoded* value (object id, string, or plain
term). Hence, all entries have a fixed size, and the statistics of files with the same encoding can
be merged. Hash collisions only distort estimates.

### Sketches

HyperLogLog with 1024 registers (standard error 3.25%). Merging is the register-wise maximum, i.e.,
commutative, associative, and idempotent. Small sets are stored sparsely (2 bytes per non-zero
register), others take 1 KiB in memory and 768 bytes on disk.

Because sketches can be united, they also estimate the *overlap* of two term sets by inclusion-
exclusion: `|A ∩ B| = |A| + |B| - |A ∪ B|`. This tells apart predicates whose subjects never meet
(products vs. reviews) and works for star joins (subject-subject) *and* chains (object-subject).
Overlaps below the error of the union are noise and are bounded from below instead of becoming 0.

### Characteristic sets

Characteristic sets count the subjects per set of predicates. They capture correlations between
more than two predicates but (a) a subject's quads can be split across files (always, for `GPOS`),
such that merging per-file sets is wrong, (b) an incremental insert of a single quad moves a subject
to another set, and (c) their number is unbounded for heterogeneous data. They are only added if they clearly beat pairwise sketch overlaps in the q-error evaluation.

### Placement: footer metadata vs. blob in the body

| | Key-value metadata in the footer | Blob in the body, referenced from the footer |
| --- | --- | --- |
| Encoding | UTF-8 string, i.e., base64 (+33%) | raw bytes |
| Read cost | parsed with *every* footer access | one ranged read, only by the optimizer |
| Memory | stays in DataFusion's (limited) metadata cache | decoded once, then cached |
| Remote files | larger footers miss the size hint, causing an extra request | footer stays small |
| Writer | trivial if known before closing | needs access to the raw output |

Decision: **blob in the body**, written after the last row group. The footer has the entry
`rdf_fusion.parquet.quad_statistics = "v1;offset=..;length=..;checksum=.."`. Other readers ignore
the bytes, just like they ignore unknown indexes.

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
bounded counter (SpaceSaving) that reports lower bounds. Every file of every quad table gets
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
case, only the statistics of the quad tables are used.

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

Dynamic programming over connected subsets (bushy) for small BGPs, greedy operator ordering beyond.
Disconnected components are optimized separately. If the heuristic's plan is estimated to be cheap,
the enumeration is skipped, so that short queries do not pay for it.

### Cost model

Rows read from scans + rows inserted into hash tables (weighted) + probed rows + output rows. The
following choices are part of the model:

- **Build side.** Both orientations are considered for each join.
- **Sort order / SIP.** The probe side of a hash join is either scanned completely or, if a sort
  order of the storage starts with the bound columns followed by the join column and there are few
  keys, looked up. This mirrors `QuadTableSwitch` and makes "small build side, large probe side"
  plans as cheap as they are.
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

The first is part of the cost model. The others are discussed with the evaluation results.

## Evaluation

BSBM Explore, BSBM BI, the ontology benchmark, and a set of skewed queries; planning time, execution
time, load time, file size (repeated runs, before/after), and the q-error of the join estimates.
