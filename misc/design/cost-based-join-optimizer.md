# Cost-based join optimizer for BGPs

Status: implemented. The evaluation is recorded at the end.

## Problem

`BgpPlanner` orders the patterns of a BGP by the estimated scan bytes and greedily joins the first
connected pattern. It never estimates the cardinality of a join. Therefore, it cannot tell a join
that keeps 10 rows from one that multiplies the rows by 1000, and it always builds the hash table
from the intermediate result, even if the next pattern is much smaller.

What already works well and must stay:

- Scans prune eagerly while planning. The number of rows of a *single* pattern with a bound prefix
  of a sort order is (almost) exact. Statistics are mainly needed for *distinct counts*.
- Small scans are executed while planning (`MaterializedQuadPatternExec`), and patterns with a
  single row bind their variables in the other patterns.
- Hash joins push the build side's keys into the probe side (dynamic filters), and a scan may switch
  to another quad table to look them up (`QuadTableSwitch`). This is sideways information passing
  (SIP): the cost of a probe-side scan depends on the build side.

## Statistics

The optimizer only uses what the scans know after pruning, exposed as ordinary DataFusion statistics:
the number of rows and the `distinct_count` of each column. There are no additional statistics in the
files. The scans derive `distinct_count` from the page index (`lib/storage-parquet/src/distinct.rs`).

### Distinct values from page sizes

Object ids are delta encoded (`DELTA_BINARY_PACKED`), and a quad table is sorted. Within the rows of a
predicate in `GPOS`, repeated objects have a delta of zero, and a miniblock (64 values) without a
change needs no space. Hence, the size of a data page, which is part of the offset index, reveals the
number of miniblocks with changes. With the minimum and maximum of the page, the estimate accounts
for the width of the deltas:

- `min = max`: one value. Frequent objects (hubs) fill entire pages (4096 rows).
- Otherwise, the number of values that explains the size, assuming that they are evenly distributed.
- If the page is too small for even a single change, but `min != max`, all deltas are equal (e.g.,
  consecutive ids). All values are distinct.
- If almost all miniblocks contain changes, the page is *saturated*. It has between `rows / 64` and
  `rows` distinct values. The estimate is the lower end: overestimating a many-to-many join is less
  harmful than missing that it explodes.

Only pages in which all preceding sort columns are constant are considered, and the result is scaled to
all selected rows. If there are none (small predicates), the surrounding pages are used. At most 256
pages per file are considered. If all rows of a row group match, the page index is not loaded, and the
size of the entire column chunk is used instead.

Columns that are not sorted within the pattern (e.g., the subjects of `?s :p ?o` in `GPOS`), and
strings have no estimate. The optimizer assumes that their values are unique.

### Multiple files

A quad table consists of multiple files: disjoint ones after a major compaction, and overlapping ones
that were added since then. DataFusion merges `distinct_count` with the ranges of the columns in the
*files*, which are the same for all files, i.e., it uses the maximum. Instead, the estimates of the
files are merged with the ranges of the selected pages:

- Values in disjoint ranges are added.
- In a common range, the rows are assumed to be randomly distributed across the files. If the values
  recur within the files, they also recur in the others. If they are unique, they are added.

Operations in the log that are not in the quad tables pass through the operators that apply them (anti
join, union), which propagate the statistics.

### Rejected: sketches in the files

A previous version stored HyperLogLog sketches of the subjects and objects and the most frequent objects
of each predicate in the Parquet files. It required an own file format extension, a custom Parquet
writer for Delta Lake (`DeltaWriter` cannot add metadata after the data is written), and merging the
statistics with the operations in the log. Loading was about 4% slower, and small files grew by up to
15%. On real data, the join orders were not better than with the estimate from the page sizes (WDBench
`COUNT` on 35.5M triples: 3915 ms with sketches, 3464 ms with an experimental version of the page sizes,
5539 ms with the heuristic). Sketches can estimate correlations (the overlap of two sets of subjects), so they may be
worth reconsidering for queries that suffer from this.

The `distinct_count` of the Parquet format itself does not help: it refers to a row group instead of a
predicate, and the Arrow writer does not write it.

## Optimizer

### Cardinality estimation

- Patterns: the rows of the scan. They are exact if the pruning decodes the pages at the boundaries.
- Joins: `|L ⋈ R| = |L| * |R| / max(d_L, d_R)`, i.e., the smaller set of values is contained in the
  larger one. A second common variable is assumed to be correlated (square root of its selectivity).
- Patterns with a bound subject or object (`?s :type :Product`) only contain a sample of the values.
  Two of them are not contained in each other. Hence, `d` is at least the smallest number of distinct
  values that the variable has in a pattern that is not a sample.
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
optimizer is disabled via `rdf_fusion.execution.join_optimizer`. It is also used without object ids, as
strings have no estimate for the distinct values.

### Alternatives based on sideways information passing

- Dynamic filters + `QuadTableSwitch` (existing): one-directional, from build to probe side.
- Predicate transfer / Yannakakis-style semi-join reduction: a Bloom filter pass over all patterns
  before joining. Makes the plan robust against bad orders, but reads the inputs before joining.
- Worst-case optimal joins (leapfrog triejoin): need all orders (`GOPS`, `GPSO`, ... are missing).

The first is part of the cost model. The others are discussed below.

## Evaluation

Measured with `cargo run --profile profiling-nonlto --example join_optimizer` (in `bench`) on 4 cores
with the Delta storage. *Off* is the heuristic and *on* the optimizer. Both use the same files and are
executed alternately. The numbers are sums of the medians (planning and execution) over all queries.

The number of files is the number of `GPOS` files that remain after loading the data in 1, 7, 11, or
15 steps with a compaction (`Store::optimize`) after each step. Compaction merges 4 files of a similar
size, so there are rarely more. The files overlap.

| Benchmark | Files | Repetitions | Off (ms) | On (ms) | On / off |
| --- | ---: | ---: | ---: | ---: | ---: |
| BSBM explore, 1000 products | 1 | 11 | 148.1 | 149.8 | 1.01x |
| | 3 | 11 | 182.8 | 187.4 | 1.03x |
| | 5 | 11 | 182.8 | 185.9 | 1.02x |
| BSBM BI, 1000 products | 1 | 5 | 132.6 | 130.8 | 0.99x |
| | 3 | 5 | 164.2 | 165.3 | 1.01x |
| | 5 | 5 | 176.7 | 173.1 | 0.98x |
| BSBM explore, 10,000 products | 1 | 9 | 114.6 | 120.3 | 1.05x |
| | 2 | 9 | 135.6 | 147.7 | 1.09x |
| | 4 | 9 | 164.4 | 192.8 | 1.17x |
| BSBM BI, 10,000 products | 1 | 5 | 314.3 | 308.0 | 0.98x |
| | 2 | 5 | 505.9 | 495.5 | 0.98x |
| | 4 | 5 | 467.6 | 446.2 | 0.95x |
| Skewed | 1 | 11 | 151.7 | 117.9 | 0.78x |
| | 2 (11 steps) | 11 | 194.6 | 199.3 | 1.02x |
| | 2 (15 steps) | 11 | 180.6 | 183.5 | 1.02x |
| DBLP, 10M triples | 1 | 5 | 1116.5 | 1106.3 | 0.99x |
| | 2 | 5 | 1363.0 | 1414.8 | 1.04x |
| WDBench `COUNT`, 35.5M triples | 1 | 3 | 5751 | 3636 | 0.63x |

- **WDBench** (the 106 connected queries with at least 3 patterns, on the first 35.5 million `wdt:`
  triples of the truthy dump): 9 queries are more than 20% faster and 4 more than 25% slower (by 8 to
  20 ms each). Two queries account for most of the gain (1780 to 306 ms and 610 to 94 ms). One query
  with 32 s in both variants is not included in the sum; with it, the ratio is 0.95x. A prefix of the
  dump over-represents old entities. Multiple files were not tested for Wikidata.
- **DBLP** (publications of 1/12 of the venues, 148 queries, mostly from DBLP-QuAD) is neutral.
- **BSBM does not profit.** Explore becomes slower with 10,000 products, see below.
- **Planning** takes up to 4% longer in total.

### Where it does not pay off

- **BSBM explore Q10** (10,000 products: 1.1x to 1.7x). The vendor and the publisher of an offer are
  always equal in BSBM. The optimizer assumes that the second pattern removes offers, joins it first, and
  applies the selective pattern (the country) last. The distinct counts cannot express this correlation.
- **BSBM explore Q7** (10,000 products: 0.9x for one file, 1.3x for multiple files). Not investigated.
- **Multiple files (Skewed).** The join orders and the number of processed rows are the same as for one
  file, i.e., the estimates are not the problem. However, `BgpPlanner` repartitions both sides of a
  join as soon as one of them has multiple partitions, even for small inputs. In an experiment that
  collects build sides with less than 131,072 estimated rows instead (not part of the code), the
  optimizer pays off again. The heuristic also profits (7 repetitions, off / on in ms):

  | Benchmark | Current | Collecting small build sides |
  | --- | ---: | ---: |
  | Skewed, 1 file | 148.5 / 117.1 | 141.7 / 111.0 |
  | Skewed, 2 files (11 steps) | 176.1 / 178.8 | 174.0 / 126.8 |
  | Skewed, 2 files (15 steps) | 177.7 / 180.0 | 170.7 / 119.4 |
  | BSBM explore, 10,000 products, 4 files | 169.1 / 201.7 | 125.2 / 136.7 |
  | BSBM BI, 10,000 products, 4 files | 460.4 / 449.3 | 422.6 / 413.2 |

- **Strings (Parquet storage).** There is no estimate for the distinct values. With all values assumed to
  be unique, few plans changed, and BSBM (1000 products) did not become faster: explore 1151 to 1220
  ms, BI 1361 to 1331 ms. Hence, the optimizer is not used without object ids.

### Accuracy of the distinct values

`max(estimate / actual, actual / estimate)` for the objects of each predicate (`distinct-values`
command):

| Dataset | Files | Predicates | Median | p90 | Median if assumed unique | p90 if assumed unique |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| BSBM, 1000 products | 5 | 22 | 8.4 | 244 | 28.2 | 1012 |
| BSBM, 10,000 products | 4 | 36 | 12.3 | 119 | 10.1 | 6987 |
| Skewed | 2 | 12 | 28.8 | 335 | 97.6 | 13,487 |
| DBLP | 2 | 33 | 37.3 | 79 | 1.7 | 4288 |

These are not accurate distinct counts. Predicates with many distinct objects are deliberately
underestimated by up to a factor of 64 (more for mixed pages of small predicates), while those with few
objects, which lead to exploding joins, are mostly within a factor of 4. Merging multiple files hardly
changes the errors. An additional number per predicate would be more accurate, but did not lead to
better plans than the pessimistic estimate in an experiment.

### Sideways information passing

Reading and joining fewer rows does not make the queries faster in the current engine. For LargeBgp,
a plan that reads 1978 rows took 54 ms, the heuristic read 121,619 rows in 41 ms, and the chosen plan
reads 512,258 rows in 11 ms. A join that passes about 110 keys to a scan takes 3 to 5 ms, mostly for
opening the file (pruning with a list of values), while scanning 60,000 rows takes 1 to 2 ms.

- **Cheaper pruning for lists** speeds up the heuristic and the optimizer alike. About half of the
  cost of a list is reading and checking Bloom filters in the Parquet opener of DataFusion. Without
  lists, the heuristic needs 84.3 ms for the skewed benchmark and the optimizer 84.8 ms (135.7 and
  99.0 ms with lists; measured with the former sketches). Hence, the gain on the skewed benchmark is
  mostly the avoided cost of lists.
  `PUSHED_VALUE_COST` would have to be calibrated again. Lists should not simply be disabled, as they
  enable lookups that avoid large scans, which matters for remote stores.
- **Predicate transfer / Yannakakis**: not implemented. It reads all inputs before joining to protect
  against exploding intermediate results. In these benchmarks the scans dominate, and the join order
  already avoids such results. It becomes interesting for cyclic queries or bad estimates, e.g., as a
  Bloom filter pass over the patterns that are scanned completely anyway.
- **Worst-case optimal joins**: not implemented. Only cyclic queries (Triangle) benefit, and they need
  sort orders that are not stored.
