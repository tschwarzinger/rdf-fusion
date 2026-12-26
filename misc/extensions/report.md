# Native extensions for RDF Fusion: feasibility study

Extensions are native libraries that are loaded at startup, as in DuckDB. This report describes what works,
what does not, and what it costs. The code is in [`prototypes/extensions`](../../prototypes/extensions).
It is a separate workspace: no production crate was changed.

**How to read the numbers.** "Measured" numbers come from one machine (4 cores, 15 GB of memory, Linux
x86-64, release profile without LTO). They are medians. An A/A comparison of the same variant differed by at
most 1 % in the sums. Differences below about 3 % in a sum or 10 % for a single query are therefore
noise. Everything that is not measured is marked as *estimated* or *assessed*.

## 1. Summary

**It is feasible.** All ten extension points work as libraries loaded at runtime, and most of them need only a
few general interfaces.

1. **The calls are cheap, but lost optimizations are not.** On BSBM explore with 3.6 million triples, the
   same Parquet storage is **80 to 106 % slower** with the stock `FFI_ExecutionPlan`, as it returns about 31
   times as many rows. A wrapper node in the host that restores the pushdown reduces this to **3 to 6 %**
   (measured).
2. **`datafusion-ffi` alone is not sufficient** for scans, scalar functions with small batches, and plans
   with nodes of RDF Fusion. Version 56 does not change this. The gaps can be closed on our side with an
   additional interface of moderate size.
3. **Two interfaces cover most use cases**: a scan with explicit pushdown (`Scan`), and a rule that
   replaces quad patterns by such scans (`BgpRule`). Views, property tables, geometry indexes,
   nearest neighbours, full-text search, embedded indexes, and the read path of storages use them.
4. **The largest risk is silence.** Four problems that we found while benchmarking produced correct
   results and no error, only slower queries (section 3.5). Extensions need tests that count scanned
   rows and not only tests for results.
5. **Compatibility is the main long-term cost.** All interfaces that use Arrow types or DataFusion
   plans break with each major version of DataFusion and each change of our encodings.

**Recommendation.** Start with four interfaces: functions and aggregates, scan sources, BGP rules, and HTTP handlers. Require the
same major version of RDF Fusion (decision of the maintainers, see section 10; we recommended the exact version). Keep everything else compiled in for now. For filters, use
**option (c)/(d): pass complete filters as Arrow columns when the scan starts**.

| First version | Only when compiled in | Wait for upstream or a refactoring |
| --- | --- | --- |
| Scalar and aggregate functions | Logical rules on entire plans | Physical rules and operators (filter pushdown through foreign nodes) |
| Scan sources with filter, limit, and sort pushdown | Custom physical planner | Custom datatypes (typed families with an id at runtime) |
| BGP rules (views, search, nearest neighbours); web applications and APIs | Writable storage layers | Index tables (snapshot versions and changes in the core) |
| | RDF formats, CLI commands | Embedded indexes (hook of the Parquet writer) |
| | | Object stores (possibly in the `object_store` crate) |

Everything in the last two columns also works at runtime in the prototype, except for RDF formats and
CLI commands, which were only assessed. The reasons for the
placement are maintenance, missing demand, and the refactorings of section 8.

## 2. Extension points

*Effort* is the size of the use case and of the interface in the SDK (lines of code, measured) and an
estimate for a production version: S (days), M (one to two weeks), L (more). *Overhead* compares the same code
compiled in and loaded at runtime (measured, details in section 3).

| # | Extension point | Use case | Status | Mechanism | Effort | Overhead at runtime | Limitations | Rating |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1a | Scalar functions | String similarity | Works | Signature + kernel bound to types, own ABI | 326 + 555 lines, M | 22-65 µs per batch; +9 % for 20k rows | The stock `ForeignScalarUDF` costs 260-420 µs per batch and hides the signature | **Easy** |
| 1b | Aggregates | Median | Works | `FFI_AggregateUDF` + adapter for groups | see 1a, S | +1.7 ms for one group, +0.9 ms (0 %) for 20k groups | No specialized `GroupsAccumulator` in the use case | **Easy** |
| 1c | Datatypes (typed families) | WKT points | Works | Placeholder family, renaming of union fields | 209 + 844 lines, L | 42 µs per batch; +9 % for 20k rows | `FAMILY_ID` is a constant and part of the Arrow type. The host sees `foreign-family-N` | **Possible** |
| 2a | Logical rule, narrow | View of a path | Works | `BgpRule`: quad patterns and filters in, scans out | 318 + 528 lines (with 2b, 3, 5), M | 0-0.4 ms per query | Only BGPs. No cost model: the first matching rule wins | **Easy** |
| 2b | Logical rule, entire plan | The same view | Works | Protobuf + codec linked into both sides | see 2a, L | 0.1-0.7 ms per query | Bound to DataFusion and our plan format. Plans with unknown nodes are skipped | **Possible** |
| 3 | Physical rule | Tracing node above scans | Works | Protobuf with references to host nodes, or opaque proxies | 117 + 518 lines, L | Protobuf +0.3-0.8 ms per query, opaque +0.1-3.7 ms | Both can disconnect dynamic filters (section 3.5) | **Hard** |
| 4 | Extension node and planner | Nearest neighbours, full-text search | Works | No node: a `BgpRule` maps a special predicate to a scan | 322 and 188 lines, S | +0.1-0.3 ms (2-4 %) | Only leaf nodes. Operators with inputs need point 3 | **Easy** (as scan) |
| 5 | Physical planner | Joins in written order | Works | Logical and physical plan as protobuf, `None` = fallback | 157 lines, L | +0.2-0.3 ms per query | `evaluate_query` ignores the planner of the session, so the prototype has its own path | **Hard**, not useful at runtime |
| 6 | Query language | Subset of Cypher | Works | Text -> SPARQL text | 221 lines, S | 0.2 µs per query | Only what SPARQL can express. Otherwise a logical plan as protobuf is needed | **Easy** |
| 7 | Object store | Encryption (ChaCha20) | Works | Own interface with streams of byte buffers | 257 + 738 lines, M | +0.2 ms (12 %) short, +1.4 ms (12 %) scan | Error types and options need a manual mapping | **Possible** |
| 8a | Storage, read-only | HDT-like file with object ids | Works | `QuadStorage` interface, dictionary via `encode`/`decode` | 658 + 660 lines, M | +5 % (no filters) to +15 % on BSBM explore | Filters must be passed as ids, not terms | **Possible** |
| 8b | Storage, writable | The Parquet and in-memory storages of RDF Fusion | Works | The same + transactions as list of changes | 73 lines, L | 3-6 % on BSBM explore with 3.6M triples; +0.3 ms per insert | Large interface that follows each change of the core traits | **Hard** |
| 9 | Metadata in files | Trigram bitmaps in Parquet | Works | `BgpRule` + scan. Written between row groups and footer | 436 lines, M | +0.1 ms (3 %) | No hook in the writer: the prototype rewrites the file. Lost on compaction | **Possible** |
| 10 | Index tables | Property table, geometry table, view | Works | `apply(version, removed, inserted)` + `rebuild` + 2a | 348, 322, 318 + 177 lines, L | +0.2-1 ms per query, none measurable for updates | Snapshots have no version. The wrapper only sees changes of its own process | **Possible** |
| 11a | Validation before commit | `sh:maxCount 1` | Works | Snapshot after the transaction + inserted quads | 81 lines, S | +0.1 ms per commit | The changes are only known by the wrapper for indexes | **Easy** after a refactoring |
| 11b | Other points | - | Assessed | - | - | - | See below | mixed |

Point 11 without a prototype (*assessed* from the code):

| Point | Rating | Reason |
| --- | --- | --- |
| RDF parsers | **Possible** | A parser is a stream of quads, so `Scan` fits. But `RdfFormat` is a closed enum of `oxrdfio`, and content negotiation and the CLI depend on it |
| RDF serializers, result formats | **Possible** | Batches in, bytes out. `QueryResultsFormat` of `sparesults` is closed as well. Little demand: a client can convert |
| Statistics providers | **Possible** | `Scan::statistics` exists. A separate interface needs a cost model that uses more than row counts |
| `SERVICE` handlers | **Hard** | The parser rejects `SERVICE` ("not yet supported in RDF Fusion"). First, the core needs a logical node. Then a handler is a scan with bindings, similar to filters as columns |
| Inference | **Possible** | Backward chaining is a `BgpRule`, but it can only replace patterns by *one* scan and not by unions. Materialization is an index table |
| HTTP endpoints and web applications | **Easy** (first rated as not sensible) | Prototyped with a JSON API and YASGUI, see section 2.6 |
| CLI commands | **Not sensible** | `clap` commands are a static enum. A separate binary is simpler |

### 2.1 General interfaces

Instead of one interface per point, the prototype uses a few shapes:

- **`Scan`** returns Arrow batches and declares statistics, orderings, and which filters it uses. It is used by
  points 4, 7 (indirectly), 8, 9, and 10.
- **`BgpRule`** sees a BGP as text-like patterns and filters without any type of DataFusion. It is used
  by points 2, 4, 9, and 10.
- **`IndexMaintainer`** is the only addition for index tables: how to get from version *n* to *m*.
- **Bytes plus a shared codec** transfer whatever contains plans (2b, 3, 5).

An extension registers all of them through one function: `register_item(interface, name, item)`. Unknown
interfaces are rejected with an error, so an extension can also decide to work without them.

### 2.2 Protobuf or a narrow interface for logical rules

Both variants of point 2 use the same rewrite, so the comparison is direct (measured):

| | Without view | Narrow, compiled in | Narrow, at runtime | Protobuf, at runtime |
| --- | --: | --: | --: | --: |
| Query that matches | 29.3 ms | 2.55 ms | 2.92 ms | 3.29 ms |
| Query that does not match | 0.66 ms | 0.69 ms | 0.68 ms | 0.82 ms |

The time is not decisive. The narrow interface is preferable for other reasons: it does not depend on
DataFusion, the extension cannot create invalid plans, the host keeps the original patterns as a fallback for stale
indexes, and rules of multiple extensions can be combined. The codec works, i.e., the claim
that `BgpNode` and `QuadPatternNode` cannot cross the boundary only applies to the codec of
`datafusion-ffi`.

### 2.3 Index tables

- **Consistency.** Each commit increases a version. A scan of an index is planned for the version of the
  snapshot. If the index has another version, it refuses, and the host uses the original patterns. A
  search with a special predicate has no such fallback and fails with an error, as an empty
  result would be wrong (tested).
- **Maintenance.** `apply` receives the removed and the inserted quads. If it returns `false`, or if the
  changes are no longer available, the host rebuilds the index. Updates are either part of the commit or
  triggered manually (tested).
- **Costs** (measured, 120k quads). Inserting one quad takes 0.1 ms without an index and 0.4 ms with a
  storage in a library. With the property table it takes 41-43 ms and with a view that is always rebuilt 128 ms,
  in both variants. The prototype copies the tables, so this shows the need for real incremental
  structures and not a cost of the boundary.
- **Independence of Delta.** The interface only knows version numbers and two streams. Delta Lake can
  provide both (table version, change data or `add`/`remove` actions), but this was not
  implemented.
- **Choice of an index.** There is no cost model. The first rule that matches wins, and the rules decide by
  themselves. This is sufficient for one index per pattern. *Two overlapping indexes need estimates in
  `BgpReplacement`.*
- **Benefit** (measured). Property table: 89.5 -> 17.3 ms for a star over 20k subjects. View: 29.3 -> 2.9 ms.
  Geometry table: 13.9 -> 1.6 ms.

### 2.4 Embedded indexes

The trigram bitmaps reduce a `CONTAINS` query on 200k quads from 26.6 to 3.0 ms (measured at runtime; the
file was rewritten with other writer settings, so a part of the difference may have other
causes). Unknown metadata is ignored by all other readers. A missing index only means that the row groups are
read (tested). Two details matter:

- The size of each file is stored in `dataset.ttl` and in the `add` actions of Delta. An index can therefore
  not be added after the commit. We need a hook in the writer.
- Compaction rewrites the files with the writer of the host, so the index is lost without the hook (tested).

### 2.5 Object stores

| Measured (200k quads) | Compiled in | At runtime |
| --- | --: | --: |
| Storage does its own I/O, short / scan | 1.42 / 11.57 ms | 1.54 / 12.15 ms |
| Storage uses the object store of the host, short / scan | 1.39 / 11.54 ms | 1.52 / 12.37 ms |
| The same with the encrypting object store, short / scan | 1.48 / 11.74 ms | 1.66 / 13.11 ms |

Both ways work, and the difference is small for local files. I/O via the host has two advantages: credentials
and caches stay in one place. Own I/O avoids the interface. The library must then configure its object stores
itself, which went wrong at first (section 3.5).

### 2.6 Web applications and APIs

An extension registers a handler for HTTP requests (`http/1`). The host serves it at `/extensions/<name>/`:

```rust
trait HttpHandler {
    async fn handle(&self, request: Request, host: Arc<dyn HttpClient>) -> Result<Response>;
}
trait HttpClient { // Provided by the host
    async fn send(&self, request: Request) -> Result<Response>;
}
```

`HttpClient` calls the existing HTTP API of RDF Fusion without a network connection. An extension runs a query by sending it to
`/repositories/default/query`, so the same types are used in both directions and no further interface for queries or
results is required. The types come from the `http` crate, and bodies are streamed without copying the data.

Two extensions use it: `statistics` (a JSON API and an export, `usecases/src/web.rs`) and `yasgui` (`outside/yasgui`).
The latter embeds the unmodified npm package `@zazuko/yasgui` 4.6.2, which `npm ci` downloads with a fixed hash.

Tested: queries by an extension, streaming and cancellation in both directions, panics (status 500, the server continues),
and invalid and duplicate names. `outside/yasgui/tests/browser.js` runs a query and completes keywords in Chromium, and
checks that the page contacts no other server. Not measured: the latency per request.

- **Size.** The YASGUI extension has 1.6 MB, of which 1.07 MB are YASGUI (measured). It only uses the new crate `core`,
  the part of the SDK without DataFusion. This confirms the split that section 3.2 proposes.
- **Compatibility.** No type of DataFusion or Arrow crosses the boundary, so only the ABI version and the platform must
  match. Such an extension survives an update of DataFusion. It does depend on the HTTP API of RDF Fusion.
- **Routes.** Extensions can neither open a port nor replace a route of RDF Fusion. Logging, CORS, TLS, and a later
  authentication of the host can therefore apply to them.
- **Privacy.** By default, YASGUI sends the typed text to Linked Open Vocabularies to complete it. This is disabled. Only keywords are
  completed, for which the page uses the grammar of the editor and sends no request. In addition, a content security
  policy blocks connections to other servers. This also means that the page cannot query other SPARQL endpoints.
- **Permissions.** An extension may call the entire HTTP API, including `POST /repositories/default/data`. This is
  intended: extensions are trusted and control the entire process anyway (section 6).

Open points:

- **Users.** If the host gets users, the client should act with the permissions of the user who sent the request. This protects
  the data from users and not from the extension. As the client is passed with each request, this needs no change
  of the interface.
- **Completions** with the terms of the dataset. A first version scanned all matching triples for each request, which is only
  acceptable for small datasets, and was removed.
- `npm audit` reports a denial of service in `decode-uri-component`, a dependency of YASGUI, without a fixed version. It
  affects the browser and not the server.

A separate web server remains the better choice for applications with their own users or state. The extension
is better for tools that belong to the database, as there is nothing else to install and operate.

## 3. Overhead

All numbers in this section are measured unless marked otherwise.

### 3.1 No extension loaded

An engine of the prototype without loaded libraries is as fast as the plain store: 231.7 vs. 230.9 ms for the sum of
the BSBM explore templates (**+0.3 %**, single templates between -2.0 and +2.0 %, 15 repetitions of 5 queries).
This is within the noise. It is also expected, as extensions only add entries to lists that are otherwise empty.

### 3.2 Fixed cost

| What | Stock `datafusion-ffi` | SDK |
| --- | --: | --: |
| Loading a library for the first time | - | 4-6 ms |
| Creating a further engine with a loaded library | - | 0.1-1.6 ms |
| Planning a BSBM explore query (mean of 11 templates) | +2.0 ms | +0.35 ms |
| Starting a scan without rows | 219 µs | 13 µs |
| Starting a scan that returns one row | 280 µs | 35 µs |

The libraries of the prototype have 182 to 191 MB, or 130 MB without symbols. This is **not** the price of
DataFusion, but of our SDK (measured, stripped, Linux x86-64):

| Library | Size |
| --- | --: |
| `ext-functions` with the SDK of the prototype | 130 MB |
| The same code with LTO, one codegen unit, and `opt-level = "s"` | 47 MB |
| `datafusion-ffi`: a scalar function, an aggregate, and an execution plan \* | 10.1 MB |
| `datafusion-ffi`: a scalar function, and `TypedFamilyEncoding` of RDF Fusion \* | 5.7 MB |
| `datafusion-ffi`: a scalar function \* | 5.2 MB |
| `datafusion-expr` without FFI: a scalar function \* | 3.7 MB (6.3 MB without LTO) |
| Only `arrow-array` and the C data interface, in Rust \* | 0.8 MB (1.3 MB without LTO) |

\* Minimal libraries with LTO and `opt-level = "s"`, built only for their size. They were not loaded.

The library with LTO was loaded, and its functions work. Linking it took about 8 minutes.

The linker removes unused code, and LTO does so more thoroughly. This is the "tree shaking" of Rust. It cannot remove what is
reachable, and our SDK makes everything reachable: `PlanContext::new` and the registration of storages build a `SessionState`,
which contains the SQL parser, all default functions, all file formats, and the planner. It does so for each
extension, even for one with a single function. The SDK should therefore have a Cargo feature per interface (`functions`,
`scan`, `storage`, etc.), and only `storage` may use a `SessionState`. We estimate 5 to 10 MB for functions and 10 to 20 MB for scans.

An own interface instead of `datafusion-ffi` saves at most about 5 MB per library. This alone does not justify
it. The better reason for own structs is speed and pushdown (sections 3.3 and 4), and they can use the same
Arrow types.

### 3.3 Cost per call, batch, and row

Scalar functions, additional time per call compared with the same function compiled in:

| Function | Batch size | Compiled in | `ForeignScalarUDF` | Bound kernel (SDK) |
| --- | --: | --: | --: | --: |
| `identity` (one argument) | 1 | 0.25 µs | +266 µs | +22 µs |
| | 8192 | 0.25 µs | +261 µs | +21 µs |
| `similarity` (column and constant) | 1 | 16 µs | +397 µs | +61 µs |
| | 8192 | 1,888 µs | +342 µs (18 %) | within the noise |
| `distance` (two columns) | 1 | 16 µs | +352 µs | +42 µs |
| | 8192 | 333 µs | +364 µs (109 %) | +28 µs (8 %) |

The cost does not depend on the number of rows for sizes of 1, 8, 64, 512, 2048, and 8192. Arrow buffers are not
copied, so the cost **per row is zero**, except for `ForeignScalarUDF`, which expands constants to arrays. The kernel is
fast because types and configuration are transferred once per function and not once per call.

Streams of plain terms (100,000 rows, additional time per batch):

| Batch size | `FFI_ExecutionPlan` | Wrapper (SDK) | Wrapper per row (computed) |
| --: | --: | --: | --: |
| 8 | 57 µs | 30 µs | 3.7 µs |
| 64 | 49 µs | 25 µs | 0.4 µs |
| 512 | 52 µs | 18 µs | 0.04 µs |
| 2048, 8192 | below the noise | below the noise | - |

The wrapper transfers the schema once, the stock stream with each batch.

### 3.4 Short and analytical queries

| | Compiled in | Stock FFI | Wrapper, filters as columns |
| --- | --: | --: | --: |
| Explore, 350k triples (sum of 11 templates) | 211 ms | 263 ms (+24 %) | 221 ms (+5 %) |
| Explore, 3.6M triples | 395 ms | 710 ms (+80 %) | 409 ms (+4 %) |
| BI, 350k triples (sum of 8 templates) | 296 ms | 269 ms (-9 %) | 300 ms (+1 %) |
| BI, 3.6M triples | 969 ms | 861 ms (-11 %) | 968 ms (0 %) |

**The results for BI are surprising.** The stock interface is *faster* than the storage compiled in, because
it ignores the dynamic filters. This is a property of RDF Fusion and not of extensions, see section 3.7.

### 3.5 Lost optimizations

This is where the time is lost, not in the calls. All of these problems returned correct results without any warning. The
percentages are relative to the storage that is compiled in:

| Lost | Effect | Before | After | Who can fix it |
| --- | --- | --: | --: | --- |
| **Filter pushdown** in `FFI_ExecutionPlan` | Explore, 3.6M triples | +80 to 106 % | +3 to 6 % | We (wrapper), or upstream |
| **"This filter is dynamic"**: our scans ignore filters with functions such as `struct(a, b) IN ...`, unless they are dynamic. A complete filter looked static after the transfer | Explore, 3.6M triples | +42 % | +6 % | We (one flag) |
| **Defaults of the host**: the library created a plain `RuntimeEnv` without our object store for local files, and statistics were decoded on each access | Explore, 350k triples | +32 % | +10 % | We |
| **Batches of groups**: without a `GroupsAccumulator`, the library is called for each group | Median, 20k groups | +1,592 ms | +1 ms | We (adapter), or upstream |
| **Identity of filters**: a protobuf round trip creates a new join with a new filter, but the scan keeps the old one | Physical rule, short query | +11.0 ms | +0.3 ms | We (order of the rules) |
| **Filters through proxies**: an opaque node between join and scan blocks filters | Physical rule, short query | +11.8 ms | +1.5 ms | We (order of the rules), or upstream |
| **Empty union children**: a typed family array transfers all families | `identity`, per call | +71 µs | +22 µs | We |
| **Statistics** (switched off for the comparison) | Explore, 3.6M triples | +15 % | +4 % | Is part of `Scan` |
| **Hash tables of large joins** as a filter | Rows, explore, 3.6M triples | - | 372k instead of 102k | Upstream. Only the range survives |

The row "defaults" was measured with 3 to 4 queries per template and before the order of the variants was
rotated, so it is less precise than the others. Statistics do not always help: without them, BI on 3.6M triples is 10 % faster,
as another join order is chosen.

Downcasts are lost for all foreign nodes. The rules of RDF Fusion that use them (e.g., switching the quad table)
therefore run inside the extension, where they still work, because the scan of the library is a normal
`ParquetQuadScanExec` there.

**Object ids** (HDT-like storage, explore, 350k triples): 58.4 ms compiled in, 97.7 ms with the stock interface
(+67 %, mostly planning), 61.1 ms with the wrapper without filters (+5 %), and 66.7 ms with filters
(+14 %). The storage is in memory, so transferring filters costs more than it saves here. Object ids cross the
boundary without conversion, but the dictionary belongs to the storage: each `encode` and `decode` is a call per
batch.

### 3.6 Use cases

| Use case (20k persons, 120k quads) | Without [ms] | Compiled in [ms] | At runtime [ms] | Overhead |
| --- | --: | --: | --: | --: |
| Similarity on 20k rows | - | 12.99 | 14.15 | +1.17 ms (9 %) |
| Median, one group | - | 6.95 | 8.62 | +1.67 ms (24 %) |
| Median, 20k groups | - | 286.50 | 287.37 | +0.87 ms (0 %) |
| Distance on 20k rows | - | 12.79 | 13.88 | +1.09 ms (9 %) |
| Geometry index | - | 0.63 | 1.60 | +0.96 ms (151 %) |
| Property table, all rows | 89.52 | 17.01 | 17.27 | +0.26 ms (2 %) |
| Property table, lookup | 1.18 | 0.89 | 1.11 | +0.22 ms (25 %) |
| Nearest neighbours | - | 5.07 | 5.16 | +0.09 ms (2 %) |
| Full-text search | - | 6.98 | 7.22 | +0.25 ms (4 %) |
| View | 29.25 | 2.55 | 2.92 | +0.37 ms (15 %) |
| Physical rule, protobuf, short / join | 0.66 / 29.66 | 0.69 / 29.51 | 0.98 / 30.29 | +0.29 / +0.78 ms |
| Physical rule, opaque, short / join | 0.77 / 30.69 | 0.76 / 30.65 | 2.24 / 34.34 | +1.48 / +3.69 ms |
| Physical planner, short / fallback | 0.70 / 1.14 | 0.80 / 1.50 | 0.98 / 1.76 | +0.18 / +0.26 ms |
| In-memory storage, short / join | 0.73 / 31.05 | 0.72 / 31.40 | 1.16 / 34.28 | +0.43 / +2.88 ms |
| Query language (translation only) | - | 0.0033 | 0.0035 | +0.0002 ms |

In absolute terms, most use cases cost 0.1 to 1.7 ms per query. The relative overhead is only high for queries
that take about one millisecond.

### 3.7 Why dynamic filters slow down BI queries

This does not involve extensions. All numbers are measured on BSBM with 10,000 products and the storage compiled in.

In BI query 8, dynamic filters reduce the scanned rows from 1.6M to 0.34M, but increase the time from 115 to 172 ms.
The bytes read are identical, so no page is skipped. The scans became 81 ms slower in total (185 instead of 104 ms):

- 37 ms are the evaluation of the filter: hashing each key and looking it up in the hash table of the join.
- About 44 ms are the remaining decoding. We assume that decoding the key separately and copying the selected rows is slower
  than decoding everything, but did not confirm this.
- The joins save less, as they have to look up fewer rows, but this is their cheapest part.

The loss is the same with one partition (53 ms) and four (about 50 ms). Each large scan of this query has a single
partition, so the additional work is sequential, while the join above runs in parallel.

All affected scans have a **large build side**. DataFusion then passes `hash_lookup` instead of an `IN` list. It matches
20 % of the rows here. We compared two rules for the scan, which still use all filters to skip pages:

| Evaluate dynamic filters per row | BI (8 templates) | Explore (11 templates) |
| --- | --: | --: |
| Always (current) | 865-887 ms | 310-316 ms |
| Never | 794 ms (-8 %) | 479 ms (**+55 %**) |
| Only without `hash_lookup` | 810-824 ms (**-7 to -8 %**) | no difference beyond noise |
| No dynamic filters at all | 728 ms (-16 %) | 541 ms (+75 %) |

With the third rule, the first run of explore showed +6 %, caused by templates 7 and 8, although they read the same rows.
Three further runs of these templates, alternating between the variants, differed by at most about 5 % in both
directions. We consider this noise. BI template 3 is 7 to 15 % slower with this rule, all others are equal or faster.

**Recommendation:** evaluate a dynamic filter per row only if it is an `IN` list, and decide this when the filter is
complete, as the quad table switch does. `scan.rs` always enables the evaluation at the moment (`with_pushdown_filters(true)` in
`scan_builder.rs`), which also overrides the option of DataFusion. The experiment is in
[`prune-large-filters.patch`](prune-large-filters.patch). The remaining gap to 728 ms is mostly template 4 and template 6
and was not investigated. A rule based on the measured selectivity would be more precise, but is more complex.

## 4. Filter pushdown into foreign scans

### 4.1 Confirmation

`ForeignExecutionPlan` uses the defaults of `gather_filters_for_pushdown` and `handle_child_pushdown_result`, so
the filters stop at the proxy. As a consequence, the hash join does not even compute its dynamic filter, as it finds
no consumer. On BSBM explore with 3.6M triples, the same scan returns 3.18M instead of 0.10M rows and reads 61.8
instead of 24.8 MB (measured). The effect grows with the size of the data: +24 % for 350k triples, +80 to 106 % for 3.6M.

### 4.2 Workarounds

A local node, `ExtensionScanExec`, wraps the foreign scan. It takes part in the pushdown, keeps the filters, and
gives them to the extension. Results for BSBM explore, 3.6M triples, 3 queries per template, 5 repetitions
(measured):

| Variant | Runtime | vs. compiled in | Rows | MB read | Complexity for authors | Upstream? |
| --- | --: | --: | --: | --: | --- | --- |
| Compiled in | 394.5 ms | - | 0.10M | 24.8 | - | - |
| Compiled in, repeated (noise) | 391.8 ms | -1 % | 0.10M | 24.8 | - | - |
| Stock `FFI_ExecutionPlan` | 709.9 ms | +80 % | 3.18M | 61.8 | None | Exists |
| Wrapper without filters | 663.6 ms | +68 % | 3.18M | 61.8 | None | - |
| (b) Host filters the batches | 658.2 ms | +67 % | 3.16M | 61.3 | None | Not needed, a node of the host |
| (a) Live, protobuf | 412.6 ms | +5 % | 0.37M | 24.8 | High: codec, proto of the same version, generations | Yes, as an extension of `FFI_PhysicalExpr` |
| (c) Live, Arrow columns | 409.5 ms | +4 % | 0.37M | 24.8 | Medium: columns are simple, generations are not | Possible, but only covers filters on columns |
| (d) Late, protobuf | 410.7 ms | +4 % | 0.37M | 24.8 | Medium: codec, no updates | Yes |
| **(d) Late, Arrow columns** | **409.0 ms** | **+4 %** | 0.37M | 24.8 | **Low: a list of values and a range per column** | Possible |

- **"Late"** is the simpler option that the task asks for. The host creates the foreign scan when the first partition is
  polled and not during planning. A hash join completes its filter before it polls the probe side, so the values are known
  at this time. No change of the plan is needed.
- **Live updates have no benefit for joins.** In all tests with hash joins, the extension never fetched a second
  snapshot, as the first one was already complete. Only TopK changes its filter during the scan, and these
  filters cannot be used by our scans, because `ORDER BY` in SPARQL sorts by the result of a function.
- The variants (a), (c), and (d) differ by less than the noise.
- The remaining difference in rows (0.37M vs. 0.10M) comes from joins with a large build side. They use their hash table as
  a filter, which cannot leave the host. The amount of data read is the same.
- The baseline (b) hardly helps on this dataset. It removes rows before the join, but the join would do the same.
  It is still a useful fallback if an extension wants exact filters.

### 4.3 Cost of the filters

| Values in the list | Type | Protobuf: size, export + import | Arrow: size, export + import |
| --: | --- | --: | --: |
| 10 | terms | 0.5 kB, 14 µs | 0.7 kB, 9 µs |
| 150 (default limit of DataFusion) | terms | 7 kB, 125 µs | 7 kB, 76 µs |
| 150 | object ids | 0.9 kB, 85 µs | 0.8 kB, 48 µs |
| 10,000 | terms | 479 kB, 16.0 ms | 459 kB, 7.8 ms |
| 10,000 | object ids | 70 kB, 10.6 ms | 40 kB, 4.7 ms |
| 100,000 | terms | 4.9 MB, 221 ms | 4.7 MB, 93 ms |
| 100,000 | object ids | 0.8 MB, 110 ms | 0.4 MB, 39 ms |

Arrow is 1.6 to 2.8 times as fast. Most of its import time is spent on converting the array into an `InListExpr` for our
own scan. An extension that uses the array directly, e.g., for a lookup, saves this part. Checking whether a
filter has changed takes 0.2 µs, so it can be done for each batch.

### 4.4 Waiting, deadlocks, and runtimes

- `wait_complete` is a future across the boundary. Completing the filter in the host wakes up the waiting
  scan on the runtime of the extension (tested with a multi-threaded host). Timers of the extension also wake up a host with a
  single thread (tested).
- **A scan must never wait without a limit.** A hash join only completes its filter if someone polls the build side, and
  an operator such as TopK completes its filter after it has read the scan. Waiting for it is a deadlock. The test
  `waiting_for_a_filter_that_is_never_complete` shows that a timeout resolves it. The late variant avoids the problem, as the
  host never waits and only takes what is known.
- Opaque `FFI_PhysicalExpr` proxies can be evaluated, but not analyzed. They cannot prune row groups and cannot choose a
  quad table.

### 4.5 Correctness

A filter is a hint: the operator that created it still evaluates its condition. The scan returns one of three
answers for each filter: `Exact`, `Pruning`, or `Unsupported`. Only `Exact` removes the filter from the host, and
dynamic filters are never removed. `host/tests/pushdown.rs` compares 14 queries with the in-memory
store for all modes, with and without partitioned joins, limits, and orderings. They cover outer joins, anti joins (`MINUS`,
`NOT EXISTS`), joins on unbound variables, empty build sides, and joins on two columns. The
test also checks that the wrapper scans exactly as many rows as the storage compiled in, unless the
filter is a hash table.

The wrapper refuses new filters as soon as it has a limit, as the filter would otherwise change which rows are returned.

### 4.6 Limits and orderings

The same wrapper implements `with_fetch` and `try_pushdown_sort`. For `SELECT * { ?s ?p ?o } LIMIT 10` on 3.6M triples
(measured): 2.1 ms compiled in, 3.4 ms with the stock interface, 2.1 ms with the wrapper, and 2.7 ms with the wrapper
without the limit. The scan returns 20 instead of 28,672 rows. There is no effect on BSBM, since no limit
reaches a scan there. For orderings, the pushdown is tested for correctness, but we found no SPARQL query that benefits:
`ORDER BY` sorts by a function, and merge joins already use the declared orderings.

### 4.7 datafusion-ffi 56 and recommendation

Version 56.0.0 adds the required ordering and distribution, `maintains_input_order`, and
fixes for downcasts and equality. It does **not** forward filters, limits, or orderings (checked in the source). The
workaround is therefore needed for the foreseeable future.

**We recommend (d) late with Arrow columns.** It is as fast as the other variants, has the smallest interface, avoids
deadlocks by design, does not depend on a protobuf version, and is the only variant that an extension in C could implement.
Live updates can be added later as an optional handle, if a source of changing filters becomes relevant. Upstream,
we would propose the more general variant with `FFI_PhysicalExpr` and snapshots (draft 1 in section 9).

## 5. Compatibility rules

An extension exports one symbol, `rdf_fusion_extension_entry`, which returns a `#[repr(C)]` manifest.
The first fields never change, so every host can read the manifest of every extension and report a
clear error. New fields are only appended (`struct_size`). Each interface has its own name and version
(e.g., `rdf-fusion.scan-source/1`), so a change of one interface does not break the others.

### 5.1 Rules

| Property | Stable tier (C) | DataFusion tier (Rust) | `--exact` | Reason | Test |
| --- | :-: | :-: | :-: | --- | --- |
| Extension ABI version | equal | equal | equal | Layout of the manifest and our structs | yes |
| Size of the manifest | at least | at least | at least | Fields that the host reads must exist | yes |
| Target platform | equal | equal | equal | Mostly redundant, as the linker rejects the file; useful for musl/gnu | yes |
| DataFusion major version | - | equal | equal | Structs of `datafusion-ffi`, protobuf of plans and filters | yes |
| Arrow major version | - | equal | equal | Types of the schemas, C data interface | yes |
| Plan format | - | equal | equal | Our protobuf messages for `BgpNode`, `QuadPatternNode`, etc. | yes |
| Encodings | - | equal | equal | Hash of the Arrow types of plain terms, strings, object ids, and typed families | yes |
| RDF Fusion version | - | - | equal | Everything that the other rules forget | yes |
| Compiler version | - | - | equal | Only needed if Rust types cross the boundary, which our interfaces avoid | yes |

"Test" means that `host/tests/compatibility.rs` loads a real library with a wrong value and checks the
error. The errors list all mismatches at once, for example:

```text
The extension 'faulty' (target/debug/libext_faulty.so) is not compatible with this version of RDF Fusion (0.4.0-dev):
- DataFusion version: the extension uses '54', but '55' is required
Install a build of the extension for this version.
```

What was verified beyond the fields of the manifest:

- **Compiler.** A library built with rustc 1.94.0 passes the tests for functions, indexes, and storage in
  a host built with rustc 1.100.1. Both use the same DataFusion version. The compiler version is
  therefore no part of the default rules. This is evidence and not a proof: all structs are `repr(C)` or
  come from `stabby`, whose layouts are defined by the crate and not by the compiler.
- **DataFusion minor versions.** The source of `datafusion-ffi` 55.0.0, 55.1.0, 55.2.0, and 55.3.0 has no
  difference in any `#[repr(C)]` struct. We compared the code, but did not mix the versions at runtime.
  The crate itself checks only the major version.
- **C.** An extension of 100 lines of C without any Rust works (`outside/c`).

Changing the encodings is common for RDF Fusion at the moment. Each change breaks all extensions of the
DataFusion tier, which is correct, as they would misinterpret arrays.

### 5.2 Stored data

| Situation | Behavior in the prototype | Rule |
| --- | --- | --- |
| Index in Parquet metadata, extension missing | The metadata is ignored, results are correct (tested) | Embedded indexes must be optional and never the only copy of the data |
| Index in Parquet metadata with another version | Ignored, as the version is part of the key (tested) | Each format has a versioned key |
| Compaction by a writer without the extension | The index is lost, the file is scanned (tested) | An index may be missing for any file |
| Index table, extension missing | The table is not used, queries use the quads | Index tables are caches and can be dropped |
| Index table with another version | Built again on startup, as the prototype does not persist them | Persisted indexes must store the version of the extension and of the quads |
| Storage or object store missing | The engine does not start, the error names the missing storage (tested) | Never fall back to other storage |
| Function missing | The query fails: the function is unknown | As in SPARQL without the extension |
| Function in a view or index of stored data | Not covered | The name and version of the extension must be stored with the view |
| Typed family missing | Literals are stored with their lexical form and datatype and are thus unaffected | Never persist arrays in the typed family encoding |

The last point is important. Typed families exist only during query evaluation. Hence, a missing datatype
extension never makes stored data unreadable.

### 5.3 Comparison with DuckDB

We checked the source of DuckDB 2.0.1 (`extension.cpp`, `extension_load.cpp`, and `settings.json`).

| | DuckDB | Prototype | Same RDF Fusion version required |
| --- | --- | --- | --- |
| Interfaces | C++ (`CPP`) and a C struct of function pointers (`C_STRUCT`) | C structs, `datafusion-ffi`, own `repr(C)` structs | Rust types could cross directly with the same compiler |
| Version rule | `CPP` and `C_STRUCT_UNSTABLE`: exactly the same DuckDB version. `C_STRUCT`: same major version of the C API, not newer than the host | See 5.1 | Trivial |
| Metadata | Footer of the file, **checked before the library is loaded** | Symbol, checked after loading | Either |
| Signature | SHA-256 and RSA, checked before loading. `allow_unsigned_extensions` can only be set at startup | None | Either |
| Loading | SQL (`INSTALL`, `LOAD`) and automatic | CLI, environment, and Rust API only | Either |
| Unloading | Never | Never | Never |
| Builds per release | One per extension, version, and platform; C extensions survive releases | One per major version of DataFusion and per encoding change | One per release and platform |

Two lessons:

1. DuckDB has the same split as our two tiers. The powerful interface requires exactly the same version,
   and only a small C interface is stable.
2. The metadata should be readable without executing the library. `dlopen` runs constructors before any
   check. A footer or a file next to the library also allows verifying a signature first. The prototype
   does not do this, but the first version should.

**The simpler option.** Requiring exactly the same version is implemented as `--exact`. It costs one
comparison and removes a class of errors that the other rules can miss, such as a changed meaning of a
field. As RDF Fusion is experimental and has no stable encodings, we recommended this rule for the
DataFusion tier *for now*. The maintainers prefer the same major version, see section 10 for what this requires. The more permissive rules should become the default when the encodings and
the plan format have not changed for a few releases. This does not mean that Rust types may cross the
boundary: Rust does not guarantee the layout of types between two compilations, even with the same
compiler.

### 5.4 Runtime behavior across libraries

Every library contains its own copy of Tokio, Arrow, DataFusion, `tracing`, and the standard library.

| Topic | Behavior | Evidence |
| --- | --- | --- |
| Tokio runtime | `Handle::current()` of the extension does not see the runtime of the host and would panic. The SDK creates one runtime per library on first use and enters it on each poll. Timers and `spawn_blocking` work, and wakeups reach a multi-threaded and a single-threaded host. Costs: threads are not shared, so CPU-heavy tasks oversubscribe the cores. Streams run on the threads of the host, only spawned tasks use the additional runtime | tested |
| Tokio cooperative budget | A thread-local of each copy. The host wraps foreign scans in `CooperativeExec` | by design |
| Thread-locals | Separate per library. Spans, budgets, and task-locals do not cross | tested for `tracing` |
| Allocator | Each library frees its own memory via release callbacks. Different allocators are therefore fine. The prototype never passes ownership of a `Vec` or `String` of `std` | by design, both used the system allocator |
| Panics | The functions of `datafusion-ffi` are `extern "C"` without `catch_unwind`, so a panic **aborts the process** (tested). All functions of the SDK catch panics and return an error that affects only the query (tested for functions, rules, planning, and streams). `panic = "abort"` in the extension disables this | tested |
| Errors | Become strings in `datafusion-ffi`, so the host cannot match on a variant. The SDK additionally transfers a kind (`NotImplemented`, `ResourcesExhausted`, panic, other). The object store interface has more kinds, as callers depend on `NotFound` and `Precondition` | tested |
| Cancellation | Dropping the stream in the host drops the stream of the extension. A blocking loop cannot be cancelled, as in the host | tested |
| Memory limit | `FFI_TaskContext` creates a new `RuntimeEnv`, so the limit of the host is lost. The SDK forwards the memory pool. Allocations that are not registered are not counted, as in the host | tested |
| Object stores and caches | Lost with `FFI_TaskContext`. The SDK provides the object stores of the host. The block cache is not shared if the extension does its own I/O | tested |
| Defaults and settings | A library that creates its own `RuntimeEnv` silently uses the defaults of DataFusion and not those of RDF Fusion (section 3.5). The SDK now sets the object store for local files, but this has to be repeated for each new default | measured |
| Tracing | The global subscriber of the host is not visible: events are silently lost. The SDK provides a log function of the host. Spans are not connected | tested |
| Static state | Each library has its own. `OnceLock` caches, metrics registries, and atomic id generators exist twice. The latter caused no conflict, as expression ids are created by the host | by design |

**Windows and macOS** (not tested, only assessed):

- *Windows*: `cdylib` produces a `.dll`, and `libloading` uses `LoadLibraryExW`. Dependencies next to the
  library are not found without additional flags. Each DLL has its own CRT heap if the CRT is linked
  statically, so freeing memory in the library that allocated it is mandatory and not only good style.
  Debug and release CRTs must not be mixed. A loaded file is locked, so an upgrade requires a restart.
- *macOS*: `.dylib`, separate builds for `aarch64` and `x86_64`. The hardened runtime rejects libraries
  that are signed by another team, unless the host has the entitlement
  `com.apple.security.cs.disable-library-validation`. Downloaded files are subject to Gatekeeper.
  Two-level namespaces avoid conflicts between symbols.
- *Linux*: libraries are opened with `RTLD_LOCAL`, so the duplicate symbols of DataFusion do not
  conflict. A library must be built against a glibc that is not newer than the one of the host. A
  statically linked musl binary cannot load libraries at all.
- *WebAssembly* is excluded. `wasm32-unknown-unknown` has no dynamic linking. Extensions for wasm must be
  compiled in, which works with the same registrar.

## 6. Trust and signing

A loaded extension can do everything the process can do. Neither a manifest nor a signature changes this.
Checks of versions are for reliability and not for security.

**Decision of the maintainers:** extensions must be trusted and have full control of the system. The interfaces therefore do not
restrict what an extension may do (e.g., by permissions or read-only access), as such a restriction could be bypassed
and would only suggest a safety that does not exist. The rules below are about selecting the right extension.

1. Only the administrator selects extensions: by CLI flag, configuration, or Rust API. There is no way via
   SPARQL, HTTP, or the content of a dataset. In particular, a dataset must never name a library to load. It
   may only name an extension that it needs.
2. Extensions are loaded once at startup. There is no `INSTALL`, no download, and no automatic loading.
3. Paths should be absolute. A bare file name makes the dynamic linker search in directories that the
   administrator may not have in mind. *(The prototype does not reject them.)*
4. The file and its directory must not be writable for other users. The host should warn otherwise.
5. Signatures are optional and detached (`<library>.sig`), over the hash of the file. They are checked
   *before* `dlopen` against keys in the configuration. The host reads the file once and loads exactly the
   checked bytes (e.g., via `memfd` on Linux), as the file could be replaced in between.
6. With a configured key, unsigned extensions are rejected. The setting can only be changed at startup.
7. The CLI and the log list each loaded extension with its version, path, and hash.
8. Extensions that are not trusted need another process or WebAssembly. Both are possible for scan sources,
   as the interface consists of plain messages and Arrow streams, but they are not part of this study.

## 7. Proposed stable interface for the first version

The maintainers decided against a public C interface (section 10). `text-function/1` is therefore no part of the first version
anymore, although the prototype still contains it.

The first version consists of the manifest, one registration callback, and **four** interfaces. All
other extension points can be added later under new names, without breaking existing extensions.

```c
/* Frozen. The complete header is prototypes/extensions/outside/c/rdf_fusion_extension.h. */
const rf_manifest *rdf_fusion_extension_entry(void);

typedef struct {
  uint32_t struct_size, abi_version;
  void *context;
  uint32_t (*register_item)(void *context, rf_str interface, rf_str name, const void *item);
  uint32_t (*service)(void *context, rf_str interface, void *out);
  void (*error)(void *context, rf_str message);
} rf_host;
```

| Interface | Tier | Content |
| --- | --- | --- |
| `scalar-function/1`, `aggregate-function/1` | DataFusion | Functions on typed families with a signature |
| `scan-source/1` | DataFusion | `plan(request) -> Scan`, `Scan::bind(filters, limit, sort)`, `BoundScan::execute` |
| `bgp-rule/1` | DataFusion | BGP view -> replacements of patterns by scans |
| `http/1` | stable | HTTP request -> response, with a client for the HTTP API of the host |

In Rust, the two interfaces for scans are:

```rust
trait ScanSource {
    async fn plan(&self, request: ScanRequest) -> Result<Option<Arc<dyn Scan>>>;
}

trait Scan {
    fn description(&self) -> String;
    fn schema(&self) -> SchemaRef;
    // All other methods have a default, which costs performance but no correctness:
    fn num_partitions(&self) -> usize;
    fn orderings(&self) -> Vec<Vec<SortKey>>;
    fn statistics(&self) -> Result<Statistics>;
    fn filter_support(&self, filter: &Arc<dyn PhysicalExpr>) -> FilterSupport;
    fn supports_sort(&self, sort: &[SortKey]) -> bool;
    async fn bind(&self, pushdown: Pushdown) -> Result<Arc<dyn BoundScan>>;
}

trait BoundScan {
    fn execute(&self, partition: usize) -> Result<SendableRecordBatchStream>;
    fn metrics(&self) -> Vec<(String, u64)>;
}

trait BgpRule {
    fn rewrite(&self, bgp: &BgpView) -> Result<Vec<BgpReplacement>>;
}
```

`Scan` and `BgpRule` are the general interfaces that the task asks for. Together, they cover views,
property tables, geometry indexes, nearest neighbours, full-text search, embedded indexes, and the read
path of storage layers. An extension does not need to know the logical plan, the physical plan, or
the join order.

## 8. Refactorings of the core

Listed by the benefit for extensions. None of them is part of the production code yet.

| # | Refactoring | Needed for | Workaround in the prototype |
| --- | --- | --- | --- |
| 1 | `QuadStorageSnapshot::version() -> Option<u64>` and `QuadStorage::changes(from, to)` | Indexes, with multiple writers | `VersionedStorage` wraps the storage and only sees changes of its own process |
| 2 | Public type-erased typed family with an id at runtime (`TypedFamily::FAMILY_ID` is a constant and becomes a field name in the Arrow type) | Custom datatypes | Placeholder families `foreign-family-N`, renaming the fields on both sides (`relabel.rs`) |
| 3 | `RdfFusionContextBuilder::with_query_planner`, and `evaluate_query` must use the planner of the session | Custom physical planner | Own evaluation path in `engine.rs` |
| 4 | A list of extension planners in the context | Extension nodes | Injected via `QuadStorageSnapshot::planners`, whose name suggests another purpose |
| 5 | A trait for functions with state. `FnScalarUDF` is a plain function pointer | Functions with state, e.g., loaded models | `ScalarUDFImpl` implemented by hand |
| 6 | A hook of the Parquet writer that receives each batch and appends data and metadata before the file is committed | Embedded indexes | Copying the file, which must happen before its size is stored in `dataset.ttl` |
| 7 | Hook before commit with the inserted and removed quads | Validation | `VersionedStorage` collects the changes |
| 8 | Supported encodings of a function independent of its DataFusion signature. They are derived from `Variadic`, `Uniform`, and `OneOf`, but `ForeignScalarUDF` always has `UserDefined` | Functions via plain `datafusion-ffi` | The SDK transfers the signature |
| 9 | Building the physical plan without running the physical optimizer twice when an extension planner is used as a fallback | Custom physical planner | Accepted |
| 10 | `QuadPatternPlanner` requires that the session is a `SessionState` (`expect`) | Planning in an extension | The host plans all quad patterns |

## 9. Drafts of upstream issues

These are drafts. Nothing has been posted.

**1. `datafusion-ffi`: Forward filter pushdown to foreign execution plans**

> `ForeignExecutionPlan` uses the default implementations of `gather_filters_for_pushdown` and
> `handle_child_pushdown_result`. Hence, foreign scans receive neither static nor dynamic filters, and
> hash joins do not compute their dynamic filter, as no consumer exists on the probe side.
>
> `FFI_PhysicalExpr` already forwards `expression_id`, `snapshot`, and `snapshot_generation`. We propose
> to add both methods to `FFI_ExecutionPlan`. The provider gets the filters as `FFI_PhysicalExpr` and
> returns a `PushedDown` value per filter and optionally the updated plan.
>
> A proxy can be evaluated, but not analyzed, so `PruningPredicate` cannot use it. An additional
> function that returns the current snapshot as `PhysicalExprNode` would solve this for all
> expressions that can be serialized.
>
> We measured the effect with a storage layer of a SPARQL engine: the same Parquet scan needs 80 to 106 %
> more time and returns 31 to 35 times as many rows if it is loaded via `datafusion-ffi` (BSBM, 3.6 million triples). With
> the filters, the difference is 3 to 6 %.

**2. `datafusion-ffi`: Forward `with_fetch`, `try_pushdown_sort`, and `supports_limit_pushdown`**

> The same applies to limits and orderings. A foreign scan cannot stop early on its own, except by the
> cancellation of the stream. Both functions only need integers and `FFI_PhysicalSortExpr`.

**3. `datafusion-ffi`: `FFI_TaskContext` loses the `RuntimeEnv`**

> `TaskContext::try_from(FFI_TaskContext)` creates `RuntimeEnv::default()` for each `execute()`. Foreign
> operators are thus not subject to the memory limit, and registered object stores are missing. We
> propose `FFI_MemoryPool` (`try_grow`, `shrink`, `reserved`) as a first step, as it only consists of
> functions on integers.

**4. `datafusion-ffi`: Catch panics**

> A panic in any function aborts the process of the host, as the functions are `extern "C"`. For the
> functions that return `FFI_Result`, `catch_unwind` could convert the panic into an error. We did
> not measure this separately, but our interface catches panics in every function and is still faster.

**5. `datafusion-ffi`: Reduce the fixed costs of `ForeignScalarUDF`**

> Each invocation converts the config options (all entries as strings), the fields of all arguments, and
> expands scalars to arrays. For small batches this dominates: the overhead is 260 to 420 µs per call, independent of
> the number of rows. A prototype that converts types and configuration only once needs 22 to 61 µs, most of it for
> the C data interface of a union with many children. Possible improvements: cache the
> exported config by pointer equality of the `Arc`, convert the fields once per function, and
> pass scalars as arrays with one row and a flag.

**6. `datafusion-ffi`: `ForeignLogicalExtensionCodec` cannot encode extension nodes**

> `try_encode` and `try_decode` return `not_impl_err`. As the interface only consists of bytes and child
> plans, a codec that is linked into both libraries would work if both functions were forwarded.

**7. `datafusion-ffi`: `FFI_ObjectStore`**

> There is no way to share an object store. Our prototype needs 740 lines, of which most convert options.
> The question is whether this belongs into `object_store` itself.

**8. `datafusion-proto`: Serialize the hash table of large joins**

> `HashTableLookupExpr` cannot be serialized, so consumers in other processes or libraries lose the
> dynamic filter of joins with a large build side. The min/max range is part of the filter and survives,
> if the conjuncts are serialized separately.

**9. `datafusion-proto`: Dynamic filters lose their connection in a round trip with references**

> A physical optimizer rule may serialize a part of a plan and keep other nodes by reference. After decoding, the
> `HashJoinExec` has a new `DynamicFilterPhysicalExpr`, but a referenced scan still holds the previous one, which is never
> updated. The scan then reads everything. It would help to document that such rules must run before the last
> `FilterPushdown`, or to detect filters without a producer.

**10. `datafusion-ffi`: Aggregates without a `GroupsAccumulator` cross the boundary for each group**

> `GroupsAccumulatorAdapter` runs in the host, so each group causes multiple calls. For a median with 20,000 groups, we
> measured 1,873 ms instead of 281 ms. If `FFI_AggregateUDF` used the adapter on the side of the provider, there would be
> one call per batch (287 ms).

## 10. Open points

**Not verified:**

- Windows and macOS: only assessed, nothing was built or run there.
- Mixing minor versions of DataFusion at runtime. Only the source of the structs was compared.
- Host and extension with different allocators.
- Object stores over a network. All measurements use local files with a warm cache.
- Delta Lake as the source of versions and changes for index tables.
- BSBM with more than 10,000 products, and more than 4 cores.

**Assumptions:**

- "BSBM explore" are all templates of the query files in this repository. The large dataset was generated with 10,000
  products and the matching query file. It is not part of `just bench prepare-benches-tests`.
- The dataset uses the sort orders `NATIVE(GPOS)`, `NATIVE(GSPO)`, and `NATIVE(GOSP)`. Without them, our scans have
  nothing to prune, and the difference between the variants disappears.
- "Outside of the workspace" is an extension in its own workspace with its own lock file (`outside/rust`), and one in C
  without Rust (`outside/c`). Both are in this repository.

**Decisions of the maintainers** (after the first version of this report)

1. **Size.** 130 MB is too much, and also avoidable. The SDK gets a feature per interface (section 3.2).
2. **Version.** Extensions must match the major version of RDF Fusion, instead of the exact version. There should be no public C
   interface if it can be avoided. See below for what this requires.
3. **Snapshot versions and changes.** Necessary, but delayed. Index tables are therefore no part of the first version.
4. **Custom datatypes.** Families get an id like a Java package, e.g. `org.example.geo.wkt`. See below.
5. **Upstream drafts.** Not posted for now.
6. **Dynamic filters in BI queries.** Investigated, see section 3.7. The change itself is still open.

**Same major version.** The struct layouts are not the difficult part, as they are `repr(C)` and tested with two
compilers. RDF Fusion would have to promise for all releases of a major version:

- the same major versions of DataFusion and Arrow. An update of DataFusion then requires a new major version of RDF Fusion
- unchanged encodings (Arrow types of plain terms, typed families, and object ids) and plan messages
- interfaces are only extended, never changed

Before 1.0, a minor version (0.4 to 0.5) counts as major, as in Cargo. The loader keeps checking DataFusion, Arrow, and the
encodings, such that a broken promise leads to an error and not to undefined behavior. A CI job that loads an extension built
with the first release of the major version would enforce it.

**No public C interface.** `text-function/1` is removed, and extensions are only written against the Rust SDK. The boundary itself
must still consist of `extern "C"` functions and `repr(C)` structs, as Rust has no stable ABI. This becomes an internal detail
of the SDK without a promise.

**Ids of families.** The name is not the obstacle. `TypedFamilyId` already uses such names (`rdf-fusion.iri`) and has a variant
for extensions. The obstacles are that `FAMILY_ID` is a constant of a Rust type, so the host needs one Rust type per foreign
family, and that `TypedFamilyErased` is private. Proposal:

- `TypedFamilyErased` becomes public, and `TypedFamilyRef` can be created from an object. The host can then create a family at
  runtime. This removes the placeholders `foreign-family-N` and the limit of four families in the prototype.
- The id is also the name of the field in the Arrow union. If both sides use the same name, fields do not have to be renamed.
- The position in the union still depends on the loaded extensions. The host passes the ordered list of ids at registration.
- `rdf-fusion.*` is reserved. Two extensions with the same id, or with the same datatype IRI, are an error at load time. The latter
  is already checked by `TypedFamilyEncoding`.
- The ids are never stored, as typed families only exist during the evaluation. Renaming one does not affect stored data.
