# Findings

This report summarizes what the fuzzer found before it was added to the repository. `git log` has the details of
each fix. `rdf-fusion-fuzz known` prints the suppressed issues with their descriptions.

## Fixed

Each group lists the most important bugs. Most fixes have a case in `testsuite/suites/rdf-fusion-tests` or a unit
test.

- **Hangs and crashes**: a deadlock of dynamic filters between nested hash joins, stack overflows for deeply nested
  inputs, and panics for dates, divisions, casts, language tags, and escape sequences.
- **Wrong results**: property paths that are joined with other patterns, `NOT EXISTS` without shared variables,
  outer variables in `EXISTS`, `ORDER BY` for large results and unions, sorting of numbers, decimal
  multiplications and divisions with zero or many decimal places, filters above global aggregates,
  `COUNT(DISTINCT ...)` from statistics, `OPTIONAL` filters with several encodings, errors in `sameTerm`,
  `STRDT`/`STRLANG` of concatenated strings, `MIN`/`MAX` with dynamic filters or `NaN`, and truncated durations.
- **Internal errors**: `EXISTS` outside of filters, expressions with aggregates in `HAVING` and `ORDER BY`, `DISTINCT`
  with arbitrary sort conditions, repeated variables, and filters without columns.
- **Updates**: the order of operations in Delta Lake transactions, `CLEAR NAMED`, and `USING` together with `WITH`.
- **Parser**: valid queries that were rejected, invalid queries that were accepted, and pretty-printed queries with
  another meaning.
- **Corrupt files**: panics while reading Parquet files, Delta tables, and invalid RDF documents.

## Open in RDF Fusion

- `DELETE WHERE { GRAPH ?g { ... } }` does not delete anything.
- `GRAPH` with a group that starts with the empty group (e.g., `{}`, `BIND`, or `OPTIONAL`) returns a solution if no
  graph matches and does not bind the graph variable.
- `GRAPH ?g { SELECT ?s { ... } }` matches the triple patterns against different graphs if the subquery does not
  project `?g`.
- `GRAPH` with an aggregate without `GROUP BY` returns a solution if there are no named graphs.
- `BIND` to the variable of the enclosing `GRAPH` is rejected.
- `BIND` in `EXISTS` to an outer variable that a nested group uses is rejected.
- The planning time doubles with each level of nested `EXISTS` filters, since the analyzer of DataFusion visits the
  subqueries twice.
- A failing `SILENT` operation can leave its partial changes in the transaction.
- Large `xsd:double` values lose precision when they are cast to `xsd:decimal`.
- The server resolves relative IRIs in queries against `http://localhost:7878`, independent of its address.
- `SERVICE` and numbers that are out of range are not supported.

## Disputed

RDF Fusion and Oxigraph differ, but the specification allows both or is unclear. See the issues with the owner
`Disputed`. The following ones may need a decision:

- Ungrouped variables in `HAVING` and `ORDER BY` are rejected. The specification can be read as using a sample.
- Unknown functions are rejected while parsing instead of raising an error for each solution.
- `SELECT (1 AS ?x)` is rejected if the grouped pattern contains `?x`.
- Negated property sets (`!:p`) return a set of solutions, as defined in the specification. Oxigraph returns a solution
  for each triple.
- `MIN` and `MAX` return any of the terms with equal values (e.g., `1` and `1.0`). The result can depend on the storage.
- Comparisons of literals with incompatible datatypes (e.g., `"a" = 1`) are errors, as in SPARQL 1.1.

## Possible bugs in Oxigraph

None of these have been reported. See the issues with the owner `Oxigraph` for all of them.

- Nested groups in `GRAPH ?g { ... }` already bind `?g`. For example, `MINUS` treats it as a shared variable.
- Decimal multiplications and divisions raise an error if the result has too many decimal places, e.g., `0 / 2.5` or
  `(1/3) * (1/3)`.
- Alternatives in property paths (`:p|:p`) lose duplicates.
- Zero-length paths of constants that are not part of the graph are missing.
- `COUNT` is unbound if its expression raises an error for a solution.
- `GROUP_CONCAT` returns a language-tagged string if all strings have the same language.
- `SELECT DISTINCT` with `GROUP BY (expression AS ?variable)` and a trailing `VALUES` returns no solutions.
- `MINUS` in `EXISTS` uses the outer variables as shared variables.
- `ORDER BY` can panic if the solutions have terms of different kinds, as the comparison is not a total order.
- `NaN <= NaN` is true, and `<` does not support `xsd:boolean`.
- The effective boolean value of ill-typed literals raises an error.
- The parser rejects `GROUP BY` for `ASK`, `CONSTRUCT`, and `DESCRIBE`, the projection of `GROUP BY` aliases, `!()`, and
  names with characters above U+FFFF.
- The parser rejects `SELECT` expressions that use the variable of a previous aggregate.
- The parser accepts missing white space (`GROUPBY`), aggregates in `FILTER`, and quads without separators.

## Possible bugs in DataFusion, Arrow, and Parquet

None of these have been reported or checked against the latest upstream versions.

- `HashJoinExec` with `CollectLeft` and a dynamic filter waits forever for output partitions that are never polled.
- The filter pushdown of semi joins finds the keys of the other side by name and not by the join condition. The query
  loses solutions.
- The filter pushdown of aggregates passes a filter on a group such as `f(a) AS a` to the input column `a`. This is an
  internal error or a wrong result. Unions have the same problem if the names of the inputs are in another order.
- `optimize_projections` removes unused aggregates but reports that the plan has not changed. The schema of a parent
  join is then outdated.
- `PushDownFilter` pushes filters without columns below global aggregates.
- `SortExec` fails for inputs without columns.
- `UnionExec` loses the equivalences of its inputs, which results in plans that fail the sanity check.
- `handle_custom_pushdown` pushes sorts through custom operators by the index of the column.
- Repartitioning above `OutputRequirementExec` loses the order of the result.
- Statistics of literals have a distinct count of one for empty inputs.
- The dynamic filters of aggregates identify `MIN` and `MAX` by their name, even for user-defined functions.
- The analyzer takes exponential time for nested `EXISTS` subqueries.
- The Parquet and Arrow IPC readers panic for some corrupt files.
