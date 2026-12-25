# BGP Extractions

BGP extractions allow extensions to take over the evaluation of a part of a basic graph pattern (BGP). For example, the
GeoSPARQL extension replaces two groups of patterns that are only connected by `FILTER(geof:sfWithin(?a, ?b))` with a spatial
join, and the pattern `?a geo:sfWithin ?b` with a plan that computes the relation from the geometries. The mechanism itself is independent of any use case: the core crates know neither spatial joins nor indexes.

## Overview

SPARQL queries are lowered to `BgpNode`s, into which `BgpPushdownRule` pushes filters, projections, and the decoding of object
ids. Afterward, `BgpExtractionRule` offers each `BgpNode` to the registered `BgpExtraction`s. An extraction can claim some of
the patterns and filters and return a logical plan that replaces the claimed patterns:

```text
BGP: filters=[within(?wa, ?wb), ?p > 5]            BGP: filters=[?p > 5]
  ?a geo:asWKT ?wa                                   ?a ex:population ?p
  ?b geo:asWKT ?wb                         =>        Replacement
  ?a ex:population ?p                                  ...
```

The replacement becomes an ordinary input of the remaining BGP. `BgpPlanner` joins it with the remaining patterns and orders
the joins based on statistics, as for any other input. The rule runs at all optimization levels, because an extraction may be
necessary to evaluate a query (e.g., patterns that are only answered by an index). If no extraction is registered, the rule is
not added to the optimizer. Hence, plans and planning times do not change.

A BGP with a single pattern is represented by a `QuadPatternNode` without a `BgpNode`. The rule offers it as a `BgpNode`,
including the filters, projections, and decodings above it. If no extraction matches, the plan does not change.

Extensions register their extractions with `RdfFusionContextBuilder::with_bgp_extractions`. If a replacement contains custom
logical nodes, their planners are registered with `with_extension_planners` and their options with `with_config_extension`.

## Contract

**Claims.** An extraction refers to patterns and filters by their index. Filters are split at conjunctions beforehand, so an
extraction can claim `f(?a)` in `FILTER(f(?a) && g(?b))`.

**Claimed filters.** The extraction is responsible for claimed filters. The replacement must not contain solutions for which a
claimed filter is false *or an error*. The remaining BGP does not evaluate these filters again. If an extraction only computes
a superset of the solutions, it does not claim the filter, and the remaining BGP evaluates it as usual.

**Multiplicity.** The BGP must have the same solutions with the same multiplicity after the replacement. An extraction can also
claim no patterns and add an input that restricts the solutions (e.g., candidates from an index). In this case, the values of the
new input must be distinct.

**Columns.** The replacement must provide the *required columns* of the claim (see `BgpClaim::required_columns`). These are the
columns of the claimed patterns that are

- part of the BGP's output,
- used in a filter that has not been claimed, or
- shared with a pattern that has not been claimed (join columns).

They must have the same name (without a qualifier) and the same type as in the claimed patterns and must not be null. The rule
removes all other columns, as a column that accidentally has the name of another variable would become a join column.

**Object ids.** The columns of patterns have the encoding of the storage. `BgpNode::columns_to_decode` lists the object ids
that filters and the output of the BGP refer to as decoded terms. If an extraction evaluates an expression on such a column, it
must decode the column below the expression. It should decode a *copy* of the column, such that joins with the remaining
patterns still use object ids and the original is only decoded for the final results. If a required column is decoded in the
replacement, anyway, it can be returned as a plain term, unless it is a join column. The rule then removes it from the
`columns_to_decode`.

**Conflicts.** The extractions are applied in the order of their registration. The first one that returns a replacement wins.
Then, the remaining BGP is offered to all extractions again, followed by the BGPs within the replacement. Therefore, an
extraction must be able to deal with inputs that are not quad patterns. If the claims of two extractions overlap, the second one
no longer finds the claimed parts.

**Termination.** The number of replacements is limited to eight for each pattern and filter in the original plan. This is
sufficient for extractions that claim a filter or a quad pattern, even if the replacement contains new patterns and filters for
other extractions (e.g., a topological property is replaced with a filter that becomes a spatial join). However, the replacement
must not contain a claimed pattern or filter in a form that matches again (e.g., the claimed filter above the claimed quad
pattern). If the limit is exceeded, planning fails with an error that
names the extraction. The optimizer runs the rule repeatedly. Thus, an extraction that does not claim anything must detect that
its input has already been added.

**Pushdown.** `BgpPushdownRule` does not consider the inputs of a BGP. Hence, if the replacement contains a new `BgpNode`, the
extraction should set the filters, the projection, and the columns to decode itself. All other optimizer rules treat the
replacement like any other plan. For example, DataFusion pushes a `Filter` in the replacement toward the quad patterns, where the
extraction would match again. Hence, claimed filters should be evaluated by a join or a custom node.

**No match.** If no extraction returns a replacement, the BGP does not change.

**Validation.** The rule checks everything that can be checked without executing the query (indices, columns, types, and the
schema of the resulting BGP) and reports violations as internal errors.

## `BgpPlanner`

`BgpPlanner` does not assume that its inputs are quad patterns:

- Binding the values of single-row patterns only considers `QuadPatternNode`s. Values are neither read from nor bound in other
  inputs. As the input remains in the BGP, the result is correct.
- Inputs are ordered by the size in their statistics. Inputs with unknown sizes are joined last. Joining a replacement of
  unknown size last is reasonable, but reporting statistics leads to better plans.
- Joins compare columns by name. This is why the rule removes additional columns.

Hence, no changes are necessary.

## Other Use Cases

The design has been checked against two other (not implemented) extensions.

**Full-text index.** For `?doc rdfs:label ?l FILTER(contains(?l, "spatial"))`, the extraction claims the pattern and the filter
and returns a `TextIndexScan` node with the object ids of `?doc` and `?l`. If the tokens of the index do not match the semantics
of `contains` exactly, it does not claim the filter. A property function (`?doc text:query "spatial"`) is a quad pattern with a
special predicate. The extraction claims only this pattern and returns the scan. The active graph can be obtained from the
`QuadPatternNode`. The scan node can be planned by the storage (`QuadStorageSnapshot::planners`) if the index must be consistent
with the snapshot of the query.

**Spatial index.** For `?a geo:asWKT ?w FILTER(geof:sfWithin(?w, "POLYGON(...)"^^geo:wktLiteral))`, the extraction returns a scan
of the index with the candidates and does not claim the filter, as the index only contains bounding boxes. If the index only
stores the object ids of the literals, it does not claim the pattern either and adds the distinct object ids of `?w` as a new
input. The existing pattern then looks up the values of `?a`. Combined with a spatial join, the order of registration
determines whether the index is used for the inputs of the join (the BGPs in the replacement are offered to all extractions).

## Cost-Based Optimization

Currently, an extraction that matches is always applied. Extractions should therefore only match if the replacement is almost
always better. To enable a cost-based decision, `BgpReplacement` is created with a constructor and has private fields. Estimates
for the cardinality and the cost can be added as optional properties (`BgpReplacement::with_…`) without breaking extensions. An
optimizer could then collect the replacements of all extractions and compare them with each other and with the regular join.
The rule does not have access to the statistics of the storage, as these are only available during physical planning. An
extraction can already defer a decision by returning a custom node whose planner chooses between two physical plans.

## Alternatives

**Hook in `BgpPlanner`.** `BgpPlanner` first joins the patterns of each connected component and then joins the components with a
nested loop join. An extension could replace the latter with, for example, SedonaDB's physical spatial join. The planner has
statistics at this point. We decided against this approach:

- The hook would only support joins of two components. An index scan replaces the patterns *before* they are planned (and
  possibly already materialized).
- The extension would have to parse and decode the join arguments in physical plans, whereas logical plans can reuse the existing
  nodes and are still optimized (e.g., the projections of the claimed patterns).
- The replacement is visible in the logical plan.

The disadvantage of extractions is that the join order between the components is determined without statistics. For spatial
joins, this hardly makes a difference: the components are only connected by the filter, so `BgpPlanner` would also join each
component first. SedonaDB chooses the build side during physical planning.

**General optimizer rules.** An extension could also add its own `OptimizerRule`. Each extension would then need to implement
the logic for required columns, object ids, and join columns. An incorrect rule leads to wrong results instead of errors.
