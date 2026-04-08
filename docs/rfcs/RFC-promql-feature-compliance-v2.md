# RFC v2: PromQL Feature Compliance

**Status**: Draft | **Author**: Anirudha Jadhav | **Date**: 2026-04-07

---

## 1. Current State

We have a working PromQL parser that handles basic queries and translates them into OpenSearch DSL.

```
What works today:

  sum by (job) (rate(http_requests_total[5m]))     ✅
  http_requests_total{job="api", method="GET"}     ✅
  rate(http_requests_total[5m])                    ✅
  avg(http_requests_total)                         ✅
```

### Current Pipeline

```
  PromQL String
       │
       ▼
  ┌──────────┐     ┌───────────┐     ┌──────────┐     ┌──────────────────┐
  │  Parser   │────▶│  AST      │────▶│  Plan    │────▶│  OpenSearch DSL  │
  │ (JavaCC)  │     │  Nodes    │     │  Nodes   │     │  (1 query out)   │
  └──────────┘     └───────────┘     └──────────┘     └──────────────────┘
```

**What exists:**
- JavaCC grammar with flat expression dispatch (no operator precedence)
- 5 aggregations: `sum`, `avg`, `min`, `max`, `count`
- Single-argument function calls only
- 56 function types defined, but only `rate` and `increase` execute end-to-end
- Single-fetch DSL translation (one query in, one SearchSourceBuilder out)

---

## 2. Goal

Make the PromQL parser and execution layer **feature-compliant with Prometheus**, so that real-world dashboards and alerting rules work against OpenSearch TSDB without modification.

---

## 3. What's Missing

### 3.1 Queries That Fail Today

```
  rate(a[5m]) / rate(b[5m])                        ❌  binary operators
  metric * 100                                      ❌  number literals + arithmetic
  (a + b) * c                                       ❌  parentheses + precedence
  histogram_quantile(0.9, rate(x[5m]))              ❌  multi-arg functions
  http_requests_total > 100                         ❌  comparisons
  up == 1 and rate(x[5m]) > 0                       ❌  logical operators
  a / on(job) b                                     ❌  vector matching
  topk(5, http_requests_total)                      ❌  parameterized aggregations
  http_requests_total offset 5m                     ❌  offset modifier
  rate(metric[5m])[30m:1m]                          ❌  subqueries
  metric[1h30m]                                     ❌  compound durations
```

### 3.2 Gap Summary

```
  ┌─────────────────────────────────────────────────────────────────┐
  │                        GRAMMAR GAPS                             │
  │                                                                 │
  │  P0 (Critical — blocks ~70% of real queries)                    │
  │  ├── Binary operators: + - * / % ^                              │
  │  ├── Comparisons: == != < > <= >= (with bool modifier)          │
  │  ├── Logical/set: and, or, unless                               │
  │  ├── Operator precedence hierarchy (currently flat)             │
  │  ├── Parenthesized expressions                                  │
  │  ├── Number literals in expressions                             │
  │  ├── Unary negation (-metric)                                   │
  │  └── Multi-argument function calls                              │
  │                                                                 │
  │  P1 (High — needed for production use)                          │
  │  ├── Vector matching: on(), ignoring(), group_left/right()      │
  │  ├── 7 missing aggregations: stddev, stdvar, topk, bottomk,    │
  │  │   quantile, count_values, group                              │
  │  └── offset and @ modifiers                                     │
  │                                                                 │
  │  P2 (Medium)                                                    │
  │  ├── Subqueries: metric[5m:1m]                                  │
  │  ├── Compound durations: 1h30m                                  │
  │  └── Empty label matchers: metric{}                             │
  │                                                                 │
  │  P3 (Low — edge cases)                                          │
  │  ├── NaN, Inf, +Inf, -Inf literals                              │
  │  └── Single-quoted and backtick strings                         │
  └─────────────────────────────────────────────────────────────────┘
```

---

## 4. The Core Problem

The current architecture translates PromQL directly into **one OpenSearch query**. This works for simple cases but fundamentally cannot support binary expressions.

```
  rate(http_requests_total[5m]) / rate(node_cpu_seconds[5m])

  This needs:
    1. Fetch http_requests_total     ──▶  OpenSearch Query 1
    2. Fetch node_cpu_seconds        ──▶  OpenSearch Query 2
    3. Match series by labels, divide values

  Current pipeline produces ONE query. There is no step 3.
```

```
  ┌────────────────────────────────────────────────────────────────┐
  │                   WHY IT BREAKS                                │
  │                                                                │
  │   PromQL: rate(a[5m]) / rate(b[5m])                            │
  │                                                                │
  │              [/]                                                │
  │             /   \                                               │
  │         rate()   rate()        ◀── Two independent data        │
  │           |        |               sources that need to        │
  │         a[5m]    b[5m]             be fetched separately       │
  │                                    and combined                │
  │                                                                │
  │   Current DSL visitor can only walk ONE path down to           │
  │   ONE SearchSourceBuilder. No mechanism to combine two.        │
  └────────────────────────────────────────────────────────────────┘
```

This isn't just about binary operators. The same single-fetch limitation blocks:
- Subqueries (re-evaluate inner expression at multiple timestamps)
- Complex aggregations over binary results
- Any query composing results from different metrics

---

## 5. Solution: PromQL Execution Engine

Instead of trying to encode PromQL semantics into OpenSearch aggregation pipelines, build a **PromQL execution engine** in Java. OpenSearch becomes a **storage backend** for raw data, while all PromQL logic (functions, aggregations, binary ops) runs in the engine.

This mirrors how Prometheus itself works.

### 5.1 New Architecture

```
  PromQL String
       │
       ▼
  ┌──────────┐     ┌───────────┐     ┌──────────┐
  │  Parser   │────▶│  AST      │────▶│  Plan    │
  │ (JavaCC)  │     │  Nodes    │     │  Nodes   │
  └──────────┘     └───────────┘     └─────┬────┘
                                           │
                              ┌─────────────┘
                              ▼
                    ┌──────────────────┐
                    │   PromQL Engine   │  ◀── NEW: evaluates the full
                    │                  │      plan tree in Java
                    │  • binary ops    │
                    │  • functions     │
                    │  • aggregations  │
                    │  • subqueries    │
                    └────────┬─────────┘
                             │
                             │  Only fetches raw samples
                             ▼
                    ┌──────────────────┐
                    │  Storage Adapter  │  ◀── NEW: thin layer that
                    │  (OpenSearch)     │      translates leaf-node
                    │                  │      vector selectors into
                    │  Simple queries  │      simple OpenSearch queries
                    │  only — no       │
                    │  complex aggs    │
                    └──────────────────┘
```

### 5.2 How It Evaluates a Binary Expression

```
  Query: rate(http_requests_total[5m]) / rate(node_cpu_seconds[5m])

  ┌──────────────────────────────────────────────────────────────┐
  │                     PromQL Engine                            │
  │                                                              │
  │  1. Walk plan tree, find two leaf fetches                    │
  │                                                              │
  │     ┌─────────────────┐     ┌─────────────────┐             │
  │     │ Fetch:           │     │ Fetch:           │            │
  │     │ http_requests    │     │ node_cpu_seconds │            │
  │     │ [5m range]       │     │ [5m range]       │            │
  │     └────────┬─────────┘     └────────┬────────┘             │
  │              │                        │                      │
  │              ▼                        ▼                      │
  │     ┌─────────────────┐     ┌─────────────────┐             │
  │     │ OpenSearch       │     │ OpenSearch       │            │
  │     │ Query 1          │     │ Query 2          │            │
  │     │ (raw samples)    │     │ (raw samples)    │            │
  │     └────────┬────────┘     └────────┬─────────┘             │
  │              │                        │                      │
  │  2. Apply rate() to each result set                          │
  │              │                        │                      │
  │              ▼                        ▼                      │
  │     ┌─────────────────┐     ┌─────────────────┐             │
  │     │ rate() computed  │     │ rate() computed  │            │
  │     │ in Java          │     │ in Java          │            │
  │     └────────┬────────┘     └────────┬─────────┘             │
  │              │                        │                      │
  │  3. Match series by labels, divide                           │
  │              │                        │                      │
  │              └──────────┬─────────────┘                      │
  │                         ▼                                    │
  │                ┌─────────────────┐                           │
  │                │ Series matching  │                           │
  │                │ + division       │                           │
  │                └────────┬────────┘                           │
  │                         │                                    │
  └─────────────────────────┼────────────────────────────────────┘
                            ▼
                      Final Result
```

### 5.3 Why This Approach

```
  ┌─────────────────────────────────┬──────────────────────────────────┐
  │  Current: Translate to DSL      │  Proposed: PromQL Engine         │
  ├─────────────────────────────────┼──────────────────────────────────┤
  │                                 │                                  │
  │  Encode PromQL semantics as     │  Evaluate PromQL in Java,        │
  │  OpenSearch aggregation         │  use OpenSearch only for         │
  │  pipelines                      │  raw data retrieval              │
  │                                 │                                  │
  │  ❌ Binary ops impossible       │  ✅ Binary ops straightforward   │
  │     (single-fetch model)        │     (evaluate each side, combine)│
  │                                 │                                  │
  │  ❌ Subqueries impossible       │  ✅ Subqueries natural           │
  │     (no temporal iteration)     │     (loop over timestamps)       │
  │                                 │                                  │
  │  ❌ Subtle bugs likely          │  ✅ Correct by construction      │
  │     (rate extrapolation,        │     (port well-documented        │
  │      counter resets encoded     │      Prometheus algorithms)      │
  │      as aggregation tricks)     │                                  │
  │                                 │                                  │
  │  ❌ Each new function needs     │  ✅ Functions are isolated        │
  │     an aggregation pipeline     │     Java implementations        │
  │     hack                        │                                  │
  │                                 │                                  │
  │  ❌ Growing special cases       │  ✅ One execution model          │
  │                                 │                                  │
  │  ✅ Leverages OpenSearch        │  ⚠️  Computation at coordinator  │
  │     distributed compute         │     (mitigated by streaming +    │
  │                                 │      result size limits)         │
  └─────────────────────────────────┴──────────────────────────────────┘
```

### 5.4 What the Storage Adapter Does

The storage adapter is intentionally **simple**. It only needs to:

```
  ┌──────────────────────────────────────────────────────────────┐
  │                    Storage Adapter                           │
  │                                                              │
  │  Input:   metric name + label matchers + time range          │
  │  Output:  raw time series samples (timestamp, value, labels) │
  │                                                              │
  │  Example:                                                    │
  │    select("http_requests_total",                             │
  │           [job="api", method="GET"],                         │
  │           start=1h ago, end=now)                             │
  │                                                              │
  │    ──▶  OpenSearch bool query + range filter                 │
  │    ◀──  Raw docs: [{t=1000, v=42.0, labels={...}}, ...]     │
  │                                                              │
  │  No aggregations. No pipelines. No rate computation.         │
  │  Just fetch raw data and hand it to the engine.              │
  └──────────────────────────────────────────────────────────────┘
```

---

## 6. Implementation Phases

```
  Phase 1 ──────────────────────────────────────────── P0 (Critical)
  │
  │  Grammar: Precedence hierarchy, binary ops, parentheses,
  │           number literals, unary negation, multi-arg functions
  │
  │  Engine:  Core evaluator, storage adapter, rate/increase functions,
  │           basic binary arithmetic
  │
  │  Result:  rate(a[5m]) / rate(b[5m])  ✅
  │           histogram_quantile(0.9, rate(x[5m]))  ✅
  │           metric * 100  ✅
  │           (a + b) * c  ✅
  │
  Phase 2 ──────────────────────────────────────────── P1 (High)
  │
  │  Grammar: Vector matching (on/ignoring/group_left/group_right),
  │           7 new aggregations, offset and @ modifiers
  │
  │  Engine:  Vector matching logic, all aggregation functions,
  │           offset/@ time shifting
  │
  │  Result:  a / on(job) b  ✅
  │           topk(5, metric)  ✅
  │           metric offset 5m  ✅
  │
  Phase 3 ──────────────────────────────────────────── P2 (Medium)
  │
  │  Grammar: Subqueries, compound durations, empty matchers
  │
  │  Engine:  Subquery temporal iteration, remaining functions
  │           (math, trig, time, label manipulation)
  │
  │  Result:  rate(metric[5m])[30m:1m]  ✅
  │           metric[1h30m]  ✅
  │
  Phase 4 ──────────────────────────────────────────── P3 (Low)
  │
  │  Grammar: NaN/Inf literals, single-quoted strings, backtick strings
  │
  │  Result:  Full Prometheus PromQL spec compliance  ✅
  │
  Future ───────────────────────────────────────────── Optimization
  │
  │  Hybrid mode: push-down simple queries to OpenSearch DSL
  │  for performance, use engine for complex queries
  │
  └──────────────────────────────────────────────────────────────
```

---

## 7. Validation

Each phase is validated by:

1. **Existing tests pass** — all 8 current test cases remain green
2. **New parser tests** — each new grammar feature gets `.promql` / expected-AST test pairs
3. **Prometheus reference** — run queries against local Prometheus (localhost:9090) and compare results
4. **Build verification** — `./gradlew generatePromJavaCC && ./gradlew check`

---

## 8. Risks

| Risk | Mitigation |
|------|------------|
| Engine memory pressure for large result sets | Streaming evaluation, configurable result-size limits |
| PromQL function correctness (rate extrapolation, staleness, counter resets) | Port algorithms from Prometheus source, validate against conformance tests |
| Performance regression for simple queries | Retain existing DSL path as fast-path optimization (future work) |
| Keyword ambiguity (`and`/`or`/`unless` can be metric names) | Reserve them as keywords, matching Prometheus behavior |

---

## 9. Open Questions

1. Should the existing DSL translation path be kept as a fast-path for simple queries, or fully replaced by the engine?
2. Should we adopt the official Prometheus compliance test suite for end-to-end validation?
3. Priority of `@` modifier and negative offsets — are these used in current dashboards?
