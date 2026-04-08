# RFC: PromQL Grammar Feature Compliance

**Status**: Draft  
**Author**: Anirudha Jadhav  
**Date**: 2026-04-07  
**Related**: [Prometheus PromQL Spec](https://prometheus.io/docs/prometheus/latest/querying/basics/)

---

## 1. Problem Statement

The OpenSearch TSDB PromQL parser (`promql.jj`) currently supports a minimal subset of the PromQL specification. This blocks the majority of real-world Prometheus queries from being executed against OpenSearch TSDB.

**Current capabilities:**
- Instant/range vector selectors with label matchers (`=`, `!=`, `=~`, `!~`)
- 5 aggregation operators: `sum`, `avg`, `min`, `max`, `count` (with `by`/`without`)
- Single-argument function calls (56 function types defined, only `rate`/`increase` implemented at execution layer)
- Duration parsing (single unit: `5m`, `1h`, etc.)

**What users cannot do today:**
```promql
# Binary arithmetic
rate(http_requests_total[5m]) / rate(http_requests_total[5m] offset 5m)

# Multi-arg functions
histogram_quantile(0.9, rate(request_duration_seconds_bucket[5m]))

# Comparisons
http_requests_total > 100

# Logical operators
up == 1 and rate(http_requests_total[5m]) > 0

# Subqueries
rate(http_requests_total[5m])[30m:1m]

# Offset modifier
http_requests_total offset 5m
```

---

## 2. Architecture Overview

```
                         PromQL Query String
                                |
                                v
                    +-------------------------+
                    |  PromQLParser (JavaCC)   |  <-- promql.jj grammar
                    +-------------------------+
                                |
                                v
                    +-------------------------+
                    |    AST (parser/nodes/)   |  <-- RootNode, VectorSelectorNode,
                    |                         |      FunctionCallNode, AggregationNode, etc.
                    +-------------------------+
                                |
                                v
                    +-------------------------+
                    |  PromASTConverter        |  <-- AST -> Logical Plan
                    +-------------------------+
                                |
                                v
                    +-------------------------+
                    |  Plan (plan/nodes/)      |  <-- FetchPlanNode, FuncPlanNode,
                    |                         |      AggregationPlanNode
                    +-------------------------+
                                |
                                v
                    +-------------------------+
                    | PromSourceBuilderVisitor |  <-- Plan -> OpenSearch DSL
                    +-------------------------+
                                |
                                v
                      SearchSourceBuilder
```

**Key files:**

| File | Role |
|------|------|
| `lang/prom/promql/parser/promql.jj` | JavaCC grammar definition |
| `lang/prom/promql/parser/nodes/*.java` | AST node classes |
| `lang/prom/promql/plan/PromASTConverter.java` | AST to logical plan |
| `lang/prom/promql/plan/nodes/*.java` | Plan node classes |
| `lang/prom/dsl/PromSourceBuilderVisitor.java` | Plan to OpenSearch DSL |
| `lang/prom/dsl/PromOSTranslator.java` | Public translation API |
| `lang/prom/common/*.java` | Enums: FunctionType, AggregationType, etc. |

---

## 3. Gap Analysis

### 3.1 Grammar-Level Gaps

| # | Feature | Prometheus Spec | Current Status | Priority |
|---|---------|----------------|----------------|----------|
| G1 | Binary arithmetic operators (`+`, `-`, `*`, `/`, `%`, `^`) | Required | Missing | P0 |
| G2 | Comparison operators (`==`, `!=`, `<`, `>`, `<=`, `>=`) | Required | Missing | P0 |
| G3 | `bool` modifier on comparisons | Required | Missing | P0 |
| G4 | Logical/set operators (`and`, `or`, `unless`) | Required | Missing | P0 |
| G5 | Operator precedence hierarchy | Required | Flat dispatch, no precedence | P0 |
| G6 | Parenthesized expressions `(expr)` | Required | Missing | P0 |
| G7 | Number literals in expressions (`metric * 2`) | Required | Missing | P0 |
| G8 | Unary operators (`-expr`, `+expr`) | Required | Missing | P0 |
| G9 | Multi-argument function calls | Required | Grammar parses only 1 arg | P0 |
| G10 | Vector matching: `on()`, `ignoring()` | Required | Missing | P1 |
| G11 | Vector matching: `group_left()`, `group_right()` | Required | Missing | P1 |
| G12 | `offset` modifier | Required | Missing | P1 |
| G13 | `@` modifier | Required | Missing | P1 |
| G14 | Subqueries `expr[range:step]` | Required | Missing | P2 |
| G15 | Compound durations (`1h30m`) | Required | Single unit only | P2 |
| G16 | Empty label matchers `metric{}` | Required | Requires >= 1 matcher | P2 |
| G17 | Special literals: `NaN`, `Inf`, `+Inf`, `-Inf` | Required | Missing | P3 |
| G18 | Single-quoted strings `'value'` | Supported | Missing | P3 |
| G19 | Backtick strings | Supported | Missing | P3 |

### 3.2 Aggregation Gaps

| # | Aggregation | Prometheus Spec | Current Status |
|---|-------------|----------------|----------------|
| A1 | `stddev` | Built-in | Missing from `AggregationType` enum |
| A2 | `stdvar` | Built-in | Missing |
| A3 | `topk(k, expr)` | Built-in, takes scalar param | Missing |
| A4 | `bottomk(k, expr)` | Built-in, takes scalar param | Missing |
| A5 | `quantile(phi, expr)` | Built-in, takes scalar param | Missing |
| A6 | `count_values("label", expr)` | Built-in, takes string param | Missing |
| A7 | `group` | Built-in | Missing |
| A8 | `limitk(k, expr)` | Added in Prometheus 2.26 | Missing |
| A9 | `limit_ratio(ratio, expr)` | Added in Prometheus 2.26 | Missing |

### 3.3 Execution-Layer Gaps

Even for features the grammar partially recognizes (function names defined in `FunctionType` enum), only `RATE` and `INCREASE` are implemented at the DSL translation layer. All others throw `UnsupportedOperationException`.

---

## 4. Architectural Risk: Single-Fetch DSL Model

### 4.1 The Problem

The current `PromSourceBuilderVisitor` is designed around a **single-fetch-per-query model**: one PromQL query produces one `SearchSourceBuilder`, which becomes one OpenSearch search request. This works for simple queries like `sum by (job) (rate(http_requests_total[5m]))` where there's a single metric fetch, but **fundamentally breaks** for binary expressions.

A query like `rate(http_requests_total[5m]) / rate(node_cpu_seconds_total[5m])` requires:
1. Fetch `http_requests_total` with rate computation
2. Fetch `node_cpu_seconds_total` with rate computation  
3. Match series by labels and divide corresponding values

The current architecture has no mechanism for step 3 — there is no coordinator-level result combination, no multi-search orchestration, and no way to reference results from two independent fetches.

### 4.2 Proposed Approaches

#### Approach A: Multi-Search with Coordinator Combination

Extend the existing pipeline to produce multiple `SearchSourceBuilder` objects and combine results at the coordinator level.

```
PromQL AST -> Plan Tree -> PromSourceBuilderVisitor
                                    |
                          +---------+---------+
                          |                   |
                   SearchSourceBuilder1  SearchSourceBuilder2
                          |                   |
                      _msearch API            |
                          |                   |
                   +------+------+    +-------+------+
                   | Result Set 1|    | Result Set 2 |
                   +------+------+    +-------+------+
                          |                   |
                          +----> BinaryOp <---+
                                    |
                              Combined Result
```

**New result type:**
```java
public class PromQueryPlan {
    private List<SearchSourceBuilder> queries;
    private List<CoordinatorStage> coordinatorStages;
}
```

**Pros**: Minimal disruption to existing pipeline; each fetch stays as a standard OpenSearch query.  
**Cons**: N+1 round-trip problem for deeply nested expressions; coordinator must hold all intermediate results in memory; series matching logic is custom and complex.

#### Approach B: Direct PromQL-to-Execution-Engine (Recommended)

Instead of translating PromQL to OpenSearch DSL queries, build a **PromQL execution engine** that sits on top of OpenSearch as a data source. This mirrors how Prometheus itself works: parse -> plan -> execute with a storage interface.

```
PromQL AST -> PromQL Execution Plan -> PromQL Engine
                                            |
                                    PromStorageAdapter
                                            |
                                    OpenSearch Queries
                                    (simple data fetches only)
```

**Key components:**

1. **`PromQLEngine`** — Walks the plan tree and evaluates each node. Binary expressions, aggregations, and functions are all computed in Java, not pushed down to OpenSearch.

2. **`PromStorageAdapter`** — Translates only **leaf-node data fetches** (vector selectors) into OpenSearch queries. This is a much simpler translation than today's approach — no need to push aggregations or rate computations into the OpenSearch aggregation framework.

3. **`PromSeries` / `PromSample`** — In-memory data model matching Prometheus's time series model (labels + timestamp/value pairs).

```java
public interface PromStorage {
    // Fetch raw samples for a vector selector
    List<PromSeries> select(
        String metricName,
        List<LabelMatcher> matchers,
        long startMs,
        long endMs,
        long stepMs
    );
}

public class PromQLEngine {
    private final PromStorage storage;

    public PromResult evaluate(PromPlanNode plan, long evalTime, long startMs, long endMs, long stepMs) {
        return switch (plan) {
            case FetchPlanNode fetch -> evaluateFetch(fetch, startMs, endMs);
            case FuncPlanNode func -> evaluateFunction(func, evalTime, startMs, endMs, stepMs);
            case AggregationPlanNode agg -> evaluateAggregation(agg, evalTime, startMs, endMs, stepMs);
            case BinaryExprPlanNode bin -> evaluateBinary(bin, evalTime, startMs, endMs, stepMs);
            case ScalarPlanNode scalar -> PromResult.scalar(scalar.getValue());
        };
    }
}
```

**Pros**:
- Clean separation: OpenSearch handles storage, Java handles PromQL semantics
- Binary expressions, subqueries, and complex functions are straightforward to implement
- Matches Prometheus's own architecture (parser -> engine -> storage)
- Functions like `rate()`, `increase()`, `avg_over_time()` have well-defined algorithms — implementing them in Java is simpler than encoding them as OpenSearch aggregation pipelines
- Subqueries become trivial (re-evaluate inner expression at each step)
- Vector matching (`on`, `ignoring`, `group_left`, `group_right`) is label-set manipulation in Java

**Cons**:
- Doesn't leverage OpenSearch's distributed aggregation capabilities
- All computation happens at coordinator node — may not scale for very large result sets
- Requires implementing all PromQL functions in Java (but algorithms are well-documented)
- More code to write upfront compared to extending the current DSL approach

#### Approach C: Hybrid — Push Down What You Can, Pull Up What You Must

Use Approach A for simple queries (single-fetch with pushed-down aggregations/rate) and Approach B for complex queries (binary expressions, subqueries).

**Decision logic:**
```java
if (planTree.hasOnlyOneFetch() && !planTree.hasBinaryExpressions()) {
    // Fast path: push down to OpenSearch aggregation framework (current approach)
    return legacyDSLTranslation(planTree);
} else {
    // Complex path: use PromQL engine with simple data fetches
    return engineEvaluation(planTree);
}
```

**Pros**: Retains performance for simple queries while supporting complex ones.  
**Cons**: Two code paths to maintain; edge cases at the boundary.

### 4.3 Recommendation

**Approach B (Direct PromQL Engine)** is recommended for the following reasons:

1. **Correctness first**: PromQL has subtle semantics around staleness, extrapolation, counter resets, and series matching. Implementing these correctly in Java (where Prometheus's algorithms are well-documented) is more reliable than encoding them as OpenSearch aggregation pipelines.

2. **Complete coverage**: A dedicated engine can support the full PromQL spec including subqueries, nested binary expressions, and all functions without architectural workarounds.

3. **Maintainability**: One execution model rather than a growing set of special cases in DSL translation.

4. **Prometheus compatibility**: The engine can be validated against the Prometheus conformance test suite.

The current DSL translation approach can be retained as an optimization for simple queries (Phase 5 / future work), but the engine should be the primary execution path.

---

## 5. Proposed Design

### 5.1 Phase 1: Expression Foundation (P0 — unblocks ~70% of real queries)

#### 5.1.1 Grammar: Precedence-Climbing Expression Rules

Replace the current flat `Expression()` dispatch with a proper precedence hierarchy. PromQL operator precedence (lowest to highest):

| Level | Operators | Associativity |
|-------|-----------|---------------|
| 1 | `or` | Left |
| 2 | `and`, `unless` | Left |
| 3 | `==`, `!=`, `<`, `>`, `<=`, `>=` | Left |
| 4 | `+`, `-` | Left |
| 5 | `*`, `/`, `%` | Left |
| 6 | `^` | Right |
| 7 | Unary `-`, `+` | Right (prefix) |

**Proposed grammar structure** (JavaCC pseudocode):

```javacc
PromASTNode Expression():
{ PromASTNode node; }
{
    node = OrExpr()
    { return node; }
}

PromASTNode OrExpr():
{ PromASTNode left, right; }
{
    left = AndUnlessExpr()
    (
        LOOKAHEAD({ "or".equals(getToken(1).image) })
        <IDENTIFIER>  // consumes "or"
        right = AndUnlessExpr()
        { left = new BinaryExprNode(left, BinaryOp.OR, right); }
    )*
    { return left; }
}

PromASTNode AndUnlessExpr():
{ PromASTNode left, right; String op; }
{
    left = ComparisonExpr()
    (
        LOOKAHEAD({ "and".equals(getToken(1).image) || "unless".equals(getToken(1).image) })
        op = <IDENTIFIER>.image
        right = ComparisonExpr()
        { left = new BinaryExprNode(left, BinaryOp.fromString(op), right); }
    )*
    { return left; }
}

PromASTNode ComparisonExpr():
{ PromASTNode left, right; Token op; boolean boolMod = false; }
{
    left = AddExpr()
    (
        ( op = <DOUBLE_EQUAL> | op = <NOT_EQUAL> | op = <LT> | op = <GT> | op = <LTE> | op = <GTE> )
        [ LOOKAHEAD({ "bool".equals(getToken(1).image) }) <IDENTIFIER> { boolMod = true; } ]
        right = AddExpr()
        { left = new BinaryExprNode(left, BinaryOp.fromToken(op), right, boolMod); }
    )*
    { return left; }
}

// AddExpr, MulExpr, PowerExpr, UnaryExpr, PostfixExpr, Atom follow the same pattern

PromASTNode Atom():
{ PromASTNode node; Token num; }
{
    (
        <LPAREN> node = Expression() <RPAREN>
      | num = <NUMBER> { node = new NumberLiteralNode(Double.parseDouble(num.image)); }
      | LOOKAHEAD(aggregation check) node = Aggregation()
      | LOOKAHEAD(<IDENTIFIER> <LPAREN>) node = FunctionCall()
      | node = VectorOrMatrixSelector()
    )
    { return node; }
}
```

#### 5.1.2 New Tokens

```javacc
TOKEN : {
    // Arithmetic operators
    < PLUS: "+" >
  | < MINUS: "-" >
  | < STAR: "*" >
  | < SLASH: "/" >
  | < PERCENT: "%" >
  | < POWER: "^" >

    // Comparison operators (longest match first)
  | < DOUBLE_EQUAL: "==" >
  | < LTE: "<=" >
  | < GTE: ">=" >
  | < LT: "<" >
  | < GT: ">" >
    // NOT_EQUAL ("!=") already exists
    // EQUAL ("=") already exists (label matchers)
}
```

**Token ordering**: `DOUBLE_EQUAL` ("==") must precede `EQUAL` ("=") for longest-match. `LTE`/`GTE` must precede `LT`/`GT`.

#### 5.1.3 New AST Nodes

Create in `parser/nodes/`:

**`BinaryExprNode.java`**
```java
public class BinaryExprNode extends PromASTNode {
    private final BinaryOp operator;
    private boolean boolModifier;
    private VectorMatchingModifier vectorMatching; // null until Phase 2
    // left = children[0], right = children[1]
}
```

**`UnaryExprNode.java`**
```java
public class UnaryExprNode extends PromASTNode {
    private final UnaryOp operator; // NEG or POS
    // inner expression = children[0]
}
```

**`NumberLiteralNode.java`**
```java
public class NumberLiteralNode extends PromASTNode {
    private final double value;
}
```

**`StringLiteralNode.java`**
```java
public class StringLiteralNode extends PromASTNode {
    private final String value;
}
```

Create in `common/`:

**`BinaryOp.java`**
```java
public enum BinaryOp {
    ADD("+", 4, true),  SUB("-", 4, true),
    MUL("*", 5, true),  DIV("/", 5, true),  MOD("%", 5, true),
    POW("^", 6, false), // right-associative
    EQ("==", 3, true),  NEQ("!=", 3, true),
    LT("<", 3, true),   GT(">", 3, true),
    LTE("<=", 3, true), GTE(">=", 3, true),
    AND("and", 2, true), OR("or", 1, true), UNLESS("unless", 2, true);

    private final String symbol;
    private final int precedence;
    private final boolean leftAssociative;
}
```

#### 5.1.4 Multi-Argument Function Calls

Change `FunctionCall()` from single optional arg to comma-separated list:

```javacc
FunctionCallNode FunctionCall():
{ Token funcName; FunctionCallNode funcNode; PromASTNode arg; }
{
    funcName = <IDENTIFIER>
    <LPAREN>
    { funcNode = new FunctionCallNode(funcName.image); }
    [
        arg = Expression() { funcNode.addArgument(arg); }
        ( <COMMA> arg = Expression() { funcNode.addArgument(arg); } )*
    ]
    <RPAREN>
    { return funcNode; }
}
```

#### 5.1.5 Plan Layer

New plan nodes:
- `BinaryExprPlanNode` — two child subtrees, operator, vector matching info
- `ScalarPlanNode` — literal number value

Modify `PromASTConverter` to handle new AST node types.

#### 5.1.6 Execution Layer: PromQL Engine

Introduce `PromQLEngine` as described in Section 4.2 Approach B:

```java
// New files
lang/prom/engine/PromQLEngine.java         // Main evaluation engine
lang/prom/engine/PromStorage.java          // Storage interface
lang/prom/engine/PromSeries.java           // Time series data model
lang/prom/engine/PromSample.java           // Individual sample (timestamp, value)
lang/prom/engine/PromResult.java           // Query result wrapper
lang/prom/engine/OpenSearchPromStorage.java // OpenSearch implementation of PromStorage
lang/prom/engine/functions/                // Function implementations
lang/prom/engine/functions/RateFunctions.java
lang/prom/engine/functions/AggregationFunctions.java
lang/prom/engine/functions/MathFunctions.java
```

The engine evaluates the plan tree recursively:
- **Leaf nodes** (`FetchPlanNode`): Delegate to `PromStorage` for raw sample retrieval from OpenSearch
- **Function nodes**: Apply PromQL function semantics (rate extrapolation, counter reset handling, etc.)
- **Aggregation nodes**: Group series by labels, apply aggregation
- **Binary expression nodes**: Evaluate both sides, match series by labels, apply operator

---

### 5.2 Phase 2: Vector Matching + Aggregation Completeness (P1)

#### 5.2.1 Vector Matching Modifiers

Grammar addition for `on()`/`ignoring()` and `group_left()`/`group_right()` after binary operators:

```javacc
// Parsed between the operator and right-hand expression
VectorMatching():
    ("on" | "ignoring") "(" LabelList() ")"
    [ ("group_left" | "group_right") [ "(" LabelList() ")" ] ]
```

**New class**: `VectorMatchingModifier.java`
```java
public class VectorMatchingModifier {
    public enum MatchType { ON, IGNORING }
    public enum CardType { ONE_TO_ONE, MANY_TO_ONE, ONE_TO_MANY }
    private final MatchType matchType;
    private final List<String> matchingLabels;
    private final CardType cardType;
    private final List<String> includeLabels;
}
```

#### 5.2.2 Complete Aggregation Operators

Extend `AggregationType`:
```java
SUM, AVG, MIN, MAX, COUNT,
STDDEV, STDVAR, TOPK, BOTTOMK, QUANTILE, COUNT_VALUES, GROUP, LIMITK, LIMIT_RATIO
```

Modify `AggregationNode` to hold optional parameter (scalar for `topk`/`quantile`, string for `count_values`).

Update `Aggregation()` grammar to parse parameterized forms: `topk(5, expr)`, `count_values("label", expr)`.

---

### 5.3 Phase 3: Time Modifiers and Subqueries (P2)

#### 5.3.1 Offset Modifier

Parse in `PostfixExpr`: `node [ "offset" duration ]`

Modify `VectorSelectorNode` and `FetchPlanNode` to carry `long offsetMs`.

#### 5.3.2 @ Modifier

Parse in `PostfixExpr`: `node [ "@" number ]`

Modify `VectorSelectorNode` to carry `Long atTimestampMs`.

Support `start()` and `end()` as special values.

#### 5.3.3 Subqueries

Extend bracket notation: `[range:step]`

New AST node: `SubqueryNode` (rangeMs, stepMs, inner expression).

With the engine approach (Section 4.2 Approach B), subquery execution is straightforward: iterate over the range at the given step and evaluate the inner expression at each point.

#### 5.3.4 Compound Durations

Modify `DURATION` token to match `1h30m15s`. Update `parseDuration()` to iterate over all number-unit pairs.

---

### 5.4 Phase 4: Edge Cases and Polish (P3)

| Item | Change |
|------|--------|
| Empty label matchers `metric{}` | Make `LabelMatchers()` content optional; support trailing comma |
| `NaN`, `Inf`, `+Inf`, `-Inf` | Recognize as special identifiers in `Atom()` |
| Single-quoted strings | Extend `STRING_LITERAL` token |
| Backtick strings | Extend `STRING_LITERAL` token |

---

## 6. Migration and Compatibility

- **Backward compatible**: All existing queries continue to work. Grammar changes are strictly additive.
- **Generated parser**: Run `./gradlew generatePromJavaCC` after grammar changes.
- **Existing tests**: All 8 test triplets (0-7) must pass after each phase.
- **DSL path preserved**: The existing `PromSourceBuilderVisitor` path can be retained for simple queries as a performance optimization (Approach C hybrid), but the engine is the primary execution path.

---

## 7. Testing Strategy

### 7.1 Unit Tests (Parser)

Extend the data-driven test framework with new `.promql` / `.txt` / `.dsl` triplets:

| Phase | Test IDs | Example Queries |
|-------|----------|----------------|
| 1 | 8-15 | `metric * 2`, `rate(a[5m]) + rate(b[5m])`, `(a+b)*100`, `-metric`, `metric > 100`, `metric > bool 100`, `histogram_quantile(0.9, rate(x[5m]))`, `clamp(v,0,100)` |
| 2 | 16-20 | `a / on(job) b`, `a / ignoring(instance) group_left b`, `topk(5, metric)`, `quantile(0.9, metric)`, `stddev by(job)(metric)` |
| 3 | 21-24 | `metric offset 5m`, `metric @ 1609746000`, `rate(metric[5m:1m])`, `metric[1h30m]` |
| 4 | 25-27 | `label_replace(...)`, `metric{}`, `metric * NaN` |

### 7.2 Prometheus Reference Testing

Run each test query against `localhost:9090` (Prometheus v3.8.1) to verify:
1. Query parses without error
2. Result structure matches (same label sets, same number of series)
3. Values within acceptable floating-point tolerance

### 7.3 Engine Unit Tests

For each PromQL function implemented in the engine, test against known inputs/outputs derived from Prometheus documentation and behavior.

### 7.4 Build Verification

```bash
./gradlew generatePromJavaCC   # regenerate parser
./gradlew compileJava           # compilation check
./gradlew check                 # full test suite
./gradlew internalClusterTest   # integration tests
```

---

## 8. Risks and Mitigations

| Risk | Impact | Mitigation |
|------|--------|------------|
| Engine coordinator memory pressure | High — large result sets held in memory during binary ops | Implement streaming evaluation; add result-set size limits; document memory requirements |
| Token conflicts (`==` vs `=`, `-` unary vs binary) | Medium — JavaCC longest-match helps but ordering matters | Careful token ordering; extensive parse-only tests before AST/plan work |
| Keyword ambiguity (`and`/`or`/`unless` as metric names) | Medium — breaks queries using these as metric names | Semantic lookahead (context-sensitive disambiguation), matching Prometheus behavior |
| PromQL function correctness (extrapolation, staleness) | High — subtle semantics in rate, increase, staleness | Port algorithms from Prometheus source; validate against conformance tests |
| Performance regression for simple queries | Medium — engine path may be slower than pushed-down DSL | Retain DSL fast-path for simple queries (hybrid approach); benchmark both paths |

---

## 9. Open Questions

1. **Should `and`/`or`/`unless` be reserved keywords or context-sensitive?** Prometheus treats them as reserved (cannot be metric names). Reserving them simplifies the grammar but may break edge cases. **Recommendation**: reserve them, matching Prometheus behavior.

2. **Subquery execution priority**: Should we implement subquery execution in Phase 3, or grammar-only with execution deferred? **Recommendation**: With the engine approach, subquery execution is straightforward — implement both.

3. **Engine vs DSL hybrid boundary**: What queries should take the fast DSL path vs the engine path? **Recommendation**: Start with engine-only; add DSL fast-path as a performance optimization after the engine is validated.

4. **Prometheus conformance test suite**: Should we adopt the official Prometheus compliance tests? **Recommendation**: Yes, as a Phase 5 follow-up to validate end-to-end correctness.
