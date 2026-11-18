# Janus Datalog

[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)
[![Go Report Card](https://goreportcard.com/badge/github.com/wbrown/janus-datalog)](https://goreportcard.com/report/github.com/wbrown/janus-datalog)

*What if you never wrote a JOIN or a recursive CTE again, could time-travel through your data, and deployed it all as a single binary?*

```clojure
[:find ?name ?friend-name
 :where [?user :user/name ?name]
        [?user :user/friend ?friend]
        [?friend :user/name ?friend-name]]
```

No JOIN keyword. No ON clauses. Relationships follow naturally through shared variables.

```clojure
[[(connected ?a ?b) [?a :user/friend ?b]]
 [(connected ?a ?c) [?a :user/friend ?b] (connected ?b ?c)]]
```

Friends of friends, to any depth, is two rules. No `WITH RECURSIVE`, no stored procedure, no loop in the application. The engine iterates the rules to a fixpoint and, when you ask about one person, derives only what that person reaches.

## Why Janus?

Most databases make you choose:

- **Powerful queries** (Datomic, Datalog) → Complex deployment, expensive, JVM required
- **Simple deployment** (SQLite, embedded DBs) → Limited query expressiveness
- **Predictable performance** (Modern optimizers) → Statistics collection, stale plans, "it depends"
- **Multi-writer support** (CRDTs, distributed DBs) → Complex conflict resolution, eventual consistency headaches
- **New features** → Performance regressions, "features cost speed"

**Janus gives you all five:**

- **Datomic-style queries**: Joins, aggregations, subqueries, recursive rules, time-travel, history
- **Single Go binary**: No JVM, no external dependencies, just `go get`
- **No surprises**: Greedy planning without statistics, explicit error handling, predictable performance
- **CRDT storage**: Automatic conflict resolution, multi-replica ready, history is inherent
- **Fast by design**: CRDT semantics with optimized hot paths - no feature/performance tradeoff

Janus grew out of seven years of production Datalog over billions of facts in cybersecurity threat intelligence. It now runs stock option analysis, where a failed query means a bad decision, and language-model generation pipelines, where many model calls write into one shared world at once and any past prompt can be rebuilt exactly.

**Related work.** Martin Kleppmann argued in 2018 that Datalog and CRDTs belong together ([Kleppmann, 2018](https://martin.kleppmann.com/2018/02/26/dagstuhl-data-consistency.html)). CRDTlog writes CRDT semantics as executable Datalog programs and runs them on the Soufflé engine ([Yanakieva, Bieniusa and Dumbrava, 2026](https://arxiv.org/abs/2605.31569)). In Janus, Datomic-style queries and recursive rules run over CRDT storage, in one Go library.

## Quickstart

**Install:**

```bash
go get github.com/wbrown/janus-datalog
```

**Define your schema attributes as constants:**

```go
import (
    "github.com/wbrown/janus-datalog/datalog/db"
    "github.com/wbrown/janus-datalog/datalog/qb"
)

var (
    UserName = qb.Kw(":user/name")
    UserAge  = qb.Kw(":user/age")
)
```

**Write data:**

```go
d, _ := db.Open("my.db")
tx := d.NewTransaction()

alice := datalog.NewIdentity("user:alice")
tx.Add(alice, UserName.Keyword(), "Alice")
tx.Add(alice, UserAge.Keyword(), int64(30))
tx.Commit()
```

**Query it (Go-native):**

```go
e := qb.NewVar("e")
name := qb.NewVar("name")
age := qb.NewVar("age")

q := qb.Query().
    Find(name, age).
    Where(
        qb.Pat(e, UserName, name),
        qb.Pat(e, UserAge, age),
        qb.Gt(age, 21),
    ).
    MustBuild()

results, _ := d.Query(q)
```

**Output:**

```
[["Alice" 30]]
```

That's it. One import, one `Open()` call, one `Query()`. No schema required. No connection pools. No query tuning. Typos caught at compile time here, or refused at run time by a database opened with `WithRefuseUnknownAttributes` and a schema.

## Query Builder vs EDN Strings

Janus supports two ways to write queries:

### Query Builder (Recommended)

The `qb` package provides compile-time safety and IDE support:

```go
var (
    PersonName = qb.Kw(":person/name")
    PersonAge  = qb.Kw(":person/age")
)

e := qb.NewVar("e")
name := qb.NewVar("name")
age := qb.NewVar("age")

q := qb.Query().
    Find(name, age).
    Where(
        qb.Pat(e, PersonName, name),
        qb.Pat(e, PersonAge, age),
        qb.Gte(age, 21),
    ).
    MustBuild()

results, _ := d.Query(q)
```

**Why use it:**
- A typo like `":person/naem"` returns an empty result, or an error on a database opened with `WithRefuseUnknownAttributes`; `PersonName` catches it at compile time
- IDE autocomplete shows available attributes
- Refactoring is safe with find-replace
- Same `*Var` in multiple patterns = join (no string matching)

### EDN Strings (Fallback)

For REPL exploration, porting Datomic queries, or when you prefer Datalog syntax:

```go
results, _ := d.Query(`
    [:find ?name ?age
     :where [?e :person/name ?name]
            [?e :person/age ?age]
            [(>= ?age 21)]]
`)
```

**When to use:**
- Quick ad-hoc queries during development
- Porting existing Clojure/Datomic code
- Documentation showing Datalog equivalents

Both produce identical results. All database methods accept either form.

See [docs/reference/QUERY_BUILDER.md](docs/reference/QUERY_BUILDER.md) for complete query builder documentation.

## Running Examples

The `examples/` directory contains 15 working examples covering the full API. Run from the repository root:

```bash
# Start here
go run -tags example examples/getting_started.go

# Query builder
go run -tags example examples/query_builder.go
```

See [`examples/README.md`](examples/README.md) for the full learning path.

## Tutorial

### Your First Query

The simplest query: find all users.

```go
[:find ?user
 :where [?user :user/name _]]
```

The `_` is a wildcard – it matches anything but doesn't bind a variable. This query says "find entities that have a `:user/name` attribute."

### Joins Happen Automatically

Want to find friends?

```go
[:find ?name ?friend-name
 :where [?user :user/name ?name]
        [?user :user/friend ?friend]
        [?friend :user/name ?friend-name]]
```

Variables that appear in multiple patterns create natural joins. The query planner figures out the optimal order.

### Filters and Comparisons

```go
[:find ?name ?age
 :where [?user :user/name ?name]
        [?user :user/age ?age]
        [(>= ?age 21)]
        [(< ?age 65)]]
```

Predicates apply as soon as their variables are available. You can also chain comparisons:

```go
[(< 21 ?age 65)]  ; Age between 21 and 65
```

### Computed Values

```go
[:find ?name ?total
 :where [?order :order/person ?person]
        [?person :user/name ?name]
        [?order :order/price ?price]
        [?order :order/tax ?tax]
        [(+ ?price ?tax) ?total]]
```

Expression clauses compute new values. The result gets bound to the variable on the right.

### Database Functions

Handle missing attributes gracefully with database functions:

```go
; Return nickname if exists, otherwise "Anonymous"
[:find ?name ?display
 :where [?user :user/name ?name]
        [(get-else $ ?user :user/nickname "Anonymous") ?display]]

; Filter to users without email addresses
[:find ?name
 :where [?user :user/name ?name]
        [(missing? $ ?user :user/email)]]

; Return nickname if exists, otherwise each user's own fallback
[:find ?name ?display
 :where [?user :user/name ?name]
        [?user :user/fallback ?fallback]
        [(get-else $ ?user :user/nickname ?fallback) ?display]]

; Use first available: nickname → fullname → email
[:find ?id ?attr ?display
 :where [?user :user/id ?id]
        [(get-some $ ?user :user/nickname :user/fullname :user/email) [?attr ?display]]]
```

The first argument is the source the function reads: `$`, or a named source such as `$build`. These functions look up attributes at query time:
- `get-else` – returns attribute value or default
- `missing?` – filters to entities lacking an attribute (or binds boolean)
- `get-some` – binds the first listed attribute the entity carries and its value, `[?attr ?value]`; an entity carrying none of them is dropped

### Aggregations

```go
[:find ?dept (avg ?salary) (count ?emp)
 :where [?emp :employee/dept ?dept]
        [?emp :employee/salary ?salary]
 :order-by [[?dept :asc]]]
```

Aggregations group by the non-aggregated variables. The `:order-by` clause sorts the results.

Available aggregations: `sum`, `count`, `avg`, `min`, `max`

### Time Travel

Every fact is timestamped. Historical state is read through a database handle. `d.AsOf(elementID)` reads the state as of a commit. `d.History()` reads every datom. Both are shown under History Queries below. A query extracts time components:

```go
[:find ?stock (max ?price)
 :where [?bar :bar/stock ?stock]
        [?bar :bar/time ?t]
        [(year ?t) ?y]
        [(= ?y 2024)]
        [?bar :bar/high ?price]]
```

Time functions: `year`, `month`, `day`, `hour`, `minute`, `second`

### History Queries (Time-Travel)

All writes are preserved with CRDT semantics - history is inherent:

```go
// Make changes over time
tx := d.NewTransaction()
tx.Add(alice, datalog.NewKeyword(":user/name"), "Alice")
tx.Commit()  // Lamport 1

tx2 := d.NewTransaction()
tx2.Add(alice, datalog.NewKeyword(":user/name"), "Alicia")  // LWW: replaces "Alice"
tx1ID, _ := tx2.Commit()  // Lamport 2

// Query current state - returns latest value (LWW semantics)
d.Query(`[:find ?name :where [_ :user/name ?name]]`)
// Returns: [["Alicia"]]

// Query ALL historical values — no CRDT resolution
hist := d.History()
hist.Query(`[:find ?name ?tx :where [_ :user/name ?name ?tx]]`)
// Returns: [["Alice" <ElementID@1>] ["Alicia" <ElementID@2>]]

// Query value as of a specific transaction
asOf := d.AsOf(tx1ID)  // tx1ID is datalog.ElementID from Commit()
asOf.Query(`[:find ?name :where [_ :user/name ?name]]`)
// Returns: [["Alice"]]
```

**Key concepts:**
- CRDT storage preserves all writes with ElementIDs (Lamport + ReplicaID)
- Current-state queries return resolved values (LWW for cardinality-one)
- `d.History()` returns a new `*DB` handle — all datoms, no CRDT resolution
- `d.AsOf(elementID)` returns a new `*DB` handle with CRDT-resolved state at a point in time
- `Commit()` returns `datalog.ElementID` for use with `AsOf()`

### Subqueries

When you need scoped aggregations:

```go
[:find ?symbol ?date ?daily-max
 :where [?s :symbol/ticker ?symbol]
        [?b :bar/symbol ?s]
        [?b :bar/date ?date]
        [(q [:find (max ?high)
             :in $ ?sym ?d
             :where [?bar :bar/symbol ?sym]
                    [?bar :bar/date ?d]
                    [?bar :bar/high ?high]]
            $ ?s ?date) [[?daily-max]]]]
```

The `q` function runs a sub-query with its own `:find` and `:where` clauses. The call passes `$` and the inputs the inner `:in` declares, and the results join the outer query under the binding.

### Rules and Recursion

A rule set declares predicates. Pass it as the `%` input and invoke a predicate as a clause. A rule that invokes itself is a transitive closure:

```clojure
;; connected: friends, friends of friends, to any depth
[[(connected ?a ?b) [?a :user/friend ?b]]
 [(connected ?a ?c) [?a :user/friend ?b] (connected ?b ?c)]]
```

```clojure
[:find ?name
 :in $ % ?alice
 :where (connected ?alice ?u)
        [?u :user/name ?name]]
```

```go
rules, _ := parser.ParseRules(connectedRules)
results, _ := d.Query(query, rules, alice)
```

Each recursive predicate evaluates to a fixpoint, semi-naively: an iteration runs the rules over the tuples the one before it added, and the closure is complete when an iteration adds nothing. An invocation with a bound argument, `?alice` here, is rewritten by magic sets, so it derives what that binding reaches and not the whole graph.

Negation stratifies. A predicate that negates another is evaluated after the other is complete:

```clojure
[(isolated ?u) [?u :user/name _] (not (connected _ ?u))]
```

A cycle through negation is refused when the rule set is built, as are an unsafe rule, an arity mismatch and an unknown predicate, each as a typed error naming its parts.

The query builder has the same forms:

```go
UserFriend := qb.Kw(":user/friend")

a, b, c := qb.NewVar("a"), qb.NewVar("b"), qb.NewVar("c")
connected := qb.MustRuleSet(
    qb.DefineRule("connected", a, b).Where(qb.Pat(a, UserFriend, b)),
    qb.DefineRule("connected", a, c).Where(qb.Pat(a, UserFriend, b), qb.Rule("connected", b, c)),
)

start, u, name := qb.NewVar("start"), qb.NewVar("u"), qb.NewVar("name")
q := qb.Query().
    Find(name).
    In(qb.DB, qb.Rules, qb.Scalar(start)).
    Where(qb.Rule("connected", start, u), qb.Pat(u, UserName, name)).
    MustBuild()

results, _ := d.Query(q, connected, alice)
```

An evaluation is bounded by `MaxRuleIterations` and `MaxDerivedTuples`, both opt-in, and a query's context cancels a fixpoint at its next iteration. Every iteration reads the one snapshot the query reads.

See [docs/reference/RULES.md](docs/reference/RULES.md) for required-binding heads, the magic-set rewrite, rules inside `not`, `or` and subqueries, the error types, and the events an annotation handler sees.

### Multi-Source Queries

Query across multiple data sources — databases, in-memory facts, or Go slices — in a single query. Sources are declared in `:in` and referenced in `:where` patterns:

```go
[:find ?name ?role
 :in $users $perms
 :where [$users ?u :user/name ?name]
        [$users ?u :user/id ?uid]
        [$perms ?p :perm/user-id ?uid]
        [$perms ?p :perm/role ?role]]
```

Shared variables (`?uid`) create joins across sources automatically.

**Execution with `WithSources`:**

```go
results, err := usersDB.Query(query,
    storage.WithSources(map[query.Symbol]executor.PatternMatcher{
        query.Symbol("$users"): usersDB,
        query.Symbol("$perms"): permsDB,
    }),
)
```

**Query builder:**

```go
users := qb.Source("$users")
e, name := qb.NewVar("e"), qb.NewVar("name")

q := qb.Query().
    Find(name).
    In(users).
    Where(qb.PatFrom(users, e, qb.Kw(":user/name"), name)).
    MustBuild()
```

**Source types:**
- `*storage.Database` — cross-database joins
- `db.OpenMemory()` — in-memory facts, written through a transaction
- `db.NewSliceSource(items, schema)` — a Go slice's facts via an attribute schema, as a memory database

See [docs/reference/MULTI_SOURCE.md](docs/reference/MULTI_SOURCE.md) for the complete reference.

### Schema (Optional)

Schema is **completely optional** but provides type safety, cardinality, and domain constraints:

```go
import (
    "github.com/wbrown/janus-datalog/datalog/db"
    "github.com/wbrown/janus-datalog/datalog/schema"
)

// Define schema with builder API
s, _ := schema.NewBuilder().
    Attribute(":user/name").Type(schema.TypeString).Add().
    Attribute(":user/email").Type(schema.TypeString).Unique(schema.UniqueValue).Add().
    Attribute(":user/tags").Type(schema.TypeString).Many().Add().
    Attribute(":user/bio").Type(schema.TypeString).NeverZeroValue().Add().
    Build()

// Create database with schema
d, _ := db.Open("my.db", db.WithSchema(s))
```

**What schema gives you:**
- **Type validation** at `Add()` time – catch type errors immediately
- **Uniqueness** – a read-time resolution rule: writes always succeed, and `LookupByUnique` answers who owns a value
- **Cardinality** – `many` (add-wins set) and `vector` (ordered RGA); Pull API returns arrays instead of single values
- **Never-zero-value** – `:db/neverZeroValue` declares that the type's zero (`""`, `0`, `false`, ...) is not a value: `Add`/`Set` reject it and the struct writer omits a field holding it, so a plain Go field is an exact presence test

**Performance:** type checking is paid at `Add()` time; uniqueness costs nothing at write time. Reads unaffected.

Or define schema via EDN file:

```clojure
{:user/name   {:db/valueType :db.type/string}
 :user/email  {:db/valueType :db.type/string
               :db/unique    :db.unique/value}
 :user/tags   {:db/valueType   :db.type/string
               :db/cardinality :db.cardinality/many}
 :user/bio    {:db/valueType      :db.type/string
               :db/neverZeroValue true}}
```

See [docs/reference/SCHEMA.md](docs/reference/SCHEMA.md) for complete documentation.

### Pull API

Retrieve entity attributes declaratively:

```go
// In queries
[:find (pull ?user [:user/name :user/age])
 :where [?user :user/active true]]

// Standalone
result, _ := d.Pull(userId, `[:user/name :user/email {:user/friends [:user/name]}]`)
```

**Features:**
- Nested reference following with cycle detection
- Wildcard `[*]` for all attributes
- Default values: `(default :attr "fallback")`
- **9× faster than equivalent queries**

See [DATOMIC_COMPATIBILITY.md](DATOMIC_COMPATIBILITY.md) for Pull API details.

### Struct Reflection API

For Go developers, janus-datalog provides a reflection-based API that maps structs directly to datoms:

```go
import (
    "github.com/wbrown/janus-datalog/datalog/db"
    "github.com/wbrown/janus-datalog/datalog/reflect"
)

// Define your domain type with struct tags
type Person struct {
    ID      datalog.Identity `datalog:"-,id"`     // Entity identity
    Name    string           `datalog:"name"`     // → :person/name
    Age     int64            `datalog:"age"`      // → :person/age
    Tags    []string         `datalog:"tags"`     // → :person/tags (many)
    Manager *Person          `datalog:"manager"`  // → :person/manager (ref)
}

// Generate schema from struct
schema, _ := reflect.SchemaFromStruct(Person{})
d, _ := db.Open("my.db", db.WithSchema(schema))

// Write structs directly
alice := &Person{Name: "Alice", Age: 30, Tags: []string{"dev", "lead"}}
tx := d.NewTransaction()
aliceID, _ := tx.SaveStruct(alice)  // ID generated when the ID field is empty
tx.Commit()
// alice.ID is now populated

// Read into structs
var loaded Person
d.PullInto(aliceID, &loaded)
fmt.Println(loaded.Name)  // "Alice"
fmt.Println(loaded.Tags)  // ["dev", "lead"]
```

**Features:**
- Schema generation from struct definitions
- Automatic namespace derivation: `type PersonInfo` → `:person-info/...`
- Cardinality inference: slices become cardinality-many
- Auto-generated unique IDs with crypto/rand
- Reference handling via nested struct pointers

See [docs/reference/REFLECT.md](docs/reference/REFLECT.md) for complete documentation.

### QueryInto API

Query directly into typed Go structs - no manual tuple iteration:

```go
// Define result struct with datalog tags
type TradeResult struct {
    Symbol string    `datalog:"?symbol"`
    Price  float64   `datalog:"?price"`
    Volume int64     `datalog:"?volume"`
}

// Query into typed slice
var results []TradeResult
err := d.QueryInto(&results, `
    [:find ?symbol ?price ?volume
     :where [?t :trade/symbol ?symbol]
            [?t :trade/price ?price]
            [?t :trade/volume ?volume]]
`)

for _, r := range results {
    fmt.Printf("%s: $%.2f (%d shares)\n", r.Symbol, r.Price, r.Volume)
}
```

**Works with aggregates too:**

```go
type DeptStats struct {
    Dept      string  `datalog:"?dept"`
    AvgSalary float64 `datalog:"(avg ?salary)"`  // Tag matches :find exactly
    HeadCount int64   `datalog:"(count ?emp)"`
}

var stats []DeptStats
d.QueryInto(&stats, `
    [:find ?dept (avg ?salary) (count ?emp)
     :where [?e :employee/dept ?dept]
            [?e :employee/salary ?salary]]
`)
```

**Single result queries:**

```go
var result TradeResult
err := d.QueryOneInto(&result, `[:find ?symbol ?price ?volume :where ...]`)
// Returns ErrNotFound if no results, ErrMultipleResults if >1
```

**Type-safe queries with QueryFor[T]:**

The query builder can derive variables directly from your result struct, eliminating string synchronization between `NewVar()` calls and struct tags:

```go
type PersonResult struct {
    Name string `datalog:"?name"`
    Age  int64  `datalog:"?age"`
}

q := qb.QueryFor[PersonResult]()
f := &q.F
e := qb.NewVar("e")

query := q.Where(
    qb.Pat(e, PersonName, q.Find(&f.Name)),  // &f.Name -> ?name
    qb.Pat(e, PersonAge, q.Find(&f.Age)),    // &f.Age -> ?age
    qb.Gt(q.V(&f.Age), 21),
).MustBuild()

var results []PersonResult
d.QueryInto(&results, query)  // tags guaranteed to match
```

- `q.Find(&f.Field)` - returns `*Var` and adds to Find clause
- `q.V(&f.Field)` - returns `*Var` without adding to Find (for predicates)
- Rename a struct field → compile error forces you to update usages
- Typo in tag → caught when QueryInto tests fail

See [docs/reference/QUERY_INTO.md](docs/reference/QUERY_INTO.md) for complete documentation.

## What Makes Janus Different

### Recursive Rules on a Relational-Algebra Core

Recursion is part of the query language. A rule set, passed as `%` in Datomic's syntax, declares predicates a query invokes as clauses, and a rule that invokes itself is a closure. What the engine does with one:

- **A fixpoint, semi-naively.** Each recursive stratum iterates until an iteration adds nothing, and each iteration runs the rules over the tuples the one before it added, never over the whole relation again.
- **Magic sets.** An invocation with a bound argument rewrites the rule set for its binding pattern, so asking what one node reaches derives that node's reach and nothing else.
- **Stratified negation.** A rule may negate a predicate from an earlier stratum. A cycle through negation is refused when the set is built, as are an unsafe rule, an arity mismatch and an unknown predicate.
- **Required-binding heads.** `[(succ [?n] ?m) [(+ ?n 1) ?m]]` computes from arguments the caller binds, as Datomic's form does.
- **Rules wherever a pattern stands.** Inside `not`, `not-join`, `or`, `or-join`, `or-default` and subqueries. An invocation inside a form is evaluated once per execution of the form and continued across the windows of its subject, so each tuple is derived once however the subject streams.
- **Bounded and cancellable.** `MaxRuleIterations` and `MaxDerivedTuples` bound an evaluation, and a query's context stops a fixpoint at its next iteration. Every iteration reads the query's one snapshot.
- **Planned once.** Every rule body a query can run is planned at `PlanQuery`, as a query of its own under the same planner options, and the plan carries each invocation's evaluation. `Explain` refuses a body `Query` would refuse, and executing an explained query plans no body.

Underneath, a query with no rule invocation compiles to projection (π), selection (σ) and joins (⋈), and nothing else: one sequence of relational operations the planner orders and the executor streams. The fixpoint sits on that same algebra, so a rule body is an ordinary query.

See [docs/reference/RULES.md](docs/reference/RULES.md) for the rules, [RELATIONAL_ALGEBRA_OVERVIEW.md](RELATIONAL_ALGEBRA_OVERVIEW.md) for the algebra, or [docs/papers/PAPER_PROPOSAL_2_DATALOG_AS_RELATIONAL_ALGEBRA.md](docs/papers/PAPER_PROPOSAL_2_DATALOG_AS_RELATIONAL_ALGEBRA.md) for the research paper proposal on the non-recursive core.

### Greedy Planning Without Statistics

Traditional databases: Collect statistics → Build cost model → Explore plan space → Choose "optimal" plan
**Overhead:** Statistics storage (~1% of DB), ANALYZE commands, planning time (5-50ms), staleness issues

**Janus:** Look at query structure → Order by symbol connectivity → Execute

**Why this works:**

Pattern-based queries have **visible selectivity**:

```datalog
[?s :symbol/ticker "NVDA"]     ; Concrete value = obviously selective
[?p :price/symbol ?s]           ; Natural join path via ?s
[?p :price/time ?t]             ; Progressive refinement
```

The query structure tells you the selectivity. No statistics needed.

**Results:**

- Planning time: 15 microseconds (1000× faster than cost-based)
- Zero statistics overhead
- No staleness issues
- Predictable performance

**Trade-off:** This works for pattern-based queries (90%+ of Datalog). If you're writing SQL-style queries with parameterized WHERE clauses, cost-based optimization is still better.

See [docs/papers/STATISTICS_UNNECESSARY_PAPER_OUTLINE.md](docs/papers/STATISTICS_UNNECESSARY_PAPER_OUTLINE.md) for the full characterization.

### Streaming Execution

Janus uses **iterator composition** instead of materializing intermediate results:

```
Pattern → Iterator → Filter → Iterator → Join → Iterator → ...
```

**Benefits:**

- **2.22× faster** on low-selectivity filters (verified)
- **52% memory reduction** (up to 91.5% on large datasets)
- **4.06× speedup** from iterator composition alone
- Handles queries that would OOM other engines
- Lazy evaluation means you only compute what you need

Inspired by Clojure's lazy sequences, but with relational algebra semantics.

See [docs/papers/PAPER_PROPOSAL_3_FUNCTIONAL_STREAMING.md](docs/papers/PAPER_PROPOSAL_3_FUNCTIONAL_STREAMING.md) for the research proposal.

### Custom Storage Compression

Janus ships its own **LZ77+FSE compression codec** for value storage —
written from scratch, not a vendored library. Values get compressed
transparently; queries see decompressed data.

**Verified ratios:**

| Data shape | Ratio |
|------------|-------|
| English prose (1KB) | 3.6× |
| Source code | 10.6× |
| EDN structured data | 12.9× |
| Repetitive binary | 12.7× |
| Repeated text (50KB) | 110× |

**Throughput on Apple M5 Max:** 2.1–2.4 GB/s decompression (6–7
allocations per 1KB value); 24–37 µs per 1KB–4KB compression.

**Why custom:** the codec has to be **deterministic** — identical input
must produce identical bytes — because compressed values land in the
content-addressed Tier-3 blob store and dedup correctness depends on it.
Off-the-shelf compressors don't promise this; janus's does (verified by
1000× repeated-compression tests and a concurrent-goroutine stress
test). The `#lzj` EDN tagged literal preserves compressed form through
export and import.

### Eight Indices, No Separate Value Storage

Every datom is stored as a fixed-layout key — the **key contains every
field**: entity, attribute, value, transaction ID, CRDT op, and (for
RGA vectors) the AfterRef pointer. The BadgerDB "value" slot is empty.

Three consequences:

- **No covering-index special case.** All eight indices are covering
  indices by construction. Range scans return complete datoms without a
  separate fetch — no pointer chase, no tuple-store lookup.
- **~50% less storage** than the "index keys + separate value table"
  layout most databases use. The values aren't elsewhere; they're in
  the key.
- **CRDT resolution is index ordering.** EATV stores Tx with bitwise
  NOT so the first key under each `(E, A)` prefix is the LWW winner.
  Reading the current value of an attribute is a single forward seek.

The eighth index — **ATEV** (`[A][Tx↓][E][V]`) — puts Tx↓ ahead of E, so
an A-bound, Tx-bound, V-unbound pattern seeks straight to the
transaction: AsOf-by-attribute scans, which is the job it does today.
The same layout makes the first key under any `[A]` prefix the **global
max-Tx datom for that attribute**, so "newest Tx anywhere under A" is
one O(1) (~1 µs) seek regardless of how many datoms exist under A —
**555× faster than scanning at 10,000 datoms per attribute**. The cache
gate that consumed that high-water mark was removed in v0.15.0, never
having been wired to a production caller; the index property is
unaffected and a gate can be rebuilt on it.

### Explicit Error Handling

Many Datalog engines will happily create Cartesian products that explode your memory. Janus **detects and rejects** them:

```
Query resulted in 3 disjoint relation groups - Cartesian products not supported
```

This happens when you write a query with no join paths between patterns. Instead of silently creating billions of tuples, Janus fails fast with a clear error.

**Design philosophy:** Better to error explicitly than succeed unexpectedly.

### CRDT-Backed Storage

**The differentiator.** Most databases assume a single writer. Most CRDT implementations sacrifice query power. Janus gives you both - and makes it faster.

**Janus uses CRDT semantics** (Conflict-free Replicated Data Types) at the storage layer:

| Cardinality | Strategy | Behavior |
|-------------|----------|----------|
| **One** | LWW (Last-Writer-Wins) | Higher Lamport timestamp wins automatically |
| **Many** | Add-Wins Set | Concurrent add + remove → add wins (no lost data) |
| **Vector** | RGA (Replicated Growable Array) | Ordered sequences with deterministic merge |

**What this enables:**

```go
// Each write gets a unique ElementID (Lamport clock + ReplicaID)
tx := d.NewTransaction()
tx.Add(alice, UserName.Keyword(), "Alice")   // ElementID: (Lamport=1, Replica=42)
tx.Commit()

tx2 := d.NewTransaction()
tx2.Add(alice, UserName.Keyword(), "Alicia") // ElementID: (Lamport=2, Replica=42)
tx2.Commit()

// Current value: "Alicia" (higher Lamport wins)
// But "Alice" is preserved - query it with d.History()
```

**Multi-replica scenarios:**
- Two replicas can accept writes independently (offline-first)
- Bringing two replicas together today means export/import (`ExportBinary` /
  `ImportBinary`) — there is no single-call merge, and import is specified for a
  fresh target database rather than an incremental fold-in. A first-class merge
  is designed but unbuilt; see `docs/proposals/TRANSACTION_ENVELOPES.md`.
- Conflicts resolve deterministically - same result on all nodes
- No coordination required, no conflict resolution callbacks

**Three temporal modes:**
- Every write is preserved with its ElementID (Lamport + ReplicaID)
- `d.History()` returns a new `*DB` handle — all datoms, no CRDT resolution
- `d.AsOf(elementID)` returns a new `*DB` handle with CRDT-resolved state at a specific point in time
- `Commit()` returns `datalog.ElementID` for use with `AsOf()`

**Why this matters:**
- **Edge computing**: Devices work offline, sync when connected
- **Multi-process**: Multiple writers to same database, no locks needed
- **Audit trails**: Complete history without explicit versioning
- **Time-travel**: Query any point in time, debug what changed
- **No performance penalty**: Actually **1.9× faster** than before we added CRDT

This is the same class of algorithms used by Automerge, Riak, and CockroachDB - but integrated into a Datalog query engine that's faster with CRDTs than without them.

## Performance

**Summary:** Production-ready performance for 100K-100M+ datoms. All numbers are **measured** from actual benchmarks.

### A Real Workload Against Persistent Storage

The benchmark below isn't a synthetic micro-test — it's the shape of a
real financial-analysis query against the BadgerDB-backed store:

```clojure
[:find ?bar ?time ?high ?low ?close ?volume
 :where [?s :symbol/ticker "CRWV"]   ; bind one symbol (1 of 3)
        [?bar :price/symbol ?s]       ; 3,900 bars under it
        [?bar :price/time ?time]      ; ← 6 self-joins on ?bar:
        [?bar :price/high ?high]      ;   each attribute is a separate
        [?bar :price/low ?low]        ;   datom; result rows are
        [?bar :price/close ?close]    ;   assembled by joining them
        [?bar :price/volume ?volume]  ;   onto the same bar entity
        [(day ?time) ?d]              ; per-tuple time extraction
        [(= ?d 5)]]                   ; filter to day 5 → 390 bars
```

**What this exercises:**

- 7-pattern join across ~82,000 persistent datoms (11,700 OHLC bars ×
  7 attributes + 3 symbols), all on disk via BadgerDB
- 6-way self-join on `?bar` — every result row is assembled by
  rendezvousing six separate attribute datoms on the same entity. This
  is exactly the join-ordering shape that historically OOMs naive
  Datalog engines if the planner picks badly
- A `(day ?t)` time-extraction expression in the hot path — the
  executor can't push the whole query to storage, it has to evaluate
  per candidate
- 0.5% terminal selectivity: 390 result rows out of 81,903 datoms in
  the working set

**Measured (Apple M5, current main):**

| Result | Value |
|--------|-------|
| Time | 27ms |
| Memory | 32MB |
| Allocations | ~503K |

That's roughly 70 µs end-to-end per result tuple — including the six
attribute joins, the time-function expression, and the day filter —
over persistent storage, not in-memory. CRDT features add nothing to
this number; the storage layer is designed for both.

### Key Results

- **1.9× faster** with CRDT storage (vs pre-CRDT baseline)
- **4.06× faster** iterator composition with 89% memory reduction
- **2.22× faster** streaming execution with 52% memory reduction
- **555× faster** attribute high-water-mark seek (ATEV index, 10K datoms/attr)
- **44 µs** for simple queries (e.g. attribute lookup, 1–3 patterns)
- **21–27 ms** for complex 7-pattern queries with predicate pushdown (OHLC shape, persistent storage)
- **2–4 s** for OHLC monthly-aggregation queries with 4 subqueries

### Architectural Wins

| Optimization | Speedup | What It Does |
|--------------|---------|--------------|
| CRDT + allocation optimization | 1.9× | Hot path allocation elimination |
| Iterator composition | 4.06× | Lazy evaluation without materialization |
| Streaming execution | 2.22× | Avoid intermediate result materialization |
| Predicate pushdown | 1.58–2.78× | Filter at storage layer (scales with dataset size) |
| Time-range scanning | 4× | Multi-range queries for OHLC data |
| ATEV attribute high-water seek | 2.2× – 555× | O(1) newest-Tx-under-A seek; replaces an O(datoms-for-A) scan |
| Conditional aggregate rewriting | 7.7× | Correlated aggregate subqueries — folded into the algebra optimizer |
| Identity & Keyword interning | 6.26× | Pointer-equality joins; lock-free intern caches |
| Value elimination (keys-only) | ~50% storage | Every datom field lives in the key; the value slot is empty |
| LZ77+FSE compression | 3.6–13× ratio | Custom-owned codec, 2.1–2.4 GB/s decompression, deterministic |

### Scale Characteristics

- **100K-1M datoms**: Excellent (sub-second simple queries)
- **1M-10M datoms**: Good (all query types)
- **10M-100M datoms**: Tested and working (scales predictably)
- **500M+ datoms**: Large config tested successfully

### Design Trade-offs

**We chose correctness over raw speed:**

- Explicit Cartesian product detection (errors instead of OOM)
- Better algorithms over micro-optimizations

**Philosophy:** Make the right thing fast, not the fast thing easy to misuse.

For complete benchmark results, see [PERFORMANCE_STATUS.md](PERFORMANCE_STATUS.md).

## Production Validation

Janus isn't a research project – it's built from production experience.

### LookingGlass ScoutPrime (2014-2021)

- **Domain:** Cybersecurity threat intelligence
- **Scale:** Billions of facts
- **Duration:** 7 years in production
- **Architecture:** Distributed Datalog over Elasticsearch
- **Patent:** US10614131B2 (phase-based query planning)

**Lesson learned:** Elasticsearch constraints forced phase decomposition, which turned out to be the right abstraction.

### Financial Analysis Application (2025-present)

- **Domain:** Stock option analysis
- **Stakes:** Real money, real decisions
- **Workload:** Time-series OHLC queries with 4 subqueries
- **Requirements:** Real-time analysis, no query failures

**Use case that drove development:**

Analyzing stock option positions required:
- Historical price queries (time-travel)
- Aggregations across multiple timeframes
- Complex joins (symbols → prices → time ranges)
- Predictable performance (bad queries = bad decisions)

**Why Janus exists:** When real money is on the line, your database can't have surprises.

## Architecture

### Datom: The Fundamental Unit

```go
type Datom struct {
    E        Identity   // Entity (SHA1 hash + L85 encoding)
    A        Keyword    // Attribute (e.g., :user/name)
    V        Value      // Any value (interface{})
    Tx       ElementID  // 16-byte (Lamport, ReplicaID) for CRDT causal ordering
    Op       CRDTOp     // None / Add / Remove / RGA-Insert / RGA-Tombstone
    AfterRef ElementID  // RGA position reference (only set when Op.HasAfterRef())
}
```

Every fact is a datom. The entire database is just a collection of datoms with multiple indices.

### Eight Indices for Fast Queries

| Index | Primary Use Case |
|-------|-----------------|
| **EAVT** | Find all facts about an entity (cardinality-many) |
| **EATV** | Current value for entity+attribute (cardinality-one LWW) |
| **AEVT** | Find all entities with an attribute |
| **AETV** | A-primary CRDT queries (cardinality-one LWW) |
| **ATEV** | AsOf-by-attribute scans (A-bound + Tx-bound + V-unbound) |
| **AVET** | Find entities by attribute value |
| **VAET** | Reverse lookup (who references this entity?) |
| **TAEV** | Time-based queries |

The EATV, AETV, and ATEV indices store Tx with bitwise NOT for descending order, enabling O(1) current-value lookup (first entry = highest Tx = LWW winner). ATEV's `[A][Tx↓][E][V]` ordering also gives an O(1) "newest Tx anywhere for this attribute" seek. The query planner picks the best index based on which values are bound in your pattern.

### Type System: Direct Go Types

**No wrapper types. No value encoding at query time.**

```go
// Values are just interface{} containing:
string              // Text
int64               // Integers
float64             // Decimals
bool                // Booleans
time.Time           // Timestamps
[]byte              // Binary data
Identity            // Entity references
Keyword             // When keywords are values
Symbol              // EDN symbols as first-class values
```

This keeps the query engine simple and fast. Type conversions happen once at storage time.

### Query Execution: Relations All The Way Down

```
Query → Phases → Patterns → Storage Scans → Relations
Relations → Joins → Relations → Filters → Relations
Relations → Aggregations → Relations → Output
```

Every step produces a `Relation` (a set of tuples with named symbols). The entire execution is just relational algebra operations composed together.

**Key abstraction:**

```go
type Relation interface {
    Symbols() []query.Symbol
    Properties() executor.RelationProperties
    Iterator() executor.Iterator
    Project(symbols []query.Symbol) (executor.Relation, error)
    Select(pred func(executor.Tuple) bool) executor.Relation
    Join(other executor.Relation) executor.Relation
    Materialize() executor.Relation
    // ... sorting, predicates, functions, semi/anti joins, aggregation
}
```

External relation implementations may return an empty `RelationProperties`
value when they cannot prove ordering or candidate-key guarantees.

See [ARCHITECTURE.md](ARCHITECTURE.md) for the complete system architecture.

### L85 Encoding: Human-Readable External Representation

Janus includes **L85 encoding** – a custom Base85 variant that preserves sort order:

```
20 bytes → 25 characters (vs 28 for Base64)
Space efficient + sort preserving + human readable
```

This enables:
- Stable identity and byte representation in EDN
- Copy/paste values between systems
- Lexicographic sorting without decoding
- URL and JSON safe

Physical storage keys use one binary format. L85 is reserved for external text
representations such as identities and export/import data.

See implementation in `datalog/codec/l85.go`.

## Research Contributions

Janus has produced several research-worthy contributions. Five paper proposals/outlines are available in [docs/papers/](docs/papers/):

### Papers Ready to Write

1. **[Convergent Evolution](docs/papers/CONVERGENT_EVOLUTION_PAPER_OUTLINE.md)** - How storage constraints led to rediscovering classical query optimization
2. **[Statistics Unnecessary](docs/papers/STATISTICS_UNNECESSARY_PAPER_OUTLINE.md)** - When pattern-based queries don't need cardinality statistics

### Paper Proposals

3. **[Pure Relational Algebra](docs/papers/PAPER_PROPOSAL_2_DATALOG_AS_RELATIONAL_ALGEBRA.md)** - Implementing Datalog's non-recursive core with only π, σ, ⋈
4. **[Functional Streaming](docs/papers/PAPER_PROPOSAL_3_FUNCTIONAL_STREAMING.md)** - Applying lazy evaluation and immutability to query execution

See [docs/papers/README.md](docs/papers/README.md) for complete details.

**Production + research = better systems.** These aren't toy examples – they're lessons learned from processing billions of facts.

## Documentation

### Getting Started

- **[docs/reference/QUERY_BUILDER.md](docs/reference/QUERY_BUILDER.md)** - Go-native query builder (recommended)
- **[ARCHITECTURE.md](ARCHITECTURE.md)** - System architecture and design decisions
- **[DATOMIC_COMPATIBILITY.md](DATOMIC_COMPATIBILITY.md)** - Feature comparison (~90% compatibility)
- **[DOCUMENTATION_INDEX.md](DOCUMENTATION_INDEX.md)** - Complete documentation guide

### Deep Dives

- **[docs/reference/RULES.md](docs/reference/RULES.md)** - Rules: the `%` input, recursion to a fixpoint, stratified negation, bounds and cancellation
- **[docs/reference/MULTI_SOURCE.md](docs/reference/MULTI_SOURCE.md)** - Multi-source queries: cross-database joins, in-memory sources, Go slices
- **[RELATIONAL_ALGEBRA_OVERVIEW.md](RELATIONAL_ALGEBRA_OVERVIEW.md)** - How queries become algebra
- **[PERFORMANCE_STATUS.md](PERFORMANCE_STATUS.md)** - Measured performance and benchmarks
- **[docs/reference/PLANNER_OPTIONS.md](docs/reference/PLANNER_OPTIONS.md)** - Planner/executor options: defaults, opt-in flags, and what each one does

### Development

- **[CLAUDE.md](CLAUDE.md)** - Architectural guidance for contributors
- **[TODO.md](TODO.md)** - Roadmap and priorities

## Examples

See [`examples/README.md`](examples/README.md) for the full list of 15 examples with a suggested learning path. Start with:

```bash
go run -tags example examples/getting_started.go
```

## Running Tests

```bash
# The full gate: the native suite, the examples compile check, and the js/wasm contracts
make test

# Specific package, for iteration
go test ./datalog/executor -v

# With coverage
go test ./... -cover
```

`go test ./...` alone runs the native suite only. The `examples/` files are each a `package main` behind the `example` build tag, so only `make test-examples` compiles them. `make test-wasm` runs the js/wasm contracts.

Test suite includes:
- Unit tests for all core components
- Integration tests for query execution
- Benchmark tests for performance tracking
- Example-based tests for documentation

## Contributing

We welcome contributions! Here's how to get started:

1. **Understand the architecture**: Read [CLAUDE.md](CLAUDE.md) and [ARCHITECTURE.md](ARCHITECTURE.md)
2. **Check the roadmap**: See [TODO.md](TODO.md) for current priorities
3. **Review performance lessons**: Read [PERFORMANCE_STATUS.md](PERFORMANCE_STATUS.md)
4. **Run the tests**: `make test` should pass
5. **Follow Go idioms**: Simple functions over complex abstractions

**Areas where we'd love help:**

- Additional aggregation functions (e.g., distinct, median)
- WASM / in-memory backend (`db.OpenMemory`, host-managed Export/Import persistence)
- Query optimization with statistics (for SQL-style workloads)
- Documentation improvements

**Before starting major work**, please open an issue to discuss the approach.

## Datomic Compatibility

Janus implements **~90% of Datomic's feature set** (weighted by typical usage), focusing on the most commonly used features:

**Implemented:**
- Core queries: Patterns, joins, variables
- Predicates: Comparisons, expressions
- Aggregations: sum, count, avg, min, max
- Subqueries: Full q support
- Time queries: as-of, time functions
- History queries: Full audit trail with `d.History().Query()`
- Pull API: Nested references, cycle detection, wildcards
- Schema: Type validation, cardinality (one/many/vector), uniqueness, never-zero-value domain constraint
- Storage: Persistent BadgerDB backend
- NOT/OR clauses: `(not ...)`, `(not-join ...)`, `(or ...)`, `(or-join ...)` with fallback expressions
- Rules: passed as `%`, recursive ones evaluated to a fixpoint with stratified negation, bounded and cancellable
- Multi-source queries: Named sources (`$name`), cross-source joins, in-memory and slice sources
- Go-specific: Struct reflection API, QueryInto for typed results

**Not implemented:**
- Transaction functions
- Entity API (navigation), superseded by the Pull API
- Full-text search
- Distributed queries (single-node only)

See [DATOMIC_COMPATIBILITY.md](DATOMIC_COMPATIBILITY.md) for the complete compatibility matrix.

**If you're coming from Datomic:** Most simple to moderate queries will work with minimal changes. Complex queries using advanced features may require refactoring.

## Current Status

**Production ready.** All core Datalog features implemented, tested, and used in performance-critical production for financial analysis.

**API stability caveat:** The author actively evolves the API based on production experience. Breaking changes happen between versions. Pin your version and expect to update call sites when upgrading. There are no guaranteed migration paths.

See [TODO.md](TODO.md) for roadmap and [PERFORMANCE_STATUS.md](PERFORMANCE_STATUS.md) for benchmarks.

## Design Principles

These principles guided Janus's development:

1. **Correctness First** - Better to fail explicitly than succeed surprisingly
2. **Simple > Complex** - Relational algebra for every query, and a fixpoint only for rules
3. **Predictable > Optimal** - Greedy planning without statistics surprises
4. **Debug-Friendly** - Human-readable keys, explicit errors, clear traces
5. **Production-Ready** - Real workloads, measured performance, comprehensive tests

**Philosophy:** Build systems that you can reason about, debug when they fail, and trust when they work.

## License

Apache 2.0 License - See [LICENSE](LICENSE) file for details.

## Questions?

- **Documentation**: Start with [DOCUMENTATION_INDEX.md](DOCUMENTATION_INDEX.md)
- **Issues**: Use GitHub issues for bugs and feature requests
- **Architecture**: See [CLAUDE.md](CLAUDE.md) for design guidance
- **Performance**: Check [PERFORMANCE_STATUS.md](PERFORMANCE_STATUS.md) for benchmarks

Built with experience from processing billions of facts across cybersecurity and financial domains. Made for developers who want powerful queries without database surprises.
