# Cypher Language Reference

Complete syntax reference for Cypher queries supported by ClickGraph.

> **Writes (v0.6.7+)**: Embedded mode (in-process chdb) supports `CREATE`, `SET`, `DELETE`, and `REMOVE` against tables ClickGraph manages itself. **Server mode** (HTTP / Bolt against an external ClickHouse), **remote mode** (`Database::new_remote()`), **sql_only mode**, and any node/edge backed by a `source:` URI in the schema YAML remain **read-only** — writes targeting those are rejected before SQL is generated. `MERGE` is not implemented yet. See [Write Clauses](#write-clauses) below for full caveats.

> **Terminology (v0.5.2+)**: ClickGraph uses **"node"** and **"edge"** terminology following ISO standards (SQL/PGQ ISO/IEC 9075-16:2023, GQL ISO/IEC 39075:2024). The term "relationship" is deprecated but still supported for backward compatibility with Neo4j Cypher. In this documentation, we use "edge" to refer to connections between nodes.

---

## Table of Contents
- [USE Clause](#use-clause)
- [MATCH Clause](#match-clause)
- [WHERE Clause](#where-clause)
- [RETURN Clause](#return-clause)
- [WITH Clause](#with-clause)
- [UNION and UNION ALL](#union-and-union-all) ⭐ **NEW**
- [UNWIND Clause](#unwind-clause)
- [Write Clauses](#write-clauses) ⭐ **NEW (v0.6.7, embedded mode)**
  - [CREATE](#create-clause)
  - [SET](#set-clause)
  - [DELETE / DETACH DELETE](#delete--detach-delete-clause)
  - [REMOVE](#remove-clause)
- [ORDER BY, LIMIT, SKIP](#order-by-limit-skip)
- [Aggregation Functions](#aggregation-functions)
- [Path Expressions](#path-expressions)
- [Pattern Comprehensions](#pattern-comprehensions) ⭐ **NEW**
- [Functions](#functions)
  - [size() - Pattern Counting](#size---get-collection-size)
  - [List Functions](#other-list-functions)
- [ClickHouse Function Passthrough](#clickhouse-function-passthrough) ⭐ **NEW**
  - [Lambda Expressions](#lambda-expressions)
- [Names](#names) (escaped names, property access)
- [Operators](#operators)
- [Data Types](#data-types)
- [Parameters](#parameters)
- [Enterprise Features](#enterprise-features)
- [System Procedures](#system-procedures) ⭐ **NEW**
  - [Schema Metadata](#schema-metadata-procedures)
  - [Graph Algorithms](#graph-algorithms)
  - [Export Procedures (APOC-Compatible)](#export-procedures-apoc-compatible)
- [Query Examples](#query-examples)

---

## USE Clause

The `USE` clause selects which graph schema to query. This is essential for multi-schema deployments where different logical graphs are mapped to different ClickHouse tables.

> **Critical**: USE clause takes a **graph schema name** (logical identifier), NOT a database name (physical storage).

### Syntax

```cypher
USE schema_name;
MATCH (n:User) RETURN n;
```

### Schema Name vs Database Name

**Graph Schema Name** (used in USE clause):
- Defined in YAML configuration files
- Logical identifier for a graph model
- Example: `social_graph`, `commerce_graph`, `test_graph_schema`

**Database Name** (ClickHouse physical storage):
- Physical ClickHouse database containing tables
- Example: `social_db`, `test_integration`
- **NOT** used in USE clause

### Examples

```cypher
-- Select social network schema
USE social_graph;
MATCH (u:User)-[:FOLLOWS]->(friend)
RETURN u.name, friend.name;

-- Select commerce schema
USE commerce_graph;
MATCH (p:Product)<-[:PURCHASED]-(customer:Customer)
RETURN p.name, count(customer) AS buyers;

-- Schema selection persists for session
USE test_graph_schema;
MATCH (n) RETURN count(n);  -- Uses test_graph_schema
MATCH (u:User) RETURN u;    -- Still uses test_graph_schema
```

### Schema Selection Priority

1. **USE clause** (highest priority)
2. **schema_name API parameter** (HTTP), or the session's database (Bolt)
3. **"default" schema** (fallback: the configured `default_schema`, else the first schema loaded)

The same rule applies on HTTP `/query`, `/query/sql` and Bolt. A Bolt session that names no database runs on the `default` schema, as HTTP does without `schema_name`.

**USE and UNION.** The first query's `USE` (else the request's schema) is the statement's graph, and a UNION arm without `USE` runs on it. A later arm whose `USE` names another graph is an error, as in Neo4j ("Multiple graphs in the same query not allowed"); every arm may name the statement's graph, by its name or as `default` when it is the default schema. Neo4j runs an arm without `USE` on the session's graph, so it also refuses `USE g … UNION …` from a session on another graph, which ClickGraph runs on `g`.

```bash
# USE clause overrides schema_name parameter
curl -X POST http://localhost:7475/query \
  -H "Content-Type: application/json" \
  -d '{
    "query": "USE social_graph; MATCH (n) RETURN count(n)",
    "schema_name": "commerce_graph"
  }'
# Query uses social_graph (from USE clause)
```

### Multi-Tenant Usage

Combine USE clause with view_parameters for tenant isolation:

```bash
curl -X POST http://localhost:7475/query \
  -d '{
    "query": "USE tenant_graph; MATCH (u:User) RETURN u",
    "view_parameters": {"tenant_id": "acme_corp"}
  }'
```

See [Multi-Tenancy & RBAC](Multi-Tenancy-RBAC.md) for complete documentation.

### Common Errors

**❌ Using database name instead of schema name:**
```cypher
USE test_integration;  -- WRONG: this is a database name
MATCH (n) RETURN n;
-- Error: Schema 'test_integration' not found
```

**✅ Correct usage:**
```cypher
USE test_graph_schema;  -- CORRECT: this is a schema name
MATCH (n) RETURN n;
```

---

## MATCH Clause

The `MATCH` clause specifies graph patterns to find.

### Basic Patterns

**Node Patterns:**
```cypher
-- Match any node
MATCH (n) RETURN n

-- Match nodes with label
MATCH (u:User) RETURN u

-- Match nodes with multiple labels
MATCH (u:User:Active) RETURN u

-- Anonymous nodes
MATCH () RETURN count(*)
```

**Edge Patterns:**
```cypher
-- Match edge with type
MATCH (a)-[e:FOLLOWS]->(b) RETURN a, e, b

-- Match any direction
MATCH (a)-[e:FOLLOWS]-(b) RETURN a, b

-- Match left direction
MATCH (a)<-[e:FOLLOWS]-(b) RETURN a, b

-- Anonymous edge (any type)
MATCH (a)-[e]->(b) RETURN a, b

-- Untyped anonymous edge
MATCH (a)-->(b) RETURN a, b
```

### Smart Type Inference (v0.5.4+)

Anonymous patterns can automatically infer types in many scenarios:

**Node Inference:**
```cypher
-- Single-schema inference: MATCH (n) infers type when only one node type exists
MATCH (n) RETURN n.name

-- Label inference from edges: unlabeled nodes get labels from relationship schema
MATCH ()-[r:FLIGHT]->()  -- Infers (Airport)-[r:FLIGHT]->(Airport)
RETURN r
```

**Edge Inference:**
```cypher
-- Single-relationship inference: infers type when only one edge type defined
MATCH (a:User)-[r]->(b:User) RETURN type(r)  -- Infers r:FOLLOWS if only FOLLOWS exists

-- Node-type inference: finds matching relationships for typed nodes
MATCH (a:Airport)-[r]->() RETURN type(r)  -- Infers r:FLIGHT based on Airport node
```

**Safety Limits:**
- Maximum 4 types can be inferred automatically
- More types require explicit specification
- Ambiguous patterns generate helpful error messages

**Multiple Edge Types:**
```cypher
-- Match either FOLLOWS or FRIENDS_WITH
MATCH (a)-[e:FOLLOWS|FRIENDS_WITH]->(b)
RETURN a.name, type(e), b.name

-- Three or more types
MATCH (a)-[:TYPE1|TYPE2|TYPE3]->(b)
RETURN a, b
```

### Variable-Length Paths

**Syntax:**
```cypher
-- Any length (unbounded)
MATCH (a)-[*]->(b)

-- Exact length
MATCH (a)-[*3]->(b)

-- Range (min..max)
MATCH (a)-[*1..3]->(b)

-- Min only (open-ended)
MATCH (a)-[*2..]->(b)

-- Max only
MATCH (a)-[*..5]->(b)
```

**Examples:**
```cypher
-- Friends of friends (exactly 2 hops)
MATCH (me:User {user_id: 1})-[:FOLLOWS*2]->(friend)
RETURN friend.name

-- Up to 3 hops away
MATCH (a:User)-[:FOLLOWS*1..3]->(b:User)
RETURN a.name, b.name, length(path)

-- Unlimited depth (use with caution!)
MATCH (start)-[*]->(end)
WHERE start.user_id = 1
RETURN end.name
```

**Depth:**
- An unbounded range (`*`, `*2..`, `*0..`) is unbounded: the walk is a trail (no
  relationship twice), so it ends when no trail extends.
- ClickHouse bounds the recursion's depth (`max_recursive_cte_evaluation_depth`): the
  server sets it from `--max-cte-depth` / `CLICKGRAPH_MAX_CTE_DEPTH` (default 100). A
  walk deeper than that fails with a ClickHouse error rather than being cut short.

### Path Variables

Store entire path for later use:

```cypher
-- Store path in variable
MATCH p = (a:User)-[:FOLLOWS*1..3]->(b:User)
RETURN p, length(p)

-- Use path functions
MATCH p = (a)-[:FOLLOWS*]->(b)
RETURN nodes(p), edges(p), length(p)
```

### OPTIONAL MATCH

Match patterns optionally (LEFT JOIN semantics):

```cypher
-- Return users even if they don't follow anyone
MATCH (u:User)
OPTIONAL MATCH (u)-[e:FOLLOWS]->(friend)
RETURN u.name, friend.name

-- Multiple optional patterns
MATCH (u:User)
OPTIONAL MATCH (u)-[:FOLLOWS]->(f)
OPTIONAL MATCH (u)-[:LIKED]->(p:Post)
RETURN u.name, count(f), count(p)
```

**Null Handling:**
```cypher
-- Optional match returns NULL when no match
MATCH (u:User {user_id: 999})
OPTIONAL MATCH (u)-[:FOLLOWS]->(friend)
RETURN u.name, 
       CASE WHEN friend IS NULL THEN 'No friends' 
       ELSE friend.name END
```

### Pattern Predicates

Use patterns in WHERE clause:

```cypher
-- Filter by edge existence
MATCH (u:User)
WHERE (u)-[:FOLLOWS]->(:User {name: 'Alice'})
RETURN u.name

-- Negation
MATCH (u:User)
WHERE NOT (u)-[:FOLLOWS]->()
RETURN u.name
```

---

## WHERE Clause

Filter query results based on conditions.

### Property Filters

```cypher
-- Comparison operators
WHERE u.age > 25
WHERE u.age >= 18
WHERE u.age < 65
WHERE u.age <= 100
WHERE u.age = 30
WHERE u.age <> 30

-- Multiple conditions
WHERE u.age > 25 AND u.country = 'USA'
WHERE u.age < 18 OR u.age > 65
WHERE NOT u.is_active
```

### String Operators

```cypher
-- Pattern matching
WHERE u.name STARTS WITH 'A'
WHERE u.email ENDS WITH '@example.com'
WHERE u.bio CONTAINS 'developer'

-- Case-insensitive (use ClickHouse functions)
WHERE toLower(u.name) CONTAINS 'alice'
```

### List Operators

```cypher
-- Membership
WHERE u.country IN ['USA', 'Canada', 'UK']
WHERE u.status NOT IN ['banned', 'suspended']

-- Three-valued, as in Neo4j: NULL where no element is the value and one is NULL
RETURN 2 IN [1, null] AS a, null IN [1] AS b, null IN [] AS c   -- null, null, false

-- Empty check
WHERE u.tags = []
```

### Null Checks

```cypher
-- Null comparison
WHERE u.nickname IS NULL
WHERE u.email IS NOT NULL
```

**A NULL list on ClickHouse.** ClickHouse has no NULL array. Where ClickGraph knows when a list is NULL — a CASE's `null` (or missing) branch, `split()` of a NULL literal or of a CASE's null branch, a list a WITH carries, and `tail()` / `reverse()` / a slice / a comprehension / `+` / `coalesce()` of those — the operations that tell NULL from `[]` answer as Neo4j does: `IS [NOT] NULL`, `size()`, `isEmpty()`, `head()` / `last()` / `l[i]`, `coalesce()`, `count()`, `collect()`, `min()` / `max()`, `+`, `IN`, comparisons, `reduce()`, `ORDER BY` (NULL last), UNWIND, grouping and DISTINCT — also after a WITH (which carries the condition beside the list) and inside an OPTIONAL MATCH or a subquery — and a returned NULL list is `null`:

```cypher
UNWIND [1, 2] AS x
WITH split(CASE WHEN x > 1 THEN 'a,b' END, ',') AS l
RETURN l, l IS NULL AS n, size(l) AS sz, coalesce(l, ['d']) AS c
-- null,       true,  null, ["d"]
-- ["a", "b"], false, 2,    ["a", "b"]
```

Used anywhere else (a map's value, a list's element, another function's argument), a list is what ClickHouse makes of it, as before: a CASE of lists that is NULL is a `Variant` (NULL where returned, refused where an array function reads it, and on ClickHouse 25, where `use_variant_as_common_type` is off). A list whose NULL source is not known (`split()` of a column that may be NULL, an array property of a node an OPTIONAL MATCH left NULL, an UNWIND of a list of lists, a map's value) is read as ClickHouse holds it. Spark has NULL lists of its own.

### Logical Operators

```cypher
-- AND, OR, NOT
WHERE u.age > 18 AND u.country = 'USA'
WHERE u.age < 18 OR u.age > 65
WHERE NOT (u.is_active AND u.verified)

-- Precedence with parentheses
WHERE (u.age > 25 OR u.verified) AND u.country = 'USA'
```

### Pattern Predicates in WHERE

```cypher
-- Edge existence
WHERE (a)-[:FOLLOWS]->(b)

-- Negation
WHERE NOT (a)-[:FOLLOWS]->(b)

-- Variable-length patterns
WHERE (a)-[:FOLLOWS*1..2]->(b)
```

### Subquery Expressions: EXISTS, COUNT, COLLECT

```cypher
-- Does a match exist?
WHERE EXISTS { (a)-[:FOLLOWS]->(:User) }
-- How many matches (anywhere an expression goes)
RETURN a.name, COUNT { (a)-[:FOLLOWS]->(b) WHERE b.age > 30 } AS older_followed
WHERE COUNT { MATCH (a)-[:FOLLOWS]->() } > 1
-- The list of one value per match (as [(a)-[:FOLLOWS]->(b) WHERE … | b.name])
RETURN COLLECT { MATCH (a)-[:FOLLOWS]->(b) WHERE b.age > 30 RETURN b.name } AS names
```

`COUNT { }` takes one pattern (with or without `MATCH`) and its WHERE, or one
MATCH and a RETURN (its items are bound, for an undefined variable, an
arity or a duplicate name, and do not change the count); `COLLECT { }` one MATCH (and WHERE) and a RETURN of one column.
Not supported yet (a "Not supported" error): several MATCH clauses or
comma-separated patterns, OPTIONAL MATCH, WITH, UNWIND, UNION, CALL, a path
variable, DISTINCT / ORDER BY / SKIP / LIMIT, `RETURN *` or an aggregate
inside; a COLLECT of nodes, relationships or maps (as for pattern
comprehensions, #1378). A COLLECT's list is in no particular order.

### CALL { } subqueries

```cypher
-- The body is a complete read query that ends in RETURN; its items join the rows before it
CALL { MATCH (u:User) RETURN count(u) AS total } RETURN total
MATCH (u:User) CALL { MATCH (p:Post) RETURN count(p) AS posts } RETURN u.name, posts
UNWIND [1, 2, 3] AS x CALL { UNWIND [10, 20] AS y RETURN y } RETURN x, y
```

The body is a query of its own: it reads no variable from outside, and a name
it returns may not already exist outside (both are errors, as in Neo4j). Every
returned item is a plain value in the outer scope (a node, relationship, path
or `id()` is "Not supported"; a map comes back whole, but its keys cannot be
read after the CALL). The body is evaluated once and joined to the incoming
rows, so a non-deterministic call in it (`rand()`, `randomUUID()`) is refused
unless the `CALL` opens the query.

A body may instead open `WITH <outer names>` (as bi-16 does). It is inlined on
the outer rows: the leading WITH projects them, its RETURN carries the body's
names out, and a returned node, relationship or map keeps its kind. The outer
names are grouping keys, so the body is exact only when the outer rows are at
most one or provably distinct on those names (a literal `UNWIND` of maps,
compared as Cypher compares values: `1` and `1.0` are one value), the body has
no `DISTINCT` / `SKIP` / `LIMIT` / `ORDER BY` over several rows, and every
aggregate has a grouping key. The shapes inlining cannot reproduce (repeated
outer rows, an empty group, a per-row top-n or sort) are refused loudly.

A body may also be a `UNION` / `UNION ALL` whose arms open `WITH <outer names>`
(as bi-4 does). Each arm reads the outer rows, the arms' columns are matched by
name, and the UNION is read as a CTE by the enclosing plan; a returned node
keeps its kind and a value column keeps the arms' common type. The UNION's
columns replace the outer scope, so an outer name a later clause needs must be
returned by every arm (Neo4j keeps it). `UNION ALL` over several outer rows is
lowered; a plain `UNION`, an arm with `DISTINCT`, `SKIP` or `LIMIT`, and an
aggregate arm over several outer rows need one outer row. A `Bool` and a number
in one column of any two arms, inside lists too, are refused (ClickHouse's
common type reads the number as `true`),
as is a `UNION` body after a `rand()` / `randomUUID()` call (each arm would
draw its own). Not supported yet (a "Not supported" error or a syntax error):
`CALL (x) { }`, a unit subquery (no `RETURN`) and writes.

---

## RETURN Clause

Specify what to return from the query.

### RETURN DISTINCT

De-duplicate results when multiple paths lead to the same node.

**Syntax:**
```cypher
RETURN DISTINCT expression [AS alias]
```

**When to Use:**
- Multi-hop traversals where multiple paths reach the same node
- Avoiding duplicate results in complex graph patterns
- Queries with multiple edge types to the same target

**Examples:**

```cypher
// Friend-of-friend with de-duplication
MATCH (me:User)-[:FOLLOWS]->(friend)-[:FOLLOWS]->(fof:User)
WHERE me.name = 'Alice'
RETURN DISTINCT fof.name
// Without DISTINCT: May return same person multiple times (via different friends)
// With DISTINCT: Each person appears once

// Find all users connected within 2 hops
MATCH (start:User)-[:FOLLOWS*1..2]->(connected:User)
WHERE start.user_id = 1
RETURN DISTINCT connected.name

// Multiple edge types
MATCH (a:User)-[:FOLLOWS|FRIENDS_WITH]->(b:User)
RETURN DISTINCT b.name
```

**Implementation:**
- Generates `SELECT DISTINCT` in ClickHouse SQL
- Applied after all filters and joins
- Works with expressions, not just node properties

```cypher
// DISTINCT on computed values
MATCH (u:User)
RETURN DISTINCT u.age / 10 AS age_decade
```

### Basic Returns

```cypher
-- Return nodes
RETURN u

-- Return properties
RETURN u.name, u.email

-- Return edges
RETURN e

-- Return edge properties
RETURN type(e), e.since
```

### Expressions

```cypher
-- Arithmetic
RETURN u.age + 5 AS age_in_5_years

-- String concatenation
RETURN u.first_name + ' ' + u.last_name AS full_name

-- Functions
RETURN toLower(u.email) AS normalized_email
```

### Aliases

```cypher
-- Column aliases
RETURN u.name AS user_name
RETURN count(*) AS total_users
RETURN u.age * 12 AS months_old
```

### DISTINCT

```cypher
-- Unique values only
RETURN DISTINCT u.country

-- Distinct with multiple columns
RETURN DISTINCT u.country, u.city
```

### All Properties

```cypher
-- Return all properties as map (limited support)
RETURN u

-- Individual properties
RETURN u.name, u.email, u.age
```

---

## WITH Clause

Chain query parts and perform intermediate processing.

> **Alias Requirements**: Complex expressions (aggregations, arithmetic, function calls) in WITH clauses **REQUIRE** explicit aliases using `AS`. Simple node/edge references can omit aliases.

### Basic WITH

```cypher
-- Pipeline queries
MATCH (u:User)
WITH u, count(*) AS friend_count
WHERE friend_count > 10
RETURN u.name, friend_count
```

### Alias Requirements

**✅ Valid - No alias needed for simple references:**
```cypher
WITH u                     -- Node reference
WITH a, b                  -- Multiple nodes
WITH e                     -- Edge reference
WITH u.name                -- Property access (exports node 'u')
```

**✅ Valid - Explicit aliases for complex expressions:**
```cypher
WITH count(u) AS user_count              -- Aggregation
WITH u.age + 5 AS age_adjusted           -- Arithmetic
WITH toLower(u.email) AS email_lower     -- Function call
WITH u, count(e) AS edge_count           -- Mixed simple + complex
```

**❌ Invalid - Missing required aliases:**
```cypher
WITH count(u)              -- ERROR: Aggregation needs alias
WITH u.age + 5             -- ERROR: Expression needs alias
WITH toLower(u.email)      -- ERROR: Function call needs alias
```

**Error Message:**
```
PLANNING_ERROR: WITH clause validation error: Expression without alias: `...`. 
Complex expressions (aggregations, arithmetic, function calls) require explicit aliases. 
Use 'AS alias_name'.
```

### Filtering After Aggregation

```cypher
-- Count followers, then filter
MATCH (u:User)<-[:FOLLOWS]-(follower)
WITH u, count(follower) AS followers
WHERE followers > 100
RETURN u.name, followers
```

### Transformations

```cypher
-- Transform before further matching
MATCH (u:User)
WITH u, toLower(u.email) AS email_lower
WHERE email_lower CONTAINS '@example.com'
RETURN u.name
```

### Ordering & Limiting

```cypher
-- Top N pattern
MATCH (u:User)
WITH u ORDER BY u.follower_count DESC LIMIT 10
MATCH (u)-[:POSTED]->(p:Post)
RETURN u.name, count(p) AS post_count
```

### Cross-Table Correlation (v0.5.4+)

Use WITH to correlate data across different tables:

```cypher
-- Correlate DNS requests with network connections (Zeek log analysis)
MATCH (ip1:IP)-[:DNS_REQUESTED]->(d:Domain)
WITH ip1, d
MATCH (ip2:IP)-[:CONNECTED_TO]->(dest:IP)
WHERE ip1.ip = ip2.ip
RETURN ip1.ip, d.name AS domain, dest.ip AS destination

-- Cross-table correlation with shared node variables
MATCH (src:IP)-[:DNS_REQUESTED]->(d:Domain), (src)-[:CONNECTED_TO]->(dest:IP)
RETURN src.ip, d.name, dest.ip
```

**Key Points**:
- The WHERE clause creates the JOIN condition between tables
- Works with denormalized edge schemas
- Generates efficient INNER JOINs in the SQL

---

## UNION and UNION ALL

The `UNION` and `UNION ALL` clauses combine results from multiple queries into a single result set.

### Syntax

```cypher
query1
UNION [ALL]
query2
[UNION [ALL] query3 ...]
```

- **UNION**: Removes duplicate rows from the combined result set
- **UNION ALL**: Keeps all rows, including duplicates (faster, recommended)

### Requirements

1. **Column Count**: All queries must return the same number of columns
2. **Column Names**: Column names must match across all branches
3. **Type Compatibility**: Column types should be compatible (ClickHouse requirement)

### Examples

#### Simple UNION ALL
```cypher
-- Combine users from two conditions
MATCH (u:User) WHERE u.user_id = 1
RETURN u.name, u.email
UNION ALL
MATCH (u:User) WHERE u.user_id = 2
RETURN u.name, u.email
```

#### Multi-Type Aggregation
```cypher
-- Count different entity types
MATCH (u:User)
RETURN "users" AS type, count(*) AS count
UNION ALL
MATCH ()-[r:FOLLOWS]->()
RETURN "follows" AS type, count(*) AS count
```

#### Temporal Queries
```cypher
-- Categorize data by date
MATCH (e:Event) WHERE e.date > '2024-01-01'
RETURN "new" AS category, e.name, e.date
UNION ALL
MATCH (e:Event) WHERE e.date <= '2024-01-01'
RETURN "old" AS category, e.name, e.date
```

#### Schema Merging
```cypher
-- Combine similar entities from different labels
MATCH (u:User)
RETURN u.name, u.email, "user" AS source
UNION ALL
MATCH (a:Admin)
RETURN a.name, a.email, "admin" AS source
```

### Per-Branch Clauses

Each query in a UNION can have its own clauses:

```cypher
-- DISTINCT and LIMIT per branch
MATCH (u:User)
RETURN DISTINCT u.country LIMIT 10
UNION ALL
MATCH (p:Post)
RETURN DISTINCT p.category LIMIT 5

-- WHERE and ORDER BY per branch
MATCH (u:User) WHERE u.active = true
RETURN u.name ORDER BY u.name
UNION ALL
MATCH (p:Product) WHERE p.in_stock = true
RETURN p.name ORDER BY p.price
```

### Type Compatibility

ClickHouse requires compatible types across branches. Use casting if needed:

```cypher
-- ✅ Compatible types
MATCH (u:User) RETURN toString(u.user_id) AS id
UNION ALL
MATCH (e:Event) RETURN toString(e.event_id) AS id

-- ❌ Incompatible types (will fail)
MATCH (u:User) RETURN u.user_id        -- UInt32
UNION ALL
MATCH (e:Event) RETURN e.date          -- Date
```

### Column Alignment

Use NULL for missing columns:

```cypher
-- Add placeholder columns
MATCH (u:User)
RETURN u.name, u.email, NULL AS post_content
UNION ALL
MATCH (p:Post)
RETURN p.author AS name, NULL AS email, p.content AS post_content
```

### UNION vs UNION ALL

**UNION ALL** (recommended):
- Keeps all rows including duplicates
- Faster - no deduplication step
- Use when duplicates are acceptable or expected

**UNION** (removes duplicates):
- Automatically removes duplicate rows
- Slower - requires distinct operation
- Use when guaranteed unique results are needed

```cypher
-- UNION ALL - faster, keeps duplicates
MATCH (u:User) WHERE u.country = 'US' RETURN u.name
UNION ALL
MATCH (u:User) WHERE u.active = true RETURN u.name
-- May return same user twice if active US user

-- UNION - slower, removes duplicates
MATCH (u:User) WHERE u.country = 'US' RETURN u.name
UNION
MATCH (u:User) WHERE u.active = true RETURN u.name
-- Each user appears only once
```

### Nodes and Relationships of Different Labels

A column may hold nodes of different labels in different arms, or relationships of different types:

```cypher
-- Users and posts in one column
MATCH (u:User) WHERE u.user_id < 3 RETURN u AS x
UNION ALL
MATCH (p:Post) WHERE p.post_id < 3 RETURN p AS x

-- A node's neighbours in both directions
MATCH (a:User {user_id: 2})-->(o) RETURN o
UNION ALL
MATCH (a:User {user_id: 2})<--(o) RETURN o
```

Such a column is returned as node (or relationship) values, as an unlabeled node is: over HTTP each row's value has its `elementId`, `labels` and `properties`; over Bolt it is a node or relationship. This works with `UNION ALL`; `UNION` (removing duplicates) of such a column, `RETURN n.*` of it, and a column holding a node in one arm and a relationship or a value in another are not supported.

### Common Errors

**Different Column Count**:
```cypher
-- ❌ Error: Different column counts
MATCH (u:User) RETURN u.name
UNION ALL
MATCH (p:Post) RETURN p.title, p.content  -- 2 columns vs 1
```

**Mismatched Column Names**:
```cypher
-- ❌ Error: Column names don't match
MATCH (u:User) RETURN u.name
UNION ALL
MATCH (p:Post) RETURN p.title AS post_title  -- name vs post_title
```

**Type Incompatibility**:
```cypher
-- ❌ Error: Cannot union UInt32 with Date
MATCH (u:User) RETURN u.user_id
UNION ALL
MATCH (e:Event) RETURN e.date
```

### Known Limitations

1. **Typed Patterns Only**: Currently requires explicit labels (`:User`, `:FOLLOWS`)
   - ✅ Works: `MATCH (u:User) RETURN u UNION ALL MATCH (p:Post) RETURN p`
   - ❌ Not Yet: `MATCH (n) RETURN n UNION ALL MATCH ()-[r]-() RETURN r` (requires Track C)

2. **Type Compatibility**: All column types must be compatible (ClickHouse limitation)

3. **Column Alignment**: Manual NULL padding required for different schemas

### See Also

- [WITH Clause](#with-clause) - For query chaining and subqueries
- [RETURN Clause](#return-clause) - For projection syntax
- [DISTINCT](#return-clause) - For removing duplicates within a single query

---

## UNWIND Clause

Expand a list into individual rows. Particularly useful with array columns in denormalized tables.

### Basic Syntax

```cypher
UNWIND list AS item
RETURN item
```

### With Path Functions

```cypher
-- Expand nodes from a path
MATCH p = (a:User)-[:FOLLOWS*1..3]->(b:User)
UNWIND nodes(p) AS node
RETURN DISTINCT node.name
```

### With Array Columns (Denormalized Tables)

```cypher
-- Flatten array column from denormalized edge table
MATCH (q:Query)-[rip:RESOLVED_IP]->(d:Domain)
UNWIND rip.ips AS resolved_ip
RETURN q.query, d.name, resolved_ip
```

**Note**: UNWIND on array columns generates ClickHouse `ARRAY JOIN` for optimal performance.

### Map Elements

When the list is written out, `m.key` and `m['key']` read a key of each unwound map, as the type the list gives it, and a key a row's map lacks is NULL:

```cypher
UNWIND [{id: 1, tag: 'a'}, {id: 2}] AS m
MATCH (u:User) WHERE u.user_id = m.id
RETURN u.name, m.tag ORDER BY m.id

MATCH (p:Person)
WITH collect({id: p.id, weight: p.score}) AS rows
UNWIND rows AS r
RETURN r.id, r.weight ORDER BY r.weight DESC
```

The list is a list of map literals, a `collect()` of a map literal (also through a `WITH`), or a map literal. A key's values must all be literals of one type (integer, float, string, boolean, `NULL`), properties of one column type of up to 64 bits (an integer, a float, `String`, `Bool`), or aggregates (`sum` / `avg` / `min` / `max`), arithmetic, `coalesce`, `CASE` or `head` / `last` of values proven the same way (so bi-19's `collect({person1Id: …, totalWeight: sum(…)})` unwound reads `totalWeight` as a float; a signed integer beside an unsigned proves nothing, and an integer division is typed only where both operands are proven integers); the key is then an ordinary typed value (it orders, groups, sums and joins). A key whose values differ in type (`[{a: 1}, {a: 'x'}]`, or `1` and `1.5`), or are lists, maps, dates or other expressions, or a list that is not written out (a parameter, `+` of two lists), is refused: `Not supported: a property of a map`. The whole map (`RETURN m`, `keys(m)`) works for any list.

A list comprehension's parameter reads its keys the same way: `[r IN rows WHERE r.tag = 'a' | r.id]` types `r.tag` and `r.id` from `rows` where the list proves them, so an unwound key is no `Dynamic` for `ORDER BY` / grouping. A key it does not prove reads untyped as before, and only an untyped order, group or `DISTINCT` key is keyed by its value. A `CALL { … UNION ALL … }` column is no one arm's type.

### Leading UNWIND (before MATCH)

`UNWIND` may appear as the first clause, before `MATCH` — the Neo4j-legal form for
driving a match from a list of values:

```cypher
-- For each name in the list, match the matching user
UNWIND ['Alice', 'Bob', 'Charlie'] AS name
MATCH (u:User) WHERE u.name = name
RETURN u.name, u.email
```

This is equivalent to writing the `UNWIND` after the `MATCH`; both build the same
`ARRAY JOIN` over the matched rows with the `WHERE` applied on top.

---

## ORDER BY, LIMIT, SKIP

Control result ordering and pagination.

### ORDER BY

```cypher
-- Ascending (default)
RETURN u.name ORDER BY u.name

-- Descending
RETURN u.name ORDER BY u.age DESC

-- Multiple keys
RETURN u.name, u.age 
ORDER BY u.country ASC, u.age DESC

-- By expression
ORDER BY length(u.name) DESC
```

### LIMIT

```cypher
-- Top N results
RETURN u.name ORDER BY u.follower_count DESC LIMIT 10

-- With SKIP for pagination
RETURN u.name ORDER BY u.age SKIP 20 LIMIT 10
```

### SKIP

```cypher
-- Skip first N results
RETURN u.name ORDER BY u.age SKIP 100

-- Pagination pattern
RETURN u.name ORDER BY u.user_id SKIP 0 LIMIT 10   -- Page 1
RETURN u.name ORDER BY u.user_id SKIP 10 LIMIT 10  -- Page 2
```

### Standalone ORDER BY, SKIP, LIMIT

`ORDER BY`, `SKIP` and `LIMIT` may also stand alone between clauses (Cypher 25 / GQL style). They sort or cut the rows so far, and the clauses after them see the result:

```cypher
-- The 3 first users by name, then their follows
MATCH (u:User) ORDER BY u.name LIMIT 3
MATCH (u)-[:FOLLOWS]->(f:User)
RETURN u.name, f.name
```

A `WITH` may likewise be followed by any sequence of `MATCH`, `OPTIONAL MATCH` and `UNWIND` clauses, for example `WITH a MATCH (a)-->(b) MATCH (b)-->(c)` or `WITH a UNWIND l1 AS x UNWIND l2 AS y`.


---

## UNWIND Clause

**Status**: ⭐ **COMPLETE** (v0.6.0) - Full support for multiple UNWIND clauses

The `UNWIND` clause transforms a list into individual rows, enabling cartesian products and list expansion operations.

### Syntax

```cypher
UNWIND list_expression AS alias
```

**Multiple UNWIND** (cartesian product):
```cypher
UNWIND list1 AS alias1
UNWIND list2 AS alias2
RETURN alias1, alias2
```

### Single UNWIND Examples

```cypher
-- Unwind a literal list
UNWIND [1, 2, 3] AS num
RETURN num
-- Returns: 1, 2, 3 (3 rows)

-- Unwind with filtering
UNWIND [1, 2, 3, 4, 5] AS num
WHERE num > 2
RETURN num
-- Returns: 3, 4, 5

-- Unwind with aggregation
UNWIND ['a', 'b', 'c', 'a', 'b'] AS letter
RETURN letter, count(*) AS frequency
GROUP BY letter
-- Returns: a:2, b:2, c:1
```

### Multiple UNWIND (Cartesian Product)

Multiple consecutive UNWIND clauses create a cartesian product:

```cypher
-- 2×2 = 4 rows
UNWIND [1, 2] AS x
UNWIND [10, 20] AS y
RETURN x, y
-- Returns: (1,10), (1,20), (2,10), (2,20)

-- 2×3 = 6 rows
UNWIND ['a', 'b'] AS letter
UNWIND [1, 2, 3] AS num
RETURN letter, num
-- Returns: (a,1), (a,2), (a,3), (b,1), (b,2), (b,3)

-- Triple UNWIND: 2×2×2 = 8 rows
UNWIND [1, 2] AS x
UNWIND [10, 20] AS y
UNWIND [100, 200] AS z
RETURN x, y, z
```

### UNWIND with Filtering

WHERE clauses filter the cartesian product:

```cypher
-- Filter combinations
UNWIND [1, 2, 3] AS x
UNWIND [10, 20, 30] AS y
WHERE x + y > 25
RETURN x, y, x + y AS sum
-- Returns only: (1,30), (2,30), (3,30)

-- Multiple filters
UNWIND [1, 2, 3, 4] AS x
UNWIND [10, 20] AS y
WHERE x % 2 = 0 AND y > 10
RETURN x, y
-- Returns: (2,20), (4,20)
```

### UNWIND with Aggregation

```cypher
-- Count combinations
UNWIND [1, 2] AS x
UNWIND [10, 20] AS y
RETURN count(*) AS total
-- Returns: 4

-- Sum products
UNWIND [1, 2] AS x
UNWIND [10, 20] AS y
RETURN sum(x * y) AS total_product
-- Returns: 90 (1*10 + 1*20 + 2*10 + 2*20)

-- Group by one dimension
UNWIND ['a', 'b'] AS letter
UNWIND [1, 2, 3] AS num
RETURN letter, count(*) AS count
GROUP BY letter
-- Returns: a:3, b:3
```

### UNWIND Order

As in Neo4j, each row's elements follow that row, in list order. A `SKIP` / `LIMIT` or `collect()` after an UNWIND (with no `ORDER BY` between) takes them in that order: a `LIMIT` returns a prefix of one row's list before the next row's, and `collect()` per row keeps the list's order. The rows themselves have no particular order unless an `ORDER BY` gives one.

```cypher
MATCH (u:User)
WITH u, [u.user_id * 10 + 1, u.user_id * 10 + 2] AS l
UNWIND l AS x
WITH u, collect(x) AS c
RETURN u.user_id, c
-- c is [10k+1, 10k+2] for each user k
```

Rows in no order are numbered for this in whatever order ClickHouse reads them, which can differ each time it reads them. A query that would read such rows twice after a `SKIP` / `LIMIT` or `collect()` over them (for example `WITH u, x LIMIT 9 OPTIONAL MATCH (u)-->(v)`) is not translated this way; adding an `ORDER BY` before the `SKIP` / `LIMIT` gives it a fixed order.

### Map Values

A map built in a `WITH` can be read by key afterwards, each key keeping its value's own type; a key the map does not have reads `null`:

```cypher
MATCH (u:User)
WITH {name: u.name, id: u.user_id} AS m
WHERE m.id > 5
RETURN m.name, m['id'], m.missing   // m.missing is null
```

Reading a key of a map whose keys are not known where it is read (a `$parameter` map, a map from a list's element, a computed key `m[$k]`, a key of a key's value `m.a.b`, or inside an `OPTIONAL MATCH` or a subquery) is not supported.

### Common Use Cases

**1. Parameter Expansion**
```cypher
-- Expand a list parameter into rows
UNWIND $user_ids AS id
MATCH (u:User {user_id: id})
RETURN u.name
```

**2. Cross-Join Data**
```cypher
-- Generate combinations
UNWIND ['red', 'blue', 'green'] AS color
UNWIND ['small', 'medium', 'large'] AS size
RETURN color, size
-- All 9 combinations
```

**3. Range Expansion** (when `range()` supported)
```cypher
UNWIND range(1, 10) AS day
RETURN day, day * 100 AS value
```

### Implementation Details

**SQL Generation:**
- Single UNWIND → `ARRAY JOIN` clause in ClickHouse
- Multiple UNWIND → Multiple `ARRAY JOIN` clauses (cartesian product)
- Predicates → Standard `WHERE` clause

**Example SQL:**
```sql
-- Cypher:
UNWIND [1, 2] AS x
UNWIND [10, 20] AS y
WHERE x + y > 15
RETURN x, y

-- Generated ClickHouse SQL:
SELECT x, y
FROM system.one
ARRAY JOIN [1, 2] AS x
ARRAY JOIN [10, 20] AS y
WHERE x + y > 15
```

### Limitations

- ❌ **Nested expressions in UNWIND not supported yet**: `UNWIND [x * 10, x * 20] AS y` (requires x from outer scope)
- ✅ **Works with**: Literals, parameters, column references
- ✅ **Combines with**: MATCH, WHERE, WITH, aggregations

### Common Errors

**Error**: "UNWIND expression references schema elements but no FROM table found"
```cypher
-- ❌ Wrong: Referencing undefined variable
UNWIND items AS item  -- 'items' not defined
RETURN item

-- ✅ Correct: Use from MATCH or WITH
MATCH (n:Node)
WITH n.items AS items
UNWIND items AS item
RETURN item
```

---

## Write Clauses

> **Mode**: Embedded mode only (in-process chdb). Server / remote / sql_only modes reject writes upstream with a clear error. Writes also require the target node label or relationship type to be **ClickGraph-managed** — nodes/edges that resolve to a `source:` URI (Parquet, S3, Iceberg, Delta) or to an FK-edge variant of a denormalized schema are read-only. The planner runs an admission check before SQL is generated.

ClickGraph translates write clauses to ClickHouse's lightweight `INSERT` / `UPDATE` / `DELETE` mutation path. UPDATE and DELETE require block-tracking columns on the table; ClickGraph adds `enable_block_number_column = 1, enable_block_offset_column = 1` to the `CREATE TABLE` settings of every writable table at DDL time, so this is automatic for tables ClickGraph creates.

Writes return a single-row `QueryResult` with Neo4j-compatible counters: `nodes_created`, `properties_set`, `nodes_deleted`, `relationships_deleted`. The counters are derived from the rendered write plan rather than from chdb (which doesn't surface affected-row counts on the lightweight path):

- `nodes_created` = total rows across all `INSERT` ops (so `UNWIND list AS x CREATE (:Node {...})` reports one per element).
- `properties_set` = total `SET alias.col = expr` assignments rendered (so `SET a.x = 1, a.y = 2` reports `2`).
- `nodes_deleted` = the trailing node `DELETE` in each top-level `DELETE` / `DETACH DELETE` plan (one per matched alias is approximate — see below).
- `relationships_deleted` = the per-edge-type cleanup `DELETE`s emitted for `DETACH DELETE`.

Counts are still best-effort: when a `MATCH` matches zero rows the rendered plan is the same shape, so the counters report the *intended* count from the plan, not the *executed* row count from chdb. Use `MATCH … RETURN count(*)` before/after for exact counts.

### CREATE Clause

Insert new nodes (and, in future phases, relationships) into ClickGraph-managed tables.

```cypher
-- Standalone CREATE
CREATE (a:Person {person_id: 'u1', name: 'Alice', age: 30})

-- MATCH ... CREATE: insert one node per matched row
MATCH (org:Org {id: $org_id})
CREATE (m:Member {member_id: $new_id, org_id: org.id, joined_at: datetime()})
```

**ID generation** — controlled per-node via the `id_generation` schema attribute (see [Schema Reference](../schema-reference.md)):

| `id_generation` | Behaviour when CREATE omits the ID property |
|---|---|
| `uuid` (default) | Column omitted from INSERT; DDL `DEFAULT generateUUIDv4()` fills it |
| `provided` | INSERT is rejected — caller must supply the ID |
| `snowflake` | Planner emits `generateSnowflakeID()` in the INSERT column list |

**Limitations**:
- `CREATE … RETURN` is not supported yet — the write pipeline rejects it with an explicit error. Issue a separate `MATCH … RETURN` after the write.
- `CREATE (a)-[:R]->(b)` (relationship CREATE) is rejected today; Phase 5 work.
- `CREATE` against a node label backed by `source:` is rejected (read-only source).

### SET Clause

Update properties on matched nodes via lightweight `UPDATE`.

```cypher
-- Single property
MATCH (a:Person {person_id: 'u1'})
SET a.age = 31

-- Multiple assignments — last write wins per (alias, column)
MATCH (a:Person {person_id: 'u1'})
SET a.age = 31, a.name = 'Alice Smith'

-- Driven by another match
MATCH (a:Person)-[:KNOWS]->(b:Person)
WHERE b.is_admin = true
SET a.has_admin_friend = true
```

The planner translates each `SET alias.prop = expr` to an `UPDATE` filtered by `id IN (SELECT alias.id FROM (read pipeline))`. Multiple `SET` items on the same alias collapse into a single `UPDATE` (last wins for duplicate columns).

**Limitations**:
- Setting properties on relationships (`SET r.prop = …`) is not implemented yet.
- `SET a += {…}` (map-merge SET) and `SET a = {…}` (full-map SET) are not implemented yet.
- `SET a:NewLabel` (label-add) is **not supported** and will not be — ClickGraph encodes labels into the *table identity* (one writable table per node label), so labels are not a runtime property that can be added or removed. Use a different node label up front, or insert a fresh node.
- Writes against `source:`-backed labels are rejected.

### DELETE / DETACH DELETE Clause

Remove matched nodes via lightweight `DELETE`.

```cypher
-- Plain DELETE (fails if the node has incident edges)
MATCH (a:Person {person_id: 'u1'})
DELETE a

-- DETACH DELETE: remove incident relationships first, then the node
MATCH (a:Person {person_id: 'u1'})
DETACH DELETE a
```

`DETACH DELETE` emits a sequence: one `DELETE FROM <rel-table>` per relationship type touching the node label (in either direction), then the final `DELETE FROM <node-table>`. The node-id column is resolved from the schema, so composite or non-default PK columns work correctly.

**Limitations**:
- `DELETE r` for a relationship alias is rejected with a pointer to use `Connection::delete_edges` (Phase 5 will lift this restriction).
- Polymorphic edge schemas (multiple table variants per type) are walked and de-duplicated by `(database, table_name)`.

### REMOVE Clause

Clear properties on matched nodes — translates to `SET <column> = NULL` via lightweight `UPDATE`.

```cypher
MATCH (a:Person {person_id: 'u1'})
REMOVE a.age          -- a.age becomes NULL
```

**Limitations**:
- `REMOVE a:Label` (label removal) is **not supported** — same reason as `SET a:Label` above: labels are part of the table identity, not a runtime property.

---

## Aggregation Functions

Compute aggregate values over groups.

### Basic Aggregations

```cypher
-- Count
RETURN count(*) AS total
RETURN count(u) AS user_count
RETURN count(DISTINCT u.country) AS countries

-- Sum
RETURN sum(u.follower_count) AS total_followers

-- Average
RETURN avg(u.age) AS average_age

-- Min/Max
RETURN min(u.registration_date) AS first_user
RETURN max(u.follower_count) AS most_followers
```

### collect()

```cypher
-- Collect into list
MATCH (u:User)
RETURN collect(u.name) AS all_names

-- Collect distinct
RETURN collect(DISTINCT u.country) AS countries

-- Collect properties
MATCH (u:User)-[:FOLLOWS]->(friend)
RETURN u.name, collect(friend.name) AS friends
```

### GROUP BY

```cypher
-- Implicit GROUP BY (by RETURN non-aggregates)
MATCH (u:User)
RETURN u.country, count(*) AS users_per_country

-- Multiple grouping keys
RETURN u.country, u.city, count(*) AS users
GROUP BY u.country, u.city

-- With expressions
RETURN u.age / 10 AS age_decade, count(*) AS users
```

### HAVING (via WITH)

```cypher
-- Filter after aggregation
MATCH (u:User)
WITH u.country AS country, count(*) AS user_count
WHERE user_count > 100
RETURN country, user_count
```

---

## Path Expressions

Work with paths and graph traversals.

### Shortest Path

```cypher
-- Single shortest path
MATCH p = shortestPath((a:User)-[*]-(b:User))
WHERE a.user_id = 1 AND b.user_id = 100
RETURN p, length(p)

-- All shortest paths
MATCH p = allShortestPaths((a:User)-[*]-(b:User))
WHERE a.user_id = 1 AND b.user_id = 100
RETURN p
```

The relationship may also be written without a length (`shortestPath((a)-[:FOLLOWS]->(b))`): the path of exactly one relationship, as `[:FOLLOWS*1..1]`. Named (`[r:FOLLOWS]`), `r` is that path's list of one relationship, as in Neo4j (`size(r)` is 1).

### Path Functions

```cypher
-- Path length
MATCH p = (a)-[*]->(b)
RETURN length(p)

-- Nodes in path
MATCH p = (a)-[*1..3]->(b)
RETURN nodes(p)

-- Edges in path
MATCH p = (a)-[*]->(b)
RETURN edges(p)

-- Combined
MATCH p = (a:User {user_id: 1})-[:FOLLOWS*]->(b)
RETURN length(p) AS hops,
       [n IN nodes(p) | n.name] AS names,
       [e IN edges(p) | type(e)] AS edge_types
```

---

## Pattern Comprehensions

**Status**: ⭐ **NEW** (v0.6.0) - Full support for pattern comprehension syntax

Pattern comprehensions provide a concise syntax for collecting values from graph patterns. They combine pattern matching and projection into a single expression that returns a list.

### Syntax

```cypher
[(pattern) WHERE condition | projection]
```

**Components:**
- `pattern` - Graph pattern to match (nodes and edges)
- `WHERE condition` - Optional filter on matched elements
- `| projection` - Expression to project for each match

### Basic Examples

```cypher
-- Collect friend names
MATCH (u:User)
WHERE u.user_id = 1
RETURN u.name, [(u)-[:FOLLOWS]->(f) | f.name] AS friends

-- Result:
-- | u.name  | friends                      |
-- | Alice   | ["Bob", "Charlie", "Diana"] |
```

**How it works:**
1. For each matched user `u`
2. Find all users `f` that `u` follows
3. Project each `f.name` into a list
4. Return list as `friends` column

### With WHERE Clause

Filter matches before projecting:

```cypher
-- Collect friends from USA only
MATCH (u:User)
WHERE u.user_id = 1
RETURN u.name, 
       [(u)-[:FOLLOWS]->(f) WHERE f.country = 'USA' | f.name] AS usa_friends

-- Collect high-value products
MATCH (c:Customer)
RETURN c.name,
       [(c)-[:PURCHASED]->(p:Product) WHERE p.price > 100 | p.name] AS expensive_purchases
```

### Expression Projections

Project computed values instead of properties:

```cypher
-- String concatenation
MATCH (u:User)
WHERE u.user_id = 1
RETURN [(u)-[:FOLLOWS]->(f) | f.name + ' from ' + f.country] AS friend_locations
-- Result: ["Bob from USA", "Charlie from UK", "Diana from USA"]

-- Arithmetic
MATCH (order:Order)
RETURN order.order_id,
       [(order)-[:CONTAINS]->(item) | item.price * item.quantity] AS line_totals

-- Function calls
MATCH (u:User)
RETURN [(u)-[:FOLLOWS]->(f) | toLower(f.email)] AS friend_emails
```

### Multiple Pattern Comprehensions

Use multiple comprehensions in the same query:

```cypher
-- Compare followers and following
MATCH (u:User)
WHERE u.user_id = 1
RETURN u.name,
       [(u)-[:FOLLOWS]->(f) | f.name] AS following,
       [(u)<-[:FOLLOWS]-(f) | f.name] AS followers

-- Multi-relationship analysis
MATCH (u:User)
RETURN u.name,
       [(u)-[:FOLLOWS]->(f) | f.name] AS follows,
       [(u)-[:LIKED]->(p:Post) | p.title] AS liked_posts,
       [(u)-[:POSTED]->(p:Post) | p.title] AS own_posts
```

### Empty Results

Pattern comprehensions return empty lists when no matches are found:

```cypher
-- User with no followers
MATCH (u:User)
WHERE u.user_id = 999
RETURN u.name, [(u)<-[:FOLLOWS]-(f) | f.name] AS followers
-- Result: | "Diana" | [] |

-- Check for empty lists
MATCH (u:User)
WITH u, [(u)<-[:FOLLOWS]-(f) | f.name] AS followers
WHERE size(followers) = 0
RETURN u.name AS users_with_no_followers
```

### Real-World Use Cases

**Social Network - Friend Recommendations:**
```cypher
MATCH (me:User {user_id: 1})
RETURN me.name,
       [(me)-[:FOLLOWS]->()-[:FOLLOWS]->(fof) 
        WHERE NOT (me)-[:FOLLOWS]->(fof) AND fof <> me 
        | fof.name] AS friend_recommendations
```

**E-Commerce - Product Bundles:**
```cypher
MATCH (p:Product {product_id: 123})
RETURN p.name,
       p.price,
       [(p)<-[:PURCHASED]-(:Customer)-[:PURCHASED]->(related:Product)
        WHERE related <> p
        | related.name] AS frequently_bought_together
```

**Knowledge Graph - Citation Analysis:**
```cypher
MATCH (paper:Paper)
RETURN paper.title,
       paper.year,
       [(paper)-[:CITES]->(cited) WHERE cited.year < paper.year | cited.title] AS references,
       [(paper)<-[:CITES]-(citing) WHERE citing.year > paper.year | citing.title] AS cited_by
```

### Implementation Details

**Query Rewriting:**
Pattern comprehensions are rewritten to OPTIONAL MATCH + collect() internally:

```cypher
-- Original query
RETURN [(u)-[:FOLLOWS]->(f) WHERE f.country = 'USA' | f.name] AS friends

-- Internally rewritten to:
OPTIONAL MATCH (u)-[:FOLLOWS]->(f)
WHERE f.country = 'USA'
WITH u, collect(f.name) AS friends
RETURN friends
```

**SQL Generation:**
- Uses LEFT JOIN for optional matching
- Generates `groupArray()` for collection
- WHERE clause becomes SQL WHERE condition
- Projection becomes SELECT expression

### Performance Considerations

**Efficient:**
```cypher
-- With filtering - generates efficient WHERE clause
[(u)-[:FOLLOWS]->(f) WHERE f.country = 'USA' | f.name]

-- With indexed properties
[(u)-[:FOLLOWS]->(f) WHERE f.user_id = 123 | f.name]  -- user_id indexed
```

**Less Efficient:**
```cypher
-- Without filtering - matches all relationships
[(u)-[:FOLLOWS]->(f) | f.name]

-- Complex expressions in projection
[(u)-[:FOLLOWS]->(f) | expensiveFunction(f.bio)]  -- computed per row
```

**Optimization Tips:**
1. Add WHERE filters to reduce matches
2. Use indexed properties in WHERE clause
3. Keep projection expressions simple
4. Consider LIMIT for large result sets

### Comparison with Alternatives

**Pattern Comprehension:**
```cypher
MATCH (u:User)
RETURN u.name, [(u)-[:FOLLOWS]->(f) | f.name] AS friends
```

**Equivalent WITH + collect():**
```cypher
MATCH (u:User)
OPTIONAL MATCH (u)-[:FOLLOWS]->(f)
WITH u, collect(f.name) AS friends
RETURN u.name, friends
```

**When to use each:**
- ✅ Pattern comprehension: Inline collection, simple projections
- ✅ WITH + collect(): Complex aggregations, multiple grouping keys

### Common Patterns

**Collecting IDs:**
```cypher
[(u)-[:FOLLOWS]->(f) | f.user_id] AS follower_ids
```

**Collecting Multiple Properties (as string):**
```cypher
[(u)-[:FOLLOWS]->(f) | f.name + ':' + f.email] AS friend_contacts
```

**Nested Pattern Comprehensions:**
```cypher
MATCH (u:User)
RETURN u.name,
       [(u)-[:FOLLOWS]->(friend) | 
         friend.name + ' (' + toString(size([(friend)-[:POSTED]->()])) + ' posts)'
       ] AS friend_activity
```

### Common Errors

**❌ Missing projection:**
```cypher
[(u)-[:FOLLOWS]->(f)]  -- ERROR: No projection specified
```
**✅ Correct:**
```cypher
[(u)-[:FOLLOWS]->(f) | f.name]
```

**❌ Invalid WHERE placement:**
```cypher
[(u)-[:FOLLOWS]->(f) | f.name WHERE f.country = 'USA']  -- ERROR
```
**✅ Correct:**
```cypher
[(u)-[:FOLLOWS]->(f) WHERE f.country = 'USA' | f.name]
```

**❌ Using undefined variable:**
```cypher
MATCH (u:User)
RETURN [(u)-[:FOLLOWS]->(f) | x.name]  -- ERROR: x not defined
```
**✅ Correct:**
```cypher
MATCH (u:User)
RETURN [(u)-[:FOLLOWS]->(f) | f.name]  -- f is defined in pattern
```

### Limitations

⚠️ **Important**: Pattern comprehensions are now fully supported but have some semantic differences from Neo4j:

- ❌ **Variable-length paths**: VLP patterns `*1..3` inside pattern comprehensions are not yet supported
- ⚠️ **Multiple pattern comprehensions**: Using multiple pattern comprehensions in the same RETURN may produce Cartesian products:
  ```cypher
  -- This creates a Cartesian product between the two comprehensions
  MATCH (u:User)
  RETURN size([(u)-[:FOLLOWS]->(f) | f]) AS follows,
         size([(u)-[:LIKED]->(p) | p]) AS likes
  -- If u has 10 follows and 10 likes, size() returns 100 each (10×10)
  -- Workaround: Use separate queries or WITH clause subqueries
  ```
- ❌ **Multiple patterns in single comprehension**: Use separate comprehensions instead
- ❌ **Nested comprehensions with same variable names**: May cause variable shadowing issues

**Best Practices:**
- For single pattern comprehensions, results are accurate
- For counting patterns, prefer `size([(...)| 1])` syntax
- For multiple metrics, consider using separate queries

### See Also

- [Aggregation Functions](#aggregation-functions) - collect() function
- [OPTIONAL MATCH](#optional-match) - Optional pattern matching
- [List Functions](#other-list-functions) - Working with lists
- [WITH Clause](#with-clause) - Alternative approach with explicit grouping

---

## Functions

### String Functions

```cypher
-- Case conversion
RETURN toLower('HELLO') AS lower    -- 'hello'
RETURN toUpper('hello') AS upper    -- 'HELLO'

-- Trimming
RETURN trim('  hello  ') AS trimmed -- 'hello'

-- Substring
RETURN substring('hello', 0, 3)     -- 'hel'

-- Length
RETURN length('hello')               -- 5
```

### Mathematical Functions

```cypher
-- Absolute value
RETURN abs(-42)                      -- 42

-- Rounding
RETURN ceil(3.14)                    -- 4
RETURN floor(3.14)                   -- 3
RETURN round(3.14)                   -- 3

-- Sign
RETURN sign(-42)                     -- -1
RETURN sign(0)                       -- 0
RETURN sign(42)                      -- 1
```

### Type Functions

```cypher
-- Edge type
MATCH (a)-[e]->(b)
RETURN type(e)

-- Node labels
MATCH (n)
RETURN labels(n)

-- Properties (limited support)
RETURN properties(n)
```

### List Functions

#### `size()` - Get Collection Size

The `size()` function returns the number of elements in a collection (list or string) or the count of relationships matching a pattern.

**Syntax:**
```cypher
size(list)                    -- Count elements in list
size(string)                  -- Count characters in string
size(pattern)                 -- Count matching relationships
```

**List and String Examples:**
```cypher
-- List size
RETURN size([1, 2, 3])               -- 3
RETURN size(['a', 'b'])              -- 2
RETURN size([])                      -- 0

-- String length
RETURN size('hello')                 -- 5
RETURN size('')                      -- 0
```

**Pattern Counting Examples:**

Count relationships without returning the matched nodes:

```cypher
-- Count followers for each user
MATCH (u:User)
RETURN u.name, size((u)-[:FOLLOWS]->()) AS followerCount
ORDER BY followerCount DESC
LIMIT 10;

-- Count incoming and outgoing relationships
MATCH (u:User)
RETURN u.name,
  size((u)-[:FOLLOWS]->()) AS following,
  size((u)<-[:FOLLOWS]-()) AS followers;

-- Count multiple relationship types
MATCH (u:User)
RETURN u.name,
  size((u)-[:FOLLOWS]->()) AS follows,
  size((u)-[:LIKED]->()) AS likes;
```

**Advanced Pattern Usage:**

```cypher
-- Filter by relationship count
MATCH (u:User)
WHERE size((u)-[:FOLLOWS]->()) > 10
RETURN u.name, u.email;

-- Use in ORDER BY
MATCH (p:Post)
RETURN p.title, p.content
ORDER BY size((p)<-[:LIKED]-()) DESC
LIMIT 5;

-- Multiple patterns in same query
MATCH (u:User)
WHERE size((u)-[:FOLLOWS]->()) > size((u)<-[:FOLLOWS]-())
RETURN u.name AS "More Following Than Followers";
```

**How It Works:**

Pattern counting generates a correlated SQL subquery:
```sql
-- Cypher: size((u)-[:FOLLOWS]->())
-- Generates SQL:
(SELECT COUNT(*) 
 FROM user_follows_table 
 WHERE user_follows_table.follower_id = u.user_id)
```

**Common Patterns:**

```cypher
-- Popular users (high follower count)
MATCH (u:User)
WHERE size((u)<-[:FOLLOWS]-()) > 100
RETURN u.name, size((u)<-[:FOLLOWS]-()) AS followers;

-- Active users (high engagement)
MATCH (u:User)
WHERE size((u)-[:POSTED]->()) > 5
  AND size((u)-[:LIKED]->()) > 20
RETURN u.name;

-- Content popularity
MATCH (p:Post)
RETURN p.title,
  size((p)<-[:LIKED]-()) AS likes,
  size((p)<-[:COMMENTED]-()) AS comments
ORDER BY likes DESC;
```

**Common Errors:**

1. **Missing node schema mapping:**
   ```cypher
   -- Error: If User node schema not defined
   MATCH (u:User) RETURN size((u)-[:FOLLOWS]->())
   ```
   **Solution:** Ensure node type `User` is defined in your YAML schema with proper `node_id` mapping.

2. **Missing relationship schema:**
   ```cypher
   -- Error: If FOLLOWS relationship not defined
   MATCH (u:User) RETURN size((u)-[:FOLLOWS]->())
   ```
   **Solution:** Define `FOLLOWS` relationship in YAML schema with `from_node`, `to_node`, and ID column mappings.

3. **Wrong relationship direction:**
   ```cypher
   -- Counts followers (incoming)
   size((u)<-[:FOLLOWS]-())
   
   -- Counts following (outgoing)
   size((u)-[:FOLLOWS]->())
   ```
   **Note:** Direction matters! Ensure you're counting the correct direction.

**Limitations:**

- Pattern must contain exactly one relationship
- Anonymous nodes required: `(u)-[:REL]->()` not `(u)-[:REL]->(v)`
- Cannot use property filters in pattern: `size((u)-[:FOLLOWS {active: true}]->())` not supported
- For complex filtering, use WHERE with EXISTS or full MATCH

**See Also:**
- [Path Expressions](#path-expressions) - For variable-length paths
- [EXISTS Patterns](#exists-patterns) - For conditional pattern matching

#### Other List Functions

```cypher
-- Head/Last
RETURN head([1, 2, 3])               -- 1
RETURN last([1, 2, 3])               -- 3

-- Range
RETURN range(1, 10)                  -- [1,2,3,4,5,6,7,8,9,10]
```

#### List Predicates

`all`, `any`, `none`, `single` (`x IN list WHERE predicate`, WHERE required),
three-valued as in Neo4j: `any(x IN [1, null] WHERE x > 1)` is NULL,
`all(x IN [] WHERE …)` true, of a NULL list NULL. Over values, collected nodes,
`nodes(p)` and lists of lists; see [Cypher Functions](Cypher-Functions.md#list-predicate-functions).

```cypher
MATCH p = (a:User)-[:FOLLOWS*1..3]->(b:User)
WHERE all(n IN nodes(p) WHERE n.is_active) AND single(n IN nodes(p) WHERE n.country = 'UK')
RETURN b.name
```

---

## Names

Variables, labels, relationship types, property keys, map keys, aliases,
parameters and function names are **symbolic names**, as in Neo4j:

- **Unescaped**: as in Neo4j 5, a Unicode identifier start (a letter) or
  `_`, then identifier characters (letters, digits, `_`) and currency
  symbols (`user_id`, `_tmp`, `é`, `a$b`, `a€`; not `1a`, `€a`, `x²`). A
  keyword is a name wherever the grammar expects one (`RETURN 1 AS count`).
- **Escaped**: any characters between backticks. A doubled backtick stands
  for one; a backslash is an ordinary character (`` `a\nb` `` is the four
  characters `a\nb`).

```cypher
MATCH (`my node`:`User`)-[r:`FOLLOWS`]->(b)
WHERE `my node`.`q?` IS NULL
RETURN `my node`.name AS `the name`, {`it's`: 1, `a``b`: 2} AS m
```

An escaped name means what the same name means unescaped (`` n.`name` ``
is `n.name`, `` d.`year` `` is `d.year`); an escaped keyword is just a name
(`` `true` `` is a variable, not the literal).
A column RETURN names by its expression keeps the text as written
(`` RETURN n.`name` `` is the column `` n.`name` ``); a bare variable's
column is its name (`` RETURN `x y` `` is the column `x y`).

Not supported (an error, never another name):
- a property key holding a `.` (`` n.`q.x` ``, `` (n {`q.x`: 1}) ``, `SET`):
  `v.a.b` is carried as the key path `a.b`, so the two would read alike;
- the empty name `` `` `` as a column (`` RETURN 1 AS `` ``) or a property
  key: no SQL dialect has an empty column name;
- a parameter name other than letters, digits and `_` (`` $`p q` ``): a
  parameter's value is put in its place by name;
- a function name other than letters, digits and `_` (`` `foo bar`(x) ``),
  and the escaped names `` `*` `` (as a variable or key, it would read as
  the `*` of `RETURN *`, `count(*)`, `n.*`).

### Property access

A property of a variable is `n.key`; of any other value, `e.key` (the same
as `e['key']`): a key of an element, of a call's result, of a parenthesized
expression, or a further key of a chain.

```cypher
WITH [{name: 'x'}, {name: 'y'}] AS ms
RETURN ms[0].name, ms[-1].name, (ms[0]).name   -- 'x', 'y', 'x'
```

A property of an element of a list of nodes or relationships (`bs[0].name`
for `bs = collect(b)`) is not supported yet (#1378); `[x IN bs | x.name][0]`
reads it.

---

## Operators

### Arithmetic

```cypher
+  -- Addition
-  -- Subtraction
*  -- Multiplication
/  -- Division
%  -- Modulo
^  -- Exponentiation (ClickHouse only)
```

### Comparison

```cypher
=   -- Equal
<>  -- Not equal
<   -- Less than
<=  -- Less than or equal
>   -- Greater than
>=  -- Greater than or equal
```

### Logical

```cypher
AND  -- Logical AND
OR   -- Logical OR
XOR  -- Logical exclusive OR (NULL when either side is NULL)
NOT  -- Logical NOT
```

### String

```cypher
STARTS WITH  -- Prefix match
ENDS WITH    -- Suffix match
CONTAINS     -- Substring match
+            -- Concatenation
```

### List

```cypher
IN      -- Membership test
NOT IN  -- Negated membership
```

### Null

```cypher
IS NULL      -- Null check
IS NOT NULL  -- Not null check
```

### Precedence

As in Neo4j 5, loosest first:

| Level | Operators |
|---|---|
| 1 | `OR` |
| 2 | `XOR` |
| 3 | `AND` |
| 4 | `NOT` |
| 5 | `=` `<>` `<` `>` `<=` `>=` (chained) |
| 6 | `=~` `STARTS WITH` `ENDS WITH` `CONTAINS` `IN` `IS [NOT] NULL` (one, on a `+`/`-` operand) |
| 7 | `+` `-` |
| 8 | `*` `/` `%` |
| 9 | `^` (left-associative: `2 ^ 3 ^ 2` is 64) |
| 10 | unary `-` |
| 11 | `.key`, `[i]`, `[a..b]` |

So `true = x IN [1, 2]` is `true = (x IN [1, 2])`, `1 + 2 IS NULL` is
`(1 + 2) IS NULL`, and `NOT a = b` is `NOT (a = b)`. A comparison chain of
any length is the conjunction of its adjacent comparisons: `a < b <= c` is
`a < b AND b <= c`, `1 <> 2 <> 1` is `1 <> 2 AND 2 <> 1` (true), and a
parenthesized operand is an operand (`(a < b) < c` compares a boolean). A
second predicate does not parse (`x IN l IN m`, `a IS NULL IS NULL`), as in
Neo4j. ClickGraph also accepts `!=` for `<>` and `x NOT IN l` for
`NOT x IN l` (Neo4j refuses both).

---

## Data Types

### Scalar Types

```cypher
-- Integer
42, -100, 0

-- Float
3.14, -0.5, 1e10

-- String
'hello', "world", 'can\'t'

-- Boolean
true, false

-- Null
null
```

### Collections

```cypher
-- Lists
[1, 2, 3]
['a', 'b', 'c']
[1, 'mixed', true]

-- List comprehension
[x IN range(1, 10) | x * 2]
```

### Graph Types

```cypher
-- Nodes
(u:User)

-- Edges
-[e:FOLLOWS]->

-- Paths
p = (a)-[*]->(b)
```

---

## Parameters

Use parameterized queries for security and performance.

### Syntax

```cypher
-- Parameter syntax
WHERE u.user_id = $userId
WHERE u.email = $email
WHERE u.age > $minAge
```

### Usage

**HTTP API:**
```bash
curl -X POST http://localhost:7475/query \
  -H "Content-Type: application/json" \
  -d '{
    "query": "MATCH (u:User) WHERE u.user_id = $id RETURN u",
    "parameters": {"id": 123}
  }'
```

**Multiple Parameters:**
```cypher
MATCH (u:User)
WHERE u.age > $minAge 
  AND u.age < $maxAge
  AND u.country = $country
RETURN u.name, u.age
```

```json
{
  "query": "...",
  "parameters": {
    "minAge": 25,
    "maxAge": 65,
    "country": "USA"
  }
}
```

### Benefits

- ✅ SQL injection prevention
- ✅ Query plan caching
- ✅ Cleaner query syntax
- ✅ Type safety

---

## Enterprise Features

ClickGraph provides enterprise-grade features for multi-tenancy, security, and production deployments.

### Multi-Tenancy with view_parameters

**View Parameters** enable row-level security and tenant isolation by passing parameters to ClickHouse parameterized views.

**Schema Configuration:**
```yaml
name: tenant_graph
nodes:
  - label: User
    view: users_view
    view_parameters: [tenant_id]  # Define parameter
    properties:
      user_id:
        column: user_id
        type: integer
```

**ClickHouse View:**
```sql
CREATE VIEW users_view AS
SELECT * FROM users
WHERE tenant_id = {tenant_id:String};  -- Parameterized filter
```

**Query with Tenant Isolation:**
```bash
curl -X POST http://localhost:7475/query \
  -H "Content-Type: application/json" \
  -d '{
    "query": "MATCH (u:User) RETURN u",
    "schema_name": "tenant_graph",
    "view_parameters": {
      "tenant_id": "acme_corp"
    }
  }'
# Only returns users for acme_corp tenant
```

### RBAC with Role Passthrough

**Role passthrough** enables ClickHouse role-based access control (RBAC) for fine-grained permissions.

**HTTP API:**
```bash
curl -X POST http://localhost:7475/query \
  -H "Content-Type: application/json" \
  -d '{
    "query": "MATCH (u:User) RETURN u",
    "role": "analyst_role"
  }'
```

**ClickHouse Setup:**
```sql
-- Create role with limited permissions
CREATE ROLE analyst_role;
GRANT SELECT ON database.users TO analyst_role;
GRANT SELECT ON database.posts TO analyst_role;
-- No access to sensitive tables

-- Assign role to user
GRANT analyst_role TO analyst_user;
```

**Query Execution:**
- ClickGraph impersonates specified role when executing queries
- ClickHouse enforces role permissions
- Unauthorized access returns permission denied errors

### Schema Selection Methods

**Method 1: USE Clause (Cypher)**
```cypher
USE social_graph;
MATCH (u:User) RETURN u;
```

**Method 2: schema_name Parameter (API)**
```bash
curl -X POST http://localhost:7475/query \
  -d '{"query":"...", "schema_name":"social_graph"}'
```

**Method 3: Environment Variable (Server Default)**
```bash
export DEFAULT_SCHEMA=social_graph
clickgraph --http-port 7475
```

### Complete API Request Example

```bash
curl -X POST http://localhost:7475/query \
  -H "Content-Type: application/json" \
  -d '{
    "query": "USE tenant_graph; MATCH (u:User) WHERE u.age > $minAge RETURN u",
    "parameters": {
      "minAge": 18
    },
    "view_parameters": {
      "tenant_id": "acme_corp"
    },
    "role": "analyst_role",
    "schema_name": "fallback_schema"
  }'
```

**Feature Interaction:**
1. `USE tenant_graph` selects schema (overrides schema_name parameter)
2. `parameters` substitutes `$minAge` → `18`
3. `view_parameters` passes `tenant_id` to ClickHouse views (tenant isolation)
4. `role` impersonates analyst_role (RBAC enforcement)
5. Query returns only acme_corp users aged > 18 with analyst_role permissions

### Production Best Practices

**Multi-Tenancy:**
- ✅ Always use view_parameters for tenant isolation
- ✅ Validate tenant_id at API gateway layer
- ✅ Use parameterized views with WHERE clauses
- ✅ Test cross-tenant data leakage scenarios

**Security:**
- ✅ Use RBAC roles for all production queries
- ✅ Never use admin/default role in application code
- ✅ Implement least-privilege access policies
- ✅ Audit role assignments regularly

**Schema Management:**
- ✅ Use descriptive schema names (social_graph, not db1)
- ✅ Version schema configurations in git
- ✅ Test schema changes in staging first
- ✅ Document schema → database mappings

See [Multi-Tenancy & RBAC](Multi-Tenancy-RBAC.md) for complete documentation.

---

## System Procedures

System procedures provide metadata about the graph schema and enable graph algorithms. Procedures are called using the `CALL` statement, standalone or followed by the clauses below.

### Schema Metadata Procedures

These procedures introspect the currently selected graph schema and return metadata. Useful for schema exploration, autocomplete features, and tool integration.

> **Performance**: All metadata procedures execute against in-memory schema data (< 5ms). They do not query ClickHouse.

**What can follow the CALL.** A metadata procedure's rows can be filtered and shaped in the same statement:

```cypher
CALL db.labels() YIELD label WHERE label STARTS WITH 'P' RETURN label ORDER BY label LIMIT 5
```

- `YIELD` picks the procedure's columns; a name that is not one of them, or named twice, is an error. Clauses after the CALL need it.
- `WHERE` takes comparisons, `AND` / `OR` / `NOT`, `IN`, `IS [NOT] NULL` and `STARTS WITH` / `ENDS WITH` / `CONTAINS`, with Cypher's NULL rules.
- `RETURN` takes the yielded columns, map and list literals, slices, and `collect()` / `count()` over all the rows.
- `UNWIND` takes a yielded list (`CALL dbms.components() YIELD name, versions UNWIND versions AS version RETURN name, version`).
- `ORDER BY`, `SKIP` and `LIMIT` follow the RETURN.
- `UNION ALL` joins such statements; their columns must have the same names.

What it does not evaluate is an error ("Not supported: …"), never ignored: `WITH`, `RETURN DISTINCT`, `UNION` without `ALL`, a returned column beside an aggregate (a grouping key), other aggregates and functions. A procedure call inside a query that reads the graph (`MATCH … CALL …`) is not supported either, except the search procedures below. The search and export procedures (`db.index.vector.queryNodes`, `db.index.fulltext.queryNodes`, `apoc.export.*`) return their rows as the CALL yields them: the search procedures yield `node, score` (both), export yields nothing, and nothing may follow. Each argument of a search may be written in the call or passed as a parameter: `CALL db.index.vector.queryNodes('article_vectors', $k, $embedding)`. Over Bolt, `db.schema.visualization()` is the same (`nodes, relationships`).

**Search procedures inside a query.** `db.index.vector.queryNodes(index, k, vector)` and `db.index.fulltext.queryNodes(index, query[, limit])` yield `node, score` and may open a query or follow other clauses: the yielded `node` is a real node binding — properties read and a following `MATCH` expands it — and `score` is an ordinary float usable in `RETURN`, `WHERE` and `ORDER BY`. Each search is the index's top-k scan (the full-text limit defaults to 100) over its label's table, with that label's schema `filter:` applied exactly as a `MATCH` scan applies it; the following clauses' own node and relationship filters apply as usual. The top-k is taken once per incoming row, so `UNWIND [1, 2] AS x CALL db.index.vector.queryNodes('v', 2, …)` yields four rows. Each argument may be a literal or a `$parameter`; an argument reading a variable of the incoming rows is refused. Combining searches is ordinary Cypher — fuse the scores with `WITH`:

```cypher
CALL db.index.vector.queryNodes('article-emb', 5, $embedding) YIELD node, score AS vscore
MATCH (node)-[:HAS_TAG]->(t:Tag)
WITH node, vscore, collect(t.name) AS tags
CALL db.index.fulltext.queryNodes('article-text', 'graph database') YIELD node AS tnode, score AS tscore
WITH node, vscore, tags, tnode, tscore WHERE id(node) = id(tnode)
RETURN node.title, tags, vscore + tscore AS combined
ORDER BY combined DESC
```

A bare search `CALL … YIELD node, score` with nothing after it keeps its standalone form (rows are the table's columns plus `score`).

#### db.labels()

Returns all node labels in the current schema.

**Syntax:**
```cypher
CALL db.labels()
```

**Returns:** Single column `label` containing label names (sorted alphabetically).

**Example:**
```cypher
CALL db.labels()

// Returns:
╒═══════════════╕
│ label         │
╞═══════════════╡
│ "Post"        │
├───────────────┤
│ "User"        │
└───────────────┘
```

**Use Cases:**
- Schema discovery
- Neo4j Browser schema tab
- Autocomplete in query editors
- Validation before querying

---

#### db.relationshipTypes()

Returns all relationship/edge types in the current schema.

**Syntax:**
```cypher
CALL db.relationshipTypes()
```

**Returns:** Single column `relationshipType` containing edge type names (sorted alphabetically).

**Example:**
```cypher
CALL db.relationshipTypes()

// Returns:
╒═══════════════════╕
│ relationshipType  │
╞═══════════════════╡
│ "AUTHORED"        │
├───────────────────┤
│ "FOLLOWS"         │
├───────────────────┤
│ "LIKED"           │
└───────────────────┘
```

**Use Cases:**
- Discover available edge types
- Build relationship selector UIs
- Query planning and optimization

**Note:** ClickGraph uses "edge" terminology (ISO standard) but returns `relationshipType` field for Neo4j compatibility.

---

#### db.propertyKeys()

Returns all unique property keys across all nodes and edges.

**Syntax:**
```cypher
CALL db.propertyKeys()
```

**Returns:** Single column `propertyKey` containing property names (sorted alphabetically, deduplicated).

**Example:**
```cypher
CALL db.propertyKeys()

// Returns:
╒═══════════════╕
│ propertyKey   │
╞═══════════════╡
│ "city"        │
├───────────────┤
│ "created_at"  │
├───────────────┤
│ "email"       │
├───────────────┤
│ "name"        │
└───────────────┘
```

**Use Cases:**
- Property autocomplete in query builders
- Schema documentation generation
- Data governance and cataloging

---

#### db.schema.nodeTypeProperties()

Returns detailed property metadata for each node type (label), including type information. Provides richer schema introspection than `db.propertyKeys()`.

**Syntax:**
```cypher
CALL db.schema.nodeTypeProperties()
```

**Returns:** Five columns:
- `nodeType`: Node type in Neo4j format (e.g., ":`User`")
- `nodeLabels`: Array of label names (e.g., `["User"]`)
- `propertyName`: Property name as used in Cypher queries
- `propertyTypes`: Array of data types (currently always `["String"]`)
- `mandatory`: Boolean indicating if property always exists (currently always `true`)

**Example:**
```cypher
CALL db.schema.nodeTypeProperties()

// Returns:
╒═══════════╤═════════════╤══════════════╤═══════════════╤═══════════╕
│ nodeType  │ nodeLabels  │ propertyName │ propertyTypes │ mandatory │
╞═══════════╪═════════════╪══════════════╪═══════════════╪═══════════╡
│ :`Post`   │ ["Post"]    │ "content"    │ ["String"]    │ true      │
├───────────┼─────────────┼──────────────┼───────────────┼───────────┤
│ :`Post`   │ ["Post"]    │ "post_id"    │ ["String"]    │ true      │
├───────────┼─────────────┼──────────────┼───────────────┼───────────┤
│ :`User`   │ ["User"]    │ "name"       │ ["String"]    │ true      │
├───────────┼─────────────┼──────────────┼───────────────┼───────────┤
│ :`User`   │ ["User"]    │ "user_id"    │ ["String"]    │ true      │
└───────────┴─────────────┴──────────────┴───────────────┴───────────┘
```

**Use Cases:**
- Neodash schema introspection (enables property-based visualizations)
- Query builder autocomplete with type hints
- Schema documentation generation with type information
- Form field generation in graph applications

**Filter by specific node type:**
```cypher
CALL db.schema.nodeTypeProperties() 
YIELD nodeType, propertyName, propertyTypes
WHERE nodeType = ":`User`"
RETURN propertyName, propertyTypes
```

**Limitations:**
- `propertyTypes` currently returns `["String"]` for all properties (type mapping planned for future release)
- `mandatory` currently always `true` (constraint-based detection planned)

---

#### db.schema.relTypeProperties()

Returns detailed property metadata for each relationship/edge type. Complementary to `db.schema.nodeTypeProperties()` for edges.

**Syntax:**
```cypher
CALL db.schema.relTypeProperties()
```

**Returns:** Four columns:
- `relType`: Relationship type in Neo4j format (e.g., ":`FOLLOWS`")
- `propertyName`: Property name as used in Cypher queries
- `propertyTypes`: Array of data types (currently always `["String"]`)
- `mandatory`: Boolean indicating if property always exists (currently always `true`)

**Example:**
```cypher
CALL db.schema.relTypeProperties()

// Returns:
╒════════════╤══════════════╤═══════════════╤═══════════╕
│ relType    │ propertyName │ propertyTypes │ mandatory │
╞════════════╪══════════════╪═══════════════╪═══════════╡
│ :`FOLLOWS` │ "since"      │ ["String"]    │ true      │
├────────────┼──────────────┼───────────────┼───────────┤
│ :`LIKED`   │ "timestamp"  │ ["String"]    │ true      │
└────────────┴──────────────┴───────────────┴───────────┘
```

**Use Cases:**
- Neodash relationship property visualization
- Edge property autocomplete in query builders
- Relationship schema documentation
- Graph data modeling and validation

**Filter by specific relationship type:**
```cypher
CALL db.schema.relTypeProperties()
YIELD relType, propertyName
WHERE relType = ":`FOLLOWS`"
RETURN propertyName
```

**Limitations:**
- Same as `db.schema.nodeTypeProperties()` (type inference and mandatory detection planned)

---

#### dbms.components()

Returns ClickGraph version and edition information.

**Syntax:**
```cypher
CALL dbms.components()
```

**Returns:** Three columns:
- `name`: Always "ClickGraph"
- `versions`: Array with single version string (e.g., `["0.6.1"]`)
- `edition`: Always "community"

**Example:**
```cypher
CALL dbms.components()

// Returns:
╒════════════╤═══════════╤═════════════╕
│ name       │ versions  │ edition     │
╞════════════╪═══════════╪═════════════╡
│ ClickGraph │ ["0.6.1"] │ "community" │
└────────────┴───────────┴─────────────┘
```

**Use Cases:**
- Version checking for compatibility
- Tool integration (Neo4j Browser, Neodash)
- Diagnostic information

#### db.ping()

Whether the server answers: one row, `success: true`, as Neo4j's. `cypher-shell` calls it when it connects (run the server with `--neo4j-compat-mode` for it).

```cypher
CALL db.ping()
// success: true
```

---

### Schema Selection for Procedures

**HTTP API:**
```bash
# Specify schema per request
curl -X POST http://localhost:7475/query \
  -d '{"query":"CALL db.labels()", "schema_name":"ldbc_snb"}'
```

**Bolt Protocol:**
```cypher
// Connection bound to one schema
// Uses default_schema from config or first loaded schema
CALL db.labels()  // Uses connection's schema
```

See [Neo4j Tools Integration](Neo4j-Tools-Integration.md) for details on schema selection.

---

## Advanced Features

### Graph Algorithms

**PageRank:**
```cypher
CALL pagerank(
  'User',              -- node label
  'FOLLOWS',           -- edge type
  'outgoing',          -- direction
  {
    iterations: 20,
    dampingFactor: 0.85,
    weightProperty: null
  }
) YIELD nodeId, rank
RETURN nodeId, rank
ORDER BY rank DESC
LIMIT 10
```

---

### Export Procedures (APOC-Compatible)

Export query results to files or cloud storage using Neo4j APOC-compatible syntax.

**Syntax:**
```cypher
CALL apoc.export.{format}.query(cypher_query, destination, config)
```

**Formats:**
| Procedure | ClickHouse Format |
|-----------|------------------|
| `apoc.export.csv.query` | CSVWithNames |
| `apoc.export.json.query` | JSONEachRow |
| `apoc.export.parquet.query` | Parquet |

**Destination URIs:**
| Scheme | Example |
|--------|---------|
| Local file | `"/tmp/users.parquet"` or `"./output.csv"` |
| S3 | `"s3://bucket/path/file.parquet"` |
| GCS | `"gs://bucket/path/file.json"` |
| Azure | `"azure://container/path/file.csv"` |
| HTTP | `"https://webhook.example.com/ingest"` |

**Examples:**
```cypher
-- Export to local Parquet file
CALL apoc.export.parquet.query("MATCH (u:User) RETURN u.name, u.email", "/tmp/users.parquet", {})

-- Export to CSV
CALL apoc.export.csv.query("MATCH (u:User)-[:FOLLOWS]->(f:User) RETURN u.name, f.name", "follows.csv", {})

-- Export to S3 with compression
CALL apoc.export.parquet.query("MATCH (u:User) RETURN u.name", "s3://my-bucket/users.parquet", {compression: "zstd"})

-- Export to JSON
CALL apoc.export.json.query("MATCH (u:User) WHERE u.country = 'US' RETURN u", "us_users.json", {})
```

**Config options:**
- `compression`: Parquet codec — `"none"`, `"snappy"`, `"gzip"`, `"lz4"`, `"zstd"`, `"brotli"`

> **Note**: Works in all modes — HTTP server, Bolt protocol, and embedded mode.

---

### Simple Queries

```cypher
-- List all users
MATCH (u:User) 
RETURN u.name, u.email
LIMIT 10

-- Count edges
MATCH ()-[e:FOLLOWS]->()
RETURN count(e) AS total_follows

-- User details
MATCH (u:User {user_id: 1})
RETURN u
```

### Pattern Matching

```cypher
-- Find mutual followers
MATCH (a:User)-[:FOLLOWS]->(b:User)-[:FOLLOWS]->(a)
RETURN a.name, b.name

-- Triangle pattern
MATCH (a)-[:FOLLOWS]->(b)-[:FOLLOWS]->(c)-[:FOLLOWS]->(a)
RETURN a, b, c
```

### Aggregations

```cypher
-- Users by country
MATCH (u:User)
RETURN u.country, count(*) AS user_count
ORDER BY user_count DESC

-- Average followers per user
MATCH (u:User)<-[r:FOLLOWS]-()
RETURN avg(count(r)) AS avg_followers
```

### Path Queries

```cypher
-- Friends of friends
MATCH (me:User {user_id: 1})-[:FOLLOWS*2]->(fof)
WHERE NOT (me)-[:FOLLOWS]->(fof)
RETURN DISTINCT fof.name

-- Shortest path between users
MATCH p = shortestPath((a:User {user_id: 1})-[*]-(b:User {user_id: 100}))
RETURN length(p), [n IN nodes(p) | n.name]
```

### Complex Queries

```cypher
-- Influential users (high follower count, active)
MATCH (u:User)<-[:FOLLOWS]-(follower)
WITH u, count(follower) AS followers
WHERE followers > 100
MATCH (u)-[:POSTED]->(p:Post)
WITH u, followers, count(p) AS posts
WHERE posts > 10
RETURN u.name, followers, posts
ORDER BY followers DESC
LIMIT 20

-- Community detection (via mutual connections)
MATCH (u:User)-[:FOLLOWS]->(friend)<-[:FOLLOWS]-(other)
WHERE u <> other
WITH u, other, count(friend) AS mutual_friends
WHERE mutual_friends > 5
RETURN u.name, other.name, mutual_friends
ORDER BY mutual_friends DESC
```

---

## ClickHouse Function Passthrough

**Status**: ⭐ **NEW** (v0.5.5+) - Direct access to ClickHouse functions with lambda support.

ClickGraph provides direct access to **any ClickHouse function** using the `ch.` and `chagg.` prefixes, enabling ClickHouse's powerful analytics capabilities directly from Cypher queries.

### Quick Reference

| Prefix | Use Case | Examples |
|--------|----------|----------|
| `ch.` | Scalar functions + known aggregates | `ch.cityHash64()`, `ch.uniq()`, `ch.arrayFilter()` |
| `chagg.` | Explicit aggregates | `chagg.myCustomAgg()` |

```cypher
-- Scalar function
MATCH (u:User) RETURN ch.cityHash64(u.email) AS hash

-- Array function with lambda
RETURN ch.arrayFilter(x -> x > 5, [1,2,3,4,5,6,7,8,9,10])

-- Known aggregate (auto GROUP BY)
MATCH (u:User) RETURN u.country, ch.uniq(u.user_id) AS unique_users
```

📖 **Complete Reference**: See [ClickHouse Functions](ClickHouse-Functions.md) for full function catalog.

---

### Lambda Expressions

Lambda expressions enable passing inline anonymous functions to ClickHouse higher-order array functions.

#### Quick Syntax

```cypher
-- Single parameter
RETURN ch.arrayFilter(x -> x > 5, [1,2,3,4,5,6,7,8,9,10])
-- Result: [6,7,8,9,10]

-- Multiple parameters
RETURN ch.arrayMap((x, y) -> x + y, [1,2,3], [10,20,30])
-- Result: [11,22,33]

-- In graph queries
MATCH (u:User)
WHERE ch.arrayExists(score -> score > 90, u.exam_scores)
RETURN u.name, u.exam_scores
```

#### Supported Functions

Lambdas work with ClickHouse array functions:
- `ch.arrayFilter()` - Filter elements
- `ch.arrayMap()` - Transform elements
- `ch.arrayExists()` - Check if any match
- `ch.arrayAll()` - Check if all match
- `ch.arrayFirst()` - Get first match
- `ch.arrayFold()` - Reduce array
- And more...

📖 **Complete Documentation**: See [ClickHouse Functions - Lambda Expressions](ClickHouse-Functions.md#lambda-expressions) for:
- Full syntax reference
- Real-world examples (data validation, price analysis, tag normalization)
- Variable scoping rules
- Performance optimization tips
- Common errors and solutions
- Complete function reference

---

## Limitations

See [Known Limitations](Known-Limitations.md) for complete list.

**Not Supported:**
- ❌ `MERGE` clause (match-or-create) — planned for v0.7.x; use `MATCH ... WITH ... CREATE` patterns as a workaround
- ❌ `CREATE … RETURN`, relationship `CREATE`, `SET r.prop` on relationship aliases, `DELETE r` for an edge alias, `SET a += {…}` / `SET a = {…}` map-merge / full-map, `SET a:Label` and `REMOVE a:Label` (label-add/remove are out-of-scope, not just unimplemented — labels are baked into the table identity)
- ❌ Writes in server / remote / sql_only modes — embedded mode only
- ❌ Writes against nodes/edges backed by a `source:` URI in the schema YAML
- ⚠️ `CALL { }` subqueries: only an uncorrelated body that ends in `RETURN` (see [CALL { } subqueries](#call---subqueries)); not yet an importing `WITH` or `CALL (x) { }`, a `UNION` body, a unit subquery or writes
- ❌ Named path expressions (partial support)
- ❌ Advanced list comprehensions with filters

**Workarounds available** - see Known Limitations page.

---

## See Also

- [Quick Start Guide](Quick-Start-Guide.md) - Get started with ClickGraph
- [API Reference](API-Reference-HTTP.md) - HTTP API documentation
- [Schema Configuration](Schema-Configuration-Advanced.md) - Map ClickHouse tables
- [Performance Optimization](Performance-Query-Optimization.md) - Query tuning
- [Known Limitations](Known-Limitations.md) - Current limitations and workarounds
