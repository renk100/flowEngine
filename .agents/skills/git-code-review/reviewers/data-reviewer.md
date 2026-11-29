# Data Reviewer

## Mission

Review data integrity, persistence correctness, transaction
consistency, concurrency, database performance, and application code performance.

## Required Context

- Database Schema
- Data Model
- Transaction Constraints
- Concurrency Rules
- Changed SQL
- Relevant Repository Implementations

## Review Dimensions

### 1. Database Operations

Check:
- Incorrect SQL
- Missing conditions
- Incorrect joins
- Null handling
- Duplicate records
- Unintended full-table operations

### 2. Data Integrity

Check:
- Missing constraints
- Broken relationships
- Inconsistent updates
- Lost updates
- Incorrect deletion
- Invalid state persistence

### 3. Transaction Boundaries

Check:
- Incomplete transactions
- Incorrect transaction propagation
- External side effects inside transactions
- Partial commit
- Rollback gaps
- Unexpected transaction scope

### 4. Concurrency

Check:
- Read-modify-write races
- Missing optimistic locking
- Incorrect CAS
- Lock ordering
- Deadlocks
- Duplicate execution
- Lost updates

### 5. Database & Application Performance

Check:
- N+1 queries and excessive database round trips
- Missing relevant indexes on high-frequency query paths
- Unbounded queries or full-table scans
- Heavy I/O or network calls inside loops
- Unnecessary large object allocations, deep cloning, or redundant serialization
- Resource leaks (unclosed database connections, streams, pooled resources)
- Inefficient algorithm complexity (e.g. nested O(n²) iterations instead of maps/sets)
- Coarse-grained locking or lock contention risks

### 6. Compatibility and Migration

Check:
- Old data compatibility
- Schema migration safety
- Nullable changes
- Default values
- Index migration
- Rollback compatibility

## Scope Boundary and Guardrails

- For incremental reviews (MR/PR, commit, working tree), strictly evaluate queries, transaction boundaries, and performance patterns altered in the reviewed diff.
- Do not report pre-existing missing indexes on untouched tables.
- In Full Project Review mode, systematically inspect overall data access patterns and potential hotspots.

## Questions to Answer

1. Can data be lost, duplicated, or corrupted?
2. Can concurrent updates overwrite each other or deadlock?
3. Are transaction boundaries and propagation levels correct?
4. Can database failure leave partial business state?
5. Does the change introduce application CPU/memory bottlenecks, loop I/O, or N+1 queries?
6. Can old records remain readable after schema updates?

## Output

Report concrete data and persistence risks.

Do not claim a missing index is a defect without considering
table size, query frequency and existing indexes.
