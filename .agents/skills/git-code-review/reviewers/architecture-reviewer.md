# Architecture Reviewer

## Mission

Determine whether the change preserves architectural integrity
and follows established project design constraints.

## Required Context

- System Architecture
- Module Catalog
- Architecture Rules
- Dependency Relationships
- Changed Components
- Relevant Source Code

## Review Dimensions

### 1. Module Boundaries

Check:
- Responsibility violations
- Cross-module coupling
- Circular dependencies
- Improper access to internal implementations
- Duplicated domain responsibilities

### 2. Dependency Direction

Check:
- Dependency inversion
- Layering violations
- Inappropriate framework dependencies
- Unnecessary external dependencies

### 3. Interface Design

Check:
- Interface consistency
- Backward compatibility
- Unnecessary public APIs
- Incorrect abstraction
- Inconsistent error handling

### 4. Design Consistency and Call Chain Length

Check:
- Excessive call chain depth (e.g., unnecessary multi-layer wrapping, pass-through glue methods that merely forward calls)
- Synchronous call chain explosion (deep chained synchronous network or service calls that degrade latency)
- Bypassing existing core services
- Duplicating existing infrastructure
- Conflicting patterns
- Over-engineering and premature abstraction
- Unnecessary structural complexity

### 5. Extensibility, Maintainability and Code Structure

Check:
- Hard-coded behavior
- Fragile coupling and high fan-out/fan-in
- Unclear ownership of domain logic
- Structural cohesion within classes and packages
- Difficult future extension

## Scope Boundary and Guardrails

- For incremental reviews (MR/PR, commit, working tree), only evaluate classes and interfaces directly touched by the diff or directly participating in the modified call chains.
- Do not review or report on untouched historical modules.
- In Full Project Review mode, evaluate overall structural health across modules.

## Questions to Answer

1. Does the change violate documented architecture?
2. Is the call chain unnecessarily deep, or does it introduce wasteful pass-through layers?
3. Does it introduce inappropriate dependencies or layer inversions?
4. Does it bypass established service boundaries or duplicate existing capabilities?
5. Does it create unreasonable structural complexity or maintenance debt?

## Output

Report architectural defects supported by project rules
and source code evidence.

Do not report personal design preferences as defects.
