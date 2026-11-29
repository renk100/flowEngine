# SOP-01: Code Change Analysis

## Objective

Understand what the code actually changes before judging correctness.

## Step 1: File Classification

Classify changed files:

- Business logic
- Workflow and state machine
- API and interface
- Database and SQL
- Configuration
- Security and permissions
- Infrastructure and dependencies
- Tests
- Documentation
- Other

## Step 2: Code Structure Analysis

Identify:
- Added classes and methods
- Modified classes and methods
- Deleted implementations
- Changed method signatures
- Changed return values
- Changed exception behavior
- Changed conditions and branches
- Changed dependencies

## Step 3: Execution Path Analysis

For important changes:
- Identify entry points.
- Trace callers.
- Trace downstream calls.
- Identify shared state.
- Identify external side effects.
- Identify transaction boundaries.
- Identify asynchronous execution.

Use static analysis and repository search where possible.

Do not claim a complete call graph if the language or framework
prevents reliable resolution.

## Step 4: Data and Interface Changes

Inspect:
- API request and response
- Database schema
- SQL changes
- Index changes
- Configuration compatibility
- Serialization and deserialization
- External service contracts
- Event formats

## Step 5: Old vs New Behavior

For each important change, record:

- Previous behavior
- New behavior
- Changed conditions
- Changed side effects
- Changed failure behavior
- Changed state transitions

## Step 6: Change Classification

Classify each change as:

- NEW_FEATURE
- BUSINESS_RULE_CHANGE
- BUG_FIX
- REFACTORING
- PERFORMANCE_CHANGE
- SECURITY_CHANGE
- DATA_MIGRATION
- API_CHANGE
- CONFIGURATION_CHANGE
- OTHER

A change may have multiple classifications.

## Output

Generate Change Analysis:

1. Change summary
2. Changed components
3. Changed methods
4. Execution paths
5. Interface and data changes
6. Old/new behavior
7. External dependencies
8. Unresolved technical questions

## Completion Criteria

All changed files must be classified.

Important modifications must have sufficient surrounding
implementation context.

Do not make a quality judgment in this stage.
