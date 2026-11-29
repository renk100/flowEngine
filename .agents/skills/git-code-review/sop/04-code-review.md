# SOP-04: Multi-dimensional Code Review

## Objective

Review the implementation from five independent perspectives.

## Step 1: Prepare Review Context

Provide every reviewer with:

- Review Mode (Incremental vs Full Project)
- Target file scope (Changed files for incremental review; codebase directory for full project)
- Base SHA and Head SHA (where applicable)
- Relevant Diff
- Change Report
- Business Impact Report
- Risk Report
- Relevant Project Knowledge
- Relevant source code and surrounding context
- Applicable module instructions

## Step 2: Execute Five Reviewers

Load:

- `reviewers/business-reviewer.md`: Business logic, domain rules, calculation accuracy, boundary conditions
- `reviewers/flow-reviewer.md`: End-to-end execution paths, state machines, retries, compensation, concurrent workflows
- `reviewers/architecture-reviewer.md`: Structure, module boundaries, layering, call chain length & depth, unnecessary complexity
- `reviewers/data-reviewer.md`: Concurrency, transactions, database queries, application performance & resource leaks
- `reviewers/security-reviewer.md`: AuthN/AuthZ, input validation, injection, information leakage

All five dimensions are mandatory.

Parallel execution is allowed.

If subagents are unavailable, execute reviewers sequentially.

## Step 3: Reviewer Independence and Scope Fence

Each reviewer must:

- Follow its own review scope.
- **Strict Scope Guardrail**:
  - In incremental review (MR/PR, commit, working tree), report defects **only** within changed files or lines directly altered.
  - Read surrounding caller/callee context strictly to assess the impact of the change; do not open and audit untouched modules looking for unrelated bugs.
  - In Full Project Review, inspect the broader codebase against architectural and quality baselines.
- Inspect relevant implementation evidence.
- Report only findings within its expertise.
- Identify uncertainty.
- Avoid duplicating another reviewer's finding.
- Never assume another reviewer has verified its conclusions.

## Step 4: Raw Finding Collection

Collect every candidate finding.

Do not discard findings solely because another reviewer disagrees.

Record:
- Reviewer
- Category
- Code location
- Evidence
- Trigger condition
- Impact
- Confidence

## Step 5: Review Coverage

Record each dimension as:

- COMPLETED_WITH_FINDINGS
- COMPLETED_NO_FINDINGS
- PARTIALLY_COMPLETED
- BLOCKED

A reviewer returning no findings does not prove that
the code has no defects.

## Output

Raw Review Findings and Review Coverage Matrix.

## Scope Boundary

Do not generate or execute automated tests.
Do not modify source code.
Do not automatically repair findings.
