# SOP-05: Finding Validation and Aggregation

## Objective

Independently verify every candidate finding before
including it in the final report.

## Step 1: Evidence Verification

For each finding:

- Re-read the exact code location.
- Verify the line range against Head SHA.
- Verify that the described implementation exists.
- Inspect surrounding conditions.
- Inspect relevant callers and callees.
- Inspect existing safeguards.
- Check relevant project business rules.

## Step 2: Change Association and Scope Fence

Determine whether the issue is:

- INTRODUCED: Directly introduced by this change.
- AGGRAVATED: Existing issue made worse by this change.
- PRE_EXISTING: Already existed in the codebase before this change.
- UNKNOWN: Insufficient evidence.

### Strict Scope Rules for Incremental Reviews:
1. For MR/PR, Commit, and Working Tree reviews, **ONLY `INTRODUCED` and `AGGRAVATED` findings** may be counted toward decision outcomes (`BLOCK` or `REQUEST_CHANGES`).
2. Do not attribute pre-existing defects in untouched files or unrelated functions to the MR author.
3. If a pre-existing issue in an untouched caller/callee directly threatens the newly introduced code, log it as an informational note or human review risk item, never as a blocking defect on the MR.
4. For Full Project Review mode only, `PRE_EXISTING` findings across the codebase are expected and reported systematically.

## Step 3: Trigger Condition

Describe a concrete sequence of events or input conditions
that could cause the problem.

Avoid vague statements such as:
"This code may have concurrency problems."

Prefer:
"Two requests read PENDING before either conditional update
commits. Both proceed to execute the approval side effect."

## Step 4: Impact Verification

Check whether the alleged consequence actually follows
from the implementation.

Inspect:
- Existing locks
- Transaction boundaries
- Database constraints
- Atomic updates
- Idempotency mechanisms
- Permission checks
- Exception handling
- Compensation logic

Do not ignore protections implemented outside the changed method.

## Step 5: Classification

Assign exactly one:

CONFIRMED
LIKELY
UNCONFIRMED
FALSE_POSITIVE
DUPLICATE

CONFIRMED requires sufficient static evidence or actual
execution evidence already available.

LIKELY means substantial evidence exists, but an important
condition remains unverified.

UNCONFIRMED means insufficient information.

FALSE_POSITIVE means the alleged issue is disproven.

DUPLICATE means the same root cause is already represented
by another finding.

## Step 6: Severity Calibration

Assign severity based on actual impact.

Do not inflate severity because a finding sounds technically complex.

## Step 7: Duplicate Consolidation

Merge findings that share:
- The same root cause
- The same affected code path
- The same failure scenario

Keep separate findings when their root causes or impacts differ.

## Step 8: Final Verification

Ensure every finding contains:
- Exact file and line
- Evidence
- Trigger condition
- Change association
- Impact
- Suggested remediation
- Confidence
- Validation status

## Step 9: Triage for Human Review Focus

Separate review findings and outcomes into two tiers to relieve human reviewers from low-level noise:

1. **AI Actionable Findings (For Developer remediation)**:
   - Specific coding errors, null safety issues, unhandled exceptions, SQL optimization, validation omissions.
   - Paired with explicit file/line numbers and concrete suggested fixes.

2. **Human Critical Review Items (For Tech Lead / Architect / Product Owner)**:
   - **Business Decisions**: Unresolved requirement ambiguities, product trade-offs, scope expansion approval.
   - **Architecture Decisions**: Interface breakages, excessive call chain depth / unnatural layering, cross-boundary dependencies.
   - **High-Risk Items**: Irreversible data mutations, critical security flaws, or high-concurrency bottleneck risks.

## Output

Validated Findings, Validation Summary, and Human Decision Checklist.

## Important Restrictions

This stage does not generate new automated tests.

It may inspect existing tests and existing execution evidence.

Never claim a race condition was reproduced unless actual
reproduction evidence exists.

Never modify the implementation while validating.
