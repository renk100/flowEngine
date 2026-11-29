# SOP-03: Risk Assessment

## Objective

Assess the overall risk introduced by this change.

## Risk Dimensions

Evaluate:

1. Business impact
2. Data integrity
3. Transaction consistency
4. Concurrency
5. Security
6. Architecture
7. API and data compatibility
8. Failure recovery
9. External dependencies

## Risk Levels

CRITICAL:
Potential for severe financial loss, major data corruption,
privilege escalation or unrecoverable core business failure.

HIGH:
Changes to core business logic, state machines, permissions,
transactions, concurrency or critical interfaces.

MEDIUM:
Changes to ordinary business logic, module interactions,
data processing or localized interfaces.

LOW:
Documentation, comments, low-impact refactoring and
other changes with limited behavioral impact.

## Assessment Method

For each dimension, record:

- Whether the dimension is affected
- Relevant code evidence
- Potential failure scenario
- Impact scope
- Existing safeguards
- Remaining uncertainty

Assess overall risk based on the most consequential credible
failure scenario, not simply the number of modified files.

Do not average away a critical risk.

## Risk vs Finding Severity

Overall change risk describes the risk of the entire change set.

Finding severity describes the consequence of an individual defect.

They are separate fields and must never be substituted.

## Output

Change Risk Report:

- Overall risk level
- Risk dimensions
- Supporting evidence
- Potential failure scenarios
- Existing safeguards
- Missing safeguards
- Required reviewer focus
- Unresolved questions
