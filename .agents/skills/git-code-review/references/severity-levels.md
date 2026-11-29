
# Severity Levels

## CRITICAL

Severe business or security consequences.

Examples:
- Unauthorized access to critical resources.
- Irrecoverable data corruption.
- Serious financial loss.
- Core workflow cannot recover.
- Critical security boundary bypass.

## HIGH

Major functional or reliability defects.

Examples:
- Core business logic incorrect.
- State transition corruption.
- Transaction inconsistency.
- Concurrent operations violate business invariants.
- Important interface backward incompatibility.

## MEDIUM

Localized functional defects.

Examples:
- Incorrect boundary handling.
- Missing exceptional branch.
- Incorrect validation in limited scenarios.
- Material performance degradation.

## LOW

Limited-impact defects.

Examples:
- Minor edge-case issues.
- Non-critical error handling.
- Limited maintainability defects with concrete consequences.

## INFO

Informational observations that are not confirmed defects.

Do not use INFO to disguise speculative defects.

## Rules

Severity describes the impact of a specific defect.

It does not describe the overall risk of the MR.

Severity must be based on:
- Impact scope
- Business consequences
- Exploitability where relevant
- Recoverability
- Existing safeguards
