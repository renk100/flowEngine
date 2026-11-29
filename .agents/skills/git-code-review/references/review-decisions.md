
# Review Decisions

BLOCK:
At least one confirmed CRITICAL finding exists.

REQUEST_CHANGES:
No confirmed CRITICAL finding exists, but one or more
confirmed HIGH findings remain.

NEEDS_HUMAN_REVIEW:
Important business decisions are unresolved, or material
risks cannot be assessed without human clarification.

CONDITIONAL_PASS:
No confirmed blocking findings exist, but review limitations,
unconfirmed risks or incomplete checks remain.

PASS:
All required review dimensions are completed.
No confirmed blocking findings remain.
No material unresolved review limitations remain.

## Decision Priority

BLOCK > REQUEST_CHANGES > NEEDS_HUMAN_REVIEW >
CONDITIONAL_PASS > PASS

If multiple conditions apply, use the highest-priority decision.

A decision is a recommendation, not a merge authorization.

Passing this review does not prove the absence of defects.
