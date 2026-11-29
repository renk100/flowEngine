
# Validation Status

CONFIRMED:
Sufficient source evidence or actual execution evidence
establishes that the defect exists.

LIKELY:
Strong implementation evidence exists, but one or more
important conditions remain unverified.

UNCONFIRMED:
Insufficient evidence to establish whether the defect exists.

FALSE_POSITIVE:
The alleged defect is disproven by implementation evidence
or documented business rules.

DUPLICATE:
The finding has the same root cause as another finding.

A finding marked FALSE_POSITIVE or DUPLICATE must not be
counted as an active defect.

A LIKELY finding must never be presented as a confirmed defect.
