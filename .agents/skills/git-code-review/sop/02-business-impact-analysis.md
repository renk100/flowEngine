# SOP-02: Business Impact Analysis

## Objective

Determine which business capabilities and business rules
are affected by the implementation.

## Step 1: Identify Business Objective

Extract from:
- MR description
- Change Context
- Requirement documents
- Project Knowledge
- Existing business implementation

Identify:
- Business problem
- Expected outcome
- User or system roles
- Affected capabilities

If unavailable, mark UNKNOWN.

## Step 2: Compare Business Behavior

For every relevant capability, record:

- Old behavior
- New behavior
- Added rules
- Removed rules
- Modified rules
- Unchanged rules

Do not infer a business rule merely because the current
implementation happens to behave that way.

## Step 3: Analyze Business Scenarios

Check:
- Normal scenarios
- Alternative scenarios
- Boundary scenarios
- Invalid operations
- Repeated operations
- Concurrent operations
- Timeout scenarios
- Recovery scenarios
- Compensation scenarios

This is scenario analysis only. Do not generate or execute
automated tests.

## Step 4: Analyze Business Dependencies

Identify:
- Upstream systems
- Downstream systems
- Shared business entities
- Related workflows
- Events and notifications
- External interfaces
- Data ownership

## Step 5: Analyze Compatibility

Check:
- Existing users
- Existing records
- Existing interfaces
- Old and new data formats
- Historical workflow instances
- Rolling deployment compatibility
- Configuration compatibility

## Step 6: Identify Missing Business Decisions

Examples:
- What happens when two operators act simultaneously?
- Does timeout override manual approval?
- Can a rejected operation be retried?
- Is the old behavior preserved for historical instances?

Record each missing decision as an explicit question.

## Output

Business Impact Report:

1. Business objective
2. Affected capabilities
3. Changed business rules
4. Unchanged business rules
5. Affected scenarios
6. Upstream/downstream impact
7. Compatibility impact
8. Missing business decisions

## Completion Criteria

Every important code change must be associated with
a business capability or explicitly marked as technical-only.

Unknown business behavior must remain UNKNOWN.
