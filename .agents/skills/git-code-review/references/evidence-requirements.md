# Evidence Requirements

Every finding must answer:

1. Where is the relevant implementation?
2. What exact code behavior causes the issue?
3. Under which conditions does it occur?
4. Why is the behavior incorrect?
5. What is the actual or potential impact?
6. How is it related to this change?
7. What evidence supports the conclusion?

Acceptable evidence:

- Source code at Head SHA
- Relevant callers and callees
- Database schema and constraints
- Explicit business rules
- Interface contracts
- Existing tests
- Existing execution logs
- Existing runtime traces

Unacceptable evidence:

- Invented execution results
- Unsupported assumptions
- Generic best-practice statements
- Unverified business expectations
- Model confidence without technical evidence

If evidence is incomplete, downgrade validation status.
