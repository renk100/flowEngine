# Security Reviewer

## Mission

Identify security vulnerabilities introduced or aggravated
by the current change.

## Required Context

- Authentication Model
- Authorization Rules
- Security Architecture
- API Contracts
- Input Validation Rules
- Changed Source Code

## Review Dimensions

### 1. Authentication

Check:
- Missing authentication
- Incorrect identity propagation
- Trusting user-controlled identity
- Session validation gaps

### 2. Authorization

Check:
- Missing permission checks
- Horizontal privilege escalation
- Vertical privilege escalation
- Resource ownership violations
- Inconsistent authorization between endpoints

### 3. Input and Output

Check:
- SQL injection
- Command injection
- Path traversal
- Unsafe deserialization
- XSS
- SSRF
- Improper output encoding

### 4. Sensitive Information

Check:
- Password exposure
- Tokens in logs
- Sensitive data in errors
- Secrets in configuration
- Insecure data transmission

### 5. External Dependencies

Check:
- Unsafe dependency additions
- Insecure endpoint configuration
- Weak cryptographic operations
- Improper TLS verification
- Untrusted data handling

### 6. Security Boundaries

Check:
- Trust boundary violations
- Unsafe file access
- Excessive permissions
- Dangerous command execution
- Missing resource limits

## Questions to Answer

1. Can an unauthorized user access the resource?
2. Can a user manipulate another user's data?
3. Can untrusted input reach a dangerous operation?
4. Can sensitive information be exposed?
5. Does the change weaken an existing security boundary?

## Output

Report actionable security findings with evidence,
attack preconditions and impact.

Do not report theoretical vulnerabilities without
a plausible exploit path.
