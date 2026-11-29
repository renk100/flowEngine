# Code Review Final Report

## 1. Review Information

- Review ID:
- Repository:
- Review Mode: [Working Tree | MR/PR | Single Commit | Commit Range | Branch | Full Project]
- Source Branch / Ref: (if applicable)
- Target Branch: (if applicable)
- Base SHA: (if applicable)
- Head SHA: (if applicable)
- Audited Scope / Path: (e.g. whole repository or specific diff)
- Review Date:

## 2. Final Decision & Overall Risk

- **Decision**: [BLOCK | REQUEST_CHANGES | NEEDS_HUMAN_REVIEW | CONDITIONAL_PASS | PASS]
- **Overall Change Risk**: [LOW | MEDIUM | HIGH | CRITICAL]
- **Risk Rationale**: Summary of reasons driving the recommendation.

---

## 3. Human Review & Decision Dashboard (专供人工重点裁决)

> 人工审查者（Tech Lead / 架构师 / 业务负责人）无需关注常规技术性语法或普通缺陷，请集中审批以下决策事项：

### 3.1 业务决策 (Business Decisions)
- [ ] **业务规则与预期对齐**：业务实现是否符合业务初衷？产品取舍与边界调整是否被批准？
- [ ] **业务影响范围**：是否有未声明的业务变更或老业务受损风险？

### 3.2 架构决策 (Architecture Decisions)
- [ ] **系统边界与分层**：是否打破了模块封装或存在不合理的层级穿透？
- [ ] **调用链路长短与复杂度**：调用链是否过长、是否存在无意义的胶水层透传或过度设计？
- [ ] **接口协议契约**：对外接口变更是否向前兼容？

### 3.3 高风险关注项 (High-Risk Items)
- [ ] **不可逆操作与数据一致性**：是否存在数据丢失、不安全的数据迁移或大范围事务锁定？
- [ ] **关键安全与高可用**：是否存在高风险漏洞（如权限绕过、注入）或高并发瓶颈/死锁风险？

---

## 4. AI Validated Technical Findings (供开发人员整改)

> 以下缺陷均经过代码证据链与因果验证，并已排除无关存量代码误报：

| Finding ID | Severity | Category | File & Line | Title & Trigger Condition | Suggested Fix |
|---|---|---|---|---|---|
| F-001 | CRITICAL/HIGH | Security/Data/... | `path/to/file:L12` | ... | ... |

## 5. Review Coverage & Dimensions

| Dimension | Scope Status | Key Focus Areas Inspected |
|---|---|---|
| Business Logic | [COMPLETED] | Rule correctness, boundary conditions, calculation accuracy |
| Workflow & State | [COMPLETED] | Normal paths, exception flows, retries, state machine integrity |
| Architecture & Structure | [COMPLETED] | Module coupling, layering, **call chain length & over-engineering** |
| Data & Performance | [COMPLETED] | DB transactions, concurrency, **application CPU/memory/loop performance** |
| Security | [COMPLETED] | AuthN/AuthZ, input sanitization, data leak prevention |

## 6. Review Scope Guardrail & Limitations

- **Scope Adherence**: Verified that incremental findings strictly originate from changes introduced by the target diff, with pre-existing issues in untouched files excluded.
- **Automated Tests**: Stated explicitly that this skill does not execute new dynamic test suites.
- **Environment & Runtime Verification**: Limitations regarding runtime execution or missing project docs.

## 7. Next Steps & Recommendation

- Developer Actions: Resolve validated technical findings.
- Human Reviewer Actions: Sign off on section 3 (Business & Architecture decisions).
