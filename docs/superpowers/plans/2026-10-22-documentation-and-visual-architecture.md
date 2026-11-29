# Documentation and Visual Architecture Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Rebuild the project documentation around verified current code and deliver visual architecture, business-flow, data-flow, concurrency, compilation, and recovery diagrams as image assets.

**Architecture:** Preserve every current Markdown document in a dated archive before replacing the public documentation set. Inspect code at the controller, compiler, worker, kernel, persistence, recovery, cache, event, and cluster boundaries; derive diagram specifications from that evidence; render SVG/PNG visual assets; then write a concise README that links to focused supporting documents and diagrams.

**Tech Stack:** Java 21, Spring Boot, MyBatis, MySQL/MariaDB, Redis, Caffeine, local file WAL, Archify SVG/HTML renderer, Markdown.

---

### Task 1: Preserve the current documentation baseline

**Files:**
- Create: `docs/archive/2026-10-22-pre-restructure/README.md`
- Create: `docs/archive/2026-10-22-pre-restructure/CONTRIBUTING.md`
- Create: `docs/archive/2026-10-22-pre-restructure/docs/*.md`
- Create: `docs/archive/2026-10-22-pre-restructure/perf/README.md`
- Create: `docs/archive/2026-10-22-pre-restructure/MANIFEST.md`

- [ ] **Step 1: Copy the existing documentation without modifying source files**

```bash
mkdir -p docs/archive/2026-10-22-pre-restructure/docs docs/archive/2026-10-22-pre-restructure/perf
cp -p README-1029.md CONTRIBUTING.md docs/*.md docs/archive/2026-10-22-pre-restructure/docs/
cp -p perf/README-1029.md docs/archive/2026-10-22-pre-restructure/perf/README-1029.md
```

- [ ] **Step 2: Write a manifest that records the archive purpose and source paths**

```markdown
# Documentation archive — 2026-10-22

This directory preserves the documentation state before the code-evidence-based information architecture rewrite.
No source code, benchmark data, or operational settings were changed while creating this archive.
```

- [ ] **Step 3: Verify the archive contains every source document**

Run: `find docs/archive/2026-10-22-pre-restructure -type f | sort`

Expected: README, CONTRIBUTING, six docs Markdown files, and perf README are present.

### Task 2: Build the code-evidence inventory

**Files:**
- Create: `docs/architecture/code-evidence.md`

- [ ] **Step 1: Inspect and index the inbound request chain**

```text
ApprovalController / WorkflowInstanceController
  → DefaultCommandResolver / WorkflowInstanceService
  → KernelCommandSubmitter / SerialShardExecutor
```

- [ ] **Step 2: Inspect and index the runtime and persistence chain**

```text
DefaultWorkflowKernel → DefinitionScopedNodeExecutorRouter → NodeExecutor
  → ChangeSet → DurableCommitter → WAL or MySqlGroupCommitter
  → WriteBuffer → MyBatisStorageSink → checkpoint / Outbox
```

- [ ] **Step 3: Inspect and index recovery, cache, cluster, and event boundaries**

```text
RecoveryOrchestrator → WAL replay → WriteBuffer
AsyncRouteIndex → Caffeine → Redis → DB fallback
EventDispatcher → event_outbox
ModuloShardOwnership / NodeHeartbeatService → multi-node ownership
```

- [ ] **Step 4: Write evidence with exact classes, source paths, and statements limited to observed code**

Run: `rg -n "class |interface |record " src/main/java/com/workflow/{api,definition,instance,resolver,runtime,wal,writebuffer,recovery,event}`

Expected: every diagram statement can link to an actual class or configuration value.

### Task 3: Produce source-backed visual diagram specifications and images

**Files:**
- Create: `docs/architecture/diagrams/specs/*.json`
- Create: `docs/architecture/diagrams/*.html`
- Create: `docs/architecture/diagrams/*.svg`
- Create: `docs/architecture/diagrams/*.png`

- [ ] **Step 1: Create an overall architecture image**

```text
HTTP/API → resolver → per-instance Worker → Kernel → Node Executor → ChangeSet
                                               ├→ WAL → WriteBuffer → MySQL
                                               ├→ local runtime/cache state
                                               └→ Outbox → event dispatcher
```

- [ ] **Step 2: Create a workflow start-and-approval business-flow image**

```text
deploy definition → start instance → START → APPROVAL task
  → approve/reject → strategy decision → gateway/next node → END
```

- [ ] **Step 3: Create a persistence and data-flow image**

```text
ChangeSet → durable ACK boundary → WAL → async storage batch → transaction
  → checkpoint → WAL GC; cache/route/outbox are derived or coordinated outputs
```

- [ ] **Step 4: Create a concurrency and instance-ordering image**

```text
instanceId → shard → SerialShard FIFO → Worker
different instances → different queues/workers → parallel execution
```

- [ ] **Step 5: Create a definition-compilation and runtime-routing image**

```text
JSON DSL → AST → normalize → semantic check → graph optimize → CompiledDefinition
  → registry/cache → NodeExecutionCommand → NodeType runtime map
```

- [ ] **Step 6: Create a failure and recovery lifecycle image**

```text
WAL durable + DB pending → process crash → startup checkpoints
  → replay unflushed ChangeSet → WriteBuffer → idempotent storage → steady state
```

- [ ] **Step 7: Validate each source specification and produce frozen artifact receipts**

```bash
node /Users/renk/.agents/skills/archify/bin/archify.mjs validate architecture <spec.json> --quality showcase --json
node /Users/renk/.agents/skills/archify/bin/archify.mjs deliver architecture <spec.json> <output.html> --quality showcase --json
```

Expected: validation receipt reports zero composition errors and warnings; generated SVG/PNG is checked for readable labels and desktop containment.

### Task 4: Rebuild the documentation information architecture

**Files:**
- Modify: `README.md`
- Modify: `docs/architecture-next-generation.md`
- Modify: `docs/multi-node-deployment.md`
- Modify: `docs/performance-test.md`
- Modify: `docs/test-plan.md`
- Modify: `docs/production-acceptance.md`
- Modify: `docs/production-runbook.md`
- Create: `docs/architecture/overview.md`
- Create: `docs/architecture/runtime-and-consistency.md`
- Create: `docs/architecture/business-flows.md`

- [ ] **Step 1: Make README the entry point, not an unbounded reference book**

```markdown
README: project purpose, quick start, system map image, key guarantees,
primary API examples, document navigation, and source-of-truth notes.
```

- [ ] **Step 2: Place design mechanics in focused architecture documents**

```markdown
overview.md: modules and component relationships
runtime-and-consistency.md: ChangeSet, ACK modes, cache/WAL/DB/Outbox boundaries
business-flows.md: deployment, start, approval, fork/join, recovery examples
```

- [ ] **Step 3: Keep operations, performance, tests, and deployment documents focused on their roles**

```markdown
production-runbook.md: startup, shutdown, diagnosis, recovery procedure
performance-test.md: reproducible measurement only
test-plan.md: scenarios and acceptance gates
multi-node-deployment.md: ownership, topology, and rollout
```

- [ ] **Step 4: Link every diagram as an image, with brief text alternatives and source references**

Expected: a reader can understand the system without reading Mermaid/flowchart syntax.

### Task 5: Verify documentation and visual assets

**Files:**
- Verify: `README.md`
- Verify: `docs/architecture/**/*.md`
- Verify: `docs/architecture/diagrams/*`

- [ ] **Step 1: Verify every Markdown image path resolves**

Run: `rg -n "!\[" README.md docs/**/*.md`

Expected: each referenced PNG/SVG exists.

- [ ] **Step 2: Run Archify visual checks after final delivery**

Run: `node /Users/renk/.agents/skills/archify/bin/archify.mjs visual-check <output.html> --json`

Expected: desktop capture succeeds with no viewport overflow.

- [ ] **Step 3: Run application regression and package checks**

Run: `JAVA_HOME=/Library/Java/JavaVirtualMachines/graalvm-21.jdk/Contents/Home mvn clean test`

Run: `JAVA_HOME=/Library/Java/JavaVirtualMachines/graalvm-21.jdk/Contents/Home mvn -DskipTests package`

Expected: zero test failures/errors and successful package.

## Self-review

- The plan explicitly covers architecture, business workflow, data flow, core runtime logic, concurrency, definition compilation, and recovery.
- Existing documents are archived before any replacement.
- Every visual derives from class and configuration evidence rather than intended future architecture.
- README remains navigational while detail moves into dedicated documents.
