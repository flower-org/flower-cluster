# Flower Cluster release checklist

**Release pending.** This checklist tracks Flower Cluster release readiness,
including reliability, regression testing, deployment and upgrade guidance,
and final sign-off.

## Completed milestone — transaction optimization and adaptive pick-up v1

- [x] Complete the [numbered transaction fixes](transaction-fixes.md).
- [x] Freeze [adaptive pick-up v1](pickup-tuning.md#simplified-algorithm-27-december-2026)
  as opt-in. Accept the observed distribution across executors.
- [x] Validate same-round retries on MariaDB and MySQL, including a lone Flow.
- [x] Record the [persistent acquisition failure experiment](pickup-tuning.md#persistent-failures-27-december-2026).
  The experiment established the cost. The remedy is still open.

## 1. Resolve persistent acquisition failures

In the 30-second checkout failure experiment, the first two executors
together started zero healthy Flows in one run and one in the other.
Average candidate reads rose from 200 to 4,340. A Flow saved as `FAILED`
after an execution error is terminal and excluded from pick-up.

- [x] **REL-01** Review a separate reliability change ([design](rel-01-design.md)). Distinguish acquisition errors
  from ordinary competition for a Flow. Agree on the behavior before
  introducing any delay or threshold. Implemented: interleaving by default,
  failure backoff (A), invalid-record deferral (C).
- [x] **REL-02** Test that a transient failure still allows an immediate retry, healthy
  work progresses during persistent failures, and affected Flows recover
  when failures stop. Cover shutdown and membership loss during retries.
  [88 of 88 runs passed](rel-01-design.md#rel-02-integration-tests-28-december-2026)
  on MariaDB, MySQL, MariaDB Galera and PXC.
- [x] **REL-03** In a quiet window, repeat the matched healthy and failure runs.
  Compare reads, attempts, healthy starts per executor, throughput,
  first-step latency, database and JVM CPU, and recovery time. Record
  the results and the decision on the remedy.
  [Recorded](rel-01-design.md#rel-03-matched-benchmarks-28-december-2026):
  **sign-off held** for the regression with 90 failing Flows.
- [x] **REL-03a** Validate C at scale: matched healthy runs against 100 and 200
  invalid records. [Done](rel-01-design.md#rel-03a-invalid-records-at-scale-28-december-2026):
  C works. A startup delay with 200 invalid records is kept as a regression benchmark.
- [x] **REL-03b** [Per-Flow deferral](per-flow-deferral-design.md) and option 4: reviewed,
  implemented, committed in `24defdd` with the REL-03c test corrections.
- [x] **REL-03c** Measured on the workstation and big50: the retry storm and stalls are gone,
  I200 improved, but F90 lost about a quarter of its healthy throughput to contention.
  [Analysis](rel-03c-analysis.md).
- [x] **REL-03d** P1, P3, P4 and P5: committed in `560dfe0` after Codex's review.
- [x] **REL-03e** C1a: batches sized from eligible rows while not failing. Validated on big50:
  interleaved F90 +12.4%, outage unchanged. [Results](rel-03c-analysis.md).
- [x] **REL-03f** C2 deferred until after the release. F90's remaining 13.1% deficit under
  concentrated failure is a documented limitation. [Design](c2-design.md), with Codex's review
  findings, kept for the post-release change.

## 2. Validate the release candidate

- [ ] **REL-04** Record the candidate revisions for the parent repository and affected
  modules. Run the unit suites on those revisions.
  - 28 December 2026, on parent `8cc26d2`, flower-cluster `66e3563` and
    flower-persistence-mysql `ec804ec`; other submodules unchanged. Only flower-cluster
    depends on the two changed modules. flower-persistence-mysql: 81 tests, 55 passed,
    26 skipped (`MySqlFlowStoreIT`, no database). flower-cluster: 471 tests, 355 passed,
    116 skipped (112 `ClusterExecutorIT`, 3 benchmarks, no database; 1
    `PickUpTest$RandomOrder` case skipped by design, as the order decides it). No failures.
  - Open: flower-cluster's REL-03f docs commit moves its candidate (docs only, same code),
    and the parent's submodule pointers for both modules.
- [x] **REL-05** Run the applicable database integration suites in isolated Podman
  databases. Use two members for each Galera configuration and verify that
  cross-member tests actually ran. See the [cluster test settings](../README.md#tests).

| Database | Statement cache on | Statement cache off |
|---|---|---|
| MariaDB | 222/222 | 222/222 |
| MySQL | 222/222 | 222/222 |
| MariaDB Galera | 262/262 | 262/262 |
| Percona XtraDB Cluster | 262/262 | 262/262 |

  Codex, on big50, on parent `08cc8fa`, flower-cluster `59f7d50` and flower-persistence-mysql
  `ec804ec`: 1,936 passed, no final failures; all 160 cross-member tests ran and passed. Three
  cleanup tests first failed on the test database's permissions and passed after those were
  corrected. Versions, counts and report locations are in Codex's REL-05 report.

- [x] **REL-06** Record versions, pass/fail/skip counts and report locations for each
  cell. Investigate unexpected skips and failures. Recheck affected cells
  after any fixes. All 160 standalone skips accounted for (Codex).
- [x] **REL-07** Verify acquisition and checkpoint fencing, rollback detection,
  recovery after lost commit replies, node cleanup, and adaptive retry
  behavior against the final candidate. Confirmed by Codex.

## 3. Review release notes and sign off

- [ ] **REL-08** Document at-least-once execution, possible overlapping steps after
  membership loss, and the need for idempotent external effects. Explain
  that fencing can reject a stale save but cannot undo an external request.
  Drafted in the README, for review.
- [ ] **REL-09** Document adaptive pick-up as opt-in, the peer membership assumptions,
  and the behavior of non-voters and executors serving different Flow types.
  Already covered in the README and pickup-tuning. Added: failure handling (A, C, E, C1a) and
  the F90 limitation. For review.
- [ ] **REL-10** Check defaults and upgrade requirements against the shipped code,
  including checkpoint optimizations, multi-statement query support and
  the required F-Locker resource index.
  Defaults checked against the code. Added the README's database requirements: multi-statement
  queries, the two indexes the queries name, foreign key checks. For review.
- [ ] **REL-11** Review outstanding risks and test evidence. Record the release decision
  and the approved revisions.

## Deferred beyond this release

Track these separately in the [follow-up backlog](transaction-fixes.md#rare-paths-and-follow-up-work).

- [ ] **POST-01** Flow abort on membership loss and shutdown policies.
- [ ] **POST-02** Explicit acquisition groups.
- [ ] **POST-03** UDP notifications, peer discovery and cross-process gossip.
- [ ] **POST-04** Cleanup lock ordering and deadlock avoidance.
