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

- [x] **REL-04** Record the candidate revisions for the parent repository and affected
  modules. Run the unit suites on those revisions.
  - 28 December 2026, on parent `8cc26d2`, flower-cluster `66e3563` and
    flower-persistence-mysql `ec804ec`; other submodules unchanged. Only flower-cluster
    depends on the two changed modules. flower-persistence-mysql: 81 tests, 55 passed,
    26 skipped (`MySqlFlowStoreIT`, no database). flower-cluster: 471 tests, 355 passed,
    116 skipped (112 `ClusterExecutorIT`, 3 benchmarks, no database; 1
    `PickUpTest$RandomOrder` case skipped by design, as the order decides it). No failures.
  - Parent `08cc8fa` updated both pointers for integration testing. It pins flower-cluster
    `59f7d50` and flower-persistence-mysql `ec804ec`. Only documentation changed in
    flower-cluster between the unit run at `66e3563`, the integration run at `59f7d50`
    and the documentation review at `2012843`.
- [x] **REL-05** Run the applicable database integration suites in isolated Podman
  databases. Use two members for each Galera configuration and verify that
  cross-member tests actually ran. See the [cluster test settings](../README.md#tests).

| Database | Statement cache on | Statement cache off |
|---|---|---|
| MariaDB | 222/222 | 222/222 |
| MySQL | 222/222 | 222/222 |
| MariaDB Galera | 262/262 | 262/262 |
| Percona XtraDB Cluster | 262/262 | 262/262 |

  On the HP EliteDesk, 1,936 tests passed on the integration revisions above, including all
  160 cross-member executions. The same node cleanup test initially failed with statement
  caching enabled on three products. MySQL and MariaDB Galera denied access to
  `INNODB_TRX`. MariaDB timed out during pool closure and its cause remains unconfirmed.
  After granting `PROCESS` to the disposable test account, fresh cache-on
  `ClusterExecutorIT` runs passed on all four products. These replace the original four
  suite results in the totals. The local REL-05 report, `summary.csv` and `rechecks.csv`
  are under `build/benchmark/*-rel05/`.

- [x] **REL-06** Record versions, pass/fail/skip counts and report locations for each
  cell. Investigate unexpected skips and failures. Recheck affected cells
  after any fixes. All 160 standalone skips accounted for (Codex).
- [x] **REL-07** Verify acquisition and checkpoint fencing, rollback detection,
  recovery after lost commit replies, node cleanup, and adaptive retry
  behavior against the final candidate. Confirmed by Codex.

## 3. Review release notes and sign off

- [x] **REL-08** Document at-least-once execution, possible overlapping steps after
  membership loss, and the need for idempotent external effects. Explain
  that fencing can reject a stale save but cannot undo an external request.
  The [README](../README.md) covers cleanup timing and choosing a replay-safe key
  for each intended external effect.
- [x] **REL-09** Document adaptive pick-up as opt-in, the peer membership assumptions,
  and the behavior of non-voters and executors serving different Flow types.
  Reviewed the README and [pick-up guide](pickup-tuning.md#using-adaptive-pick-up),
  including failure handling, expiry requests and the F90 limitation.
- [x] **REL-10** Check defaults and upgrade requirements against the shipped code,
  including checkpoint optimizations, multi-statement query support and
  the required F-Locker resource index.
  Verified both checkpoint defaults, multi-statement queries, the forced indexes
  `idx_resource_lock` and `idx_status_type_due`, and the foreign key requirements.
- [x] **REL-11** Review outstanding risks and test evidence. Record the release decision
  and the approved revisions.
  - **MariaDB test risk for review.** In REL-05, `bothCleanupsOfANodeReleaseItOnce`
    timed out closing the pool. If `awaitLockWait()` failed before the test released
    the held commit, the close timeout could have masked that failure. The MariaDB
    log does not confirm the original cause. The test passed in all eight final
    configurations, including the fresh MariaDB cache-on rerun. See POST-05.
  - **Approved revisions** (verified clean by Codex, submodule pointers matching):

    | Repository | Revision |
    |---|---|
    | Parent | `64ea1ad` |
    | flower-cluster | `1ef32ba` |
    | flower-persistence-mysql | `ec804ec` |

    Other submodules are unchanged. Only documentation changed in flower-cluster after the
    integration run at `59f7d50`. Commits that only record this decision are documentation
    on top of these revisions.
  - **Evidence:** 410 unit tests passed (142 skips accounted for); 1,936 integration tests
    passed in all eight database configurations, including 160 cross-member executions; 36
    benchmark trials completed (REL-03e). No open release-blocking findings.
  - **Accepted risks:**
    - Under concentrated failure (F90), healthy throughput is 13.1% below the control, and
      with contiguous partitioning single executors stalled for up to 20.5 s. Documented in
      [pickup-tuning](pickup-tuning.md#partition-failure-backoff-and-invalid-records).
    - C2, keeping deferred Flows out of the page, is deferred until after the release:
      [design](c2-design.md).
    - The MariaDB test-harness timeout above: since confirmed as the test masking its own
      failure, and fixed in POST-05. The original exception wasn't observed.
    - POST-01 to POST-04 deferred, including stopping running steps at membership loss
      (POST-01): until then, steps can overlap after a loss, as the README documents.
  - **Recommendations:** Codex: GO. Claude: GO, no reservations.
  - **Decision: GO**, by the owner, 28 December 2026. All release gates passed; the residual
    risks above are accepted.

## Deferred beyond this release

Track these separately in the [follow-up backlog](transaction-fixes.md#rare-paths-and-follow-up-work).

- [ ] **POST-01** Flow abort on membership loss and shutdown policies.
- [ ] **POST-02** Explicit acquisition groups.
- [ ] **POST-03** UDP notifications, peer discovery and cross-process gossip.
- [ ] **POST-04** Cleanup lock ordering and deadlock avoidance.
- [x] **POST-05** Preserve the original cleanup-test failure when pool closure also fails.
  Reproduced by Codex on big50 (MariaDB 11.4.5, test account without `PROCESS`): error 1227
  in the server log, JUnit reporting only the pool-closure timeout. Fixed in the test. Validated
  by Codex, eight trials, with and without `PROCESS` and with the statement cache on and off:
  the correct error in 1.76–1.84 s without `PROCESS`, passing in 1.78–1.91 s with it, and no
  transactions left open.
- [ ] **POST-06** [Evaluate configurable transaction guards on MariaDB](transaction-fixes.md#rare-paths-and-follow-up-work).
