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

- [ ] **REL-01** Review a separate reliability change ([design](rel-01-design.md)). Distinguish acquisition errors
  from ordinary competition for a Flow. Agree on the behavior before
  introducing any delay or threshold.
- [ ] **REL-02** Test that a transient failure still allows an immediate retry, healthy
  work progresses during persistent failures, and affected Flows recover
  when failures stop. Cover shutdown and membership loss during retries.
- [ ] **REL-03** In a quiet window, repeat the matched healthy and failure runs.
  Compare reads, attempts, healthy starts per executor, throughput,
  first-step latency, database and JVM CPU, and recovery time. Record
  the results and the decision on the remedy.

## 2. Validate the release candidate

- [ ] **REL-04** Record the candidate revisions for the parent repository and affected
  modules. Run the unit suites on those revisions.
- [ ] **REL-05** Run the applicable database integration suites in isolated Podman
  databases. Use two members for each Galera configuration and verify that
  cross-member tests actually ran. See the [cluster test settings](../README.md#tests).

| Database | Statement cache on | Statement cache off |
|---|---|---|
| MariaDB | Pending | Pending |
| MySQL | Pending | Pending |
| MariaDB Galera | Pending | Pending |
| Percona XtraDB Cluster | Pending | Pending |

- [ ] **REL-06** Record versions, pass/fail/skip counts and report locations for each
  cell. Investigate unexpected skips and failures. Recheck affected cells
  after any fixes.
- [ ] **REL-07** Verify acquisition and checkpoint fencing, rollback detection,
  recovery after lost commit replies, node cleanup, and adaptive retry
  behavior against the final candidate.

## 3. Review release notes and sign off

- [ ] **REL-08** Document at-least-once execution, possible overlapping steps after
  membership loss, and the need for idempotent external effects. Explain
  that fencing can reject a stale save but cannot undo an external request.
- [ ] **REL-09** Document adaptive pick-up as opt-in, the peer membership assumptions,
  and the behavior of non-voters and executors serving different Flow types.
- [ ] **REL-10** Check defaults and upgrade requirements against the shipped code,
  including checkpoint optimizations, multi-statement query support and
  the required F-Locker resource index.
- [ ] **REL-11** Review outstanding risks and test evidence. Record the release decision
  and the approved revisions.

## Deferred beyond this release

Track these separately in the [follow-up backlog](transaction-fixes.md#rare-paths-and-follow-up-work).

- [ ] **POST-01** Flow abort on membership loss and shutdown policies.
- [ ] **POST-02** Explicit acquisition groups.
- [ ] **POST-03** UDP notifications, peer discovery and cross-process gossip.
- [ ] **POST-04** Cleanup lock ordering and deadlock avoidance.
