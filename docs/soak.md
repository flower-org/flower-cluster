# Soak test (SOAK-01)

`ClusterSoakIT` runs the release candidate under continuous load for hours in one coordinator JVM. It's test-only: no executor code, setting or default is changed for it.

## Running it

```
FLOWER_MYSQL_HOST=... FLOWER_SOAK=1 FLOWER_SOAK_OUTPUT=/path/to/artifacts \
  gradle :flower-cluster:test --tests com.flower.cluster.ClusterSoakIT --rerun
```

It drops and recreates the tables prefixed `cluster_soak_`. **Use a database account nothing else uses during the run:** phase B's connection interruption kills every connection of the soak's account on each member. That needs no extra privilege, since an account can see and kill its own connections. It has no JUnit timeout; its own bounds are the phases, the final drain and the per-step timeouts below. Phase C also starts a child JVM with `-Xmx512m`.

| Variable | Default | Meaning |
|---|---|---|
| `FLOWER_SOAK` | 0 | Must be `1`, or the test is skipped |
| `FLOWER_SOAK_PHASE_SECONDS` | 3600 | Each of the four phases |
| `FLOWER_SOAK_RATE` | 300 | Steady submissions per second |
| `FLOWER_SOAK_REPORT_SECONDS` | 60 | One `intervals.csv` row per interval |
| `FLOWER_SOAK_BACKLOG_LIMIT` | 50000 | Outstanding Flows at which submission pauses |
| `FLOWER_SOAK_GRACEFUL_SECONDS` | 300 | Phase C's graceful restarts |
| `FLOWER_SOAK_KILL_SECONDS` | 900 | Phase C's forced terminations |
| `FLOWER_SOAK_SEED` | 20261228 | Which executor phase C restarts first |
| `FLOWER_SOAK_OUTPUT` | `build/soak/soak-<millis>` | The artifact directory |
| `FLOWER_SOAK_DRAIN_SECONDS` | 600 | The final drain's bound |
| `FLOWER_SOAK_EXECUTORS` | 4 | Executors, 2 to 64; the last slot is the child |
| `FLOWER_DB_ENDPOINTS` | | `host:port,host:port,...`: every database endpoint, in order (see [Endpoints](#endpoints-soak-02)) |
| `FLOWER_DB_EXECUTOR_OFFSET` | 0 | Executor `i` connects to endpoint `(i + offset) mod N` |
| `FLOWER_MYSQL_*`, `FLOWER_GALERA_HOST_2`, `FLOWER_GALERA_PORT_2` | | The legacy settings, as for the other integration tests. With a second member, executors are placed 2+2 and every submission goes through the first, as before |

**Connection limits.** On each endpoint the soak opens at most: 20 for each executor placed there, the child's included; 4 for the coordinator's admin pool on endpoint 0; 8 for a creator wherever one submits; 3 for fault control (2 row-lock holders and a killer). With the legacy settings and one member that's 95, as before; with three endpoints, four executors and offset 0, 55 on endpoint 0 and 31 on each of the others. Every pool reconnects at once after a connection cut, a restart or a kill. A connection refused at the server's limit fails whatever needed it. If that's a write, its step runs again, which the replay check reports as unexplained outside a fault. A local MariaDB at its default `max_connections` of 151 refused connections at startup and failed 345 writes. `settings.txt` records each member's `max_connections` and `max_user_connections`. A `connection-limit-low` event warns when the lower is under twice the soak's connections on that member (a warning only; it changes no check). Give the server room; check every member.

## Endpoints (SOAK-02)

For the dedicated three-host Galera lab, use `--network=host` on all database containers and [verify all three members after a rejoin](benchmark.md#galera-networking-for-the-three-host-lab) before starting the soak.

`ClusterSoakIT` and `ClusterBenchmarkIT` share one ordered endpoint list (`BenchmarkEndpoints`):

- **`FLOWER_DB_ENDPOINTS=big51:3306,big52:3306,big53:3306`**: any number, a port each, an IPv6 address in brackets. With it, `FLOWER_GALERA_HOST_2` and `_PORT_2` are refused, and `FLOWER_MYSQL_HOST`, which the other database tests need, may only name the first endpoint (with `FLOWER_MYSQL_PORT`, or 3306).
- **Without it, the legacy settings**: `FLOWER_MYSQL_HOST`/`_PORT`, and `FLOWER_GALERA_HOST_2`/`_PORT_2` for a second member.
- **Refused before anything connects:** an empty list or entry, a missing or invalid port, credentials or a URL in an entry (not echoed back), the same endpoint twice, two names resolving to a shared address on the same port, an offset outside `[0, N)`, and settings that disagree.
- **Recorded** in `settings.txt`, without user or password: the source, each endpoint and what it resolved to, the database, the offset, each executor's endpoint, and endpoints without executors.

**Submissions.** With `FLOWER_DB_ENDPOINTS`, Flow `id` is created through endpoint `id mod N`, by that endpoint's creator of 8 connections. Every retry of it and every existence check goes to the same endpoint, through that creator's pool. On Galera a commit is visible at once on the member that committed it, while another may not have applied it yet and would answer "no record" for a stored Flow. An unknown outcome leaves the INSERT committed on that member or not at all, so its answer decides, and a retry there fails on the duplicate key if the Flow was stored. Pending-creation protection, the ledger's re-creation check and the purge cursor are unchanged. The rate, the backlog limit and the 512 creations in flight stay global. The legacy settings keep submitting through the first member alone, so legacy runs reproduce.

**Executors.** Executor `i` connects to endpoint `(i + FLOWER_DB_EXECUTOR_OFFSET) mod N`, the child and its replacements included. With four executors on three endpoints, offsets 0, 1 and 2 give the extra executor to each endpoint in turn (2+1+1). With six, each gets two. With more endpoints than executors, those without any are reported.

**What stays on endpoint 0** (the admin pool): creating the tables, the purge, reconciliation, the fault targets' updates (made due, made invalid, removed), the counts behind recovery checks and the database columns, and the leak checks. On Galera these are ordinary replicated writes and reads; the targets' updates are read back through endpoint 0 alone. **On every endpoint:** a row-lock holder, a connection-cut killer, the connection and conflict counters, the connection limits, and the connection cut's recovery check (each endpoint must answer).

**Per endpoint, in `intervals.csv`** (`m<j>_`): `executors` placed; the creator side, by the Flow's endpoint: `submitted` (first attempts) and `create_failures` (failed attempts); the executor side, by the executor's endpoint: `starts` (empty if an executor there missed its report) and `completions` (final saves committed, as their events arrived); `threads_connected`, `connection_limit_errors`, and `cert_failures` and `bf_aborts`, Galera's (empty where the server has no such counters or the endpoint didn't answer; a standalone MariaDB reports them as 0). The aggregate columns are unchanged.

**In `summary.txt`**, each endpoint's totals and how far each fault reached:

- Executor-side faults (checkout, refused inserts) reach the endpoints that have executors. With more endpoints than executors the `fault-coverage` event says `PARTIAL` and names the endpoints missed.
- Row locks: how long each endpoint's holder held, `PARTIAL` if one was lost. That's also a coverage gap, as before, and so is a cohort with no eligible target.
- Connection cuts: connections killed on each endpoint. An endpoint the soak uses where nothing was killed is `PARTIAL` and a coverage gap.

**Lower bounds.** A killed child's unreported events are lost. Per-endpoint starts and final saves are then lower bounds; completions known only by their record (`cum_reconciled`) aren't attributed to an endpoint. The summary says so when there was a kill or a missed report.

**Reading on endpoint 0 what other endpoints created.** A fault's targets are created through every endpoint, then looked up on endpoint 0. On Galera another member's may not be applied there yet, so the lookup waits until all are visible, looking every 100 ms for at most 30 s (each count gets what's left of the 30 s, and one arriving late doesn't pass), and records `targets-visibility-wait` when it waited. Still short after 30 s, the soak fails: that's no replication lag.

**Executor counters across restarts.** Each executor a slot starts, and each child process, is a generation that counts its starts and fallback attempts from 0. A report carries its generation. A stopped executor's final counts, a local one's or the child's last report, are kept for the next report next to its replacement's, so what it counted after the last report isn't lost, and each generation is counted separately. Whether a replacement's count is above or below its predecessor's, none is lost.

**Server counters from before the start.** Every endpoint's connection-limit, certification and brute-force counters are read once before any executor or submission starts, so startup's count in the first interval. An endpoint that didn't answer then (`status-baseline-missing`) has its first increases left empty, not 0, `db_connection_limit_errors` with them, and the summary gives its totals as "at least". An endpoint that misses an interval later loses nothing: its increase is counted in the next interval it answers. Its columns and `db_connection_limit_errors` are empty for the interval it missed.

**Purge order on Galera.** With several writers Galera interleaves `flow_key`s across members, so keys aren't in creation order across endpoints. The purge cursor still never skips a record: a run that reaches the end starts over from the lowest key.

**Pilots.** A phase shorter than 3,600 s scales the fault, churn and burst schedules by `phase / 3600`, with floors:
- bursts at least 60 s apart;
- graceful restarts at least 60 s apart;
- forced terminations at least 120 s apart, and at least two graceful intervals apart;
- short faults at most a sixth of their slot;
- invalid records at most half their slot.

`settings.txt` lists the effective schedule. Backoff, deferral and Ephemra timings are never scaled. A phase must be at least 60 s.

**The key floor.** Phase B's F50, F90 and refused-insert faults match Flows by their `flow_key`, and only keys of at least 10,000 (see Faults). A run must therefore have created about 10,000 Flows before phase B, so `rate × phase` should be at least 10,000. Otherwise those scenarios are recorded as `fault-skipped`, and their targets run unfaulted.

## Executors

Configured as REL-03e's:
- four executors by default (`FLOWER_SOAK_EXECUTORS`), each with 200 slots and a pool of 20 connections (heartbeats included) with the statement cache on;
- five concurrent acquisitions;
- adaptive pick-up at offset −0.5;
- interleaved, shuffled pages of 100;
- one-second polls;
- the shipped checkpoint optimizations and failure handling;
- Ephemra's default timings.

`soak-0` to `soak-2` run in the coordinator. `soak-3` runs in a child process. Each child process has its own futures, reply queue and state, and its reader is joined before the slot takes a new one, so an ending process never affects its successor (`SoakChild`), configured by the same method (`ClusterSoakIT.configured`), so that phase C can kill it.

**Differences from REL-03e, from the process boundary:**
- **Ranking.** A `LocalPickUpGroup` can't include another process, so every executor ranks itself within its own Ephemra snapshot by executor id (`SoakPeers`, as `OwnerRankedPeers`). REL-03e used a local group's roster. The ranks agree once the four snapshots do, normally within a heartbeat. Until then two executors may briefly prefer the same rows.
- **Hints are relayed.** A hint from an executor here wakes the other two here and writes `WAKE` to the child. The child's writes `HINT`, which wakes the three here.
- **Submissions** wake all four executors, at most once every 50 ms. That's the soak's choice: REL-03e's backlog runs had no submissions during measurement.

## Workload

Three-step persistent Flows (`SoakFlow`) with no application work. Their FlowIds encode the soak's sequential id.

**Rates.**
- No batch of submissions takes outstanding Flows past the backlog limit: what doesn't fit is missed, as while paused.
- Submissions run steadily at the rate, with a burst at twice the rate for 10 s every five minutes (scaled for pilots).
- Load is offered open-loop. While outstanding Flows are at the backlog limit, it's counted as **missed**, never submitted later. `intervals.csv` reports offered, submitted, missed and paused time separately.

**Submission failures.** After any failed creation, the soak waits 500 ms and asks the database whether the FlowId's record exists.
- If it does, the Flow was created. This covers an attempt whose outcome was unknown and whose retry then failed on the duplicate key.
- If it doesn't, and the ledger has never seen the Flow run or complete, it's created again with the same FlowId, so it's stored once at most.
- If it doesn't, but the ledger has seen it run or complete, it was stored and its record has since been deleted. It isn't created again: that would run it again. This is recorded as `recreation-prevented`, with the soak id, FlowId and attempt, and counted in `cum_recreations_prevented`. Since the purge protects pending creations (below), it means a harness defect.
- If the database can't answer, it's asked again.
- Only after 120 attempts, each known not to have stored the Flow, is it abandoned. It's then recorded (`submission-failed`) and left out of the accounting. Abandonment also happens to a retry still pending when submissions stop at the end.
- A creation is **pending** from its first attempt until its chain ends, through every delayed check and retry. `creations_pending` reports how many there are.

"No record" means "never stored" only while nothing deletes records. In the overnight Galera soak, Flow 614282 was submitted in the report interval that contained connection cut #0, which had 41,333 failed creation attempts; whether the cut was active at its exact submission time is unknown. It ran all three steps a second time 337–397 s after its submission: three unexplained replays and a duplicate completion. The likeliest explanation is a harness defect, not an engine one. An attempt stored the Flow but its outcome was unknown. Its existence check, delayed behind the retry backlog, ran only after the Flow had completed and been purged. Finding no record, the check created the Flow again. Both original records had been purged, so this couldn't be confirmed from the database.

**Memory.** The ledger (`SoakLedger`) keeps an entry only per outstanding Flow, removed at completion, plus one bit per Flow ever submitted. At 300 Flows/s for eight hours that's about 1 MB. Latencies go to bounded histograms (`RawHistogram`, about 3% resolution).

**Purge.** Every 30 s, for at most 10 s, `FINISHED` records more than five minutes old are deleted in batches of 2,000, in `flow_key` order. A record whose Flow's creation is pending is skipped, so the creation's next existence check finds it. Each batch starts after the previous batch's last key, so skipped records never hold up the purge of the rest. A run stopped by its 10 s budget leaves the next run to resume there; the scan starts over from the lowest key only once it reaches the end. Skipped records are counted in `cum_purge_skipped`, and purged by a later run once their creation ends. Each record is first checked against the ledger. A record the ledger hasn't seen complete, because its final save's event was lost, for example to an unknown outcome, is reconciled as complete by its record first. It's counted in `cum_reconciled`, without a latency. The cumulative evidence lives in the ledger, not in the records.

## Phases

1. **A, healthy**, one phase long.
2. **B, failure injection**, six slots of a sixth of the phase each, never overlapping:

   | Slot | Scenario | Targets | Fault |
   |---|---|---|---|
   | 1 | F50 checkout failures | 50 | 30 s, up to 3 times |
   | 2 | F90 checkout failures | 90 | 30 s, up to 3 times |
   | 3 | Refused resource inserts | 90 | 30 s, up to 3 times |
   | 4 | Row-lock contention | 50 | 30 s, up to 3 times |
   | 5 | Invalid records | 200 | 5 min, once |
   | 6 | Connection interruption | all | 30 s, up to 3 times |

   **Targets** are created due a day later, so nothing acquires them before the fault is armed. They're then made due an hour ago, at the front of pick-up's order, with the continuous workload behind them.

   **Recovery gates every fault.** No fault starts before the previous one, of any scenario, has recovered. A fault whose start comes first is skipped, and recorded as `fault-skipped`. Recovery means:
   - for faults with targets, every target completed;
   - for invalid records, their removal;
   - for a connection cut, five seconds without a break in which every executor has a node, the database answers with exactly four node mappings (the lost nodes cleaned up), and Flows complete.

   Each recovery is given 10 minutes; `fault-not-recovered` records one that took longer.
3. **C, churn.**
   - A graceful restart every five minutes, rotating over every executor from the seed.
   - A forced termination (`destroyForcibly`) of the child every fifteen minutes, placed midway between two graceful restarts.
   - Before the kill, the soak waits up to 30 s for the child to be running Flows and to own resources. If no live identity owning work is established by then, the kill is skipped (`forced-termination-skipped`) and recorded as a coverage gap: a kill whose victim's work can't be named has no measurable recovery. The child announces its node and that node's lock together, at start and after every new node (a loss, e.g. from phase B's connection cuts, gives it a new lock). Its ownership is counted only while its latest state names that same node, so a stale lock is never used. 
   - A new child starts at once, in the same slot and on the same endpoint, so every executor runs again.
   - In the background, the soak records the voters' cleanup (the node's mapping and every resource of its lock gone), the reacquisition of its Flows and their completion.
   - Nothing happens in the phase's last graceful interval.
4. **D, healthy endurance:** A again, for the degradation comparison.

## Faults

- **F50, F90 and refused inserts** (`SoakFaults`): the executors' pools, in the coordinator and the child, send any statement that binds a target's key as a query of a missing table instead. The server refuses it with 1146, a real `MySQLException`.
  - Checkout mode faults every such statement, so the acquisition fails at its first.
  - Refused-insert mode faults only `INSERT`s: the resource a first acquisition creates.
  - Pick-up's candidate query (a `UNION`) is never faulted.
  - Only values of at least 10,000 count as keys, so lock ids, generations and limits can't match.

  REL-03e's runs used a temporary wrapper that failed the connection checkout with `IllegalStateException`. Both give a failed acquisition and per-Flow deferral, but the failure class reported may differ.
- **Row locks:** a transaction on each database member takes `SELECT … FOR UPDATE` on the targets' rows, in key order, for the fault's length, then rolls back.
  - Setup is all or nothing, with up to five attempts. An attempt that fails, e.g. as a deadlock's victim (1213) against an executor's acquisition, releases every holder before the next, 250 ms × attempt later. Each failure is recorded as `row-lock-attempt-failed`. If all five fail, the fault is skipped and its targets run unfaulted.
  - The holders wait at most 5 s for a lock (`innodb_lock_wait_timeout`).
  - **Coverage** is recorded, and a fault whose locks weren't held throughout on every member is a coverage gap, its recovery excluded. On Galera, holders can be aborted (1213) by writes certified on another member, in pilots before their first check. `fault-start` gives how many targets were still `SUBMITTED` and unowned when locked. Each holder is checked every second; a holder aborted mid-fault, e.g. by a write certified on another Galera member, is recorded as `row-lock-holder-lost`. `fault-end` gives how long each member's holder held.
  - On Galera, locks aren't cluster-wide, hence one holder per member.
  - The targets are made due just before the lock is taken, so a few may be acquired first.
  - Acquisitions wait up to the server's `innodb_lock_wait_timeout`.
- **Invalid records:** made as REL-03a's are, `SUBMITTED` at a checkpoint, and due first.
  - After the fault, the soak verifies all are unchanged (`SUBMITTED`, `BEFORE_FLOW`, version 1), have no resource and ran no step.
  - Then it deletes them with those same conditions.
- **Connection interruption:** every 250 ms, on each member, every connection of the soak's database user except the killer's own is killed with `KILL CONNECTION`.
  - The killers' connections, one per member from pools of their own, are opened and verified (`SELECT CONNECTION_ID()`) before the fault is declared active. Each gets up to 10 attempts a second apart, recorded as `control-connection-failed`. If any member's can't be opened, the fault is skipped.
  - This covers the executors, the child, the creator and the coordinator's own monitoring.
  - Executors lose their nodes if it lasts past Ephemra's local loss deadline, which is expected and attributed.
  - Reconnections are allowed between kills, so this is a flapping outage, not a refused one.
  - `FaultProxy` isn't used, because it records every forwarded command without a bound.

## Artifacts

All in `FLOWER_SOAK_OUTPUT`, each flushed as it's written, so an interrupted run keeps what it had. A JVM shutdown before the end writes a summary marked `INTERRUPTED`.

- `settings.txt`: the settings, the effective schedule, the executor configuration and the JVM.
- `intervals.csv`: one row per report interval. "Interval" columns are the interval's, and `cum_` columns the run's.
  - **Time and phase:** `time_utc`, `elapsed_s`, `phase`, `phase_t_s`, `warmup` (1 in a phase's first max(60 s, 5 min scaled)), `interval_s`, `reports_complete` (0 if the child's report didn't arrive).
  - **Load:** `offered`, `submitted`, `missed`, `paused_s`, `completed`, each also `_per_s`.
  - **Throughput:** `transitions` and `checkpoints` with their `_per_s`, and `transitions_unknown`. Transitions are committed writes with a Transition; `transitions_unknown` are writes with one whose commit wasn't acknowledged. Checkpoints are committed UPDATE and FINAL writes, and acquisitions that wrote the first checkpoint.
  - **Backlog:** `outstanding`, `outstanding_targets`, `outstanding_invalid`, `oldest_outstanding_s`.
  - **Latencies:** `first_step_*` and `finish_*` with p50, p95, p99 and max, in ms from due.
  - **Per executor** (`e0` to `e3`): `starts`, `wins`, `max_gap_s` (the longest time without starting an execution) and `running`.
  - **Writes that didn't commit**, every kind: `write_conflict`, `write_refused_by_hook`, `write_retries_exhausted`, `write_outcome_unknown`, `write_invalid`, `write_failed`. A step whose save failed runs again from its checkpoint, so these explain replays outside the injected faults.
  - **Pick-up and acquisition:** `candidate_reads`, `candidate_read_failures`, `acquisition_attempts`, `acq_<outcome>` for each outcome, `failure_<class>` for each class, `fallback_attempts`, `discarded_connections`.
  - **Backoff and deferral:** `backoff_waits`, `backoff_ms`, `cum_backoff_ms`, `flow_deferrals`, `deferral_map`, `deferral_map_peak`, `failure_streaks`, `failure_streaks_peak`, `invalid_deferred`.
  - **Membership:** `membership_losses`, `cum_membership_losses`, `abandoned`, `anomalies`, `ownership_lost`.
  - **Correctness counters:** `cum_replays`, `cum_unexplained_replays`, `cum_late_steps`, `cum_duplicates`, `cum_unexpected`, `cum_invalid_steps`, `cum_reconciled`, `cum_submitted`, `cum_completed`, `cum_offered`, `cum_missed`, `cum_submit_failures`, `cum_submit_retries`, `creations_pending`, `cum_recreations_prevented`.
  - **JVM** (the coordinator's): `heap_used_mb`, `heap_committed_mb`, `old_gen_after_gc_mb` (the tenured pools after their last collection; no GC is forced), `gc_count`, `gc_ms`.
  - **Pool:** `tx_checkout_max_ms`, `tx_checkout_mean_ms`, the time transactions waited for a connection. That's the closest available sign of pool exhaustion, as the pool has no utilization gauge.
  - **Database** (`db_ok` 0 when unreachable, as during a connection cut): `db_submitted`, `db_running`, `db_finished`, `db_failed`, `db_resources`, `db_locked_resources`, `db_locks`, `db_node_mappings`, and, summed over members, `db_threads_connected` (every client's connections) and `db_connection_limit_errors` (connections refused at the server's limit in the interval).
  - **Purge:** `purged`, `cum_purged`, `cum_purge_skipped`, `purge_ms`.
  - **Disturbance:** `fault_active`, `disturbed` (1 during a fault, churn event or loss, or its grace), `children_killed`.
- `events.csv`: `time_utc,elapsed_s,phase,phase_t_s,kind,detail`. Kinds:
  - **Phases and submissions:** `phase-start`, `phase-end`, `submission-paused`, `submission-resumed` (an episode: resumed once submission has run unpaused for a second; the paused time itself is `paused_s`), `submission-failed` (the first 100), `recreation-prevented`, `submissions-stopped`.
  - **Faults:** `fault-start`, `fault-end`, `fault-recovered`, `fault-not-recovered`, `fault-skipped`.
  - **Fault setup:** `row-lock-attempt-failed`, `row-lock-holder-lost`, `control-connection-failed`.
  - **Churn:** `child-node-changed` (the child's new node and lock after a loss), `graceful-restart`, `forced-termination`, `forced-termination-idle`, `child-restarted`, `voter-cleanup`, `reacquired`, `kill-recovered`, `kill-not-recovered`.
  - **Membership:** `membership-lost`, `unexplained-membership-lost`, `node-closed`.
  - **Coverage:** `coverage-gap`, `fault-recovered-excluded`, `forced-termination-skipped`, `reacquired-excluded` and `kill-recovered-excluded` (a kill's victim owned nothing: its `voter-cleanup` is still measured).
  - **Problems:** `unexplained-replay` (the first 100), `completion-DUPLICATE`, `completion-UNEXPECTED`, `anomaly`.
  - **End of run:** `drained`, `drain-timeout`, `diagnostics`, `interrupted`.
- `summary.txt`, `summary.csv`: each correctness check PASS, FAIL or UNVERIFIED, then the provisional performance warnings. The first line says `COMPLETED`, `FAILED` (the harness itself threw: its error, nothing after checked) or `INTERRUPTED` (the JVM shut down first). The third line counts failed creation attempts, abandoned creations, re-creations prevented and records the purge skipped.
- `diagnostics-<reason>-<millis>.txt`, written before teardown on a failed drain or any failure:
  - up to 200 outstanding Flows;
  - each executor's state;
  - records by status and checkpoint;
  - resources by lock;
  - node mappings;
  - a thread dump.
- `child-<pid>.log`: anything the child printed outside its protocol, such as its logs and stack traces.

## Correctness checks

The test fails on any FAIL. A check the soak can't establish reliably is UNVERIFIED, never PASS.

| Check | PASS when |
|---|---|
| No lost Flows | Every healthy and target Flow completed within the bounded drain. Completions come from committed final saves, or from the record when the save's event was lost |
| No duplicate completions | No second committed final save for any Flow |
| No unexpected completions | No final save of an invalid record or an unknown id |
| Invalid records never ran | No step of one, and all unchanged and resource-free when removed |
| Every submission accounted for | Submitted = completed + invalid removed + outstanding |
| Replays attributable | Every step run again happened during a fault, churn event or loss, or within 120 s after |
| No unexplained membership losses | During an injected fault or churn event, or within 120 s after. A loss explains the replays that follow it, but not another loss, so a cascade of losses outside the injected disturbances fails. `CLOSED`, a graceful shutdown, isn't a loss. A killed child can't report its own loss |
| Committed Transitions and checkpoints | Without kills, for each of Transitions (3 per Flow) and checkpoints (4 per Flow: the acquisition's first, one after each of steps a and b, and the final save merged with c's): committed plus those of unknown outcome ≥ expected, and committed − expected ≤ replays. A gracefully stopped child reports first, and its counts carry into the next interval. **UNVERIFIED** after any kill or missed child report: the killed child's unreported counts are lost, so totals are lower bounds |
| Fault and churn coverage | Every scheduled fault and forced termination was applied as specified, over a nonempty cohort. Otherwise **UNVERIFIED**, listing the gaps: a skipped fault (key floor, previous fault not recovered, no control connection, rows not lockable), row locks not held throughout, row locks over no target still eligible when locked, a skipped kill, a kill whose victim owned no Flow by the time it was killed. A gap's recovery isn't a measurement: `fault-recovered-excluded` |
| No leaks after shutdown | With every executor stopped: no locked resources, no resources, node mappings or locks, and every remaining record `FINISHED` |

## Performance warnings (provisional)

These are reported in the summary, separately from the checks. They compare phases A and D over their intervals after warm-up and outside any disturbance:
- healthy throughput more than 5% lower in D, as completed over offered in the same intervals. Intervals and latency samples count only when wholly after warm-up and before the phase's end (never the drain's or shutdown's) and outside every disturbance. Rates are weighted by interval length. Load is open-loop and bursty, so completions per second depend on which intervals are compared; the summary prints both;
- p99 due-to-finish more than 20% higher in D;
- the tenured generation after GC more than 25% larger at D's end than at A's;
- in A or D, a backlog that ends more than 1.5 times where it began, and above 1,000;
- an executor starting nothing for more than 30 s;
- a connection checkout over 1 s.

Submissions are rate-limited, so equal throughput doesn't show unchanged capacity. Latency, backlog and database activity matter as much.

## Limitations

- **Forced-termination victims aren't rotated.** Only the child can be killed, and it's always the last slot, `soak-3` by default. Graceful restarts do rotate over every executor. Its endpoint is `settings.txt`'s `child=` line; `FLOWER_DB_EXECUTOR_OFFSET` moves it.
- **Phase C's counts are lower bounds:** a killed child's unreported counters are lost. Its steps and final saves, reported line by line as they happen, are lost only for the moment of the kill. Those Flows are completed by others, and their records reconcile them.
- **A Flow the killed child finished just before its termination** stays outstanding in the ledger until the purge finds its record, after the five-minute retention, or until the final drain reconciles it. Meanwhile it holds `oldest_outstanding_s` up, so read that column after a kill with `events.csv`.
- **Losses** are attributed by time window, not by cause. A real loss during a fault would be taken as the fault's.
- **Pool utilization** is inferred from checkout times; the pool has no gauge.
- **Coordinator only:** the JVM metrics are the coordinator's. The child's heap isn't sampled. It's capped at 512 MB, and an out-of-memory error would show in `child-<pid>.log`.
- **Database activity** isn't sampled: CPU, disk and replication are for the host's own monitoring.
