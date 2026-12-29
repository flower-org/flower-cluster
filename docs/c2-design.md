# C2: keeping deferred Flows out of the page (design, not implemented)

Status: **deferred until after the release** (REL-03f, 28 December 2026). Reviewed by Codex; its findings, in §11, amend this design and must be resolved before implementation. Not implemented. Context: [REL-03c analysis](rel-03c-analysis.md), sections 4, 10–12.

## 1. The problem C2 addresses

Under F90, the 90 Flows that keep failing stay at the front of every page, and the cursor doesn't advance. C1a fixed how batches are *sized* from such a page, but the page still holds only about 10 rows that executors can try. So executors read more often, up to 57% more reads, and healthy throughput stays 13.1% below the healthy runs.

C2's goal: a page of eligible rows, without the deferred ones, so each read offers up to a full page of work.

## 2. Two ways to do it

### 2a. `NOT IN` in the SQL, as first proposed (§4 of the analysis): **rejected**

[`CandidateQuery`](../src/main/java/com/flower/cluster/CandidateQuery.java) is a `UNION ALL` of one sub-select per FlowType, part (no due time, same due time, later due time) and status. That's 4–6 sub-selects for one FlowType. Each has its own `ORDER BY … LIMIT ?` on `idx_status_type_due`. An exclusion would have to be repeated in **every** sub-select, since each one's `LIMIT` counts the rows it excludes. The problems:

- **Prepared statements.** The SQL text would change with the list's length. Every length is a separate statement, so lengths would have to be bucketed, and each bucket would still be a separate statement in the driver's cache and in the server's shared `max_prepared_stmt_count`. The query is already close to the driver's 2,048-character cache limit, and passes it with two FlowTypes (README, "Connections"). At 64 IDs × 6 sub-selects, every read would be prepared anew, one extra round trip each.
- **Index use.** `flow_id` isn't in `idx_status_type_due`, so `NOT IN (flow_id…)` is checked only after the row lookup. Excluding by `flow_key`, the primary key, which InnoDB keeps in every secondary index, would allow index condition pushdown. Either way, the index is still walked past every excluded entry. `NOT IN` doesn't let the server skip them.
- **Plans.** Large constant lists are handled differently on MySQL and MariaDB, through the range optimizer and MariaDB's IN-to-subquery conversion. With `FORCE INDEX` and per-part ordering, a plan change is unlikely but would have to be checked with `EXPLAIN` on all four databases, for each bucket.
- **Parameters:** IDs × sub-selects, up to the hundreds for each read.

### 2b. Over-read and filter in the executor: **proposed**

Leave the SQL text unchanged. When a read is expected to contain deferred rows, bind a larger `LIMIT`: `pageSize + X` instead of `pageSize`, for every sub-select and the outer query. Drop the deferred rows in the executor, and keep the first `pageSize` of what's left, in query order.

This is **exactly** what `NOT IN` would return, provided no more than `X` of the rows read are excluded. Every row `NOT IN` would have returned is then within the first `pageSize + X` rows. When more than `X` are excluded, the page is just shorter than full, which is what happens today, and C1a then sizes its batches.

The SQL text, the statement, its cache entry and its plan stay the same. The only change is a `LIMIT` value that's already a bound parameter.

## 3. The design in detail

**What's excluded:** a row is dropped if this executor wouldn't try it now for any reason other than a reservation: deferred by E (`failingUntil`), deferred by C (`unresumableUntil`), or skipped by this round (`deferredThisRound`). That's the same test C1a's `eligible()` already applies. Rows reserved or running here aren't dropped: they're few, and today's handling of them is unchanged.

**How much to over-read, `X`:** the number of rows that were dropped, or would have been, by the **previous read at the same cursor in this round**, capped at `pageSize`. At the first read of a cursor, `X = 0`.

- This targets the F90 case exactly: rereads at a cursor that doesn't advance, where the previous read shows how many deferred rows sit there.
- **Healthy overhead:** with nothing deferred, `X` is always 0, so the statement, its parameters and the rows returned are **identical** to today's, as Codex required. No other read changes either.
- **Why the cap is `pageSize`:** a read returns at most twice its usual rows, and F90's 90 deferred rows fit. Above the cap, C2 degrades to C1a's behaviour, a shorter eligible page, rather than failing. The cap comes from an existing setting, so there's **no new constant or configuration**. It's still a threshold, so it's listed for explicit approval in §8.

**The gate, to preserve outage behaviour:** over-read only while A's count for the current membership instance is 0. That's the same condition as C1a, and no new state. While batches are failing, `X = 0`, so **in an outage C2 is inactive**, and the measured C1a pacing (400 Flows reached, 156 reads, 140 waits) is preserved by construction.

Without the gate, an outage would look different. Each reread would skip the Flows already deferred and reach deeper into the backlog, so each executor would touch more distinct failing Flows. That means larger E maps and `skippedFailing` sets, and more Flows deferred when the outage ends. The pace would be the same, since A still paces each batch.

**The cursor (the delicate part):**
- If `pageSize` rows are kept, the cursor is the last kept row. Over-read rows after it are read again next time, which is what `NOT IN` would do.
- Otherwise it's the last row read, deferred or not.
- "Full", which decides whether to move to the next page, means `pageSize` rows kept, or `pageSize + X` rows read.

With `X = 0`, both rules reduce to today's: the last row, and full means `pageSize` read.

**Partitioning:** the `INTERLEAVED` and `CONTIGUOUS` positions are computed over the **kept** rows. This is the main behavioural risk:
- Each executor filters by its *own* deferrals, so two executors may see different kept pages, and their slices may overlap.
- In F90, all executors fail on the same Flows, so they defer much the same set, staggered by a batch or so, and their views should mostly agree.
- Fallback attempts and `TAKEN_BY_ANOTHER` will show it.
- If they don't agree well enough, partitioning by `flow_key mod count` would be independent of the view. That would be a change to candidate preference, so it would come back for your decision, not be built in.

**Observability:** `PickUpBatch.visible` and the C1a sizing see the kept rows. `CandidatesRead.rows` stays the rows the database returned. A package-private counter of over-read and dropped rows, like `countSkippedRows()`, would feed the benchmark report, with no public observer change. Dropped rows are counted as skips with their reason, so the skip counters and option 4's "every row was UNUSABLE" check see what they see today.

## 4. SQL performance on the four databases (MariaDB, MySQL, MariaDB Galera, PXC)

- **Plan:** unchanged SQL with `FORCE INDEX (idx_status_type_due)` and per-part `ORDER BY` in index order. A larger `LIMIT` shouldn't change the access path. To be confirmed with `EXPLAIN FORMAT=JSON` at `LIMIT 100` and `LIMIT 200` on each database.
- **Index work:** each sub-select walks up to `pageSize + X` entries instead of `pageSize`, with a primary-key lookup and a resource join for each. In F90, `X ≈ 90`, so each read costs up to about twice today's read. If C2 works, it should take fewer reads for the same Flows. The benchmark should report reads, rows read and database CPU, so the trade is measured, not assumed.
- **Prepared statements:** no new statements, and nothing new in the driver cache or the server's shared limit.
- **Galera/PXC:** reads only, with no new locking or write sets.

## 5. Recovery and starvation

- A Flow is excluded only while it's deferred: E 2 s, C 5 min, or until P1's win or the round's end. When the deferral expires, the row is no longer dropped, and the next read at or before its position returns it. P3's expiry wake-up is unchanged. *Corrected in review (§11, finding 3):* this doesn't guarantee it's tried ahead of newer work. A Flow whose deferral expires behind a cursor that has moved past it waits for the next round, as it does today.
- C2 doesn't change when a Flow becomes eligible, only whether a read wastes room on it while it isn't. C1a's recovery figure, 1.20 → 2.07 s, is to be remeasured with C2. Better fill may shorten it, but that isn't claimed.

## 6. Compatibility

- **Schema:** none.
- **SQL:** text unchanged, so there's nothing to migrate and nothing new to check against database versions.
- **Public API and configuration:** none. One package-private builder switch, `overReadDeferred(boolean)`, defaulting to on if adopted, and a benchmark env `FLOWER_BENCHMARK_OVERREAD` (0/1) for matched pairs on one build, independent of `FLOWER_BENCHMARK_ELIGIBLE_BATCHES`.
- **Non-adaptive pick-up:** untouched. C2, like C1a, applies only with adaptive pick-up.

## 7. Could C2 replace C1a?

**No, and it shouldn't be designed to.** C1a would still be needed:
- at the first read of each cursor in a round, when `X = 0`;
- whenever more than `X` deferred rows are read: above the cap, or as the deferred set grows between reads;
- for rows reserved here.

With C2 working, C1a's count mostly equals the page, so C1a becomes a no-op in the cases C2 covers. Its cost is one loop over a page already in memory, and its code is a few lines. Removing it would save little and make the first read of every cursor regress to C1's original contention.

The matched pairs below include C2 *without* C1a, so this answer is checked by measurement too.

## 8. Thresholds and policies needing explicit approval

1. The over-read cap, `pageSize`.
2. `X` taken from the previous read at the same cursor in the round, rather than from the total number of deferred Flows.
3. The gate: A's count is 0, the same as C1a.
4. Partition positions computed over each executor's kept rows.

## 9. Validation

**Unit tests (fake database):**
- `X = 0` binds `LIMIT pageSize`, with parameters identical to today's.
- A reread after deferrals binds `pageSize + X` and returns exactly the rows `NOT IN` would.
- More deferred rows than `X`: a shorter page, with the cursor at the last row read.
- The cursor and "full" across over-read pages: nothing is skipped or read twice except the over-read tail.
- The gate turns off after a failing batch and on again after a win.
- The cap.
- Dropped rows are counted with their reason, and option 4's tests pass unchanged.
- The switch off gives today's behaviour.

**big50 matched pairs, one build:** C1a only (today), C1a + C2, and C2 alone.

| Scenario | Question |
|---|---|
| Healthy | Identical: no over-read happens (counter 0) |
| F50, F90 interleaved | Throughput, reads, rows read, fallback, `TAKEN_BY_ANOTHER`, recovery |
| F90 contiguous | Does a full eligible page end the 20.5 s stalls? |
| I200 | Option 4's gains kept |
| Refused inserts | Progress past failing pages |
| Sustained outage | Identical to C1a: the gate keeps C2 off (counter 0) |
| Integration matrix | 104/104 |
| `EXPLAIN` on all four databases | Same plan at `LIMIT 100` and `200` |

## 10. Size, risk and recommendation

**Size:**
- `readPage` binds a different `LIMIT` and filters.
- `Page` keeps a cursor row and a "full" flag.
- `RoundCandidates` remembers `X` for the cursor.
- The switch and the benchmark env.

That's about 100 lines of code and a similar amount of tests. There are no SQL, schema or public API changes.

**Risk:** concentrated in the cursor rule (§3), the one part where a mistake could skip or repeat candidates, and in partitioning over per-executor views. Healthy runs and outages are protected by construction, since `X = 0` in both.

**Recommendation:** ship the release with **C1a, without C2**. The over-read form is simple enough and low enough in risk to be worth doing, but it touches the cursor, which is the most correctness-sensitive code in pick-up. Its benefit appears only under concentrated, sustained failure. It fits better as the first change after the release, implemented and measured as above, unless you'd rather have it in the release.

## 11. Codex's review, 28 December 2026: findings to resolve before implementation

Codex prefers the over-read to `NOT IN` and supports all four policies in §8. Partitioning over each executor's kept rows is supported for experimentation. It recommends deferring C2 until after the release. Findings:

1. **High: `X = 0` must mean no change at all.** Filtering before partitioning would move candidates' positions even with the `LIMIT` unchanged. **Resolution:** filtering happens only when the gate is open *and* `X > 0`, so it's the same condition as the over-read. Otherwise the page is exactly today's, unfiltered and partitioned as now, and C1a sizes it. Section 3's "the positions are computed over the kept rows" applies only to over-read pages.
2. **High: round-local retention.** `forgetInvalidAllBut(read)` keeps the round's deferred IDs (`invalid`, `failing`) only if they appear in `read.candidates`. If that collection held only kept rows, every dropped row's ID would be forgotten at once, and the round would retry it. **Resolution:** `Page` keeps the raw rows' IDs, or the dropped IDs alongside the kept rows, and retention checks against all rows read. A unit test: a Flow deferred by the round, dropped by an over-read, stays deferred.
3. **Medium: recovery overstated.** Corrected in §5. C2 doesn't make an expired Flow behind an advanced cursor recover sooner. It doesn't make that worse either: the cursor rule is the same.
4. **Medium: database cost.** Statement identity is preserved, but a larger `LIMIT` changes execution cost and could change a plan. The validation in §9 must measure rows examined (`Handler_read_*` or the performance schema), read latency and database CPU at both limits on all four databases, alongside `EXPLAIN`, not plan identity alone.

Codex also noted that `Page` already holds its cursor (`lastDue`, `lastKey`) and its `full` flag apart from its candidates, which makes §3's cursor rule a smaller change.

**Decision (REL-03f):** C2 is deferred. The F90 deficit, 13.1% below healthy throughput under concentrated, sustained failure, is a documented limitation of this release. Implementation afterwards needs this design with the resolutions above, your approval of §8's policies, and the matched validation in §9.
