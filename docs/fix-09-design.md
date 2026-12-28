# FIX-09: bound the keys a pick-up round remembers

Status: **done**: option B with a per-cursor attempt budget, as Codex required. Approved by Codex, its mutation checks
reproduced: the budget doubled, and its reset removed, each fail the per-cursor test.

Later, adaptive pick-up (FIX-10b) dropped both the per-cursor budget and the memory of attempted keys: it reads
again from the same cursor after every batch, and each read is all it chooses from; see [the cursor budget,
retired](pickup-tuning.md#cursor-budget-retired). `refreshCandidatesAfter` keeps both as described here.

## Decisions (Codex's review)

| Question | Decision |
|---|---|
| Option B | Approved, with a per-cursor attempt budget |
| Keys that return eligible again | Yes |
| Bounding refreshes per cursor | In FIX-09 |
| Bounding a round's total length | Deferred to FIX-10b |
| Database integration tests, benchmark | Unnecessary |
| New public configuration | None |

FIX-09 guarantees bounded memory and progress through the pages. Fairness between rounds is a separate decision.

## Review findings, and how they're met

1. **B alone could stop a finite round from progressing.** With pages of 2, refresh after 1, a limit of 1 and every
   acquisition lost: reads alternate [A, C], [B, C], as A and B take turns being owned elsewhere. Forgotten when
   absent, A and B are tried in turn for ever; C never, and the cursor never moves. Today's unbounded set happened to
   prevent that cycle. **Fixed by a budget at each cursor:** once `pickUpPageSize` candidates were tried since the
   round reached its cursor, re-reads included, the page as last read is used up without reading it again, and the
   round moves on after its last SQL-ordered row; the count starts over there. One more counter
   (`attemptsAtCursor`); the memory bound is kept, and the cursor always moves while capacity remains. A cursor's
   attempts are at most two pages' worth: the budget, then the rest of the last read.
2. **A key missing from a read doesn't prove its state changed:** the page's window can shift. The rule is now
   Codex's wording, below; a repeated attempt doesn't establish progress.
3. **Pruning is one pass over the read,** each key looked up in the set; the path without refresh does nothing more
   per page (the set is empty, and the pass returns at once). The docs are updated: `RoundCandidates` and
   `refreshCandidatesAfter`'s Javadoc, whose claim that each query sorts every Flow due was out of date since
   FIX-14, and `transactions.md`.

## Today

With `refreshCandidatesAfter(k)` (and so `maxConcurrentAcquisitions`), a pick-up round reads a page again once it has
tried `k` of its candidates, from the same cursor (`RoundCandidates` in `ClusterExecutor`). A re-read still shows a
Flow this round lost to another executor's transaction that hasn't committed yet: the candidate query reads a
snapshot, where it looks free. So the round remembers every key it tried, in `RoundCandidates.tried`, and skips them
in every later read. Without refresh nothing is remembered: a page is used up, then the next is read after it.

`tried` is never pruned while the round lasts, and a round can last long. With a limit, an acquisition that loses its
Flow gives its capacity back, so the round goes on until it has acquired `capacity` Flows or runs out of candidates.
An executor that keeps losing, against faster ones, on a backlog that keeps being replenished, walks page after page
and remembers every key it tried: about 50–60 bytes each in a `HashSet<Long>`, so 60 MB a million. That's the
unbounded growth FIX-09 is about.

## Facts the options rest on

- **A round's cursor only moves forward.** Pages are ordered by (due time, key), and each next page starts after the
  last row as read. A key tried in an earlier page can only appear again after the cursor if its due time moved
  later: another executor acquired it, ran a step, and it's due again. That's new work, not the same attempt.
- **Re-reads of one page start from the same cursor,** so they keep showing what's still a candidate there: the keys
  lost to uncommitted transactions among them. Those are the ones `tried` exists for.
- **A key missing from a read proves nothing about its state.** It may have been taken, finished, or stopped being
  due; or the page's window may have shifted, as Flows that sort before it arrived, and it was pushed out while still
  a candidate. So a key that returns may be one whose state never changed: trying it again is allowed, but isn't
  progress.
- **Skipping is only an optimization.** An acquisition is fenced in the database: trying a Flow whose winner hasn't
  committed costs one lost attempt, never correctness.

## Options

### A. Forget keys the cursor has passed

Keep each key with its due time; when the round moves on to the next page, drop the keys at or before the new
cursor. Exact for moving on, but it doesn't bound a page read again and again: with arrivals entering it, a page can
be re-read indefinitely without the cursor moving, and `tried` grows by `k` each time.

### B. Keep only the keys in the latest read — **approved**, with a budget per cursor

After each read, of a new page or the same one again, `tried` becomes the keys tried this round **that are in that
read**. Then:

- `tried` never holds more than a page: at most `pickUpPageSize` keys, whatever the round's length.
- A key lost to an uncommitted transaction keeps showing in re-reads, so it stays remembered and skipped: what
  `tried` is for.
- A key that left the page and comes back, in a later read of the same page or in a later page, may be tried again.

**The rule this defines**, for FIX-10b too, in Codex's wording: *a Flow is attempted at most once while its key
remains present in consecutive candidate reads. Once absent from a read, it may be attempted again if it returns. A
repeated attempt does not establish progress.* It replaces the documented "a Flow is tried once a round".

A page's window can shift, as Flows without a due time are submitted and sort before the others in the first page. A
tried key pushed out of the window while still looking free is forgotten, and may be tried again whenever it
returns, possibly repeatedly, while nothing about it changed. Each such attempt may be lost, never wrong; the cursor
budget (finding 1 above) bounds how many attempts a cursor gets in all.

Cost: one pass over the read's rows to rebuild the set, which the round already makes to skip them.

### C. Also bound the round — deferred to FIX-10b

B with the budget bounds memory and moves the cursor, not the round's length. A round that keeps losing keeps going
as long as candidates arrive after its cursor, and Flows released behind it wait for the next round. Some of its
attempts may repeat keys that returned, which isn't progress; and it isn't fairness to older Flows. A round could end after some number of attempts without an
acquisition. Deferred to FIX-10b, by Codex's decision.

## Changes

flower-cluster only, in `ClusterExecutor`:

- `RoundCandidates.forgetAllBut(read)`, after each read: keeps only the keys tried that are in it.
- `RoundCandidates.attemptsAtCursor`, reset as the round moves to a new cursor; `hasNext()` stops asking for a re-read
  once it reaches `pickUpPageSize`.
- `peakRemembered()`, package visible, for tests: the most keys a round remembered at once.
- Javadoc of `RoundCandidates` and `Builder.refreshCandidatesAfter`; `transactions.md`.

No query, transaction, schema or other-module change, no new configuration.

## Tests

In `PickUpTest`, each in due and random order:

1. `aFlowAlwaysFreeIsTriedThoughOthersComeAndGo`: Codex's alternating [1, 3], [2, 3]: Flow 3 is tried, the round
   moves on and ends.
2. `aReplenishedFirstPageIsLeftBehindAndLittleIsRemembered`: each read of the first page has a new Flow due before the
   rest, the one before taken elsewhere: the cursor moves past it, the rest of the backlog is tried, and at most a
   page is remembered.
3. `eachCursorGetsAPagesWorthOfAttemptsAndThenTheRestOfItsPage` (due order): the same round, counted per cursor. The
   first page, gaining a Flow each read: 5 reads and 9 attempts (5, then the rest of the page as last read). Each later
   page: 5 reads, 5 attempts, the budget started over. The last, of one Flow: 1 read, 1 attempt.
4. `aSpentBudgetKeepsTheLimitAndSkipsThoseOutstanding`: the budget spent with acquisitions outstanding: never more than
   the limit at once, each Flow tried once, the round ends.
5. `aLargeStablePageIsReadAgainAsBefore`: a page of 50, refresh after 5: read ten times, then the next, each Flow once,
   as before.
6. `aFlowThatLeftThePageAndCameBackIsTriedAgain`: absent from one read, then back: tried again; the others never twice.
7. The existing refresh tests, unchanged.

Checked by changing each part: without the budget, tests 1 and 2 fail (in due order; random order may reach Flow 3
anyway); with it doubled, test 3 fails; without its reset on moving on, test 3 and `pagesReadAgainStillMoveOn` fail;
without the pruning, tests 1, 2, 4 and 6 fail. Test 3 replaces an earlier bound in test 2 that grew with each
refresh, so it didn't hold the budget: Codex found that doubling the budget passed every test. The tests' cleanup now empties the backlog first, so a round
that wouldn't end fails the test instead of hanging it.
