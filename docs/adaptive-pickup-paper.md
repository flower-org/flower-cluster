# Adaptive Pick-up: Reducing Claim Contention in a Database-Arbitrated Workflow Queue

*Membership-proportional batches, preferred partitions and fresh reads, without a coordinator*

**codekrolik2** (john.amirov.83@gmail.com)

with Claude Opus 5.5 (Anthropic), OpenAI GPT-6.3 Astra (OpenAI) and Claude Fable 5.2 (Anthropic)

Flower project · Draft of 28 December 2026

## Abstract

Executors in Flower Cluster discover runnable workflows by reading the same ordered page from a shared database, then compete to claim them in independent transactions. The database decides every claim, so the scheme is safe without coordination, but it is wasteful: executors that read the same page attempt the same rows. In our baseline, with a fixed limit on simultaneous claims, 59% of claim transactions lost, 1,454 for every 1,000 that won.

We describe *adaptive pick-up*, a claiming policy that needs no shared schedule and no message between executors. Each executor (i) sizes a batch as its share of the visible page, computed from the page size and its own estimate of membership, (ii) attempts first a *preferred partition* of the page derived from its rank, (iii) bounds the claims it has in flight, and (iv) discards the page and reads again after every batch. Preference is advisory. Ownership remains a database decision, and a stale membership view costs efficiency only.

On a single-host MariaDB testbed with four executors, adaptive pick-up won 87–90% of its claims, against 40–55% under fixed limits and 72% with unrestricted claiming. Lost claims fell to 119–149 per 1,000 wins, about a tenth of the fixed-limit baseline, while the mean connection wait of a checkpoint save stayed near 1 ms instead of 120 ms. Replacing a remembered-keys budget with a fresh read after every batch cut lost claims by a further 80% in a 30,000-workflow screening.

We then compare two partitions of the same page. *Contiguous* slices give the lowest contention: 12.9% of attempts lost. *Interleaved* positions lose 23.8%, because a single removed row changes the preferred executor of every row behind it, and cost 1.4–4.0% of median throughput. In exchange interleaving gives three things.

- **A more even distribution of work among executors.** The gap between the busiest and the quietest executor fell by about 70%, in all six matched pairs.
- **Better resilience to acquisition failures.** With 90 failing records at the front of the queue, all four interleaved executors kept starting healthy work, where only one contiguous executor did. Median healthy throughput was 356 against 299 transitions per second, with a seventh of the failed attempts.
- **More stable behaviour when an executor is lost.** In 24 kill trials, the cost of a death under interleaving was nearly the same whichever executor died. Under contiguous slices it depended on the victim's rank: in the worst case 22–25 workflows waited 9–16 s for membership to converge, where interleaving left exactly one waiting, as a counting argument predicts.

We give a small model that predicts each of these effects, and state the conditions under which either partition is the better choice. The project adopted interleaving as its default.

## 1. Introduction

A durable workflow engine has to decide which process runs which workflow. One family of designs appoints a coordinator, or assigns work by a shared, agreed mapping. Another lets every worker read the queue and claim what it can, with the database as the only arbiter. The second family has attractive failure properties: no assignment has to be repaired when a worker dies, and a worker with a wrong view of its peers can still make progress. Flower Cluster belongs to it.

The price is contention. If four executors read the same hundred rows and each tries the first rows it sees, most of the transactions they start will find the row already taken. Each such transaction costs a connection checkout, a round trip, a lock probe and a rollback. They also compete for pooled connections with the checkpoint saves of workflows that are already running, so contention in claiming shows up as latency in execution.

This paper asks how far that contention can be reduced while keeping the design's defining property: executors do not agree on anything, and the database decides ownership. Our answer is a policy with four parts, none of which needs a message between executors.

The paper makes the following contributions.

1. **An algorithm** (Section 3). Adaptive pick-up combines membership-proportional batches, a rank-derived preferred partition, bounded claim concurrency and a fresh read after every batch. We state it precisely and argue that it cannot violate ownership.
2. **A contention result** (Section 6.1–6.3). Against fixed-limit and unrestricted baselines the policy raises the claim win rate from 40–72% to 87–90% and cuts lost claims per 1,000 wins from 381–1,454 to 119–149, with short checkpoint waits. We separate the contributions of batch size, concurrency and fresh reads.
3. **A model of preference shift** (Section 4). Because executors read at different moments, a row's preferred executor can differ between readers. We count how many preferences change when a page moves, for two partitions, and derive how many rows a missing executor strands.
4. **A comparison of two partitions** (Section 6.5–6.8). Contiguous and interleaved preferences are measured on healthy workloads, under concentrated acquisition failures and under the abrupt death of one executor. They trade contention against balance and resilience. The model predicts the direction of each difference and, for a process death, the exact number of stranded Flows: a quarter of a page under contiguous slices and one Flow under interleaving, in the worst case.

The study is an engineering evaluation on one host. We report medians of small numbers of trials, give every individual trial in the appendices, and avoid claims of statistical significance beyond exact sign tests. Section 8 lists the limits on what the data support.

## 2. System model and baseline

### 2.1 Flows, claims and ownership

A **Flow** is a persisted workflow. Its steps produce **Transitions**, and each step ends with a checkpoint save. Before an executor can start or resume a Flow it must **acquire** it: one transaction that claims the Flow's lock resource, reads the Flow's row, checks that it can run, and writes its first checkpoint. Ownership then outlives that transaction. It is recorded against the executor's membership instance, renewed by heartbeats, and checked again by an ownership fence on every later save.

Executors find work with a **candidate read**: a query for due Flows in a runnable state (`SUBMITTED` or `RUNNING`) of the types this executor serves, that appear unowned, ordered by due time and then by Flow key, up to a page of 100 rows. The read takes no locks. Between the read and a claim, another executor's transaction can commit.

A claim therefore ends in one of a few ways. We use these terms throughout.

| Term | Meaning |
|---|---|
| Attempt | One acquisition transaction |
| Win | The transaction commits and the executor owns the Flow |
| Lost claim | The Flow was taken by another executor, or is no longer runnable. Also called a stale claim |
| Win rate | Wins divided by attempts |
| Lost per 1,000 wins | Lost claims × 1,000 / wins. Our main contention measure |
| Failure | Any other outcome, such as a connection error. Reported separately |

Because each of the 5,000 (or 3,000) Flows in a run is won exactly once, the number of wins is fixed by the workload. Lost claims are pure overhead, and lost per 1,000 wins is comparable across runs of different length.

Membership comes from Ephemra, a lease-based membership service that stores heartbeats in the same database. Each executor holds a local snapshot of the members it believes are alive. Snapshots are refreshed independently and can disagree.

### 2.2 Baseline pick-up

Before this work an executor's pick-up round read a page, optionally shuffled it, and attempted its rows subject to two settings.

- **Unrestricted.** Every free running slot is spent on a claim at once. The round then waits for all claims to settle.
- **Fixed limit *L*.** At most *L* claims are in flight. When one settles, the next row of the same page is attempted immediately, so a lost claim is replaced from a page that is growing stale.
- **Fixed refresh after *n*.** As the fixed limit, but the page is read again after *n* attempts. The count *n* is a constant chosen by the operator.

All executors read from the front of the same queue. Nothing in the baseline makes two executors prefer different rows, apart from an independent shuffle.

### 2.3 Safety is not at stake

Every policy in this paper, baseline or adaptive, changes only *which rows an executor attempts and when*. The acquisition transaction and the ownership fence are unchanged. No policy can cause two executors to own a Flow or let a former owner save. What can differ is efficiency, the distribution of work, and how long free work waits. A step that ran on an executor which then died can run again elsewhere, under any policy. External effects need idempotency for that reason, as in any at-least-once system.

## 3. Adaptive pick-up

### 3.1 Batch size

Let *F* be the number of rows in the current read, *E* the executor's estimate of the number of participants including itself, *R* its free running slots, and *k* < 1 an offset. An empty read ends the round. Otherwise the executor attempts at most

```
B = min(R, F, ceil(F / (E − k)))
```

rows before it reads again. With *k* = 0 this is an exact share of the page. A negative *k* attempts slightly less than a share, leaving a margin for rows that peers reach first. We use *k* = −0.5: for *F* = 100 and *E* = 4 the batch is 23 of a 25-row share. The ceiling guarantees at least one attempt whenever there is a row and a free slot, so a lone executor, or one with a wrong *E*, still drains the queue: with *E* = 1 it attempts 67 rows of 100.

### 3.2 Preferred partition

Number the rows of a read from zero in the order the database returned them. The executor has a rank *r* among the *E* participants, from a common ordering of executor identities. It attempts its **preferred** rows first.

```
Contiguous    floor(r·F/E) ≤ i < floor((r+1)·F/E)
Interleaved   i mod E = r
```

For three executors and nine rows, numbered from one for readability:

| Rank | Contiguous | Interleaved |
|---|---|---|
| 0 | 1, 2, 3 | 1, 4, 7 |
| 1 | 4, 5, 6 | 2, 5, 8 |
| 2 | 7, 8, 9 | 3, 6, 9 |

The rows outside the preference form the **remainder**. The preferred rows and the remainder are each shuffled independently, and the batch is drawn from the preferred rows first and the remainder after. The remainder matters in three cases: a short page where a share is smaller than the batch (ten rows and four executors give *B* = 3 and contiguous shares of 2, 3, 2 and 3), rows that the executor must skip because it has them reserved or deferred locally, and an executor that is alone with a stale *E*. On a full page of 100 the batch of 23 fits inside 25 preferred rows, and attempts on the remainder are rare: 4–14 in 15,000 wins in our runs.

Position is taken once per read, and the same position gives both the batch size and the partition. The pagination cursor is taken from the page as read, before any reordering, so the partition never changes what the next page is.

### 3.3 Bounded concurrency and settlement

At most *C* claims of a batch are in flight; we use *C* = 5. Each is its own transaction on its own pooled connection, and no connection is held for the batch. When one settles the next of the batch starts. A lost claim returns its running slot within the batch. The executor then waits for the whole batch to settle before it reads again.

### 3.4 Fresh reads

After a batch that attempted anything, the executor reads again from the same cursor position. Nothing is remembered between reads: no set of attempted keys, no per-cursor attempt budget, no draining of the previous list. Each read is authoritative. A Flow whose claim failed and that the database still returns is eligible again at once.

The round moves on or ends as follows.

- An empty read ends the round.
- A read in which every row was skipped locally, without an attempt, is followed by the next page if it was full, and ends the round otherwise.
- The round also ends at full capacity, at shutdown, and when the executor loses its membership.

An executor that ends a round at capacity runs another when a Flow finishes. Requests to pick up coalesce. A periodic poll, one second in our runs, guarantees that due work is eventually rediscovered.

```
round():
  cursor ← start
  loop:
    if full or stopping or not a member: return
    (r, E) ← position from the local membership snapshot
    page   ← read up to P candidates at cursor         # no locks
    if page is empty: return
    order page: preferred(r, E) shuffled, then remainder shuffled
    B ← min(R, |page|, ceil(|page| / (E − k)))
    attempt up to B eligible rows, at most C in flight  # one transaction each
    wait until all have settled
    if nothing was attempted:
      if |page| = P: cursor ← after the page's last row as read
      else: return
```

### 3.5 Wake-ups

A creator can ask executors to pick up after a submission, and an executor that reads a non-empty page can hint to its peers. A hint carries no ownership and no row. It triggers an ordinary round. A sender has a 100 ms cooldown and stays quiet after a hint that was not followed by a win of its own. The algorithm is correct without hints, since every executor polls.

### 3.6 What the policy assumes

Adaptive pick-up assumes that executors serving the same queue use a common ordering of identities, and that their views of membership usually agree. Neither is needed for safety. If two executors believe they hold the same rank they prefer the same rows and collide more. If an executor counts a member that is gone, a share of each page is preferred by nobody until the view is corrected; Section 4.3 quantifies this.

## 4. A model of contention and preference shift

### 4.1 Why batches alone are not enough

Suppose four executors read the same 100 rows at the same moment and each attempts *B* rows chosen uniformly at random. The expected number of distinct rows attempted is 100·(1 − (1 − *B*/100)⁴). For *B* = 23 that is 64.9 rows from 92 attempts, an upper bound of 70.5% on the win rate. Membership-proportional batches reduce the *amount* each executor attempts, but leave the choice of rows uncorrelated. A preferred partition makes the choices disjoint: on an identical page, four batches of 23 from four disjoint shares of 25 cannot collide at all.

The interesting case is therefore the non-identical page.

### 4.2 Preference shift

Executors read at different moments, and between two reads some rows have been won and have left the page. Each executor partitions *its own* read, so a row's preferred executor depends on the row's position in that read.

Take two full pages of 100 rows and four ranks that differ only in that one row has left the front and one has arrived at the back. Among the 99 shared rows, how many changed their preferred rank?

- **Contiguous.** Only the rows that crossed one of the three internal boundaries: three rows.
- **Interleaved.** Every shared row moved one position forward, so every preference changed: 99 rows. After a uniform shift by one, rank *r*'s new preferred set is exactly rank *r* + 1's old one.

In general a row with *d* removals ahead of it, and no insertion ahead, shifts its interleaved rank by −*d* modulo *E*, and keeps it only when *d* is a multiple of *E*. Under contiguous slices it changes rank only if it crosses a boundary.

| Difference between two reads | Contiguous | Interleaved |
|---|---:|---:|
| First row removed | 3 | 99 |
| One uniformly random row removed, expected | 1.5 | 49.5 |
| Rank 0 won 23 of its 25 preferred rows | 69 | 60 |
| Rank 1 won 23 of its 25 | 46 | 59 |
| Rank 2 won 23 of its 25 | 23 | 58 |
| Rank 3 won 23 of its 25 | 0 | 57 |
| Any one rank won 23, average over the four ranks | 34.5 | 58.5 |

For a uniformly random removal at zero-based index *j*, interleaving changes the rank of the 99 − *j* rows behind it, 49.5 on average, while the three contiguous boundaries are crossed with probabilities 0.25, 0.50 and 0.75. The last five lines count, over all choices of 23 winners from a rank's 25 preferred rows, the rows preferred by different executors in the stale and the fresh page.

The model counts overlapping *preferences*. A collision also requires that both executors select the row and attempt it at overlapping times. It predicts a direction: interleaving should lose more claims than contiguous slicing on healthy workloads, because ordinary progress by any executor disturbs every other executor's preferences. Section 6.5 tests this.

The same table suggests a second effect. Under contiguous slices, rows behind a winning rank do not move, so a win by rank 3 disturbs nobody and a win by rank 0 disturbs everybody. A middle slice can also be overlapped across two boundaries and an outer slice across only one. Section 6.4 reports a measurable advantage of the outer ranks.

### 4.3 Rows stranded by a missing executor

Now suppose one rank is absent, for instance because its process died and the survivors have not yet noticed. Its preferred rows are still left to it by everyone else. How many rows can wait for as long as the stale view lasts?

**Proposition.** Consider a full page of *P* rows and *E* ≥ 2 ranks with *E* dividing *P*, exactly one absent rank, and a view of membership that all survivors share and that does not change. Assume rows enter only at the back, claims only remove rows, every survivor reads repeatedly from the front, batches fit inside the preferred rows, nothing is attempted from the remainder, and every row that stays preferred by some live rank is eventually won. Then the rows of the original page that are never won form a prefix of the page, every position of that prefix is preferred by the absent rank, and its size is

| Absent rank | Contiguous | Interleaved |
|---|---:|---:|
| 0 | *P*/*E* | 1 |
| Any other | 0 | 0 |

*Argument.* Only finitely many original rows exist, so after the last of them is won the rows that remain keep their relative order and nothing can be inserted ahead of them. They occupy positions 0, 1, 2, … of every later read: a prefix. If any position of that prefix were preferred by a live rank, its row would be won, contradicting the choice of the set. The longest prefix whose positions all belong to the absent rank is its first contiguous slice if it has rank 0, the single position 0 under interleaving if it has rank 0, and empty otherwise. Conversely no survivor ever attempts a row of that prefix, so the bound is attained. ∎

For 100 rows and four executors the prediction is 25 stranded rows against one, and only when rank 0 is the one that dies. The mechanism is the preference shift of Section 4.2 working in the system's favour: under interleaving, each row a survivor wins moves the rows behind it into some live rank's preference. Under contiguous slices the absent rank's slice at the front is immobile.

The proposition is a limit on a deep, stable queue. It gives no deadline. In the real system the stale view ends when membership converges, a short page forces attempts on the remainder, and claims already in flight complete. Section 6.8 measures what happens.

### 4.4 Concentrated failures

Suppose the claims of some Flows fail every time while the Flows stay eligible, and that these Flows sit at the front of the queue. A fresh read returns them again (Section 3.4). An executor whose preferred rows are all failing attempts nothing else, wins nothing, and reads again immediately.

With a batch of 23 from 25 preferred rows, an executor is guaranteed a healthy row in its batch while its preference holds at least three. If the first *m* rows of a 100-row page fail, a contiguous rank *r* has no healthy preferred row once *m* ≥ 25(*r* + 1): one executor is lost for every 25 failing rows. Under interleaving each rank holds about *m*/4 failing rows, and no rank runs out of healthy preferred rows until *m* reaches 97. The prediction is that with *m* = 50 two of four contiguous executors do no healthy work, with *m* = 90 three do none, and that all four interleaved executors keep working in both cases. Neither partition helps once a whole page fails.

## 5. Experimental method

### 5.1 Workload and platform

The test Flow runs three short steps. A clean execution commits three Transitions and four checkpoints. All experiments used four executors and pages of up to 100 rows, shuffled, with 20 pooled connections per executor.

The host was a laptop-class machine shared with other work: an Intel Core i7-8550U (four cores, eight threads), 15.4 GiB of RAM and a 256 GB NVMe SSD with encryption, LVM and ext4. MariaDB 11.4.5 ran in Podman on a bind mount with a 128 MiB InnoDB buffer pool, flush at commit and `sync_binlog = 1`. The JVM was JDK 17 with a 512 MiB heap. Every run used a fresh JVM and fresh tables and started only after a four-second sample showed the host more than 80% idle. Load from other work could still change during a run.

Two workloads recur. A **backlog** makes all Flows due at one instant. **Arrivals** submit the Flows through a creator that keeps 16 submissions in flight while the executors are already running.

### 5.2 Series

The algorithm was developed in stages, and each stage was measured before the next was designed. The implementation therefore differs between series, and so do the capacity and polling settings. Comparisons are valid within a series. Section 6.1 places results from several series side by side and says so.

| Series | Section | Runs | Flows per run | Slots per executor |
|---|---|---:|---:|---:|
| S1 Fixed-limit sweep (baseline) | 6.1 | 30 | 3,000 | 50 |
| S2 Offset *k* | 6.2 | 9 | 3,000 | 50 |
| S3 Claim concurrency *C* | 6.2 | 18 | 3,000 | 50 |
| S4 Integrated build, hints on and off | 6.1 | 6 | 3,000 | 50 |
| S5 Notification routing, bursts, rank rotation | 6.4 | 15 + 36 + 12 | 3,000 | 50 |
| S6 Budget variants A, B, C | 6.3 | 12 | 5,000 or 10,000 | 200 or 1,000 |
| S7 Fresh reads (frozen algorithm, "v1") | 6.3 | 4 | 5,000 or 10,000 | 200 or 1,000 |
| S8 Contiguous against interleaved, healthy | 6.5 | 12 | 5,000 | 200 |
| S9 Contiguous against interleaved, injected failures | 6.6 | 12 | 5,000 | 200 |
| S10 Executor death | 6.8 | 24 | 5,000 | 200 |

Series S1–S9 ran all four executors in one JVM. S10 ran the victim in a JVM of its own.

### 5.3 Measures and reporting

Besides the terms of Section 2.1 we report committed Transitions per second over the whole run; the **gap**, the difference in wins between the busiest and the quietest executor; **moves**, the fewest Flows that would have to change executor for an equal split; candidate reads; CPU time per completed Flow for the database process and the JVM; and the connection checkout wait of checkpoint saves, as a measure of how much claiming interferes with running work. Start latency is measured from eligibility to the first step and includes queueing in a backlog, so it mostly reflects throughput.

Tables give medians of per-run values unless they say otherwise. Paired arms alternated which ran first. With three pairs per comparison a median is one of three numbers, so we also report ranges, give each trial in the appendices, and state how many pairs agreed in direction. Where all six pairs of a comparison agree, an exact two-sided sign test gives *p* = 0.031; we claim nothing stronger.

Every run was checked for completion: all Flows finished at the expected version, with the expected number of Transitions and checkpoints, and observers reported no replayed step, lost membership, unknown commit outcome or discarded connection unless stated.

## 6. Results

### 6.1 Contention before and after

Table 1 collects the claim statistics of the baseline policies and of adaptive pick-up at each stage. The rows come from different series, with different capacities and workloads, and the adaptive rows are not a matched control for the baseline rows. Within those limits the difference is large enough to read.

**Table 1.** Claim contention by policy. Medians of three trials, except S7 which pools four single trials. Save wait is the mean connection checkout time of a checkpoint save.

| Policy | Series, workload | Win rate | Lost per 1,000 wins | Transitions/s | Save wait, ms |
|---|---|---:|---:|---:|---:|
| Fixed limit 4 | S1, backlog | 40.7% | 1,454 | 290.2 | 0.81 |
| Fixed limit 7 | S1, backlog | 43.2% | 1,312 | 335.6 | 4.19 |
| Fixed limit 20 | S1, backlog | 51.4% | — | 320.9 | 95.66 |
| Unrestricted | S1, backlog | 72.4% | 381 | 344.1 | 119.97 |
| Fixed limit 4, refresh after 5 | S1 control, backlog | 87.7% | 141 | 329.1 | 0.79 |
| Adaptive, *C* = 4, *k* = −0.5 | S2, arrivals | 87.6% | 141 | 302.0 | 1.13 |
| Adaptive, *C* = 5, *k* = −0.5 | S3, arrivals | 88.2% | 134 | 305.5 | 1.31 |
| Adaptive, integrated, hints on | S4, arrivals | 87.1% | 148 | 301.7 | 1.26 |
| Adaptive v1 (fresh reads) | S7, four cells | 87.1–90.5% | 119 | 326.3–385.0 | — |
| Adaptive v1, contiguous | S8, backlog | 87.1% | 148 | 370.8 | — |
| Adaptive v1, contiguous | S8, arrivals | 87.0% | 149 | 306.6 | — |
| Adaptive v1, interleaved | S8, backlog | 76.2% | 313 | 355.8 | — |
| Adaptive v1, interleaved | S8, arrivals | 75.9% | 318 | 302.4 | — |

Three observations follow.

**Fixed limits waste most of their claims.** With limits from 1 to 10, between 55% and 60% of attempts lost. A limited round replaces each lost claim at once from the same page, and the page is as stale as the round is long: at limit 7 a round made about 76 attempts per candidate read.

**Unrestricted claiming hides its cost in the connection pool.** It won 72.4% and had the best throughput of the sweep, 344.1 Transitions per second. But it starts as many claims as it has free slots, and the mean wait of a checkpoint save for a connection was 120 ms, against 0.4–0.8 ms at limits 1–4. Claiming and running compete for the same pool.

**Adaptive pick-up obtains both properties.** It won 87–90% of its claims across five series and two workloads, and the save wait stayed near 1 ms. Lost claims per 1,000 wins fell from 1,454 at fixed limit 4 to 134–149, a reduction of about 90%, and from 381 under unrestricted claiming, a reduction of about 61%.

The control row deserves a note. A fixed limit of 4 with a refresh after every 5 attempts reached the same win rate as adaptive pick-up, 87.7%. Most of the reduction in contention comes from acting on fresh information in small batches; the two policies agree on that. They differ in three respects. The fixed policy needs a constant chosen for a known number of executors, while the adaptive batch follows membership and page size. A refresh every 5 attempts reads the page about once per 5 attempts, while the adaptive batch of 23 needed 227 reads for roughly 3,400 attempts in S2, about one per 15. And only the adaptive policy makes executors prefer different rows. We did not run the two side by side on the same workload, so we do not claim a throughput difference between them.

### 6.2 Choosing the offset and the concurrency

**Offset.** With *C* = 4 on arriving work, a larger offset attempts a larger share of each page and loses more of it (Table 2). At *k* = −0.5 the win rate and throughput were highest, at a cost of three extra candidate reads per 3,000 Flows against *k* = 0. It beat *k* = 0 on both measures in two of three passes. The throughput difference of 1.6% is within run-to-run variation; the ordering of lost claims was monotonic in *k*.

**Table 2.** Offset *k*, series S2. Medians of three.

| *k* | Batch on a full page | Win rate | Lost per 1,000 wins | Transitions/s | Reads |
|---|---:|---:|---:|---:|---:|
| −0.5 | 23 | 87.64% | 141 | 302.0 | 227 |
| 0 | 25 | 85.23% | 173 | 297.1 | 224 |
| +0.5 | 29 | 81.74% | 223 | 294.9 | 219 |

**Concurrency.** With *k* = −0.5 we varied *C* in three rotated passes (Table 3). Higher concurrency raised the win rate, because a batch that settles sooner has acted on a fresher page: among batches of 23, attempts 20–23 started a median 479 ms into the batch at *C* = 5 and 178 ms at *C* = 20, and the share of those late attempts that targeted a key already tried in the run was 21.5% against 9.0%. But the wait of checkpoint saves for a connection grew from about 1 ms to about 100 ms.

**Table 3.** Claim concurrency *C*, series S3. Medians of three. The p99 is a histogram bucket bound.

| *C* | Win rate | Lost per 1,000 wins | Transitions/s | Gap | Save wait mean / p99, ms |
|---|---:|---:|---:|---:|---:|
| 4 | 86.58% | 155 | 292.5 | 88 | 1.08 / 5.24 |
| 5 | 88.21% | 134 | 305.5 | 84 | 1.31 / 20.97 |
| 7 | 87.23% | 146 | 297.6 | 83 | 5.84 / 117.44 |
| 10 | 90.50% | 105 | 308.6 | 42 | 30.53 / 167.77 |
| 15 | 91.32% | 95 | 306.7 | 42 | 70.49 / 268.44 |
| 20 | 94.04% | 63 | 310.2 | 28 | 102.14 / 335.54 |

We chose *C* = 5. It delivered 98.5% of the best median throughput with a mean save wait of 1.31 ms. An operator who values the win rate and balance over checkpoint latency could choose 20. The win rate is not the objective: it is highest where running work waits longest.

### 6.3 Fresh reads against a remembered budget

The first integrated implementation kept a memory of attempted keys and a budget of attempts at one cursor position, to guarantee forward movement on a changing page. Series S6 screened three ways of leaving a cursor once its budget was spent, at capacities of 200 and 1,000 where the budget is actually reached: **A** tried the rest of the last read, **B** skipped it and moved to the next page, **C** read once more and then drained that read. Series S7 measured the algorithm of Section 3.4, which has no budget and no memory.

**Table 4.** Sums over the same four cells (arrivals and backlog, capacity 200 and 1,000; 30,000 Flows per policy). One trial per cell. S ran in a later session.

| Policy | Lost claims | Win rate | Lost per 1,000 wins | Candidate reads | Moves |
|---|---:|---:|---:|---:|---:|
| A · Drain the old list | 17,745 | 62.8% | 592 | 1,443 | 573 |
| B · Advance past it | 6,785 | 81.6% | 226 | 1,765 | 757 |
| C · One extra read, then drain | 15,787 | 65.5% | 526 | 1,462 | 327 |
| S · Fresh read after every batch | 3,557 | 89.4% | 119 | 1,585 | 615 |

The budget was spent 720 times in the 12 screening runs. What happened next explains the table. Batches that drained an old list won 4,920 of 31,637 attempts, 15.6%. The first batch after C's extra read won 4,029 of 4,474, 90.0%. A list that an executor has already worked through once, while three peers were working too, is almost entirely stale.

S lost 80% fewer claims than A and 77% fewer than C, for about 10% more reads than A. It had fewer lost claims and higher throughput than A and C in every cell. B lost fewer claims than A and C by skipping, but skipping leaves eligible rows behind without bound: in one B run the oldest waiting Flow did not change for 29.1 s while 3,468 others started. Under S the longest such stretch was 1.8 s.

Two costs of S should be stated. C split work more evenly in all four cells. And without a budget, a Flow whose claim keeps failing while it stays eligible is retried at every read, with no bound; Section 6.6 measures that. S removed the budget and the attempted-key memory together, so the data do not separate their effects.

### 6.4 Wake-ups and the position effect

**Wake-ups** affect how soon executors join, not how they contend, and we summarise them briefly. On sustained arrivals, five notification policies gave median throughputs between 300.2 and 304.4 Transitions per second. When the creator notified only one fixed executor, peer hints shortened the median time until all four executors had won work from 1,288 ms to 386 ms. With bursts of 10 Flows every 200 ms and one fixed recipient, all four executors joined 2 of 900 bursts without hints and 900 of 900 with them, and the recipient's share of the work fell from 93.1% to 29.4%. The win rate fell with it, from 95.4% to 82.6%: one executor working alone wins nearly everything it tries. This is the clearest case in our data that a high win rate can indicate poor distribution, and it is why we report the two together.

**Position.** Under contiguous slices the outer ranks won more than the middle ranks in all 15 sustained runs of series S5. To separate rank from executor identity we rotated ranks over the executors, three runs per rotation, with everything else fixed.

**Table 5.** Rank rotation, contiguous slices. Pooled over 12 runs.

| Rank | Preferred rows of a full page | Attempts | Wins | Win rate | Runs led |
|---|---|---:|---:|---:|---:|
| 0 | 1–25 | 10,157 | 9,100 | 89.59% | 0 |
| 1 | 26–50 | 10,423 | 8,653 | 83.02% | 0 |
| 2 | 51–75 | 10,389 | 8,685 | 83.60% | 0 |
| 3 | 76–100 | 10,223 | 9,562 | 93.53% | 12 |

Rank 3 led every run, and each executor led exactly when it held rank 3. Win rates differed by 10.5 points between ranks and by 2.1 points between executors. This is consistent with Section 4.2: a middle slice can be overlapped across two boundaries, the last slice is not shifted by anything behind it, and it also holds the newest rows, which fewer peers have seen. The rotation shows that the effect belongs to the position; it does not separate those two explanations.

### 6.5 Contiguous against interleaved on healthy work

Series S8 compared the two partitions with everything else frozen: three matched pairs on a backlog and three on arrivals, 5,000 Flows per run.

**Table 6.** Healthy workloads. Medians of three; ranges in brackets.

| Load | Partition | Lost claims (share of attempts) | Win rate | Gap | Moves | Transitions/s |
|---|---|---:|---:|---:|---:|---:|
| Backlog | Contiguous | 739 (12.9%) [8.7–14.3%] | 87.1% | 165 | 101 | 370.8 [356.3–377.0] |
| Backlog | Interleaved | 1,565 (23.8%) [22.5–24.3%] | 76.2% | 44 | 32 | 355.8 [351.5–365.1] |
| Arrivals | Contiguous | 745 (13.0%) [12.5–16.5%] | 87.0% | 145 | 92 | 306.6 [299.6–309.9] |
| Arrivals | Interleaved | 1,592 (24.2%) [23.0–24.7%] | 75.9% | 47 | 28 | 302.4 [297.7–307.0] |

**Contention.** Interleaving lost roughly twice as many claims, in all six pairs, and the ranges of the two partitions do not overlap on either workload. This is the direction the preference-shift model predicts. Attempts on the remainder were too rare to account for it, 4–14 per 15,000 wins. We did not trace individual pages, so the model is supported by the direction and size of the effect, not by a direct observation of shifted rows.

**Balance.** Interleaving narrowed the gap and the moves in all six pairs. The median gap fell by 73% on the backlog and 68% on arrivals. The smallest reduction in any pair was 42 Flows and the largest 178. Every interleaved executor prefers the same mix of old and new rows, so the position effect of Section 6.4 has nothing to act on.

**Cost.** Median throughput was 4.0% lower on the backlog and 1.4% lower on arrivals; the throughput ranges overlap, and one backlog pair went the other way. Per 5,000 Flows, interleaving made 826 more losing claims and 45 more candidate reads and used 0.18 ms more database CPU per Flow. Doubling the lost claims costs so little throughput because a losing claim is cheap next to the work a win starts: it runs no step and writes no checkpoint.

Both partitions remain far below the baseline's contention: 313 lost claims per 1,000 wins under interleaving, against 381 for unrestricted claiming and 1,454 at a fixed limit of 4.

### 6.6 Concentrated acquisition failures

Series S9 made the claims of a set of Flows fail for 30 s while the Flows stayed eligible. A test harness rejected the connection checkout, before any SQL, for the first 50 or 90 submitted Flows of a 5,000-Flow backlog. The injection stands for records that fail on every attempt, such as rows an executor cannot parse. Submission is concurrent, so the targets are near the front of the queue but need not be an exact prefix. No backoff or deferral was active in either arm.

**Table 7.** The 30 s of injection. Medians of three. Healthy figures exclude the targeted Flows.

| Failing | Partition | Failed attempts | Reads | Healthy starts by rank 0 / 1 / 2 / 3 | Healthy Transitions/s | DB CPU, s |
|---:|---|---:|---:|---|---:|---:|
| 50 | Contiguous | 99,590 | 4,507 | 0 / 0 / 1,736 / 1,781 | 349.9 | 23.91 |
| 50 | Interleaved | 4,471 | 465 | 900 / 917 / 920 / 916 | 359.8 | 15.84 |
| 90 | Contiguous | 249,258 | 11,049 | 0 / 0 / 0 / 3,002 | 299.3 | 34.76 |
| 90 | Interleaved | 36,048 | 2,204 | 740 / 738 / 1,045 / 1,025 | 356.0 | 18.75 |

The outcome matches Section 4.4. With 50 failing Flows, contiguous ranks 0 and 1 together started one healthy Flow in three trials. With 90, rank 3 did all of the healthy work in every contiguous trial. Every interleaved rank started at least 716 healthy Flows in every trial at 90.

Interleaving also reduced the retry storm, by a factor of 22 at 50 failing Flows and 7 at 90. A contiguous executor whose batch fails entirely reads again as fast as the failures return. An interleaved batch contains healthy claims, and waiting for them to commit paces the next read. The storm is reduced, not removed: 36,048 failures in 30 s is about 1,200 per second.

Healthy throughput was higher under interleaving in all three pairs at 90, by 19% at the median, and in two of three at 50. In the third pair at 50, contiguous was faster although two of its executors did nothing: the other two had spare capacity. Distribution is not a substitute for throughput, and the benefit of interleaving here depends on how close the surviving executors are to capacity. After the injection stopped, all 90 targets finished within a median of 2.64 s (contiguous) and 1.95 s (interleaved).

Neither partition helps when a full page fails permanently: healthy rows leave, failing rows gather at the front, and every executor stalls. That case needs a different mechanism, discussed in Section 7.

### 6.7 Integrity across the comparison

Over the 24 runs of S8 and S9, 120,000 Flows finished with 360,000 committed Transitions and 480,000 checkpoints, through 1,182,030 injected failures. Observers recorded no replayed step, lost membership, abandoned heartbeat, unknown commit outcome or discarded connection.

### 6.8 Death of one executor

**Claim.** The death of one executor strands free work only if the dead executor held rank 0. In that worst case contiguous slices strand a full share of the page, 25 Flows here, until the survivors' membership converges, and interleaving strands one Flow. For any other rank neither partition strands anything. Both halves are predicted by Section 4.3 and both were observed in every trial.

**Method.** The victim ran in its own JVM and three survivors in another, with real Ephemra membership at its default timings: a 3 s heartbeat and a 10 s expiry threshold. A test adapter ranked members by executor name so that the rank that dies could be chosen. Hints were off. After all four executors agreed on membership, 5,000 Flows became due together. When 1,000 distinct Flows had started, the victim was killed with SIGKILL. Once every survivor had dropped it, a replacement started. Three pairs were run for each victim rank, 24 trials in all, alternating the order of the arms. Appendix C lists every trial.

For each survivor we take its first page read after the death and keep the rows that it left to the dead rank under its four-member view. The union of these rows over the three survivors, less any Flow already acquired at the death or owned by the victim, is the **exposed set**. For each Flow in it we measure the time from the confirmed death to its acquisition, and we sum these waits as **Flow-seconds**.

The exposed set is a sample taken by three reads at slightly different moments. Its size varies, 28–74 Flows, and is larger under interleaving because three shifted reads disagree more about which rows belong to the dead rank. Waits include ordinary queueing: this backlog takes about a minute to drain. No matched run without a death was made, so a wait of a second or two cannot be attributed to the death.

**Rank 0.** Table 8 gives the trials in which the first-ranked executor died.

**Table 8.** Death of rank 0. One row per trial.

| Partition | Exposed Flows | Not acquired after 7 s | Predicted stranded | Longest wait, s | Flow-seconds | Survivors converged, s |
|---|---:|---:|---:|---:|---:|---:|
| Contiguous | 28 | 22 | 25 | 11.71 | 234.6 | 11.19 |
| Contiguous | 30 | 25 | 25 | 14.30 | 274.7 | 10.24 |
| Contiguous | 29 | 25 | 25 | 16.45 | 366.6 | 14.30 |
| Interleaved | 62 | 1 | 1 | 10.59 | 69.4 | 10.26 |
| Interleaved | 38 | 1 | 1 | 9.64 | 70.8 | 10.00 |
| Interleaved | 58 | 1 | 1 | 12.08 | 96.6 | 13.39 |

The stranded prefix of Section 4.3 appears as predicted. Under contiguous slices 22, 25 and 25 Flows were still unacquired 7 s after the death, against a prediction of 25, and were acquired between 9.0 and 16.5 s after it, around the time the survivors' membership converged. Under interleaving exactly one Flow waited in each trial, for 10.6, 9.6 and 12.1 s, against a prediction of one; every other exposed Flow was acquired within 3.9 s. Contiguous Flow-seconds grow with the time to convergence, as 25 stranded Flows multiplied by that time would: the stranded Flows wait for failure detection, so their cost scales with the membership timeout, while the single interleaved Flow costs one timeout regardless of page size. Summed over the three pairs, the exposed Flows waited 875.9 Flow-seconds under contiguous slices and 236.8 under interleaving, a reduction of 73% in the worst case.

**Other ranks.** In all 18 trials with a victim of rank 1, 2 or 3, no exposed Flow was still waiting after 7 s under either partition, as predicted, and the longest wait was 4.84 s. The pooled mean wait was 1.36 s under contiguous slices (410 Flows) and 1.26 s under interleaving (515 Flows). Interleaving accumulated more Flow-seconds in six of these nine pairs, 650.5 against 555.8 in total, because its exposed sets were larger, not because its Flows waited longer.

**Table 9.** Flow-seconds by victim rank. Medians of three trials; the last row sums all twelve trials of each partition.

| Dead rank | Contiguous | Interleaved |
|---|---:|---:|
| 0 | 274.7 | 70.8 |
| 1 | 48.2 | 70.0 |
| 2 | 57.3 | 81.7 |
| 3 | 66.7 | 69.8 |
| Sum over all trials | 1,431.6 | 887.3 |

Each partition had the lower Flow-seconds in six of the twelve pairs, and interleaving's total over all trials was 38% lower. We do not rest the comparison on that aggregate. The whole of the difference comes from rank 0, over the other three ranks interleaving's total was 17% higher, and the sum depends on weighting the four ranks equally, which is a choice of design and not an estimate of how often each rank fails. The result we do claim is about the worst case and needs no weighting: the range of the four rank medians was 48.2–274.7 Flow-seconds under contiguous slices and 69.8–81.7 under interleaving. Interleaving makes the cost of a death nearly independent of which executor dies, at a level close to contiguous slicing's ordinary case, and removes the one case in which a quarter of the front of the queue waits for failure detection. We read these trials as showing no detectable effect of the death on free work under either partition, with the caveat about the missing control.

**Detection time is set by the heartbeat, not the partition.** The time for all survivors to drop the victim ranged from 10.0 to 14.3 s and was bimodal. Adding the age of the victim's last heartbeat at its death gives 12.5–15.2 s in every trial: the victim is dropped a fixed time after its last heartbeat, and the kill lands at an arbitrary phase of the 3 s heartbeat. By chance the arms differed in that phase, and the median convergence was 10.4 s for contiguous and 13.5 s for interleaved trials. Measures that depend on convergence, such as when the victim's own Flows resume, therefore cannot be compared between the arms in this series.

**Owned Flows.** The victims owned 212 Flows at their deaths. Their recovery waits for membership cleanup and is the same mechanism under both partitions. Observers counted 157 repeated steps on those Flows and none on any other; because the victim's last output lines can be lost, this is a lower bound. All 120,000 Flows of the 24 trials finished at the expected version with no lock resource left.

## 7. Discussion

**Where the reduction in contention comes from.** Three mechanisms compound. Batches proportional to an executor's share stop it from attempting rows that its peers will reach first. A preferred partition makes simultaneous batches nearly disjoint. A fresh read after each batch keeps the information acted on young; the budget screening shows directly that a list an executor has already worked through wins 16% of the time and a new one 90%. The remaining 10–13% of lost claims under contiguous slices are the residue of executors reading at different moments, and the position effect shows where they fall: on the slices that have neighbours on both sides.

**Win rate is a diagnostic, not a goal.** It was highest in three situations we would not choose: twenty simultaneous claims with 100 ms checkpoint waits, one executor doing 93% of the work, and the last contiguous rank. We therefore read it together with the distribution of work and the latency of running Flows.

**Choosing a partition.** The two partitions are the same algorithm with one function changed, and they are best seen as two points on one tradeoff.

| | Contiguous | Interleaved |
|---|---|---|
| Lost claims, healthy | 12.9–13.0% of attempts | 23.8–24.2% |
| Median throughput, healthy | Reference | −1.4% to −4.0% |
| Gap between busiest and quietest | 145–165 Flows | 44–47 |
| 90 failing Flows at the front | One executor of four productive | All four productive |
| Rank 0 dies (worst case) | 22–25 Flows wait 9–16 s for convergence | One Flow waits |
| Flow-seconds after a death, range of rank medians | 48.2–274.7 | 69.8–81.7 |
| Any other rank dies | No stranded Flows | No stranded Flows |

Contiguous slices suit an operator who wants the least database work per Flow on a healthy system and whose executors are equally loaded anyway. Interleaving suits one who weighs the worst case: it bounds how badly one failure, of records or of a process, can concentrate on particular executors. The project has made interleaving the default within adaptive pick-up, and the history of that decision is part of the evidence. The adoption criterion set before the comparison was that lost claims and throughput stay within the run-to-run spread of contiguous slices. Interleaving did not meet it, and after the healthy and injected-failure series contiguous slices remained the default. What changed the decision was the death of rank 0 under contiguous slices: a quarter of the front page, the oldest work in the queue, waited for failure detection while three healthy executors with free capacity left it alone. The decision was taken on the first matched rank-0 pair, before the remaining trials had run, and those trials then confirmed the pattern in every repetition. The healthy cost, about twice the lost claims and 1.4–4.0% of median throughput, was accepted knowingly in exchange.

**What remains unsolved.** A fresh read makes a persistently failing claim immediately eligible again, and a full page of such claims stops every executor under either partition. Two additions are designed and not yet measured: exponential backoff after consecutive batches with failures and no win, which bounds the load, and local deferral of records that fail with a typed invalid-record error, which restores progress past them. Backoff alone slows the loop without ending it.

**A stable partition by key.** Preferring rows by a hash of the Flow key would make preferences independent of position, and the preference-shift count of Section 4.2 would be zero. It has costs we did not measure. Share sizes become binomial, so on a 100-row page about 29% of reads would give a share smaller than the batch and spill into the contended remainder. And a fixed mapping removes the very mechanism that moves a dead executor's rows into live preferences: its rows would wait for convergence wherever they sit in the queue.

## 8. Threats to validity

**One host, one database.** The executors, the database and unrelated work shared one eight-thread laptop-class machine. Network latency between executors and the database was absent, and CPU competition was present. Run-to-run variation in throughput was several percent. Results on a dedicated or replicated database may differ in size.

**Small samples.** Most comparisons rest on three pairs, and the budget screening on one trial per cell. We report direction, range and exceptions. Throughput differences of a few percent are not established; differences in lost claims and in work distribution are large against their ranges.

**Evolving implementation.** Table 1 spans builds, capacities (50 to 1,000 slots), polling intervals and workloads. The baseline rows and the adaptive rows were not run as one matched experiment at the final settings. The fixed-refresh control was measured on a backlog and the early adaptive rows on arrivals.

**Order and interference.** Some arms were not rotated: the fixed limit of 7 ran after the others under lighter background load, and the fresh-read runs came in a later session than the budget variants they are compared with.

**One workload shape.** All Flows were identical, with three short steps. Gap and moves count Flows, and say nothing about balance when Flows differ in cost. Four executors and pages of 100 were used throughout; the batch-to-share ratio and the boundary effects depend on both.

**Synthetic failures.** Injected failures were instant, row-specific checkout rejections, a pattern no real pool produces. Slow failures, such as lock-wait timeouts, were not tested and would pace retries differently.

**Death series.** The exposed set is an observed sample whose size differs between arms; there was no no-death control; heartbeat phase differed between arms by chance; and the victim's rank was assigned by a test adapter, not by the production ordering.

**Explanations not directly observed.** The preference-shift account of interleaving's extra lost claims, and the boundary account of the position effect, are supported by the direction and size of the effects. Neither was confirmed by tracing individual pages.

## 9. Related work

**Coordinated assignment.** Many systems avoid claim contention by agreeing on who owns what. Consumer groups in log-based messaging assign partitions to members through a group coordinator [1]; the two classical assignment strategies there, by contiguous range and by round-robin, are close relatives of our two partitions, with the difference that ours are computed independently by each executor from an unagreed view and bind nobody. Consistent hashing [2] and rendezvous hashing [3] map keys to nodes stably, with minimal remapping when membership changes; Section 7 notes why a stable mapping is a different tradeoff for a queue whose arbiter is elsewhere.

**Uncoordinated claiming.** Work stealing [4] lets idle workers take work from others and resolves races locally. Randomised load balancing with a small number of probes [5] and its use in decentralised schedulers [6] show how little shared state is needed for good balance. Our setting differs in that all work is visible to all workers in one ordered queue, and the cost to minimise is wasted transactions against a shared database. The problem resembles random access to a shared channel [7]: uncoordinated senders collide, and both a partition of the resource and backoff after collisions reduce the waste.

**Database-backed queues.** Relational databases offer row-level primitives for competing consumers, notably `SELECT … FOR UPDATE SKIP LOCKED`, which lets a reader pass over rows locked by others. That removes contention while a claim's transaction is open. In our system ownership outlives the claiming transaction and is recorded in a separate lock resource, so discovery reads take no locks and the technique does not apply directly. Claiming without locks and validating at commit is a form of optimistic concurrency control [8].

**Leases and fencing.** Ownership that survives its holder's failure is commonly built on leases [9], and stale holders are excluded by fencing each write with a token, as in lock services [10]. Flower Cluster relies on both; this paper leaves them unchanged and studies only the policy above them.

## 10. Conclusion

Letting a database arbitrate every claim makes a workflow cluster simple to reason about, and it need not be wasteful. With batches sized to an executor's share of the page, a preferred partition, bounded concurrency and a fresh read after every batch, four uncoordinated executors won 87–90% of their claims where fixed limits won 40–55%, with about a tenth of the lost claims and without making running work wait for connections. The partition is a real choice. Contiguous slices minimise contention. Interleaved positions accept about twice the lost claims and a few percent of throughput, and in return divide work evenly and keep one failure, whether of records at the front of the queue or of the first-ranked process, from concentrating on particular executors. A short counting argument predicts the direction of each difference and, for the rows stranded by a death, their number: 25 in the worst case under contiguous slices, where we observed 22, 25 and 25, and one under interleaving, where we observed one in every trial.

Three things would strengthen these results: a matched baseline at the final settings, repetition on separate hosts with more executors and heterogeneous Flows, and measurements of backoff and invalid-record deferral, which the fresh-read rule makes necessary.

## References

[1] J. Kreps, N. Narkhede and J. Rao. Kafka: a distributed messaging system for log processing. *NetDB*, 2011.

[2] D. Karger, E. Lehman, T. Leighton, R. Panigrahy, M. Levine and D. Lewin. Consistent hashing and random trees: distributed caching protocols for relieving hot spots on the World Wide Web. *STOC*, 1997.

[3] D. G. Thaler and C. V. Ravishankar. Using name-based mappings to increase hit rates. *IEEE/ACM Transactions on Networking* 6(1), 1998.

[4] R. D. Blumofe and C. E. Leiserson. Scheduling multithreaded computations by work stealing. *Journal of the ACM* 46(5), 1999.

[5] M. Mitzenmacher. The power of two choices in randomized load balancing. *IEEE Transactions on Parallel and Distributed Systems* 12(10), 2001.

[6] K. Ousterhout, P. Wendell, M. Zaharia and I. Stoica. Sparrow: distributed, low latency scheduling. *SOSP*, 2013.

[7] R. M. Metcalfe and D. R. Boggs. Ethernet: distributed packet switching for local computer networks. *Communications of the ACM* 19(7), 1976.

[8] H. T. Kung and J. T. Robinson. On optimistic methods for concurrency control. *ACM Transactions on Database Systems* 6(2), 1981.

[9] C. Gray and D. Cheriton. Leases: an efficient fault-tolerant mechanism for distributed file cache consistency. *SOSP*, 1989.

[10] M. Burrows. The Chubby lock service for loosely-coupled distributed systems. *OSDI*, 2006.

## Appendix A. Healthy trials, series S8

B is the backlog and A the arrivals workload; the digit is the pair; C and I are contiguous and interleaved. Executor columns are wins out of 5,000.

| Run | bench-0 | bench-1 | bench-2 | bench-3 | Gap | Moves | Lost claims | Lost, % of attempts | Transitions/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| B1C | 1,221 | 1,178 | 1,258 | 1,343 | 165 | 101 | 739 | 12.88 | 377.0 |
| B1I | 1,246 | 1,260 | 1,272 | 1,222 | 50 | 32 | 1,565 | 23.84 | 351.5 |
| B2C | 1,254 | 1,147 | 1,230 | 1,369 | 222 | 123 | 836 | 14.32 | 356.3 |
| B2I | 1,225 | 1,269 | 1,240 | 1,266 | 44 | 35 | 1,603 | 24.27 | 365.1 |
| B3C | 1,229 | 1,218 | 1,258 | 1,295 | 77 | 53 | 475 | 8.68 | 370.8 |
| B3I | 1,244 | 1,232 | 1,267 | 1,257 | 35 | 24 | 1,450 | 22.48 | 355.8 |
| A1C | 1,222 | 1,213 | 1,210 | 1,355 | 145 | 105 | 988 | 16.50 | 299.6 |
| A1I | 1,217 | 1,225 | 1,269 | 1,289 | 72 | 58 | 1,640 | 24.70 | 297.7 |
| A2C | 1,238 | 1,174 | 1,246 | 1,342 | 168 | 92 | 745 | 12.97 | 309.9 |
| A2I | 1,225 | 1,272 | 1,247 | 1,256 | 47 | 28 | 1,490 | 22.95 | 307.0 |
| A3C | 1,211 | 1,220 | 1,243 | 1,326 | 115 | 76 | 712 | 12.46 | 306.6 |
| A3I | 1,252 | 1,240 | 1,237 | 1,271 | 34 | 23 | 1,592 | 24.15 | 302.4 |

Claim outcomes pooled over the three trials of each arm:

| Load | Partition | Attempts | Won | Taken by another | No longer runnable | Attempts on the remainder |
|---|---|---:|---:|---:|---:|---:|
| Backlog | Contiguous | 17,050 | 15,000 | 1,676 | 374 | 4 |
| Backlog | Interleaved | 19,619 | 15,000 | 3,868 | 750 | 7 |
| Arrivals | Contiguous | 17,445 | 15,000 | 2,050 | 395 | 6 |
| Arrivals | Interleaved | 19,723 | 15,000 | 3,886 | 836 | 14 |

## Appendix B. Injected-failure trials, series S9

F targets 50 Flows and N targets 90. Executor columns are healthy starts during the 30 s of injection. Recovery is the time from the end of injection to the last targeted Flow finishing.

| Run | bench-0 | bench-1 | bench-2 | bench-3 | Failed attempts | Healthy Transitions/s | Recovery, s |
|---|---:|---:|---:|---:|---:|---:|---:|
| F1C | 0 | 0 | 1,709 | 1,781 | 99,590 | 348.0 | 2.11 |
| F1I | 935 | 977 | 922 | 918 | 4,834 | 373.9 | 2.01 |
| F2C | 0 | 1 | 1,736 | 1,887 | 105,225 | 361.1 | 1.72 |
| F2I | 900 | 888 | 860 | 909 | 4,471 | 353.9 | 2.14 |
| F3C | 0 | 0 | 1,742 | 1,767 | 98,164 | 349.9 | 2.04 |
| F3I | 872 | 917 | 920 | 916 | 4,464 | 359.8 | 1.90 |
| N1C | 0 | 0 | 0 | 3,002 | 249,258 | 299.3 | 2.65 |
| N1I | 752 | 778 | 1,013 | 1,025 | 36,280 | 356.0 | 2.70 |
| N2C | 0 | 0 | 0 | 2,989 | 243,254 | 298.3 | 1.83 |
| N2I | 729 | 716 | 1,045 | 1,021 | 36,048 | 350.0 | 1.95 |
| N3C | 0 | 0 | 0 | 3,064 | 264,568 | 305.7 | 2.64 |
| N3I | 740 | 738 | 1,071 | 1,052 | 35,874 | 358.9 | 1.76 |

## Appendix C. Executor-death trials, series S10

The run name gives the pass, the dead rank and the partition: 20I is the second pass, rank 0 killed, interleaved. Rows are in launch order. Heartbeat age is the age of the victim's last successful heartbeat at its death. Converged is when the last survivor's snapshot dropped the victim. Times are seconds after the confirmed death.

| Run | Exposed Flows | Flow-seconds | Longest wait | Waiting at 1 s | at 3 s | at 7 s | Heartbeat age | Converged | Owned by victim | Repeated steps |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 10C | 28 | 234.6 | 11.71 | 22 | 22 | 22 | 2.24 | 11.19 | 13 | 10 |
| 10I | 62 | 69.4 | 10.59 | 22 | 2 | 1 | 2.81 | 10.26 | 9 | 9 |
| 11I | 37 | 40.6 | 2.44 | 16 | 0 | 0 | 0.13 | 14.00 | 6 | 4 |
| 11C | 34 | 42.1 | 2.68 | 24 | 0 | 0 | 0.26 | 14.11 | 10 | 8 |
| 12C | 59 | 72.5 | 3.00 | 37 | 1 | 0 | 2.69 | 10.43 | 12 | 11 |
| 12I | 66 | 81.7 | 4.04 | 33 | 3 | 0 | 0.32 | 14.03 | 12 | 12 |
| 13I | 63 | 72.0 | 3.65 | 33 | 1 | 0 | 0.08 | 13.97 | 8 | 6 |
| 13C | 45 | 53.2 | 1.79 | 31 | 0 | 0 | 2.68 | 10.58 | 15 | 10 |
| 21C | 40 | 56.0 | 2.48 | 30 | 0 | 0 | 2.89 | 10.20 | 8 | 3 |
| 21I | 71 | 92.8 | 4.25 | 37 | 5 | 0 | 0.25 | 13.81 | 6 | 5 |
| 22I | 67 | 75.9 | 2.80 | 30 | 0 | 0 | 2.68 | 12.53 | 8 | 3 |
| 22C | 41 | 57.3 | 1.99 | 36 | 0 | 0 | 2.95 | 10.20 | 8 | 8 |
| 23C | 50 | 66.7 | 2.40 | 33 | 0 | 0 | 2.87 | 10.24 | 6 | 6 |
| 23I | 45 | 62.4 | 4.10 | 31 | 2 | 0 | 1.22 | 12.17 | 11 | 5 |
| 20I | 38 | 70.8 | 9.64 | 32 | 2 | 1 | 2.52 | 10.00 | 10 | 10 |
| 20C | 30 | 274.7 | 14.30 | 25 | 25 | 25 | 2.72 | 10.24 | 7 | 5 |
| 32C | 35 | 56.9 | 2.89 | 30 | 0 | 0 | 2.84 | 10.41 | 10 | 6 |
| 32I | 65 | 85.2 | 3.64 | 36 | 3 | 0 | 0.23 | 13.90 | 9 | 9 |
| 33I | 47 | 69.8 | 3.21 | 35 | 2 | 0 | 2.89 | 10.14 | 3 | 2 |
| 33C | 74 | 102.9 | 2.85 | 58 | 0 | 0 | 2.71 | 10.32 | 6 | 6 |
| 30C | 29 | 366.6 | 16.45 | 25 | 25 | 25 | 0.05 | 14.30 | 9 | 4 |
| 30I | 58 | 96.6 | 12.08 | 38 | 5 | 1 | 1.00 | 13.39 | 5 | 3 |
| 31I | 54 | 70.0 | 4.84 | 31 | 4 | 0 | 0.81 | 13.55 | 11 | 9 |
| 31C | 32 | 48.2 | 2.84 | 25 | 0 | 0 | 1.94 | 11.59 | 10 | 3 |

Two smoke trials are excluded. The first exhausted MariaDB's default limit of 151 connections; the limit was raised to 512 for the repeat and for the measured series, with application pool sizes unchanged.

## Appendix D. Reproduction

The partition comparison (S8, S9) was run at flower-cluster revision `dbe65bb` and the death series (S10) at `07b411e`. Both select the partition through a package-private benchmark hook; the released default was contiguous at those revisions.

```
FLOWER_BENCHMARK_PARTITION = contiguous | interleaved
FLOWER_BENCHMARK_DEAD_RANK = 0 | 1 | 2 | 3          (S10 only)
FLOWER_BENCHMARK_FLOWS = 5000      FLOWER_BENCHMARK_KILL_AFTER = 1000
FLOWER_BENCHMARK_EXECUTORS = 4     FLOWER_BENCHMARK_CAPACITY = 200
FLOWER_BENCHMARK_POOL = 20         FLOWER_BENCHMARK_PAGE = 100
FLOWER_BENCHMARK_SHUFFLE = 1       FLOWER_BENCHMARK_POLL_MILLIS = 1000
FLOWER_BENCHMARK_ACQUISITION_CONCURRENCY = 5
FLOWER_BENCHMARK_ADAPTIVE_OFFSET = -0.5
```

Use an isolated database: the harness recreates its tables.

Supporting material in this repository:

- [Pick-up tuning record](pickup-tuning.md): settings and raw tables for series S1–S7.
- [REL-01 design record](rel-01-design.md): the partition design, the overlap model and the original adoption criterion.
- [Benchmark reference](benchmark.md): the harnesses, their settings and their reports.
- The policy: [`ClusterExecutor`](../src/main/java/com/flower/cluster/ClusterExecutor.java), [`PickUpPeers`](../src/main/java/com/flower/cluster/PickUpPeers.java) and [`PickUpPartition`](../src/main/java/com/flower/cluster/PickUpPartition.java).
- The harnesses: [`ClusterBenchmarkIT`](../src/test/java/com/flower/cluster/ClusterBenchmarkIT.java), [`ExecutorDeathBenchmarkIT`](../src/test/java/com/flower/cluster/ExecutorDeathBenchmarkIT.java) and [`DeathMetrics`](../src/test/java/com/flower/cluster/DeathMetrics.java).

The raw per-run output was written under the build directory and is not part of the repository. The appendices above reproduce the per-trial figures the paper relies on.
