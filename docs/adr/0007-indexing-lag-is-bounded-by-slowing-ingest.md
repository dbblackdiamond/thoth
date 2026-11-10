---
status: accepted
---
# Indexing lag is bounded by slowing ingest

Ingest used to run as fast as the canonical log could commit, while the derived state (Segment builds and visibility) caught up at its own pace. At 10M documents the derived state falls minutes behind, and the backlog grows with N, so a 100M run cannot settle in any bounded time. The ingest contract therefore changes: a Shard ingests at full speed while its derived state keeps up, and when it does not, its client appends slow down to the rate the derived state keeps.

The signal is the Shard's Indexing lag, in time, not Seqs: now minus the commit time of the oldest committed Seq that the Segments do not cover (`segment_coverage`) or visibility has not applied (`visibility_seq`), or of the oldest Delete job submitted and not completed. These are what search freshness and a settle wait for. The writer samples `(first Seq, commit time)` of its group commits at most once per `log.maintenance_interval`, trimmed below the frontier, so the lag is overstated by at most one tick.

The switch has hysteresis. Above `search.freshness_target` (30 s) the Shard is throttled; below `search.freshness_resume` (10 s, new) it runs free again. The writer re-decides after each group and on every maintenance tick, so a throttled Shard is released even when its ingest has stopped.

Throttling is a rate limit, not a pause. A throttled Shard admits its Batches through a token bucket in Seqs (a Batch of n mutations takes n + 2) refilled at a fraction of its derive rate: the advance of `min(segment_coverage, visibility_seq)` from the newest advance at least 10 s before its newest one to that newest one. Measuring between advances rather than up to now keeps a Segment build in progress from reading as a slower rate. The fraction is staged. It starts at 90%; after each 10 s window in which the backlog in Seqs (committed Seq minus the Seq before the lag's oldest) did not shrink it steps down by 10 points, to a floor of 20% (50% until 2026-11-10, when the owner also raised `freshness_target` to 120 s and `freshness_resume` to 40 s: at 50% the 10M soaks on plexsrv ran a median lag of 71-84 s, max ~230 s, at the floor two thirds of the time), which covers a derive rate that drops while throttled (merges, competing reads) or was overestimated. The step-down reads the backlog, not the lag: right after engagement the lag keeps rising while the frontier derives the Seqs committed at full speed, even though the backlog already shrinks; on the lag, the first 10M soak stepped to the floor within 40 s of every engagement and ingested at half the baseline's speed. The next throttle after a release starts again at 90%. The stages are constants, not config.

Delete jobs used to resolve only once the visibility worker found the log all consumed, so under steady ingest they piled up and resolved after ingest stopped (the first 10M soak: 382 of 1997 jobs completed during ingest, the rest in 118 s after it, while the lag was already down to a few seconds). Counting them in the lag needs them to resolve under ingest, so the worker now resolves a pending job between apply steps, once the last job record it appended is applied, and does not wait `visibility.apply_interval` while a job is pending and not waiting for the Segments.

The throttle waits in the client append path before the Engine-wide ingest byte and backlog budgets (L10) are taken, so a throttled Shard holds nothing the other Shards need. The engine's own Batches (Delete job records from the visibility worker) are never throttled: the lag waits on that worker, and throttling it could only deadlock.

A Shard is tracked only while a Deriver is attached to it. Without one nothing is ever covered, and a rate of zero would stop ingest for good; tests and tools that ingest without a Deriver therefore run unthrottled, and need no switch to turn the throttle off. Likewise a Shard whose frontier has not advanced twice has no measured derive rate and is not throttled.

`log.seal_age` drops from 10 s to 5 s. Segments build only from sealed Packs, so the lag cannot fall below `seal_age` plus one Segment build; at 10 s the resume point would be out of reach. Validation now requires `seal_age < freshness_resume < freshness_target`.

## Consequences

- ADR-0001's gate has no throughput criterion, so slower ingest under lag is within it; settle time after ingest ends should drop to about `freshness_target` by construction.
- This is separate from the PK directory's write stall (ADR-0004), a fail-stop last-resort valve the gate asserts never fires. The throttle is expected to fire whenever the derived state cannot keep up, and is reported apart from it: `thoth_ingest_lag_seconds`, `thoth_ingest_throttled`, `thoth_ingest_throttle_factor` (per `shard`) and `thoth_ingest_throttled_millis_total`.
- A Deriver that stops publishing leaves the Shard admitting 20% of its last measured rate: the throttle bounds lag only while the derived state makes progress.
