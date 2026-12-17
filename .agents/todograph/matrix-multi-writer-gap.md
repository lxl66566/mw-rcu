---
id: matrix-multi-writer-gap
description: Multi-writer matrix rows (8w x 8r) trail arc-swap-cache; isolate aggregator publication cost from reader fast path
status: done
priority: 2
type: task
tags: [perf, bench]
created_at: 2026-12-11T13:14:26.434831418Z
updated_at: 2026-12-16T05:44:43.01986752Z
done_at: 2026-12-16T05:44:43.01986752Z
---
Current state: cached reader path is level with arc-swap-cache in single-writer rows (1w x 8r: 18.9 vs 10.3 Gelem/s) and 8w x 32r, but 8w x 8r measured 9.35 vs 13.47 Gelem/s while 32w x 32r is level again. Raising auto_reclaim_threshold from 4 to 64/512 did not move 8w x 8r, so membarrier frequency alone does not explain it.

Next slice: profile the 8w x 8r round with perf to separate aggregator-side Arc allocation / publication cost from reader scheduling, and re-run the threshold experiment with a fixed reader set.
2026-12-11: Aggregator passes now coalesce all drained writer values into one final publication, replacing the intermediate batch Vec with Option<T>. Six paired 8w x 8r samples gave 12.45 before vs 12.83 Gelem/s after, with run-to-run variance exceeding the difference; later 4w x 8r, 8w x 8r, and 32w x 32r spot checks were mixed. The change strictly reduces allocations and versions, but the residual matrix gap is not proven solved.

Next slice: use a dense multi-writer visibility benchmark to make same-pass coalescing frequent, then A/B publication cost separately from the sparse read-heavy matrix. Bound lock acquisition with timeout so an occupied machine lock cannot leave a benchmark command waiting silently.Implemented and tested same-pass publication coalescing; throughput improvement is within noise. Residual multi-writer analysis remains open.
Dense-write benchmark requirements: distinguish asynchronous store submission throughput from end-to-end visible batch throughput. Record aggregator publication count and reader refresh/miss count separately. Coalescing removes intermediate Arc allocations and versions but still performs every ring pop and superseded T::drop, so do not equate one published version with O(1) total batch work. A stalled aggregator can turn dense writes into ring backpressure.
Aggregator drain now uses one rtrb read chunk per writer per pass. This replaces one atomic head publication per element with one per chunk and bounds a pass even if a producer keeps its ring nonempty. The wrapped-chunk unit test and all existing lifecycle/FIFO tests pass. Registry handoff was reviewed but deferred: uncontended registry locking is orders of magnitude too cheap to explain the sparse matrix gap. Timed A/B is pending because the exclusive machine lock remained occupied until the bounded acquisition timeout.
Dense measurements now show a large asynchronous submission advantage (4 writers: about 17 us vs 1.0 ms per 16384-store round) and single-writer burst-to-final visibility around 14-15 us vs 119-120 us for arc-swap. Publication progress confirms heavy coalescing. Tail measurements show the expected tradeoff: mw-rcu visibility p50 about 2.55 us and p99.9 about 6.13 us, versus arc-swap around 50/51 ns; no general mw-rcu tail-latency advantage is claimed. Direct chunk A/B remains unmeasured because a later exclusive-lock acquisition timed out.Dense and tail benchmarks landed and ran successfully. Sparse 8w x 8r residual remains open; registry locking ruled out as a material cause, chunk A/B still pending.
2026-12-16: Re-measured on the 32-thread host under the exclusive machine lock: `matrix/mw-rcu/w8r8` 6.92 Gelem/s vs `matrix/arc-swap-cache/w8r8` 6.76 Gelem/s, so the previously reported gap is not reproducible in the current tree. Closing this todo; writer hot-path cache-line separation is tracked by the cache-line padding change.