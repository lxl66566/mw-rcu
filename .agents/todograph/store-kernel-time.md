---
id: store-kernel-time
description: "Investigate kernel 32% note on write/mw-rcu-store: whether yield_now backpressure or aggregator nanosleep dominates, and whether a spin-only store is cheaper"
status: open
priority: 2
type: task
tags: [perf]
created_at: 2026-12-11T09:47:23.91718885Z
updated_at: 2026-12-11T11:01:33.768227621Z
---

**Investigated (2026-12-11, after the adaptive tick landed).** Measured on `write/mw-rcu-store` (release, solo, `--no-ab`, 32-core box):

- Per-thread `/proc` sampling: all kernel time accrues on the **aggregator thread** (stime ≈ 1.4 s per 3 s wall); the storing thread is pure user mode.
- `strace -c -f` over the bench: `membarrier` 20093 calls = 89.6% of syscall time; `clock_nanosleep` 46 calls (3.7%); `sched_yield` 86 calls (0.4%).

Conclusion: neither suspected source dominates. `yield_now` backpressure is negligible because the ring essentially never fills in this bench (store = 9 ns/iter), and the adaptive tick keeps the aggregator from sleeping while work arrives, so nanosleeps are rare under load. The `kernel ~32-41%` note is dominated by `sys_membarrier` inside swmr-cell's garbage collection (`auto_reclaim_threshold = 4` triggers a collect, and its asymmetric heavy barrier, every few publications on the aggregator thread). A spin-only store would not change this: the cost is aggregator-side GC, not store-path syscalls.

Possible mitigation (not applied, needs a policy call): raise or make configurable the `auto_reclaim_threshold` used in `MwRcuBuilder::build` (fewer collects, fewer membarriers; costs retaining more retired versions).
