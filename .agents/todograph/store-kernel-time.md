---
id: store-kernel-time
description: "Investigate kernel 32% note on write/mw-rcu-store: whether yield_now backpressure or aggregator nanosleep dominates, and whether a spin-only store is cheaper"
status: done
priority: 2
type: task
tags: [perf]
created_at: 2026-12-11T09:47:23.91718885Z
updated_at: 2026-12-15T09:04:21.272407791Z
done_at: 2026-12-15T09:04:21.272407791Z
---

**Investigated (2026-12-11, after the adaptive tick landed).** Measured on `write/mw-rcu-store` (release, solo, `--no-ab`, 32-core box):

- Per-thread `/proc` sampling: all kernel time accrues on the **aggregator thread** (stime ≈ 1.4 s per 3 s wall); the storing thread is pure user mode.
- `strace -c -f` over the bench: `membarrier` 20093 calls = 89.6% of syscall time; `clock_nanosleep` 46 calls (3.7%); `sched_yield` 86 calls (0.4%).

Conclusion: neither suspected source dominates. `yield_now` backpressure is negligible because the ring essentially never fills in this bench (store = 9 ns/iter), and the adaptive tick keeps the aggregator from sleeping while work arrives, so nanosleeps are rare under load. The `kernel ~32-41%` note is dominated by `sys_membarrier` inside swmr-cell's garbage collection (`auto_reclaim_threshold = 4` triggers a collect, and its asymmetric heavy barrier, every few publications on the aggregator thread). A spin-only store would not change this: the cost is aggregator-side GC, not store-path syscalls.

Possible mitigation (not applied, needs a policy call): raise or make configurable the `auto_reclaim_threshold` used in `MwRcuBuilder::build` (fewer collects, fewer membarriers; costs retaining more retired versions).

**Implemented (2026-12-15).** Added `MwRcuBuilder::auto_reclaim_threshold(NonZeroUsize)`; the default stays 4. Bounded sweep with `cargo bench --bench mw_rcu -- write/mw-rcu` (`--no-ab --no-resume --max-time 3s`, tourbillon wall timer, 16+ samples, kernels: threshold 4 -> 16 -> 64 -> 256): `write/mw-rcu-store` mean 9.3 ns (kernel 67.5%) -> 7.7 ns (27.2%) -> 23.7 ns (3.8%) -> 10.4 ns (4.8%); `write/mw-rcu-visibility` mean 2.49 us (kernel 6.5%) -> 3.12 us (1.2%) -> 3.34 us (0%) -> 3.30 us (0%). A prior 5 s run showed the same kernel-share drop but a 17.6 ns store mean at threshold 16, so wall times are noise-dominated by CPU frequency scaling (1492-5386 MHz warned) and background load; the consistent result is that raising the threshold removes the aggregator's `membarrier` kernel share without a demonstrated throughput or visibility gain, at the cost of retaining up to `threshold` snapshots. Default remains 4; large-snapshot workloads can keep it low and small-snapshot high-publication workloads can raise it via the builder.
