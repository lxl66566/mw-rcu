---
id: post-upgrade-perf-retest
description: Retest mw-rcu performance after dependency upgrades and parked-only store wakeup
status: done
priority: 2
type: task
tags: [perf]
created_at: 2026-12-15T09:42:05.289688391Z
updated_at: 2026-12-15T09:42:05.292302433Z
done_at: 2026-12-15T09:42:05.292302433Z
---
Current state: dependencies upgraded to swmr-cell 0.4, lfrlock 0.4, and smr-swap 0.11; store wakeup now fires only when the aggregator announced parking.

Results on 32-thread x86_64 with frequency scaling 1492-5386 MHz and background host load, bounded runs under exclusive /tmp/myflock.lock:
- mw_rcu suite: read/mw-rcu 4 ns, read/mw-rcu-uncached 4 ns, read/arc-swap-cache 3 ns, read/smr-swap-accelerated 3 ns, read/arc-swap-load 5 ns, write/mw-rcu-store 9 ns, write/mw-rcu-visibility 2.467 us, mixed/mw-rcu-store-and-read 11 ns.
- dense: store-submit/w4 mw-rcu 14.6 us vs arc-swap 1.031 ms; final-visible/w1 load 9.176 us vs 110.9 us; cached 9.228 us vs 120.9 us.
- tail p50/p99.9: mw-rcu store-invocation 30/101 ns, store-to-visible 2975/6422 ns, cached-refresh 20/111 ns, cached-hit 20/30 ns, uncached-read 20/30 ns; arc-swap store-to-visible 50/61 ns; all payload counters live=0.
- Unparking on every store had regressed dense submit to 128 us and final-visible to 24.7 us through park-token contention; gating on parked restored 14.6 us and 9.2 us.
Machine frequency scaling and background jobs make absolute wall times noisy; relative dense numbers and live=0 accounting are the reliable signals. Matrix was compile-checked but not fully re-timed in this run.