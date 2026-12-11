---
id: tail-latency-drop-benchmarks
description: Measure store, visibility, and read tail latency, including payload destruction and allocator effects
status: done
priority: 2
type: task
assignee: bench-lane
created_at: 2026-12-11T16:51:04.947912827Z
updated_at: 2026-12-11T17:47:49.298940776Z
done_at: 2026-12-11T17:47:49.298940776Z
---
Use a custom recording harness rather than aggregate benchmark iteration times. Preallocate sample buffers and report p50/p99/p99.9/p99.99/max with sample counts and repeated rounds.

Separate store invocation latency from store-to-visible latency. Include cached hits, cache refreshes, uncached reads, large heap-backed payloads, and nontrivial Drop. Keep payload construction outside the operation timing, then add an end-to-end variant that includes Arc allocation for arc-swap and aggregator allocation for mw-rcu. Architecturally plausible drop locality is not a measured advantage until this lands.
2026-12-12: Landed dense and tail suites. Dense uses 4 writers x 4096 stores for submission and one writer for an unsupersedable final marker. Tail compares mw-rcu and arc-swap, waits for publication epoch changes before cached refreshes, reports clock floor and nearest-rank percentiles, and verifies live=0 after teardown. Both suites completed bounded runtime smoke runs. Representative results and timing caveats are in README.