---
id: tail-payload-counters
description: Per-fixture payload creation/drop accounting for benches/tail.rs without perturbing timed operations
status: open
priority: 3
type: task
tags: [bench]
created_at: 2026-12-15T09:01:43.060394868Z
updated_at: 2026-12-15T09:01:43.060394868Z
---
Current state: `benches/tail.rs` tracks payload creation and destruction through process-global `PAYLOADS_CREATED`/`PAYLOADS_DROPPED` atomics reset in `TailState::new` and printed after fixture teardown. The tourbillon harness runs one fixture at a time, so counts currently do not overlap; a lingering payload from a previous fixture would cross-contaminate the next fixture's reset counters.

Next slice: move accounting to fixture-owned state only if it adds no reference-count operation or indirection to `Payload::new`/`Drop`, since payload drops land inside measured intervals (arc-swap `store` and mw-rcu aggregator/visibility work). An `Arc<Counters>` field adds refcount updates, and a leaked `&'static Counters` still changes `Payload` layout and adds a load on drop; either needs a measured comparison before landing. Current global atomics are left unchanged.
