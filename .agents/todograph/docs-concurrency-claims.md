---
id: docs-concurrency-claims
description: Align wait-free and non-blocking claims with cached-hit fast path, pin retry loop, and ring-full backpressure
status: open
priority: 3
type: task
tags: [docs]
created_at: 2026-12-15T08:31:12.958599958Z
updated_at: 2026-12-15T08:31:12.958599958Z
---
Current state: README, Cargo description, and crate docs say wait-free reads and non-blocking writes. `Writer::store` spins and yields while the ring is full, and `Reader::pin` refreshes through swmr-cell's pin loop, which retries if a version was reclaimed between version load and pin validation. Only the cached hit path (version load plus dereference) has no retry loop.

Next slice: clarify the progress guarantees per path in README and crate docs (cached hit vs refresh, uncached pin, store submission vs full-ring backpressure) without changing API names.