---
id: docs-concurrency-claims
description: Align wait-free and non-blocking claims with cached-hit fast path, pin retry loop, and ring-full backpressure
status: done
priority: 3
type: task
tags: [docs]
created_at: 2026-12-15T08:31:12.958599958Z
updated_at: 2026-12-15T09:01:43.060394868Z
done_at: 2026-12-15T09:01:43.060394868Z
---
Current state: README, Cargo description, and crate docs say wait-free reads and non-blocking writes. `Writer::store` spins and yields while the ring is full, and `Reader::pin` refreshes through swmr-cell's pin loop, which retries if a version was reclaimed between version load and pin validation. Only the cached hit path (version load plus dereference) has no retry loop.

Next slice: clarify the progress guarantees per path in README and crate docs (cached hit vs refresh, uncached pin, store submission vs full-ring backpressure) without changing API names.

2026-12-15: README, Cargo description, crate docs, and the mw-rcu skill now state progress per path. A cached `Reader::pin` hit (publication version unchanged) is wait-free: one atomic load plus a dereference. Cache refresh and first `UncachedReader::pin` run swmr-cell's read-preferred pin loop, which can retry if a concurrent publication reclaimed the observed version before validation; nested pins and guard clones reuse the active pin. `Writer::store` is a bounded SPSC enqueue while the ring has space and spins with yield on a full ring until the aggregator drains a slot or shutdown returns the value. API names unchanged.
