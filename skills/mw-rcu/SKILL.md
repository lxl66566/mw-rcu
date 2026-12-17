---
name: mw-rcu
description: Use when integrating or configuring the mw-rcu crate, selecting cached or uncached readers, waiting for published snapshots, or reviewing its update and shutdown semantics.
---

# Use mw-rcu

`mw-rcu` publishes whole snapshots from multiple writers to many readers. Writes enter per-writer SPSC rings, and a background aggregator coalesces queued values into later publications. Cached `Reader::pin` hits are wait-free; cache refreshes and first `UncachedReader::pin` calls use `swmr-cell`'s pin loop, which can retry under concurrent publication, and a full writer ring blocks `store` with spin and yield. Visibility is eventual.

## Check the workload fit

Use this crate when readers want the latest snapshot and the application tolerates skipped intermediate updates and unbounded visibility latency. Typical readers poll a shared configuration, routing table, or other immutable snapshot.

Choose another primitive when every store must be observed, a store must be visible before it returns, visibility needs a deadline, or writers need a total order.

`T` must implement `Send + Sync + 'static`. Store a new whole value for each update.

## Construct the container

Install the crate with `cargo add mw-rcu`, then create it with an initial snapshot:

```rust
use mw_rcu::MwRcu;

let rcu = MwRcu::new(0u64);
let mut writer = rcu.writer();
let mut reader = rcu.reader();

writer.store(42).unwrap();
```

`store` returns after enqueueing the value. It does not wait for publication.

Use the builder to tune the per-writer ring and idle polling interval:

```rust
use std::time::Duration;
use mw_rcu::MwRcu;

let rcu = MwRcu::builder()
    .capacity(1024)
    .idle_tick(Duration::from_micros(10))
    .build(0u64);
```

The defaults are 512 values per writer and a 50 µs idle tick. Both settings reject zero. Each writer allocates approximately `capacity × size_of::<T>()` when `writer()` is called. A full ring makes `store` spin and yield until space is available. Increase capacity to 8192 or more for dense store bursts. A shorter idle tick usually lowers latency after an idle period and increases wake-ups and CPU use. Continuous work bypasses the idle sleep.

For large `T`, store `Arc<P>` or `Box<P>` so the rings contain pointers. Creating a writer allocates its ring, so create handles during worker setup and reuse them.

## Manage handles

Create one `Writer` per writer thread and one reader handle per reader thread. A writer can move between threads but cannot be shared concurrently. Handles belong in worker state rather than per-operation loops. Creating a reader handle registers a slot in `swmr-cell`; dead slots are pruned on later reader registration and by aggregator collection on publication or an idle pass woken by the handle drop, so creating and dropping handles in loops retains slots until then.

| Handle | Read call | Retention and use |
| --- | --- | --- |
| `Reader<T>` | `reader.pin()` requires `&mut self` | Caches the latest observed `Arc<T>` for the fastest repeated reads. The guard borrows the reader, so clone the guard when another reference is needed. |
| `UncachedReader<T>` | `reader.pin()` requires `&self` | Pins on every read and supports nested pins. It retains no snapshot after all guards drop. |

A cached reader retains its last snapshot until its next read, `release()`, or drop. Call `release()` when an idle cached reader should free that reference promptly. An uncached guard protects its version and delays reclamation of later retired versions, so keep guards short when publication history would otherwise accumulate.

Both reader types expose `version()`. Versions count aggregator publications, and one publication can coalesce many stores. Use versions for coarse progress checks only.

## Wait for a publication

Poll the snapshot value and apply an application-level deadline. An immediate read can still return the initial or an earlier value.

```rust
use std::{thread, time::{Duration, Instant}};
use mw_rcu::MwRcu;

let rcu = MwRcu::new(0u64);
let mut writer = rcu.writer();
let mut reader = rcu.reader();
writer.store(42).unwrap();

let deadline = Instant::now() + Duration::from_secs(1);
loop {
    if *reader.pin() == 42 {
        break;
    }
    assert!(Instant::now() < deadline, "snapshot was not published");
    thread::sleep(Duration::from_micros(50));
}
```

The aggregator can coalesce values within one writer ring and across rings. Per-writer FIFO holds for the subsequence that readers actually observe. Readers can miss intermediate values, and snapshots from different writers have no total order. Scheduler delays, backpressure, and reclamation can extend visibility latency without a fixed upper bound.

## Shut down cleanly

Drop all writers, or join the threads that own them, before dropping `MwRcu`. A store racing container destruction can return `Ok` and still miss the aggregator's final drain. Once destruction has been observed by a writer, `store` returns `Err(value)` and gives ownership back. Readers and existing guards can outlive the container.

Queued and superseded values are dropped on the aggregator thread. Published snapshots are dropped by whichever thread releases their last `Arc` reference, including a reader. Ensure `T::drop` does not panic on the aggregator thread because that terminates publication.

Cache refreshes and uncached reads use Linux `membarrier` where supported. Other platforms use a `SeqCst` fence. See the repository README for benchmark workloads and measurements.

## Review checklist

- The application accepts eventual visibility, coalescing, and observable per-writer FIFO only.
- Progress assumptions match the cached hit, pin refresh, and full-ring backpressure paths.
- Writer and reader handles are created once per worker and reused.
- Tests and application code poll values with deadlines instead of assuming immediate visibility.
- Large snapshots use pointer-sized values, and reader retention matches the workload.
- Writers stop before the container drops, and `T::drop` cannot panic on the aggregator thread.
