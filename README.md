# mw-rcu

Multi-writer RCU container: wait-free cached reads, asynchronous writes with full-ring backpressure, eventual visibility. It suits workloads that poll the latest whole snapshot and tolerate intermediate updates being skipped.

Each writer owns an SPSC ring. A background aggregator drains all rings, coalesces each pass into one snapshot, and publishes it through `swmr-cell`.

> **Drop or quiesce all writers before dropping `MwRcu`.** A store racing `MwRcu::drop` can return `Ok` and still be lost.

## Usage

```rust
use std::{thread, time::{Duration, Instant}};
use mw_rcu::MwRcu;

let rcu = MwRcu::new(0u64);
let mut writer = rcu.writer();
let mut reader = rcu.reader();

writer.store(42).unwrap(); // Returns before the value is visible.

let deadline = Instant::now() + Duration::from_secs(1);
loop {
    if *reader.pin() == 42 {
        break;
    }
    assert!(Instant::now() < deadline, "store never became visible");
    thread::sleep(Duration::from_micros(50));
}
```

Create and reuse one `Writer` per writer thread and one `Reader` per reader thread. Poll the value when waiting for a store; `version()` counts publications and cannot identify an individual store.

## Semantics

### Progress guarantees

- Cached `Reader::pin` hit (publication version unchanged): one atomic version load and a dereference of the cached `Arc`. This path is wait-free: no shared-memory write, lock, or retry loop.
- Cached `Reader::pin` refresh (new publication): runs `swmr-cell`'s pin loop (store the reader's active version, reader-side barrier, validate against the reclamation bound, capture the pointer). It retries if a concurrent publication reclaimed the observed version before validation, so it has no fixed step bound under continuous publication; it never waits on another reader.
- `UncachedReader::pin`: a first pin runs the same revalidation loop on every read; nested pins and guard clones reuse the active pin without looping.
- `Reader::version()` and `UncachedReader::version()` are one atomic load.
- `Writer::store` submission: a bounded SPSC enqueue with no locks, CAS, or inter-writer coordination while the writer's ring has space. A full ring blocks the call (spins and yields) until the aggregator drains a slot; progress then depends on the aggregator being scheduled. Once shutdown is observed, `store` returns `Err(value)`.

### Visibility and retention

- Stores are asynchronous and have no hard visibility deadline.
- The aggregator publishes only the final snapshot drained in each pass. Intermediate stores may never become visible. Per-writer FIFO applies only to the observed subsequence, with no cross-writer order guarantee.
- `Reader` caches a snapshot for fast reads and retains it until the next read, `release()`, or drop. `uncached_reader()` pins on every read and retains no snapshot after its guards drop; long-lived guards can retain publication history.
- Each `reader()` or `uncached_reader()` call registers a cache-aligned reader slot in `swmr-cell`. Dropped handles do not unregister the slot directly; dead slots are pruned opportunistically when other handles register and when the aggregator runs cell collection (`try_collect`), on publication once retired garbage exceeds the collection threshold or on an idle pass woken by the handle drop. Reuse one handle per thread; creating and dropping handles in a loop retains dead slots until cleanup runs.
- Queued and superseded values drop on the aggregator thread. `T::drop` must not panic there. Retired published snapshots drop during cell collection on the aggregator thread; retirements still queued at container shutdown are released after the last reader handle drops, and the last reader of a published snapshot may drop it instead.

## Configuration

```rust
use std::{num::NonZeroUsize, time::Duration};
use mw_rcu::MwRcu;

let rcu = MwRcu::builder()
    .capacity(1024) // Values per writer; default 512.
    .idle_tick(Duration::from_micros(10)) // Max idle wait; default 50 µs.
    .auto_reclaim_threshold(NonZeroUsize::new(8).unwrap()) // Retired snapshots before collection; default 4.
    .build(0u64);
```

Each writer allocates `capacity × size_of::<T>()` for its ring. For large snapshots, use `MwRcu<Arc<P>>` or `MwRcu<Box<P>>` to keep rings pointer-sized. Use a larger capacity such as 8192 for dense store bursts; the benchmarks below do so explicitly. Stores, reader-handle drops, and container shutdown unpark an idle aggregator, so `idle_tick` only bounds wake-free idle waits such as reclaiming closed writers; a smaller tick reduces those waits while increasing idle CPU use.

Published snapshots are buffered after retirement until more than `auto_reclaim_threshold` of them accumulate, then the aggregator collects them by scanning registered reader slots and running a machine-wide `membarrier` on Linux (a `SeqCst` fence elsewhere). Raising the threshold trades collection scans and kernel barriers for memory retention: up to that many superseded snapshots stay alive between collections, delaying their `T::drop` and costing roughly `threshold × size_of::<T>()` (plus any versions pinned by active readers). The default of 4 keeps retention small; raise it for small snapshots under sustained publication, and keep it low for large snapshots.

Cache refreshes and uncached reads use Linux `membarrier` when available. Other platforms fall back to a `SeqCst` fence.

## Benchmarks

`cargo bench` compares against `arc-swap` (guard load, thread-local `Cache`) and `smr-swap` (Portable and Accelerated pins). Representative numbers from a recent run on a 16-core/32-thread x86_64 (SMT, frequency scaling active and host load present, so absolute numbers vary between runs):

```text
read/mw-rcu                  3 ns
read/mw-rcu-uncached         4 ns
read/arc-swap-cache          4 ns
read/smr-swap-accelerated    4 ns
read/arc-swap-load           6 ns
write/mw-rcu-store           10 ns
write/mw-rcu-visibility      ~2.45 µs (continuous stores, aggregator spin)
```

`benches/dense.rs` separates dense store submission from final visibility. Submission uses 4 writers × 4096 stores per round; final visibility uses one writer so a marker cannot be superseded by an older value drained from another ring. A representative bounded run (`--no-ab --no-resume --max-time 2s`):

| Round | mw-rcu | arc-swap |
|-------|--------|----------|
| 4-writer store submission | 14.12 µs | 1.15 ms |
| 1-writer burst + final visible, guard observer | 10.22 µs | 141 µs |
| 1-writer burst + final visible, cached observer | 11.17 µs | 164 µs |

These are whole-round times, including barrier hand-offs and any mw-rcu backpressure. arc-swap's store also publishes synchronously; mw-rcu's submission call only enqueues. Set `MW_RCU_BENCH_PROGRESS=1` to print submitted stores and publication-version deltas and observe coalescing.

`benches/tail.rs` records the first 100,000 operations per backend with preallocated buffers and reports p50/p99/p99.9/p99.99/max. It uses a heap-backed payload with observable `Drop` and compares mw-rcu with arc-swap. One representative run (`--no-ab --no-resume --max-time 3s`):

| Operation | mw-rcu p50 / p99.9 / max | arc-swap p50 / p99.9 / max |
|-----------|--------------------------|----------------------------|
| store invocation | 20 ns / 40 ns / 3.71 µs | 20 ns / 31 ns / 5.10 µs |
| store to visible | 2.92 µs / 5.87 µs / 33.8 µs | 50 ns / 51 ns / 5.13 µs |
| cached refresh | 30 ns / 120 ns / 15.5 µs | 30 ns / 31 ns / 3.90 µs |
| cached hit | 20 ns / 81 ns / 381 ns | 20 ns / 21 ns / 5.27 µs |
| uncached read | 20 ns / 90 ns / 3.02 µs | 20 ns / 31 ns / 3.38 µs |

The empty clock-pair floor was 20 ns, so small values are resolution-limited. arc-swap's store invocation includes `Arc::new`; mw-rcu's aggregator allocation is reflected in visibility instead. `Payload::new` is excluded from both invocation measurements. These results demonstrate dense-submit coalescing and arc-swap's immediate visibility; they do not establish a general tail-latency advantage for mw-rcu.

Run these suites with:

```sh
cargo bench --bench dense -- --max-time 2s --max-suite-time 15s
cargo bench --bench tail -- --max-time 3s --max-suite-time 10s
```

`benches/matrix.rs` measures aggregate throughput (ops/s summed across all threads) across writer × reader configurations, with every backend running the same shape of workload. Each round every writer publishes one snapshot and every reader performs 262,144 pin+load cycles, so the workload is read-heavy and the write volume is small enough to compare directly. Workers synchronize through a blocking barrier: the body parks instead of spinning, so configurations that oversubscribe the 16 physical cores still measure container throughput rather than scheduler timeslices. Dense store bursts are measured by `benches/dense.rs` instead of this matrix: mw-rcu's store is asynchronous and its aggregator publishes at most one final snapshot per pass, so most of a burst is coalesced, while arc-swap and smr-swap apply every store synchronously. The cached `arc-swap` backend gives each reader its own `Cache`. smr-swap has a single writer handle: one writer owns the container outright, more writers go through `lfrlock` (the multi-writer wrapper built on smr-swap, which keeps reads lock-free and serializes writes on its internal mutex).

| Config | mw-rcu | arc-swap | arc-swap-cache | smr-swap (Portable) | smr-swap (Accelerated) |
|--------|--------|----------|----------------|-----------------------|----------------------|
| 1w × 1r | 2.46 Gelem/s | 332 Melem/s | 2.53 Gelem/s | 827 Melem/s | 1.27 Gelem/s |
| 1w × 8r | 13.38 Gelem/s | 2.52 Gelem/s | 17.57 Gelem/s | 5.51 Gelem/s | 9.77 Gelem/s |
| 1w × 32r | 20.03 Gelem/s | 3.21 Gelem/s | 20.63 Gelem/s | 9.44 Gelem/s | 11.46 Gelem/s |
| 2w × 2r | 4.99 Gelem/s | 662 Melem/s | 4.97 Gelem/s | 1.65 Gelem/s | 2.55 Gelem/s |
| 4w × 8r | 10.16 Gelem/s | 2.55 Gelem/s | 13.53 Gelem/s | 5.05 Gelem/s | 7.19 Gelem/s |
| 8w × 8r | 10.71 Gelem/s | 1.46 Gelem/s | 13.47 Gelem/s | 5.95 Gelem/s | 8.60 Gelem/s |
| 8w × 32r | 18.36 Gelem/s | 3.12 Gelem/s | 18.64 Gelem/s | 8.86 Gelem/s | 11.55 Gelem/s |
| 16w × 16r | 13.62 Gelem/s | 2.69 Gelem/s | 15.36 Gelem/s | 7.47 Gelem/s | 9.18 Gelem/s |
| 32w × 32r | 15.64 Gelem/s | 3.26 Gelem/s | 16.27 Gelem/s | 8.30 Gelem/s | 10.51 Gelem/s |

mw-rcu's cached reader stays within roughly 0.75x–1.0x of the cached `arc-swap` reader across the matrix: the cached-hit path adds a publication-version compare and an empty-cache check on top of `arc-swap`'s single pointer compare, and `release()` requires the empty-cache state. mw-rcu stays roughly 4x–7x ahead of `arc-swap` guard loads and ahead of accelerated smr-swap in the read-heavy rows. Portable smr-swap loses ground once multiple writers contend through `lfrlock`. Above 16 readers the rows oversubscribe the 16 physical cores, so aggregate throughput plateaus rather than scaling linearly; a run-to-run spread of tens of percent is normal on a frequency-scaled machine.

## License

MIT OR Apache-2.0
