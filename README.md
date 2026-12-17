# mw-rcu

Multi-writer RCU container: wait-free reads, non-blocking writes, eventual visibility. It suits workloads that poll the latest whole snapshot and tolerate intermediate updates being skipped.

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

- Stores are asynchronous and have no hard visibility deadline. A full writer ring applies backpressure by spinning and yielding.
- The aggregator publishes only the final snapshot drained in each pass. Intermediate stores may never become visible. Per-writer FIFO applies only to the observed subsequence, with no cross-writer order guarantee.
- `Reader` caches a snapshot for fast reads and retains it until the next read, `release()`, or drop. `uncached_reader()` pins on every read and retains no snapshot after its guards drop; long-lived guards can retain publication history.
- Queued and superseded values drop on the aggregator thread. `T::drop` must not panic there. The last reader of a published snapshot may drop it instead.

## Configuration

```rust
use std::time::Duration;
use mw_rcu::MwRcu;

let rcu = MwRcu::builder()
    .capacity(1024) // Values per writer; default 512.
    .idle_tick(Duration::from_micros(10)) // Max idle wait; default 50 µs.
    .build(0u64);
```

Each writer allocates `capacity × size_of::<T>()` for its ring. For large snapshots, use `MwRcu<Arc<P>>` or `MwRcu<Box<P>>` to keep rings pointer-sized. Use a larger capacity such as 8192 for dense store bursts; the benchmarks below do so explicitly. Stores and container shutdown unpark an idle aggregator, so `idle_tick` only bounds wake-free idle waits such as reclaiming closed writers; a smaller tick reduces those waits while increasing idle CPU use.

Cache refreshes and uncached reads use Linux `membarrier` when available. Other platforms fall back to a `SeqCst` fence.

## Benchmarks

`cargo bench` compares against `arc-swap` (guard load, thread-local `Cache`) and `smr-swap` (write-preferred and read-preferred pins). Representative numbers on a 16-core/32-thread x86_64 (SMT, frequency scaling active, so absolute numbers vary between runs):

```text
read/mw-rcu                  3.6 ns
read/mw-rcu-uncached         3.8 ns
read/arc-swap-cache          2.8 ns
read/smr-swap-read-preferred 3.8 ns
read/arc-swap-load           5.1 ns
write/mw-rcu-store           6.6 ns
write/mw-rcu-visibility      ~2.7 µs (continuous stores, aggregator spin)
```

`benches/dense.rs` separates dense store submission from final visibility. Submission uses 4 writers × 4096 stores per round; final visibility uses one writer so a marker cannot be superseded by an older value drained from another ring. A representative bounded run (`--max-time 2s --max-suite-time 15s`):

| Round | mw-rcu | arc-swap |
|-------|--------|----------|
| 4-writer store submission | 17.0 µs | 1.00 ms |
| 1-writer burst + final visible, guard observer | 14.4 µs | 120 µs |
| 1-writer burst + final visible, cached observer | 15.2 µs | 119 µs |

These are whole-round times, including barrier hand-offs and any mw-rcu backpressure. arc-swap's store also publishes synchronously; mw-rcu's submission call only enqueues. Set `MW_RCU_BENCH_PROGRESS=1` to print submitted stores and publication-version deltas and observe coalescing.

`benches/tail.rs` records the first 100,000 operations per backend with preallocated buffers and reports p50/p99/p99.9/p99.99/max. It uses a heap-backed payload with observable `Drop` and compares mw-rcu with arc-swap. One representative run (`--max-time 3s --max-suite-time 10s`):

| Operation | mw-rcu p50 / p99.9 / max | arc-swap p50 / p99.9 / max |
|-----------|--------------------------|----------------------------|
| store invocation | 100 ns / 982 ns / 13.8 µs | 20 ns / 31 ns / 4.93 µs |
| store to visible | 2.55 µs / 6.13 µs / 108 µs | 50 ns / 51 ns / 4.98 µs |
| cached refresh | 101 ns / 912 ns / 5.98 µs | 30 ns / 31 ns / 0.70 µs |
| cached hit | 20 ns / 31 ns / 3.79 µs | 20 ns / 21 ns / 4.06 µs |
| uncached read | 20 ns / 611 ns / 1.79 µs | 20 ns / 31 ns / 3.28 µs |

The empty clock-pair floor was 20 ns, so small values are resolution-limited. arc-swap's store invocation includes `Arc::new`; mw-rcu's aggregator allocation is reflected in visibility instead. `Payload::new` is excluded from both invocation measurements. These results demonstrate dense-submit coalescing and arc-swap's immediate visibility; they do not establish a general tail-latency advantage for mw-rcu.

Run these suites with:

```sh
cargo bench --bench dense -- --max-time 2s --max-suite-time 15s
cargo bench --bench tail -- --max-time 3s --max-suite-time 10s
```

`benches/matrix.rs` measures aggregate throughput (ops/s summed across all threads) across writer × reader configurations, with every backend running the same shape of workload. Each round every writer publishes one snapshot and every reader performs 262,144 pin+load cycles, so the workload is read-heavy and the write volume is small enough to compare directly. Workers synchronize through a blocking barrier: the body parks instead of spinning, so configurations that oversubscribe the 16 physical cores still measure container throughput rather than scheduler timeslices. Dense store bursts are measured by `benches/dense.rs` instead of this matrix: mw-rcu's store is asynchronous and its aggregator publishes at most one final snapshot per pass, so most of a burst is coalesced, while arc-swap and smr-swap apply every store synchronously. The cached `arc-swap` backend gives each reader its own `Cache`. smr-swap has a single writer handle: one writer owns the container outright, more writers go through `lfrlock` (the multi-writer wrapper built on smr-swap, which keeps reads lock-free and serializes writes on its internal mutex).

| Config | mw-rcu | arc-swap | arc-swap-cache | smr-swap (write-pref) | smr-swap (read-pref) |
|--------|--------|----------|----------------|-----------------------|----------------------|
| 1w × 1r | 2.49 Gelem/s | 330 Melem/s | 2.46 Gelem/s | 780 Melem/s | 1.00 Gelem/s |
| 1w × 8r | 18.88 Gelem/s | 1.93 Gelem/s | 10.27 Gelem/s | 4.90 Gelem/s | 6.35 Gelem/s |
| 1w × 32r | 22.81 Gelem/s | 3.54 Gelem/s | 21.32 Gelem/s | 7.87 Gelem/s | 9.77 Gelem/s |
| 2w × 2r | 4.78 Gelem/s | 650 Melem/s | 4.95 Gelem/s | 1.57 Gelem/s | 2.02 Gelem/s |
| 4w × 8r | 12.47 Gelem/s | 2.06 Gelem/s | 13.87 Gelem/s | 5.06 Gelem/s | 7.68 Gelem/s |
| 8w × 8r | 9.35 Gelem/s | 1.82 Gelem/s | 13.47 Gelem/s | 5.51 Gelem/s | 6.02 Gelem/s |
| 8w × 32r | 20.48 Gelem/s | 3.44 Gelem/s | 19.19 Gelem/s | 7.57 Gelem/s | 9.26 Gelem/s |
| 16w × 16r | 14.48 Gelem/s | 2.79 Gelem/s | 15.52 Gelem/s | 3.79 Gelem/s | 7.36 Gelem/s |
| 32w × 32r | 16.19 Gelem/s | 3.33 Gelem/s | 16.23 Gelem/s | 7.50 Gelem/s | 8.30 Gelem/s |

The cached `arc-swap` reader and mw-rcu's reader are level across the matrix: both revalidate a cached snapshot with one atomic load and dereference it without a refcount operation, reaching ~16 Gelem/s with 32 readers. mw-rcu stays 4x–6x ahead of `arc-swap` guard loads and ahead of read-preferred smr-swap in the read-heavy rows. Write-preferred smr-swap loses ground once multiple writers contend through `lfrlock`. Above 16 readers the rows oversubscribe the 16 physical cores, so aggregate throughput plateaus rather than scaling linearly; a run-to-run spread of tens of percent is normal on a frequency-scaled machine.

## License

MIT OR Apache-2.0
