# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Progress guarantees are documented per path in README, crate docs, and the `mw-rcu` skill: cached `Reader::pin` hits are wait-free (one atomic load plus dereference); cache refreshes and first `UncachedReader::pin` calls run `swmr-cell`'s pin loop and may retry if a concurrent publication reclaimed the observed version; `Writer::store` is a bounded SPSC enqueue while the ring has space and blocks with spin and yield under full-ring backpressure until the aggregator drains a slot or shutdown returns the value. The Cargo description now reflects cached wait-free reads with eventual visibility.
- `Reader` and `UncachedReader` drops signal the aggregator, which runs cell collection (`try_collect`) on an idle pass to remove dead reader slots instead of waiting for the next publication. Reader creation docs and README describe the slot registration caveat and advise reusing one handle per thread.
- Tests cover `Reader::release` dropping the cached snapshot and reloading the current snapshot on the next pin, plus builder rejection of `capacity(0)` and `idle_tick(0)`.
- `Reader` caches its last observed snapshot as an `Arc` and revalidates it against the publication version. A read whose version is current costs one atomic load and a dereference, with no shared-memory store; a new publication refreshes the cache through the cell pin. `Reader::release()` hands the cached snapshot back for readers that go idle.
- `MwRcu::uncached_reader()` provides a reader that pins on every read and retains no snapshot after its guards are dropped. It trades the cached reader's throughput for lower memory retention with large, infrequently read snapshots.
- `Reader::version()` stays available, and `ReadGuard` is a cheaply cloneable reference to the cached snapshot.
- Builder API for the container: `MwRcu::builder().capacity(usize).idle_tick(Duration).build(initial)`; ring capacity and idle tick are now configurable.
- `MwRcuBuilder::auto_reclaim_threshold(NonZeroUsize)` configures how many retired snapshots `swmr-cell` buffers before collection (default 4). Raising it amortizes reader-slot scans and `membarrier` calls on the aggregator thread at the cost of retaining more superseded snapshots and delaying their `T::drop`. On `write/mw-rcu-store`, raising the threshold from 4 to 16, 64, or 256 cut the measured aggregator kernel share from about 68% to 27%, 4%, and 5%, confirming collection's `membarrier` calls as the kernel cost; store wall time stayed noise-dominated (about 8-24 ns across runs) and visibility latency did not improve, so the default remains 4 to bound snapshot retention.
- The aggregator skips the idle sleep while a drain finds work, so a burst of stores is handled at full polling speed instead of being throttled by the idle tick.
- Aggregator panic payloads are now propagated by `MwRcu::drop` instead of being replaced by a synthetic message.
- `benches/dense.rs` separates four-writer dense store submission from single-writer final-marker visibility, with optional publication-version progress reporting. `benches/tail.rs` compares mw-rcu and arc-swap using preallocated per-operation latency samples, p50/p99/p99.9/p99.99/max summaries, cached and uncached reads, and heap-backed payloads with drop accounting.
- `benches/matrix.rs` now also compares the arc-swap `Cache` read path and the Portable and Accelerated smr-swap backends, with single-writer smr-swap owning the container and multi-writer configs going through `lfrlock`. The matrix uses sparse writes so each backend publishes a comparable number of values; dense mw-rcu store bursts are coalesced before publication and are not counted as completed updates. It scales to 32 writers x 32 readers, synchronizes workers through a blocking barrier so oversubscribed configurations do not measure scheduler timeslices, and gives every reader 262,144 pin+load cycles per round to amortize the barrier hand-off. README matrix updated.
- README corrections: visibility latency has no hard upper bound (the idle tick is the polling interval, and `Reader::version()` counts aggregator publications rather than per-writer stores, so poll on the value), the per-writer FIFO claim is qualified with the per-tick coalescing caveat, and a store racing `MwRcu::drop` can be lost despite returning `Ok`.

### Changed

- `Reader` cache refreshes run out of line so the cached-hit path stays compact; the cached-hit path keeps one publication-version compare and dereference while the refresh retains full optimization.
- The writer hot-path flags (`shutdown` and `parked`) are cache-line padded away from the aggregator's registry mutex and each other, avoiding false sharing between every store's flag loads and the aggregator's per-pass lock updates.
- The aggregator publishes a pass's final snapshot before dropping superseded queued values, so their `T::drop` does not delay visibility; the drops still run on the aggregator thread outside the registry lock.
- Full-ring backpressure spins briefly before yielding to the scheduler, avoiding a yield syscall while the aggregator is draining nearby slots.
- The aggregator waits for its idle tick with `thread::park_timeout` instead of `thread::sleep`; reader-handle drops and `MwRcu::drop` unpark it, and stores unpark it only while it has announced parking, so a large configured idle tick no longer delays visibility, reader-slot cleanup, or shutdown while dense store submission avoids shared park-token contention.
- Dependencies updated to `swmr-cell` 0.4, `lfrlock` 0.4, and `smr-swap` 0.11. `mw-rcu` probes the OS barrier once per process, selects the `swmr-cell` Accelerated backend when available, and falls back to Portable otherwise; the aggregator retries collection only if a publication's automatic reclamation barrier fails. `swmr-cell` 0.4 retains the newest two retired generations and defers retirements still queued at container shutdown until the last reader handle drops. Benchmarks now name the smr-swap backends Portable and Accelerated.
- Default per-writer ring capacity is now 512 to reduce memory use. Benchmarks explicitly configure 8192 to keep their workloads independent of the default.
- The shutdown flag is read with `Acquire` in `Writer::store`, giving the Err-on-drop contract a defined cross-thread visibility guarantee.
- `Reader::pin` takes `&mut self` and returns a `ReadGuard` that borrows the cached snapshot; `Reader` no longer is a plain `swmr-cell` `LocalReader`, so reentrant pinning through one handle is gone (clone the guard instead).
- `MwRcu` and its builder now require `T: Sync` in addition to `Send`, matching the cross-thread sharing of `&T` by readers.
- Published snapshots use `Arc`, so the thread releasing the last reference can run `T::drop`; this includes cached readers. Queued and superseded values continue to be dropped on the aggregator thread.
- Each aggregator pass now publishes only its final snapshot instead of publishing every writer's latest value separately. This avoids intermediate `Arc` allocations, versions, and cache refreshes; stores in the same pass can be coalesced across writers as well as within each writer ring.
- Ring draining consumes at most one observed chunk per writer per pass and publishes the ring head once per chunk. This removes per-element head stores and prevents a continuously refilled ring from starving later writers.
- Benchmark numbers in the README reflect the cached reader path; the matrix is now level with the cached `arc-swap` reader instead of ~40% behind it.

### Fixed

- Critical: a store followed immediately by dropping its writer could be silently lost even though `store` returned `Ok`; the aggregator now checks the writer's closed flag before draining its ring, so the final store is drained before deregistration and cannot be lost merely because its writer was dropped.
- Critical: a store into a writer closed before `MwRcu::drop` could still be lost if the aggregator drained before the push and only observed the shutdown flag after that drain. The aggregator now observes shutdown before draining, so the final pass covers every push that happened before the container's shutdown.

## [0.1.0] - 2025-12-11

- Initial release: per-writer SPSC front-end, background aggregator thread, wait-free read-preferred publication via `swmr-cell`, whole-snapshot LWW semantics with per-writer FIFO, eventual visibility bounded by the aggregator tick.
