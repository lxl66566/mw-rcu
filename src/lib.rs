//! Multi-writer RCU container: wait-free reads, non-blocking writes, eventual visibility.
//!
//! Architecture (each stage lives on its own core, hot paths share no RMW cache line):
//!
//! ```text
//! [Writer 0] --(SPSC 0)--+
//! [Writer 1] --(SPSC 1)--+--> [Aggregator thread] --> [SWMR publication] --> [Readers]
//! [Writer 2] --(SPSC 2)--+
//! ```
//!
//! - **Writers** push whole-value snapshots into their private [`rtrb`] SPSC ring. No CAS, no
//!   locks, no inter-writer coordination. A full ring applies backpressure (spin + yield); after
//!   shutdown `store` returns the value.
//! - **The aggregator** is the single thread that owns the published state. Each pass it drains
//!   every ring and publishes the final value of the pass. Within one pass only the newest value
//!   per ring survives, and values from earlier rings are superseded by the final value. Per-writer
//!   FIFO holds for the observable subsequence; cross-writer order is the aggregator's observation
//!   order, not a consensus. While passes keep finding work it polls without sleeping; after an
//!   active pass comes up empty it spins a bounded pause-hint burst before parking for the idle
//!   tick, so a burst of stores is picked up in ~µs without busy idling. A store or container
//!   shutdown unparks an idle aggregator. Publication and garbage collection (including the
//!   asymmetric `membarrier` heavy barrier) run here, amortized and off the hot paths.
//! - **Readers** normally cache the last published snapshot as an `Arc` and revalidate it against
//!   the publication version, so a read that hits the current version costs one atomic load and a
//!   dereference. A new publication refreshes the cache through `swmr_cell`'s read-preferred pin: a
//!   wait-free load/store/load sequence with a compiler-only barrier on the reader side.
//!   [`MwRcu::uncached_reader`] instead pins on every read and retains no snapshot once its guards
//!   are dropped, reducing memory retention for large snapshots.
//!
//! Visibility is eventual: a store returns before the value is observable, and an idle
//! aggregator is woken by the store (scheduler delay, ring backpressure, or aggregator
//! starvation can extend visibility without bound). Slow or pre-empted readers never block writers
//! or the aggregator's reclamation of retired handles. A cached reader that stops reading keeps its
//! last observed snapshot alive until it reads again or calls [`Reader::release`], so an idle
//! cached reader retains at most its own last snapshot.
//!
//! Queued and superseded values are dropped on the aggregator thread. A published snapshot is
//! dropped by the thread that releases its last `Arc` reference, which can be a cached reader.
//! `T::drop` must not panic on the aggregator thread.
//!
//! No `unsafe` code in this crate; safety is delegated to `rtrb` and `swmr-cell`.
//!
//! # Example
//!
//! ```
//! use mw_rcu::MwRcu;
//!
//! let rcu = MwRcu::new(0u64);
//! let mut writer = rcu.writer();
//! writer.store(42).unwrap(); // asynchronous; returns before visibility
//!
//! let mut reader = rcu.reader();
//! // Visibility is eventual, so poll with a deadline instead of assuming:
//! let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
//! let mut seen;
//! loop {
//!     seen = *reader.pin();
//!     if seen == 42 {
//!         break;
//!     }
//!     assert!(
//!         std::time::Instant::now() < deadline,
//!         "value never became visible"
//!     );
//!     std::thread::sleep(std::time::Duration::from_micros(100));
//! }
//! assert_eq!(seen, 42);
//! ```

use std::{
    fmt,
    marker::PhantomData,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    thread::{JoinHandle, Thread},
    time::Duration,
};

use swmr_cell::{LocalReader as CellLocalReader, PinGuard, SwmrCell, SwmrReaderFactory};

/// Default per-writer SPSC ring capacity; see [`MwRcuBuilder::capacity`].
const DEFAULT_CAPACITY: usize = 512;

/// Default aggregator idle tick; see [`MwRcuBuilder::idle_tick`].
const DEFAULT_IDLE_TICK: Duration = Duration::from_micros(50);

/// Pause-hint burst length after an active pass finds no work. Bridges the gap
/// between "stores are arriving" and "park for the idle tick" so bursty load is
/// picked up in ~µs, while idle periods still park within one burst.
const ADAPTIVE_SPIN_HINTS: u32 = 256;

/// Wait-free reader handle bound to one thread. Create one per reader thread via
/// [`MwRcu::reader`] and reuse it.
///
/// The handle caches the last snapshot it observed as an `Arc`, so a read whose
/// version is still current costs one atomic load plus a dereference. A reader that
/// stops reading keeps its last snapshot alive (one snapshot per idle reader); call
/// [`Reader::release`] to hand it back immediately.
pub struct Reader<T: 'static> {
    local: CellLocalReader<Arc<T>, true>,
    cached: Option<Arc<T>>,
    cached_version: usize,
}

impl<T: 'static> Reader<T> {
    fn new(local: CellLocalReader<Arc<T>, true>) -> Self {
        let (cached, cached_version) = {
            let guard = local.pin();
            (Arc::clone(&*guard), guard.version())
        };
        Self {
            local,
            cached: Some(cached),
            cached_version,
        }
    }

    /// Return the current snapshot. The fast path checks the publication version
    /// and returns the cached `Arc` without touching shared reader bookkeeping;
    /// only a new publication takes the read-preferred pin and refreshes the cache.
    #[inline]
    pub fn pin(&mut self) -> ReadGuard<'_, T> {
        if self.local.version() != self.cached_version {
            let guard = self.local.pin();
            self.cached = Some(Arc::clone(&*guard));
            self.cached_version = guard.version();
        }
        ReadGuard {
            cached: self
                .cached
                .as_ref()
                .expect("version match implies a cached snapshot"),
        }
    }

    /// Current publication version. Counts aggregator publications, not per-writer
    /// stores; use it for coarse progress checks only.
    #[inline]
    pub fn version(&self) -> usize {
        self.local.version()
    }

    /// Drop the cached snapshot so an idle reader no longer keeps one alive. The
    /// next [`pin`](Reader::pin) reloads through the read-preferred pin. Dropping
    /// the last reference runs `T::drop` on the calling thread.
    pub fn release(&mut self) {
        self.cached = None;
        self.cached_version = usize::MAX;
    }
}

/// Thread-bound reader that retains no snapshot after its guards are dropped.
///
/// This trades the cached reader's fast path for lower memory retention with large
/// snapshots. A live guard protects its version and blocks reclamation of versions
/// retired after it, so long-lived guards can retain a run of publication history.
pub struct UncachedReader<T: 'static> {
    local: CellLocalReader<Arc<T>, true>,
}

impl<T: 'static> UncachedReader<T> {
    /// Pin and return the current snapshot. Nested pins on one reader are allowed.
    #[inline]
    pub fn pin(&self) -> UncachedReadGuard<'_, T> {
        UncachedReadGuard {
            guard: self.local.pin(),
        }
    }

    /// Current publication version. Counts aggregator publications, not per-writer
    /// stores; use it for coarse progress checks only.
    #[inline]
    pub fn version(&self) -> usize {
        self.local.version()
    }
}

/// Guard returned by [`UncachedReader::pin`]. Cloning extends the same pin.
#[derive(Clone)]
#[must_use]
pub struct UncachedReadGuard<'a, T: 'static> {
    guard: PinGuard<'a, Arc<T>, true>,
}

impl<T: 'static> std::ops::Deref for UncachedReadGuard<'_, T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        self.guard.as_ref().as_ref()
    }
}

impl<T: 'static> AsRef<T> for UncachedReadGuard<'_, T> {
    #[inline]
    fn as_ref(&self) -> &T {
        self
    }
}

/// RAII read guard; dereferences to the snapshot that was current when the guard was
/// created. Cheap to clone: it only borrows the reader's cached snapshot.
#[derive(Clone, Copy)]
#[must_use]
pub struct ReadGuard<'a, T> {
    cached: &'a Arc<T>,
}

impl<T> std::ops::Deref for ReadGuard<'_, T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        self.cached
    }
}

impl<T> AsRef<T> for ReadGuard<'_, T> {
    #[inline]
    fn as_ref(&self) -> &T {
        self
    }
}

/// Handle used to publish values. Create one per writer thread. It may be moved
/// between threads, but must not be used from two threads at once (enforced by
/// `rtrb`'s `Producer` semantics).
pub struct Writer<T> {
    producer: rtrb::Producer<T>,
    closed: Arc<AtomicBool>,
    shared: Arc<Shared<T>>,
}

impl<T> Writer<T> {
    /// Submit a new snapshot. Returns immediately after the value lands in this
    /// writer's ring; visibility is eventual (next aggregator pass).
    ///
    /// Stores from the same aggregator pass are coalesced into its final
    /// publication, so an intermediate store may be superseded before any reader
    /// observes it. Per-writer FIFO holds for the observable subsequence only.
    ///
    /// Blocks (spin + yield) while the ring is full. Returns [`Err`] with the
    /// value if the [`MwRcu`] has been dropped. A store racing the container's
    /// drop may still be lost despite returning [`Ok`]; drop writers before
    /// dropping the container.
    pub fn store(&mut self, value: T) -> Result<(), T> {
        let mut value = value;
        loop {
            if self.shared.shutdown.load(Ordering::Acquire) {
                return Err(value);
            }
            match self.producer.push(value) {
                Ok(()) => {
                    self.shared.unpark_aggregator();
                    return Ok(());
                },
                Err(rtrb::PushError::Full(back)) => {
                    value = back;
                    std::thread::yield_now();
                },
            }
        }
    }
}

impl<T> Drop for Writer<T> {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::Release);
    }
}

/// Config and ring state only; never formats the snapshot value.
impl<T> fmt::Debug for Writer<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Writer")
            .field("closed", &self.closed.load(Ordering::Relaxed))
            .field("slots", &self.producer.slots())
            .finish_non_exhaustive()
    }
}

struct ProducerEntry<T> {
    consumer: rtrb::Consumer<T>,
    closed: Arc<AtomicBool>,
}

struct Shared<T> {
    registry: Mutex<Vec<ProducerEntry<T>>>,
    shutdown: AtomicBool,
    capacity: usize,
    idle_tick: Duration,
    aggregator: OnceLock<Thread>,
}

impl<T> Shared<T> {
    fn unpark_aggregator(&self) {
        self.aggregator
            .get()
            .expect("aggregator handle is stored during build")
            .unpark();
    }
}

/// Builder for [`MwRcu`]; start from [`MwRcu::builder`]. The type parameter is
/// inferred from the initial value passed to [`MwRcuBuilder::build`].
#[must_use]
pub struct MwRcuBuilder<T> {
    capacity: usize,
    idle_tick: Duration,
    _inert: PhantomData<T>,
}

impl<T> MwRcuBuilder<T> {
    /// Set the per-writer SPSC ring capacity (default 512). Backpressure begins
    /// only if the aggregator falls this many stores behind a single writer.
    ///
    /// A writer allocates `capacity * size_of::<T>()` bytes for its ring when
    /// [`MwRcu::writer`] is called, so large snapshot types make writer creation
    /// proportionally expensive.
    ///
    /// # Panics
    ///
    /// Panics if `capacity` is zero.
    pub fn capacity(mut self, capacity: usize) -> Self {
        assert!(capacity > 0, "ring capacity must be nonzero");
        self.capacity = capacity;
        self
    }

    /// Set the aggregator's maximum idle wait (default 50 µs). While idle the
    /// aggregator parks for at most this interval; a store or container shutdown
    /// unparks it earlier. Scheduler delay, ring backpressure, or aggregator
    /// starvation can still extend store-to-visible latency without bound.
    ///
    /// # Panics
    ///
    /// Panics if `idle_tick` is zero (a zero tick would busy-loop at idle).
    pub fn idle_tick(mut self, idle_tick: Duration) -> Self {
        assert!(!idle_tick.is_zero(), "idle_tick must be nonzero");
        self.idle_tick = idle_tick;
        self
    }
}

impl<T: Send + Sync + 'static> MwRcuBuilder<T> {
    /// Create the container and start the background aggregator thread.
    pub fn build(self, initial: T) -> MwRcu<T> {
        let cell = SwmrCell::builder()
            .read_preferred()
            .auto_reclaim_threshold(Some(4))
            .build(Arc::new(initial));
        let factory = cell.reader_factory();
        let shared = Arc::new(Shared {
            registry: Mutex::new(Vec::new()),
            shutdown: AtomicBool::new(false),
            capacity: self.capacity,
            idle_tick: self.idle_tick,
            aggregator: OnceLock::new(),
        });
        let aggregator = std::thread::Builder::new()
            .name("mw-rcu-aggregator".into())
            .spawn({
                let shared = Arc::clone(&shared);
                move || aggregator_loop(cell, &shared)
            })
            .expect("spawn aggregator thread");
        shared
            .aggregator
            .set(aggregator.thread().clone())
            .expect("aggregator handle slot is empty");
        MwRcu {
            shared,
            factory,
            aggregator: Some(aggregator),
        }
    }
}

/// The multi-writer RCU container. Spawn one, hand out [`Writer`]s and [`Reader`]s.
///
/// Dropping it stops the aggregator after one final drain; values still queued at
/// that point are applied before shutdown completes. A store that races the drop
/// (pushed after the final drain) may be lost even though `store` returned [`Ok`];
/// drop all writers before dropping the container.
pub struct MwRcu<T: Send + Sync + 'static> {
    shared: Arc<Shared<T>>,
    factory: SwmrReaderFactory<Arc<T>, true>,
    aggregator: Option<JoinHandle<()>>,
}

impl<T: Send + Sync + 'static> MwRcu<T> {
    /// Create the container and start the background aggregator thread with
    /// default settings (ring capacity 512, idle tick 50 µs).
    pub fn new(initial: T) -> Self {
        Self::builder().build(initial)
    }

    /// Start building a container with custom
    /// [`capacity`](MwRcuBuilder::capacity) and [`idle_tick`](MwRcuBuilder::idle_tick).
    /// `T` is inferred from the value passed to [`MwRcuBuilder::build`].
    pub fn builder() -> MwRcuBuilder<T> {
        MwRcuBuilder {
            capacity: DEFAULT_CAPACITY,
            idle_tick: DEFAULT_IDLE_TICK,
            _inert: PhantomData,
        }
    }

    /// Create a writer handle. Reuse one per writer thread: creation allocates the
    /// per-writer ring, `capacity * size_of::<T>()` bytes
    /// (see [`MwRcuBuilder::capacity`]).
    #[must_use]
    pub fn writer(&self) -> Writer<T> {
        let (producer, consumer) = rtrb::RingBuffer::new(self.shared.capacity);
        let closed = Arc::new(AtomicBool::new(false));
        self.shared.registry.lock().unwrap().push(ProducerEntry {
            consumer,
            closed: Arc::clone(&closed),
        });
        Writer {
            producer,
            closed,
            shared: Arc::clone(&self.shared),
        }
    }

    /// Create a thread-bound reader handle. Call once per reader thread and reuse it.
    #[must_use]
    pub fn reader(&self) -> Reader<T> {
        Reader::new(self.factory.local_reader())
    }

    /// Create a reader that retains no snapshot after its guards are dropped.
    /// Prefer [`reader`](MwRcu::reader) for read-heavy workloads; use this for
    /// large snapshots when idle readers should not keep an old version alive.
    #[must_use]
    pub fn uncached_reader(&self) -> UncachedReader<T> {
        UncachedReader {
            local: self.factory.local_reader(),
        }
    }
}

/// Config and state only; never formats the snapshot value.
impl<T: Send + Sync + 'static> fmt::Debug for MwRcu<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MwRcu")
            .field("capacity", &self.shared.capacity)
            .field("idle_tick", &self.shared.idle_tick)
            .field("writers", &self.shared.registry.lock().unwrap().len())
            .field("shutdown", &self.shared.shutdown.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl<T: Send + Sync + 'static> Drop for MwRcu<T> {
    fn drop(&mut self) {
        self.shared.shutdown.store(true, Ordering::Release);
        // Unpark the aggregator so it observes the flag without waiting out the
        // idle tick, drains the rings one final time, and exits. A push landing
        // after that final drain is lost (see the struct docs); drop writers
        // first.
        self.shared.unpark_aggregator();
        if let Some(handle) = self.aggregator.take()
            && let Err(payload) = handle.join()
        {
            std::panic::resume_unwind(payload);
        }
    }
}

/// Drain one ring, keeping only the newest snapshot (older snapshots are
/// superseded before any reader could observe them — within a pass,
/// last-write-wins). Superseded snapshots are moved to `superseded` so their
/// drops run outside the registry lock.
fn drain_latest<T>(consumer: &mut rtrb::Consumer<T>, superseded: &mut Vec<T>) -> Option<T> {
    let available = consumer.slots();
    if available == 0 {
        return None;
    }
    // One observed chunk per pass prevents a continuously refilled ring from
    // starving later writers. A closed writer has no concurrent producer, so
    // this chunk contains every value remaining before deregistration.
    let chunk = consumer
        .read_chunk(available)
        .expect("available slots were observed");
    let mut latest = None;
    for value in chunk {
        if let Some(previous) = latest.replace(value) {
            superseded.push(previous);
        }
    }
    // The chunk iterator publishes its head once, after moving the whole chunk.
    latest
}

fn aggregator_loop<T>(mut cell: SwmrCell<Arc<T>, true>, shared: &Shared<T>) {
    let mut superseded: Vec<T> = Vec::new();
    // Set when the previous pass found work; entitles the next empty pass to a
    // bounded spin instead of a full sleep.
    let mut was_active = false;
    loop {
        // Observe shutdown before draining: once it is visible, this pass covers
        // every push from writers that closed before `MwRcu::drop`. Loading it
        // after the drain missed pushes landing between drain and shutdown check.
        let shutdown = shared.shutdown.load(Ordering::Acquire);
        let mut latest = None;
        {
            let mut registry = shared.registry.lock().unwrap();
            registry.retain_mut(|entry| {
                // Observe `closed` before draining: Writer::drop stores it with
                // Release, so once `true` is visible every prior push is visible
                // and none can follow; the drain is then complete and removing
                // the entry cannot drop a value that store reported as Ok.
                let closed = entry.closed.load(Ordering::Acquire);
                if let Some(value) = drain_latest(&mut entry.consumer, &mut superseded)
                    && let Some(previous) = latest.replace(value)
                {
                    superseded.push(previous);
                }
                !closed
            });
        }
        // Superseded snapshots (their `T::drop`) drop here, outside the registry
        // lock: a panicking `T::drop` must not poison the lock and stall writer
        // creation forever.
        superseded.clear();
        if let Some(value) = latest {
            // A pass publishes its final state. Values from earlier rings in the
            // same pass are already superseded and do not need their own version.
            cell.store(Arc::new(value));
            was_active = true;
            continue; // Busy while work remains; no sleep between busy passes.
        }
        if shutdown {
            return;
        }
        if was_active {
            was_active = false;
            for _ in 0..ADAPTIVE_SPIN_HINTS {
                std::hint::spin_loop();
            }
            continue;
        }
        std::thread::park_timeout(shared.idle_tick);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };

    use super::*;

    /// A whole snapshot tagged with its writer and per-writer sequence number.
    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    struct Tagged {
        writer: usize,
        seq: u64,
    }

    #[test]
    fn per_writer_fifo_and_eventual_final_value() {
        const WRITERS: usize = 3;
        const PER_WRITER: u64 = 2000;
        let rcu = MwRcu::new(Tagged { writer: 0, seq: 0 });
        let mut writers: Vec<_> = (0..WRITERS).map(|_| rcu.writer()).collect();
        let done = Arc::new(AtomicUsize::new(0));

        std::thread::scope(|s| {
            let mut reader = rcu.reader();
            let done_reader = Arc::clone(&done);
            s.spawn(move || {
                let mut last = [0u64; WRITERS];
                while done_reader.load(Ordering::Relaxed) < WRITERS {
                    let g = reader.pin();
                    let cur = *g;
                    // Per-writer FIFO: a writer's sequence numbers are observed in
                    // store order; cross-writer regressions are expected (LWW).
                    assert!(
                        cur.seq >= last[cur.writer],
                        "per-writer order violated: {last:?} -> {cur:?}"
                    );
                    last[cur.writer] = cur.seq;
                }
            });

            for (i, w) in writers.iter_mut().enumerate() {
                let done_writer = Arc::clone(&done);
                s.spawn(move || {
                    for seq in 1..=PER_WRITER {
                        w.store(Tagged { writer: i, seq }).unwrap();
                    }
                    done_writer.fetch_add(1, Ordering::Relaxed);
                });
            }
        });

        // Writers joined: all rings are drained. The final published snapshot must
        // be one of the per-writer last stores.
        let finals: Vec<Tagged> = (0..WRITERS)
            .map(|writer| Tagged {
                writer,
                seq: PER_WRITER,
            })
            .collect();
        let mut reader = rcu.reader();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let g = reader.pin();
            if finals.contains(&*g) {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "final snapshot never became visible"
            );
            std::thread::sleep(DEFAULT_IDLE_TICK);
        }
    }

    #[test]
    fn drain_latest_handles_wrapped_chunks() {
        let (mut producer, mut consumer) = rtrb::RingBuffer::new(4);
        for value in 0..3 {
            producer.push(value).unwrap();
        }
        assert_eq!(consumer.pop(), Ok(0));
        assert_eq!(consumer.pop(), Ok(1));
        for value in 3..6 {
            producer.push(value).unwrap();
        }

        let mut superseded = Vec::new();
        assert_eq!(drain_latest(&mut consumer, &mut superseded), Some(5));
        assert_eq!(superseded, [2, 3, 4]);
        assert!(consumer.is_empty());
    }

    #[test]
    fn store_after_drop_returns_value() {
        let rcu = MwRcu::new(0u64);
        let mut writer = rcu.writer();
        drop(rcu);
        assert_eq!(writer.store(7).unwrap_err(), 7);

        let mut writer2 = { MwRcu::new(0u64) }.writer();
        // shutdown flag observed even when the ring has space.
        assert_eq!(writer2.store(8).unwrap_err(), 8);
    }

    #[test]
    fn dropped_writer_entries_do_not_break_publication() {
        // A dropped writer must not keep the aggregator (or GC) waiting on a dead
        // ring, and dropping writers before the container must be leak-free.
        let rcu = MwRcu::new(String::new());
        for _ in 0..64 {
            drop(rcu.writer());
        }
        let mut w = rcu.writer();
        w.store(String::from("x")).unwrap();
        let mut reader = rcu.reader();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            if *reader.pin() == "x" {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "store after writer churn never became visible"
            );
            std::thread::sleep(DEFAULT_IDLE_TICK);
        }
    }

    /// Regression: a store immediately followed by writer drop must never be lost
    /// (the aggregator must observe `closed` before draining; drain-then-remove
    /// silently dropped stores that had returned Ok).
    #[test]
    fn store_then_writer_drop_never_loses_values() {
        const WRITERS: usize = 4;
        const TOTAL: usize = 128_000;
        // A short idle tick amplifies the race: aggregator passes sweep the
        // push -> closed window far more often than the default 50 µs would.
        let rcu = Arc::new(
            MwRcu::builder()
                .idle_tick(Duration::from_micros(10))
                .build(usize::MAX),
        );
        // observed[i] is set by the reader thread once value i became visible.
        let observed = Arc::new(
            (0..TOTAL)
                .map(|_| AtomicBool::new(false))
                .collect::<Vec<_>>(),
        );
        let stop = Arc::new(AtomicBool::new(false));

        // Spinning reader: records every value that becomes visible. Exits on
        // `stop` so a deadline panic in a writer cannot hang the test.
        let reader_handle = {
            let rcu = Arc::clone(&rcu);
            let observed = Arc::clone(&observed);
            let stop = Arc::clone(&stop);
            std::thread::spawn(move || {
                let mut reader = rcu.reader();
                while !stop.load(Ordering::Relaxed) {
                    let v = *reader.pin();
                    if v < TOTAL {
                        observed[v].store(true, Ordering::Relaxed);
                    }
                }
            })
        };

        // Writer threads take turns through a shared lock and await visibility
        // of each store before the next one begins: exactly one unpublished
        // value exists at any moment, so publications never follow each other
        // back-to-back and the spinning reader cannot miss one.
        let turn = Arc::new(Mutex::new(()));
        let next = Arc::new(AtomicUsize::new(0));
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let writer_handles: Vec<_> = (0..WRITERS)
            .map(|_| {
                let rcu = Arc::clone(&rcu);
                let observed = Arc::clone(&observed);
                let next = Arc::clone(&next);
                let turn = Arc::clone(&turn);
                std::thread::spawn(move || {
                    loop {
                        let _turn = turn.lock().unwrap();
                        let i = next.fetch_add(1, Ordering::Relaxed);
                        if i >= TOTAL {
                            return;
                        }
                        // Fresh writer per store: the push -> closed window is the
                        // exact race the aggregator ordering must survive.
                        let mut w = rcu.writer();
                        w.store(i).unwrap();
                        drop(w);
                        // Spin-wait (no sleep syscalls): the higher the store rate,
                        // the more often aggregator passes sweep the push -> closed
                        // window, and the shorter the whole regression run.
                        let mut spins = 0u32;
                        while !observed[i].load(Ordering::Relaxed) {
                            spins = spins.wrapping_add(1);
                            if spins % 1024 == 0 {
                                assert!(
                                    std::time::Instant::now() < deadline,
                                    "store {i} lost despite returning Ok"
                                );
                            }
                            std::hint::spin_loop();
                        }
                    }
                })
            })
            .collect();

        for handle in writer_handles {
            if let Err(payload) = handle.join() {
                stop.store(true, Ordering::Relaxed);
                reader_handle.join().unwrap();
                std::panic::resume_unwind(payload);
            }
        }
        stop.store(true, Ordering::Relaxed);
        reader_handle.join().unwrap();
        assert!(
            (0..TOTAL).all(|i| observed[i].load(Ordering::Relaxed)),
            "stores lost despite returning Ok"
        );
    }

    /// Writers join before the container drops; the final drain must consume
    /// every value still queued, so the globally last store is observable after
    /// the container is gone.
    #[test]
    fn final_drain_publishes_after_writer_join() {
        const MARKER: u64 = u64::MAX;
        let rcu = MwRcu::new(0u64);
        let mut reader = rcu.reader();
        std::thread::scope(|s| {
            for t in 0..4u64 {
                let mut w = rcu.writer();
                s.spawn(move || {
                    for i in 0..100u64 {
                        w.store(t * 100 + i).unwrap();
                    }
                });
            }
        });
        // All writer threads joined. Store the global marker last and drop the
        // container immediately, so the marker is typically still queued in its
        // ring when the aggregator performs its final drain.
        let mut w = rcu.writer();
        w.store(MARKER).unwrap();
        drop(w);
        drop(rcu);
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            if *reader.pin() == MARKER {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "value queued at container drop was never published"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Regression: the aggregator's shutdown check once followed the drain. A
    /// store pushed into a closed writer after that drain but before the
    /// shutdown flag was set could be lost even though the writer was dropped
    /// before the container. A long scan over many empty writers widens the
    /// window deterministically.
    #[test]
    fn closing_writer_before_container_drop_is_drained() {
        const EMPTY_WRITERS: usize = 50_000;
        let rcu = MwRcu::builder()
            .capacity(1)
            .idle_tick(Duration::from_millis(1))
            .build(0u64);
        let mut target = rcu.writer();
        let _empty: Vec<_> = (0..EMPTY_WRITERS).map(|_| rcu.writer()).collect();
        let mut beacon = rcu.writer();
        let reader = rcu.uncached_reader();

        std::thread::sleep(Duration::from_millis(5));
        beacon.store(1).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            if *reader.pin() == 1 {
                break;
            }
            assert!(std::time::Instant::now() < deadline, "beacon never visible");
            std::hint::spin_loop();
        }

        // The next aggregator pass scans `target` first, then the empty writers.
        std::thread::sleep(Duration::from_micros(50));
        target.store(2).unwrap();
        drop(target);
        drop(rcu);

        let deadline = std::time::Instant::now() + Duration::from_millis(500);
        loop {
            if *reader.pin() == 2 {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "closed writer's store was lost at container drop"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Regression: shutdown must not wait out a large idle tick before joining
    /// the parked aggregator.
    #[test]
    fn shutdown_with_large_idle_tick_is_prompt() {
        let rcu = MwRcu::builder()
            .idle_tick(Duration::from_secs(10))
            .build(0u64);
        // Let the aggregator finish its initial empty pass and park.
        std::thread::sleep(Duration::from_millis(50));
        let start = std::time::Instant::now();
        drop(rcu);
        let elapsed = start.elapsed();
        assert!(
            elapsed < Duration::from_secs(2),
            "container drop waited for the idle tick: {elapsed:?}"
        );
    }

    /// Regression: a store into an idle container must wake the parked
    /// aggregator instead of waiting for a large idle tick.
    #[test]
    fn store_into_idle_container_with_large_idle_tick_is_prompt() {
        let rcu = MwRcu::builder()
            .idle_tick(Duration::from_secs(10))
            .build(0u64);
        let mut writer = rcu.writer();
        let mut reader = rcu.reader();
        // Let the aggregator finish its initial empty pass and park.
        std::thread::sleep(Duration::from_millis(50));
        let start = std::time::Instant::now();
        writer.store(42).unwrap();
        loop {
            if *reader.pin() == 42 {
                break;
            }
            assert!(
                start.elapsed() < Duration::from_secs(2),
                "store into an idle container waited for the idle tick"
            );
            std::thread::sleep(Duration::from_micros(100));
        }
    }

    /// Readers outlive the container: a guard pinned before the drop, and the
    /// reader handle itself, stay readable after `MwRcu::drop` runs.
    #[test]
    fn readers_outlive_container_drop() {
        let rcu = MwRcu::new(String::from("initial"));
        let mut reader = rcu.reader();
        let mut w = rcu.writer();
        w.store(String::from("published")).unwrap();
        drop(w);
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            if *reader.pin() == "published" {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "value never became visible before container drop"
            );
            std::thread::sleep(DEFAULT_IDLE_TICK);
        }
        let guard = reader.pin();
        drop(rcu);
        assert_eq!(*guard, "published");
        drop(guard);
        assert_eq!(*reader.pin(), "published");
    }

    #[test]
    fn uncached_reader_releases_old_snapshots() {
        let initial = Arc::new(0u64);
        let initial_weak = Arc::downgrade(&initial);
        let rcu = MwRcu::new(Arc::clone(&initial));
        drop(initial);
        let reader = rcu.uncached_reader();

        let outer = reader.pin();
        let nested = reader.pin();
        assert_eq!(**outer, 0);
        assert_eq!(**nested, 0);
        drop(nested);
        drop(outer);

        let mut writer = rcu.writer();
        writer.store(Arc::new(1)).unwrap();
        drop(writer);
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            if **reader.pin() == 1 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "value never became visible"
            );
            std::thread::sleep(DEFAULT_IDLE_TICK);
        }

        drop(rcu);
        assert!(initial_weak.upgrade().is_none());
    }

    /// Registry churn: writers are created and dropped on some threads while
    /// others store; removal of dead entries must not stall live publication.
    #[test]
    fn registry_churn_keeps_publishing() {
        const STORE_WRITERS: usize = 2;
        const PER_WRITER: u64 = 3000;
        const CHURNERS: usize = 2;
        const CHURN_ROUNDS: usize = 2000;
        let rcu = MwRcu::new(Tagged { writer: 0, seq: 0 });
        let done = Arc::new(AtomicUsize::new(0));

        std::thread::scope(|s| {
            let mut reader = rcu.reader();
            let done_reader = Arc::clone(&done);
            s.spawn(move || {
                let mut last = [0u64; STORE_WRITERS];
                while done_reader.load(Ordering::Relaxed) < STORE_WRITERS {
                    let cur = *reader.pin();
                    assert!(
                        cur.seq >= last[cur.writer],
                        "per-writer order violated during churn: {last:?} -> {cur:?}"
                    );
                    last[cur.writer] = cur.seq;
                }
            });

            for _ in 0..CHURNERS {
                s.spawn(|| {
                    for _ in 0..CHURN_ROUNDS {
                        drop(rcu.writer());
                    }
                });
            }

            for i in 0..STORE_WRITERS {
                let mut w = rcu.writer();
                let done_writer = Arc::clone(&done);
                s.spawn(move || {
                    for seq in 1..=PER_WRITER {
                        w.store(Tagged { writer: i, seq }).unwrap();
                    }
                    done_writer.fetch_add(1, Ordering::Relaxed);
                });
            }
        });

        let mut reader = rcu.reader();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let g = reader.pin();
            if g.writer < STORE_WRITERS && g.seq == PER_WRITER {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "final snapshot never became visible during churn"
            );
            std::thread::sleep(DEFAULT_IDLE_TICK);
        }
    }
}
