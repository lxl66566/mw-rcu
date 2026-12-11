//! Per-operation latency recording for mw-rcu and arc-swap alongside tourbillon aggregate timing.
//!
//! One tourbillon iteration is a batch of 1000 independent store/read cycles. Its aggregate time
//! includes heap-backed payload construction, store submission, visibility polling, one cached
//! refresh, one cached hit, one uncached read, timestamp reads, and sample writes. No combined
//! operations/second rate is reported because those are different operations with different
//! meanings.
//!
//! Each cycle records five independent, overlapping durations into preallocated nanosecond arrays:
//!
//! - `store-invocation`: payload publication only. `Payload::new` is excluded. The arc-swap arm
//!   includes its required `Arc::new`; the mw-rcu arm returns after its SPSC push, with the
//!   aggregator's allocation left to `store-to-visible`.
//! - `store-to-visible`: from immediately before publication until an uncached reader observes its
//!   unique sequence. This includes store invocation, result validation, the intermediate store
//!   timestamp, and every polling read. Sample-array writes are outside both intervals.
//! - `cached-refresh`: the first cached read after its publication epoch changes, including
//!   revalidation, snapshot loading, cache replacement, dereference, and guard drop.
//! - `cached-hit`: the immediately following cached read of the same snapshot.
//! - `uncached-read`: a separate uncached load, dereference, and guard drop after visibility.
//!
//! Every duration includes its final `Instant::elapsed` clock read. Cheap operations are therefore
//! resolution-limited; each summary prints a separately measured empty clock-pair floor. The
//! visibility wait uses the uncached reader so the cached reader remains stale and the refresh path
//! is exercised explicitly. Values contain a `Box<u64>` and increment atomic creation/destruction
//! counters in `new`/`Drop`. A destruction cost belongs to the interval whose operation releases
//! the last reference; for mw-rcu this is commonly aggregator work reflected in visibility latency.
//!
//! Percentiles use nearest-rank order statistics over the first recorded operations, not
//! tourbillon's batch means. The target is 100,000 samples per operation class; `.min_samples(100)`
//! requests at least 100 timing samples, normally 100,000 operations at one batch per sample. The
//! wall-time cap can leave a smaller, explicitly reported count. Additional cycles after the arrays
//! fill contribute only to aggregate timing. A p99.99 estimate needs a large sample count, so short
//! filtered runs should be treated as smoke tests.
//!
//! ```text
//! cargo bench --bench tail -- --max-time 5s --max-suite-time 10s
//! cargo bench --bench tail -- tail/arc-swap --max-time 5s
//! ```
//!
//! The registered ids are `tail/mw-rcu` and `tail/arc-swap`. Labels such as
//! `tail/mw-rcu/cached-hit` identify summary classes and are not separate tourbillon filters.

use std::{
    cell::RefCell,
    hint::{black_box, spin_loop},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use arc_swap::{ArcSwap, Cache};
use mw_rcu::{MwRcu, Reader, UncachedReader, Writer};

/// Keep benchmark results independent of the library default.
const MW_RCU_CAPACITY: usize = 8192;
const OPERATIONS_PER_BATCH: usize = 1000;
const SAMPLE_TARGET: usize = 100_000;
const MIN_SAMPLES: usize = SAMPLE_TARGET / OPERATIONS_PER_BATCH;
const VISIBILITY_DEADLINE: Duration = Duration::from_secs(30);

static PAYLOADS_CREATED: AtomicU64 = AtomicU64::new(0);
static PAYLOADS_DROPPED: AtomicU64 = AtomicU64::new(0);

struct Payload {
    sequence: u64,
    _heap: Box<u64>,
}

impl Payload {
    fn new(sequence: u64) -> Self {
        PAYLOADS_CREATED.fetch_add(1, Ordering::Relaxed);
        Self {
            sequence,
            _heap: Box::new(sequence),
        }
    }
}

impl Drop for Payload {
    fn drop(&mut self) {
        PAYLOADS_DROPPED.fetch_add(1, Ordering::Relaxed);
    }
}

struct Samples {
    label: String,
    nanos: Box<[u64]>,
    len: usize,
}

impl Samples {
    fn new(backend: &str, class: &str) -> Self {
        Self {
            label: format!("tail/{backend}/{class}"),
            nanos: vec![0; SAMPLE_TARGET].into_boxed_slice(),
            len: 0,
        }
    }

    fn record(&mut self, duration: Duration) {
        if self.len < self.nanos.len() {
            self.nanos[self.len] = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
            self.len += 1;
        }
    }

    fn print(&mut self) {
        let samples = &mut self.nanos[..self.len];
        samples.sort_unstable();
        eprintln!(
            "{} samples={} p50={}ns p99={}ns p99.9={}ns p99.99={}ns max={}ns",
            self.label,
            self.len,
            nearest_rank(samples, 50, 100),
            nearest_rank(samples, 99, 100),
            nearest_rank(samples, 999, 1000),
            nearest_rank(samples, 9999, 10_000),
            samples.last().copied().unwrap_or(0),
        );
    }
}

fn nearest_rank(sorted: &[u64], numerator: usize, denominator: usize) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let rank = (sorted.len() * numerator).div_ceil(denominator);
    sorted[rank - 1]
}

fn clock_floor_ns() -> u64 {
    let mut samples = [0; 64];
    for sample in &mut samples {
        let started = Instant::now();
        *sample = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
    }
    samples.sort_unstable();
    samples[samples.len() / 2]
}

struct Latencies {
    store_invocation: Samples,
    store_to_visible: Samples,
    cached_refresh: Samples,
    cached_hit: Samples,
    uncached_read: Samples,
}

impl Latencies {
    fn new(backend: &str) -> Self {
        Self {
            store_invocation: Samples::new(backend, "store-invocation"),
            store_to_visible: Samples::new(backend, "store-to-visible"),
            cached_refresh: Samples::new(backend, "cached-refresh"),
            cached_hit: Samples::new(backend, "cached-hit"),
            uncached_read: Samples::new(backend, "uncached-read"),
        }
    }

    fn print(&mut self, backend: &str) {
        eprintln!("tail/{backend}/clock-floor overhead={}ns", clock_floor_ns());
        self.store_invocation.print();
        self.store_to_visible.print();
        self.cached_refresh.print();
        self.cached_hit.print();
        self.uncached_read.print();
    }
}

trait TailBackend: 'static {
    const NAME: &'static str;

    fn new() -> Self;
    fn store(&mut self, payload: Payload) -> Result<(), Payload>;
    fn publication_epoch(&mut self) -> usize;
    fn cached_sequence(&mut self) -> u64;
    fn uncached_sequence(&mut self) -> u64;
    fn teardown(&mut self);
}

struct MwBackend {
    rcu: Option<MwRcu<Payload>>,
    writer: Option<Writer<Payload>>,
    cached: Option<Reader<Payload>>,
    uncached: Option<UncachedReader<Payload>>,
}

impl TailBackend for MwBackend {
    const NAME: &'static str = "mw-rcu";

    fn new() -> Self {
        let rcu = MwRcu::builder()
            .capacity(MW_RCU_CAPACITY)
            .build(Payload::new(0));
        let writer = rcu.writer();
        let cached = rcu.reader();
        let uncached = rcu.uncached_reader();
        Self {
            rcu: Some(rcu),
            writer: Some(writer),
            cached: Some(cached),
            uncached: Some(uncached),
        }
    }

    fn store(&mut self, payload: Payload) -> Result<(), Payload> {
        self.writer.as_mut().expect("writer present").store(payload)
    }

    fn publication_epoch(&mut self) -> usize {
        self.cached
            .as_ref()
            .expect("cached reader present")
            .version()
    }

    fn cached_sequence(&mut self) -> u64 {
        self.cached
            .as_mut()
            .expect("cached reader present")
            .pin()
            .sequence
    }

    fn uncached_sequence(&mut self) -> u64 {
        self.uncached
            .as_ref()
            .expect("uncached reader present")
            .pin()
            .sequence
    }

    fn teardown(&mut self) {
        self.writer.take();
        self.cached.take();
        self.uncached.take();
        self.rcu.take();
    }
}

struct ArcBackend {
    arc: Option<Arc<ArcSwap<Payload>>>,
    cache: Option<Cache<Arc<ArcSwap<Payload>>, Arc<Payload>>>,
}

impl TailBackend for ArcBackend {
    const NAME: &'static str = "arc-swap";

    fn new() -> Self {
        let arc = Arc::new(ArcSwap::new(Arc::new(Payload::new(0))));
        let cache = Cache::new(Arc::clone(&arc));
        Self {
            arc: Some(arc),
            cache: Some(cache),
        }
    }

    fn store(&mut self, payload: Payload) -> Result<(), Payload> {
        self.arc
            .as_ref()
            .expect("container present")
            .store(Arc::new(payload));
        Ok(())
    }

    fn publication_epoch(&mut self) -> usize {
        Arc::as_ptr(&self.arc.as_ref().expect("container present").load_full()) as usize
    }

    fn cached_sequence(&mut self) -> u64 {
        self.cache.as_mut().expect("cache present").load().sequence
    }

    fn uncached_sequence(&mut self) -> u64 {
        self.arc
            .as_ref()
            .expect("container present")
            .load()
            .sequence
    }

    fn teardown(&mut self) {
        self.cache.take();
        self.arc.take();
    }
}

struct TailState<B: TailBackend> {
    backend: B,
    next_sequence: u64,
    latencies: Latencies,
}

impl<B: TailBackend> TailState<B> {
    fn new() -> Self {
        PAYLOADS_CREATED.store(0, Ordering::Relaxed);
        PAYLOADS_DROPPED.store(0, Ordering::Relaxed);
        Self {
            backend: B::new(),
            next_sequence: 1,
            latencies: Latencies::new(B::NAME),
        }
    }

    fn operation(&mut self) {
        let sequence = self.next_sequence;
        self.next_sequence += 1;
        let payload = Payload::new(sequence);
        let previous_epoch = self.backend.publication_epoch();
        let started = Instant::now();
        let result = self.backend.store(payload);
        let store_duration = started.elapsed();
        assert!(result.is_ok(), "container alive");

        let deadline = started + VISIBILITY_DEADLINE;
        let mut spins = 0u32;
        while self.backend.uncached_sequence() != sequence {
            if spins % 1024 == 0 {
                assert!(
                    Instant::now() < deadline,
                    "value was not visible within {VISIBILITY_DEADLINE:?}"
                );
            }
            spins = spins.wrapping_add(1);
            spin_loop();
        }
        let visible_duration = started.elapsed();
        self.latencies.store_invocation.record(store_duration);
        self.latencies.store_to_visible.record(visible_duration);

        // swmr-cell swaps its pointer before advancing the version observed by
        // the cached reader. Waiting for the epoch keeps the refresh measurement
        // out of that pointer-publication window. arc-swap uses its current Arc
        // address without mutating the separate Cache.
        while self.backend.publication_epoch() == previous_epoch {
            if spins % 1024 == 0 {
                assert!(
                    Instant::now() < deadline,
                    "publication epoch did not change"
                );
            }
            spins = spins.wrapping_add(1);
            spin_loop();
        }

        let refresh_started = Instant::now();
        let observed = black_box(self.backend.cached_sequence());
        self.latencies
            .cached_refresh
            .record(refresh_started.elapsed());
        assert_eq!(observed, sequence);

        let hit_started = Instant::now();
        black_box(self.backend.cached_sequence());
        self.latencies.cached_hit.record(hit_started.elapsed());

        let uncached_started = Instant::now();
        black_box(self.backend.uncached_sequence());
        self.latencies
            .uncached_read
            .record(uncached_started.elapsed());
    }
}

struct TailFixture<B: TailBackend> {
    state: RefCell<TailState<B>>,
}

impl<B: TailBackend> TailFixture<B> {
    fn new() -> Self {
        Self {
            state: RefCell::new(TailState::new()),
        }
    }

    fn run_batch(&self) {
        let mut state = self.state.borrow_mut();
        for _ in 0..OPERATIONS_PER_BATCH {
            state.operation();
        }
    }
}

impl<B: TailBackend> Drop for TailFixture<B> {
    fn drop(&mut self) {
        let state = self.state.get_mut();
        state.backend.teardown();
        state.latencies.print(B::NAME);
        let created = PAYLOADS_CREATED.load(Ordering::Relaxed);
        let dropped = PAYLOADS_DROPPED.load(Ordering::Relaxed);
        eprintln!(
            "tail/{}/payloads created={created} dropped={dropped} live={}",
            B::NAME,
            created - dropped
        );
    }
}

fn main() {
    let builder = tourbillon::RegistryBuilder::new()
        .bench(
            tourbillon::bench_with_setup(
                "tail/mw-rcu",
                TailFixture::<MwBackend>::new,
                TailFixture::run_batch,
            )
            .min_samples(MIN_SAMPLES),
        )
        .bench(
            tourbillon::bench_with_setup(
                "tail/arc-swap",
                TailFixture::<ArcBackend>::new,
                TailFixture::run_batch,
            )
            .min_samples(MIN_SAMPLES),
        );
    tourbillon::main_with(builder);
}
