//! Reader/writer matrix: aggregate throughput across writer x reader
//! configurations for mw-rcu, arc-swap (guard load and thread-local `Cache`),
//! and smr-swap (Portable and Accelerated barriers).
//!
//! Each bench entry is one round. Persistent worker threads (created in the
//! setup thunk, outside the timed region) wait on a shared barrier; the body
//! releases one barrier generation, the next generation marks completion.
//! Blocking on the barrier instead of spinning keeps the body out of the CPU
//! run queue, so worker counts above the machine's core count measure container
//! throughput rather than scheduler timeslices. Every writer publishes
//! `WRITES_PER_ROUND` snapshots, every reader performs `READS_PER_ROUND`
//! pin+load cycles, then all workers arrive at the completion barrier. The
//! round covers the slowest worker. The declared `elements` volume is the total
//! op count of the round, turning time/round into aggregate ops/s across all
//! threads.
//!
//! Writes are sparse so that every backend is asked to publish a comparable
//! number of values: mw-rcu's store enqueues into a ring and the aggregator may
//! coalesce intermediate values before they become visible, whereas arc-swap and
//! smr-swap publish each store synchronously. Dense store bursts are measured
//! separately by `write/mw-rcu-store` and `write/mw-rcu-visibility`.
//!
//! Backends differ in what a writer may do. arc-swap writers publish a fresh
//! `Arc` per store. smr-swap's `store` needs `&mut self`, so a single writer
//! owns the container outright; multi-writer configurations use `lfrlock`,
//! which reads through smr-swap without locking and serializes only writes.
//! Readers pin and deref (mw-rcu, smr-swap) or load a guard (arc-swap); the
//! cached arc-swap backend revalidates one thread-local `Cache` per reader.

use std::{
    hint::black_box,
    sync::{
        Arc, Barrier, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
};

use arc_swap::{ArcSwap, Cache};
use lfrlock::LfrLock;
use mw_rcu::MwRcu;
use smr_swap::{Accelerated, Backend as BarrierBackend, SmrSwap};

/// Keep benchmark results independent of the library default.
const MW_RCU_CAPACITY: usize = 8192;

fn accelerated_backend() -> Option<Accelerated> {
    static ACCELERATED: OnceLock<Option<Accelerated>> = OnceLock::new();
    *ACCELERATED.get_or_init(|| Accelerated::try_init().ok())
}

/// Snapshots each writer publishes per round.
const WRITES_PER_ROUND: u64 = 1;

/// Pin+load cycles each reader performs per round. Large enough that the
/// barrier hand-off is amortized for every backend.
const READS_PER_ROUND: u64 = 262_144;

/// (writers, readers) configurations.
const CONFIGS: &[(usize, usize)] = &[
    (1, 1),
    (1, 2),
    (1, 4),
    (1, 8),
    (1, 16),
    (1, 32),
    (2, 2),
    (2, 4),
    (4, 4),
    (4, 8),
    (4, 16),
    (4, 32),
    (8, 8),
    (8, 16),
    (8, 32),
    (16, 16),
    (16, 32),
    (32, 32),
];

/// Compared backends.
#[derive(Clone, Copy)]
enum Backend {
    MwRcu,
    ArcSwap,
    ArcSwapCache,
    SmrSwapPortable,
    SmrSwapAccelerated,
}

impl Backend {
    const ALL: [Self; 5] = [
        Self::MwRcu,
        Self::ArcSwap,
        Self::ArcSwapCache,
        Self::SmrSwapPortable,
        Self::SmrSwapAccelerated,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::MwRcu => "mw-rcu",
            Self::ArcSwap => "arc-swap",
            Self::ArcSwapCache => "arc-swap-cache",
            Self::SmrSwapPortable => "smr-swap-portable",
            Self::SmrSwapAccelerated => "smr-swap-accelerated",
        }
    }

    fn harness(self, writers: usize, readers: usize) -> Harness {
        match self {
            Self::MwRcu => harness_mw_rcu(writers, readers),
            Self::ArcSwap => harness_arc_swap(writers, readers),
            Self::ArcSwapCache => harness_arc_swap_cache(writers, readers),
            Self::SmrSwapPortable => harness_smr_swap_portable(writers, readers),
            Self::SmrSwapAccelerated => harness_smr_swap_accelerated(writers, readers),
        }
    }
}

/// Barrier for one body plus every worker, and the shutdown flag.
fn new_sync(workers: usize) -> (Arc<Barrier>, Arc<AtomicBool>) {
    (
        Arc::new(Barrier::new(workers + 1)),
        Arc::new(AtomicBool::new(false)),
    )
}

/// One round: release all workers, then wait until every one arrived at the
/// completion barrier.
fn round_body(harness: &Harness) {
    harness.barrier.wait();
    harness.barrier.wait();
}

/// Persistent worker loop: wait for a new round number, run `op` once per
/// element with a deterministic payload, ack, repeat. `init` runs once at
/// thread start so thread-bound or per-thread handles are built outside the
/// timed region.
fn worker_loop<Op: FnMut(u64)>(
    barrier: &Barrier,
    stop: &AtomicBool,
    ops: u64,
    init: impl FnOnce() -> Op,
) {
    let mut op = init();
    let mut round = 0u64;
    loop {
        barrier.wait();
        if stop.load(Ordering::Relaxed) {
            return;
        }
        round = round.wrapping_add(1);
        let base = round.wrapping_mul(ops);
        for i in 0..ops {
            op(base.wrapping_add(i));
        }
        barrier.wait();
    }
}

/// Worker threads plus the shared state they synchronize against.
struct Harness {
    barrier: Arc<Barrier>,
    stop: Arc<AtomicBool>,
    workers: Vec<JoinHandle<()>>,
    _container: Container,
}

impl Drop for Harness {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        // Releases every worker from its start barrier; it observes `stop` and
        // exits without waiting for a completion generation.
        self.barrier.wait();
        // Workers are spawned writers first, readers last, so joining in
        // reverse stops every reader before any writer. The single-writer
        // smr-swap harness relies on that: its writer owns the container and
        // drops it only after all readers are gone.
        for worker in self.workers.drain(..).rev() {
            let _ = worker.join();
        }
    }
}

/// Keeps the backend container alive until every worker is joined. For mw-rcu
/// this also keeps the aggregator thread alive. `None` when the container is
/// owned by a worker instead.
struct Container {
    _keepalive: Option<Box<dyn Send>>,
}

fn spawn_worker<Op: FnMut(u64) + Send + 'static>(
    barrier: &Arc<Barrier>,
    stop: &Arc<AtomicBool>,
    ops: u64,
    name: String,
    init: impl FnOnce() -> Op + Send + 'static,
) -> JoinHandle<()> {
    let barrier = Arc::clone(barrier);
    let stop = Arc::clone(stop);
    thread::Builder::new()
        .name(name)
        .spawn(move || worker_loop(&barrier, &stop, ops, init))
        .expect("spawn matrix worker")
}

/// mw-rcu workers: writers store snapshots through their own ring, readers
/// pin and deref. Reader and writer handles are thread-local, so each worker
/// thread builds its own through the shared container.
fn harness_mw_rcu(writers: usize, readers: usize) -> Harness {
    let rcu = Arc::new(MwRcu::builder().capacity(MW_RCU_CAPACITY).build(0u64));
    let (barrier, stop) = new_sync(writers + readers);
    let mut workers = Vec::with_capacity(writers + readers);
    for i in 0..writers {
        let rcu = Arc::clone(&rcu);
        workers.push(spawn_worker(
            &barrier,
            &stop,
            WRITES_PER_ROUND,
            format!("matrix-mwrcu-w{i}"),
            move || {
                let mut writer = rcu.writer();
                move |payload| {
                    writer.store(payload).expect("container alive");
                }
            },
        ));
    }
    for i in 0..readers {
        let rcu = Arc::clone(&rcu);
        workers.push(spawn_worker(
            &barrier,
            &stop,
            READS_PER_ROUND,
            format!("matrix-mwrcu-r{i}"),
            move || {
                let mut reader = rcu.reader();
                move |_| {
                    let guard = reader.pin();
                    black_box(&*guard);
                }
            },
        ));
    }
    Harness {
        barrier,
        stop,
        workers,
        _container: Container {
            _keepalive: Some(Box::new(rcu)),
        },
    }
}

/// Spawns the writer threads shared by the arc-swap backends: each store
/// publishes a fresh `Arc`, the honest per-op cost of the pattern.
fn spawn_arc_swap_writers(
    arc: &Arc<ArcSwap<u64>>,
    barrier: &Arc<Barrier>,
    stop: &Arc<AtomicBool>,
    writers: usize,
    prefix: &'static str,
) -> Vec<JoinHandle<()>> {
    (0..writers)
        .map(|i| {
            let arc = Arc::clone(arc);
            spawn_worker(
                barrier,
                stop,
                WRITES_PER_ROUND,
                format!("{prefix}-w{i}"),
                move || move |payload| arc.store(Arc::new(payload)),
            )
        })
        .collect()
}

/// arc-swap baseline workers: readers load a guard.
fn harness_arc_swap(writers: usize, readers: usize) -> Harness {
    let arc = Arc::new(ArcSwap::from_pointee(0u64));
    let (barrier, stop) = new_sync(writers + readers);
    let mut workers = spawn_arc_swap_writers(&arc, &barrier, &stop, writers, "matrix-arcswap");
    for i in 0..readers {
        let arc = Arc::clone(&arc);
        workers.push(spawn_worker(
            &barrier,
            &stop,
            READS_PER_ROUND,
            format!("matrix-arcswap-r{i}"),
            move || {
                move |_| {
                    let guard = arc.load();
                    black_box(&*guard);
                }
            },
        ));
    }
    Harness {
        barrier,
        stop,
        workers,
        _container: Container {
            _keepalive: Some(Box::new(arc)),
        },
    }
}

/// arc-swap cached workers: each reader revalidates its own `Cache` instead of
/// loading the shared `Arc` on every access.
fn harness_arc_swap_cache(writers: usize, readers: usize) -> Harness {
    let arc = Arc::new(ArcSwap::from_pointee(0u64));
    let (barrier, stop) = new_sync(writers + readers);
    let mut workers =
        spawn_arc_swap_writers(&arc, &barrier, &stop, writers, "matrix-arcswap-cache");
    for i in 0..readers {
        let arc = Arc::clone(&arc);
        workers.push(spawn_worker(
            &barrier,
            &stop,
            READS_PER_ROUND,
            format!("matrix-arcswap-cache-r{i}"),
            move || {
                let mut cache: Cache<Arc<ArcSwap<u64>>, Arc<u64>> = Cache::new(arc);
                move |_| {
                    black_box(&**cache.load());
                }
            },
        ));
    }
    Harness {
        barrier,
        stop,
        workers,
        _container: Container {
            _keepalive: Some(Box::new(arc)),
        },
    }
}

/// smr-swap with a single writer: it owns the container outright and stores
/// without locking. `LocalReader` only holds a weak reference to the shared
/// state, so every reader handle is created before the container moves.
fn harness_smr_single<B: BarrierBackend + 'static>(
    container: SmrSwap<u64, B>,
    readers: usize,
    kind: &'static str,
) -> Harness {
    let (barrier, stop) = new_sync(readers + 1);
    let mut workers = Vec::with_capacity(readers + 1);
    let locals: Vec<_> = (0..readers).map(|_| container.local_reader()).collect();
    workers.push(spawn_worker(
        &barrier,
        &stop,
        WRITES_PER_ROUND,
        format!("matrix-smr-{kind}-w0"),
        move || {
            let mut container = container;
            move |payload| container.try_store(payload).expect("smr-swap store")
        },
    ));
    for (i, local) in locals.into_iter().enumerate() {
        workers.push(spawn_worker(
            &barrier,
            &stop,
            READS_PER_ROUND,
            format!("matrix-smr-{kind}-r{i}"),
            move || {
                move |_| {
                    let guard = local.load();
                    black_box(&*guard);
                }
            },
        ));
    }
    Harness {
        barrier,
        stop,
        workers,
        _container: Container { _keepalive: None },
    }
}

/// smr-swap with multiple writers: `lfrlock` is the multi-writer wrapper built
/// on smr-swap, keeping reads lock-free and serializing only writes on its
/// internal `Mutex`.
fn harness_smr_multi<B: BarrierBackend + 'static>(
    lock: LfrLock<u64, B>,
    writers: usize,
    readers: usize,
    kind: &'static str,
) -> Harness {
    let (barrier, stop) = new_sync(writers + readers);
    let mut workers = Vec::with_capacity(writers + readers);
    let factory = lock.factory();
    for i in 0..writers {
        let factory = factory.clone();
        workers.push(spawn_worker(
            &barrier,
            &stop,
            WRITES_PER_ROUND,
            format!("matrix-smr-{kind}-w{i}"),
            move || {
                let lock = factory.create();
                move |payload| lock.try_store(payload).expect("lfrlock store")
            },
        ));
    }
    for i in 0..readers {
        let factory = factory.clone();
        workers.push(spawn_worker(
            &barrier,
            &stop,
            READS_PER_ROUND,
            format!("matrix-smr-{kind}-r{i}"),
            move || {
                let lock = factory.create();
                move |_| {
                    let guard = lock.read();
                    black_box(&*guard);
                }
            },
        ));
    }
    Harness {
        barrier,
        stop,
        workers,
        _container: Container {
            _keepalive: Some(Box::new(lock)),
        },
    }
}

/// smr-swap Portable: a single writer owns the container directly, more writers
/// go through `lfrlock`.
fn harness_smr_swap_portable(writers: usize, readers: usize) -> Harness {
    if writers == 1 {
        harness_smr_single(SmrSwap::new(0u64), readers, "portable")
    } else {
        harness_smr_multi(LfrLock::new(0u64), writers, readers, "portable")
    }
}

/// smr-swap Accelerated: a single writer owns the container directly, more
/// writers go through `lfrlock`. Falls back to Portable when the OS backend is
/// unavailable.
fn harness_smr_swap_accelerated(writers: usize, readers: usize) -> Harness {
    let Some(backend) = accelerated_backend() else {
        return harness_smr_swap_portable(writers, readers);
    };
    if writers == 1 {
        harness_smr_single(SmrSwap::with_backend(0u64, backend), readers, "accelerated")
    } else {
        harness_smr_multi(
            LfrLock::with_backend(0u64, backend),
            writers,
            readers,
            "accelerated",
        )
    }
}

/// Entry id and total ops per round for one configuration.
fn config_entry(w: usize, r: usize) -> (String, u64) {
    let ops = w as u64 * WRITES_PER_ROUND + r as u64 * READS_PER_ROUND;
    (format!("w{w}r{r}"), ops)
}

fn main() {
    let mut builder = tourbillon::RegistryBuilder::new();
    for &(w, r) in CONFIGS {
        let (suffix, elements) = config_entry(w, r);
        for backend in Backend::ALL {
            let name = backend.name();
            let id = format!("matrix/{name}/{suffix}");
            builder = builder.bench(
                tourbillon::bench_with_setup(&id, move || backend.harness(w, r), round_body)
                    .group(["matrix", name])
                    .throughput(tourbillon::Throughput::Elements(elements)),
            );
        }
    }
    tourbillon::main_with(builder);
}
