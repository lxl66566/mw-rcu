//! Dense multi-writer store rounds, with submission and visibility measured separately.
//!
//! Every writer submits 4096 values per round. `store-submit` uses four writers and times only the
//! barrier-delimited burst; its reported store-call rate is a lower bound that includes the two
//! barrier hand-offs and any ring backpressure. An arc-swap call also publishes synchronously,
//! while an mw-rcu call enqueues asynchronously, so this pair compares invocation cost rather than
//! a common visibility guarantee. The two `final-visible` pairs use one writer and time the same
//! burst, one final store, and a spin until that unique value is observed. They have no throughput
//! column: a round containing submission, coalescing, scheduling, and observation is not a
//! store-only rate. A single writer ensures that no older value from another ring can supersede
//! the marker before it is observed.
//!
//! The `load` pair observes arc-swap with `ArcSwap::load`; the `cached` pair uses one
//! `arc_swap::Cache` on the observing thread. Cached and uncached arc-swap writes are identical, so
//! only the observation path differs. `mw-rcu` uses its cached reader in both pairs. The reported
//! A/B ratio and each arm's time describe one complete round, including both barrier hand-offs.
//!
//! Set `MW_RCU_BENCH_PROGRESS=1` to print each mw-rcu visibility fixture's completed rounds,
//! submitted stores, and observed publication-version delta when it is dropped. Versions count
//! aggregator publications, not stores, so coalescing is visible in that progress summary.
//!
//! A bounded run of the whole target:
//!
//! ```text
//! cargo bench --bench dense -- --max-time 5s --max-suite-time 30s
//! ```
//!
//! Filters such as `dense/store-submit`, `final-visible/w1/load`, or an exact pair id select an
//! individual workload. Use `--no-ab` for only the arm timings without the interleaved ratio.

use std::{
    hint::spin_loop,
    sync::{
        Arc, Barrier,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use arc_swap::{ArcSwap, Cache};
use mw_rcu::{MwRcu, Reader};

/// Keep benchmark results independent of the library default.
const MW_RCU_CAPACITY: usize = 8192;
const WRITERS: usize = 4;
const STORES_PER_WRITER: u64 = 4096;
const STORES_PER_ROUND: u64 = WRITERS as u64 * STORES_PER_WRITER;
const VISIBILITY_DEADLINE: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Backend {
    MwRcu,
    ArcSwap,
    ArcSwapCache,
}

impl Backend {
    fn name(self) -> &'static str {
        match self {
            Self::MwRcu => "mw-rcu",
            Self::ArcSwap => "arc-swap",
            Self::ArcSwapCache => "arc-swap-cache",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Submission,
    FinalVisible,
}

struct Container {
    _keepalive: Box<dyn Send>,
}

enum Observer {
    MwRcu {
        reader: Reader<u64>,
        initial_version: usize,
    },
    ArcSwap(Arc<ArcSwap<u64>>),
    ArcSwapCache(Cache<Arc<ArcSwap<u64>>, Arc<u64>>),
}

struct Harness {
    backend: Backend,
    mode: Mode,
    barrier: Arc<Barrier>,
    stop: Arc<AtomicBool>,
    workers: Vec<JoinHandle<()>>,
    observer: Observer,
    rounds: u64,
    writers: usize,
    _container: Container,
}

impl Harness {
    fn new(backend: Backend, mode: Mode) -> Self {
        let writers = match mode {
            Mode::Submission => WRITERS,
            Mode::FinalVisible => 1,
        };
        let barrier = Arc::new(Barrier::new(writers + 1));
        let stop = Arc::new(AtomicBool::new(false));
        let mut workers = Vec::with_capacity(writers);
        let (container, observer) = match backend {
            Backend::MwRcu => {
                let rcu = Arc::new(MwRcu::builder().capacity(MW_RCU_CAPACITY).build(0));
                for writer in 0..writers {
                    let rcu = Arc::clone(&rcu);
                    workers.push(spawn_writer(&barrier, &stop, mode, writer, move || {
                        let mut writer = rcu.writer();
                        move |value| {
                            writer.store(value).expect("container alive");
                        }
                    }));
                }
                let reader = rcu.reader();
                let initial_version = reader.version();
                (
                    Container {
                        _keepalive: Box::new(rcu),
                    },
                    Observer::MwRcu {
                        reader,
                        initial_version,
                    },
                )
            },
            Backend::ArcSwap | Backend::ArcSwapCache => {
                let arc = Arc::new(ArcSwap::from_pointee(0));
                for writer in 0..writers {
                    let arc = Arc::clone(&arc);
                    workers.push(spawn_writer(&barrier, &stop, mode, writer, move || {
                        move |value| arc.store(Arc::new(value))
                    }));
                }
                let observer = if backend == Backend::ArcSwapCache {
                    Observer::ArcSwapCache(Cache::new(Arc::clone(&arc)))
                } else {
                    Observer::ArcSwap(Arc::clone(&arc))
                };
                (
                    Container {
                        _keepalive: Box::new(arc),
                    },
                    observer,
                )
            },
        };
        Self {
            backend,
            mode,
            barrier,
            stop,
            workers,
            observer,
            rounds: 0,
            writers,
            _container: container,
        }
    }

    fn run(&mut self) {
        self.barrier.wait();
        self.barrier.wait();
        self.rounds += 1;
        if self.mode == Mode::FinalVisible {
            self.wait_for_final_value(u64::MAX - self.rounds);
        }
    }

    fn wait_for_final_value(&mut self, target: u64) {
        let deadline = Instant::now() + VISIBILITY_DEADLINE;
        let mut spins = 0u32;
        loop {
            let observed = match &mut self.observer {
                Observer::MwRcu { reader, .. } => *reader.pin(),
                Observer::ArcSwap(arc) => **arc.load(),
                Observer::ArcSwapCache(cache) => **cache.load(),
            };
            if observed == target {
                return;
            }
            if spins % 1024 == 0 {
                assert!(
                    Instant::now() < deadline,
                    "final value was not visible within {VISIBILITY_DEADLINE:?}"
                );
            }
            spins = spins.wrapping_add(1);
            spin_loop();
        }
    }

    fn print_progress(&self) {
        if self.mode != Mode::FinalVisible || std::env::var_os("MW_RCU_BENCH_PROGRESS").is_none() {
            return;
        }
        if let Observer::MwRcu {
            reader,
            initial_version,
        } = &self.observer
        {
            eprintln!(
                "dense/progress/backend={} rounds={} submitted_stores={} \
                 publication_version_delta={}",
                self.backend.name(),
                self.rounds,
                self.rounds * (self.writers as u64 * STORES_PER_WRITER + 1),
                reader.version() - initial_version
            );
        }
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.barrier.wait();
        for worker in self.workers.drain(..) {
            worker.join().expect("dense writer panicked");
        }
        self.print_progress();
    }
}

fn spawn_writer<Store>(
    barrier: &Arc<Barrier>,
    stop: &Arc<AtomicBool>,
    mode: Mode,
    writer_index: usize,
    init: impl FnOnce() -> Store + Send + 'static,
) -> JoinHandle<()>
where
    Store: FnMut(u64) + Send + 'static,
{
    let barrier = Arc::clone(barrier);
    let stop = Arc::clone(stop);
    thread::Builder::new()
        .name(format!("dense-{writer_index}"))
        .spawn(move || {
            let mut store = init();
            let mut round = 0u64;
            loop {
                barrier.wait();
                if stop.load(Ordering::Relaxed) {
                    return;
                }
                round += 1;
                for sequence in 0..STORES_PER_WRITER {
                    let value = (round << 32) | ((writer_index as u64) << 24) | sequence;
                    store(value);
                }
                barrier.wait();
                if mode == Mode::FinalVisible && writer_index == 0 {
                    store(u64::MAX - round);
                }
            }
        })
        .expect("spawn dense writer")
}

fn body(backend: Backend, mode: Mode) -> impl FnMut() {
    let mut harness = Harness::new(backend, mode);
    move || harness.run()
}

fn register_pair(
    builder: tourbillon::RegistryBuilder,
    id: &str,
    mode: Mode,
    baseline: Backend,
) -> tourbillon::RegistryBuilder {
    let pair = tourbillon::ab_pair_state(
        id,
        || (),
        move |_| body(Backend::MwRcu, mode),
        move |_| body(baseline, mode),
    )
    .with_arm_names(Backend::MwRcu.name(), baseline.name())
    // Each arm already owns four OS writer threads; multiplying entire fixtures across code-layout
    // copies adds substantial scheduler noise without improving the workload comparison.
    .layout_copies(1)
    .min_pairs(16)
    .confirm_draws(0);
    let pair = if mode == Mode::Submission {
        pair.throughput(tourbillon::Throughput::Elements(STORES_PER_ROUND))
    } else {
        pair
    };
    builder.ab_pair(pair)
}

fn main() {
    let builder = tourbillon::RegistryBuilder::new();
    let builder = register_pair(
        builder,
        "dense/store-submit/w4",
        Mode::Submission,
        Backend::ArcSwap,
    );
    let builder = register_pair(
        builder,
        "dense/final-visible/w1/load",
        Mode::FinalVisible,
        Backend::ArcSwap,
    );
    let builder = register_pair(
        builder,
        "dense/final-visible/w1/cached",
        Mode::FinalVisible,
        Backend::ArcSwapCache,
    );
    tourbillon::main_with(builder);
}
