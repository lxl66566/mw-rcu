//! Benchmarks: mw-rcu hot paths against arc-swap (guard load, Cache) and
//! smr-swap (accelerated pin, portable fallback), all in the same binary.
//!
//! Thread-bound handles (readers, writers, caches) live in a thread-local
//! fixture so per-iteration cost excludes construction. The measured contract
//! is the full read: guard creation, deref, and drop.

use std::{
    cell::RefCell,
    hint::black_box,
    sync::{Arc, OnceLock},
};

use arc_swap::{ArcSwap, Cache};
use mw_rcu::MwRcu;
use smr_swap::{Accelerated, SmrSwap};

/// Keep benchmark results independent of the library default.
const MW_RCU_CAPACITY: usize = 8192;

fn accelerated_backend() -> Option<Accelerated> {
    static ACCELERATED: OnceLock<Option<Accelerated>> = OnceLock::new();
    *ACCELERATED.get_or_init(|| Accelerated::try_init().ok())
}

enum SmrFixture {
    Portable {
        _swap: SmrSwap<u64>,
        reader: smr_swap::LocalReader<u64>,
    },
    Accelerated {
        _swap: SmrSwap<u64, Accelerated>,
        reader: smr_swap::LocalReader<u64, Accelerated>,
    },
}

impl SmrFixture {
    fn new() -> Self {
        if let Some(backend) = accelerated_backend() {
            let swap = SmrSwap::with_backend(0, backend);
            let reader = swap.local_reader();
            Self::Accelerated {
                _swap: swap,
                reader,
            }
        } else {
            let swap = SmrSwap::new(0);
            let reader = swap.local_reader();
            Self::Portable {
                _swap: swap,
                reader,
            }
        }
    }

    #[inline]
    fn read(&self) {
        match self {
            Self::Portable { reader, .. } => {
                let guard = reader.load();
                black_box(&*guard);
            },
            Self::Accelerated { reader, .. } => {
                let guard = reader.load();
                black_box(&*guard);
            },
        }
    }
}

struct Fixtures {
    /// Held alive so the aggregator thread outlives the reader/writer handles.
    _rcu: MwRcu<u64>,
    rcu_reader: mw_rcu::Reader<u64>,
    rcu_uncached_reader: mw_rcu::UncachedReader<u64>,
    rcu_writer: mw_rcu::Writer<u64>,
    // Shared container for the Cache handle; the cache clones the Arc handle once.
    arc: Arc<ArcSwap<u64>>,
    cache: Cache<Arc<ArcSwap<u64>>, Arc<u64>>,
    smr: SmrFixture,
    // Monotonic store counter used as the store payload. Distinct increasing values
    // let the visibility bench wait on the published value, not the version counter.
    next_version: usize,
}

impl Fixtures {
    fn new() -> Self {
        let rcu = MwRcu::builder().capacity(MW_RCU_CAPACITY).build(0);
        let rcu_reader = rcu.reader();
        let rcu_uncached_reader = rcu.uncached_reader();
        let rcu_writer = rcu.writer();
        let arc = Arc::new(ArcSwap::new(Arc::new(0u64)));
        let cache = Cache::new(Arc::clone(&arc));
        let smr = SmrFixture::new();
        Self {
            _rcu: rcu,
            rcu_reader,
            rcu_uncached_reader,
            rcu_writer,
            arc,
            cache,
            smr,
            next_version: 0,
        }
    }
}

thread_local! {
    static FX: RefCell<Fixtures> = RefCell::new(Fixtures::new());
}

#[tourbillon::bench(name = "read/mw-rcu")]
fn read_mw_rcu() {
    FX.with_borrow_mut(|fx| {
        let guard = fx.rcu_reader.pin();
        black_box(&*guard);
    });
}

#[tourbillon::bench(name = "read/mw-rcu-uncached")]
fn read_mw_rcu_uncached() {
    FX.with_borrow_mut(|fx| {
        let guard = fx.rcu_uncached_reader.pin();
        black_box(&*guard);
    });
}

#[tourbillon::bench(name = "read/arc-swap-load")]
fn read_arc_swap_load() {
    FX.with_borrow_mut(|fx| {
        let guard = fx.arc.load();
        black_box(&*guard);
    });
}

#[tourbillon::bench(name = "read/arc-swap-cache")]
fn read_arc_swap_cache() {
    FX.with_borrow_mut(|fx| {
        let guard = fx.cache.load();
        black_box(&**guard);
    });
}

#[tourbillon::bench(name = "read/smr-swap-accelerated")]
fn read_smr_swap() {
    FX.with_borrow_mut(|fx| {
        fx.smr.read();
    });
}

#[tourbillon::bench(name = "write/mw-rcu-store")]
fn write_mw_rcu() {
    FX.with_borrow_mut(|fx| {
        fx.rcu_writer.store(1).expect("container alive");
    });
}

/// Store-to-visible latency: submit, then spin until the published value equals the
/// stored one. Waiting on the value (each payload is a distinct increasing u64, and
/// the next store happens only after this one is visible) terminates even if a
/// publication ever coalesces multiple stores — unlike waiting on the global
/// version counter, which assumes exactly one publication per store. Expect a
/// tick-scale number, not nanoseconds.
#[tourbillon::bench(name = "write/mw-rcu-visibility")]
fn write_mw_rcu_visibility() {
    FX.with_borrow_mut(|fx| {
        fx.next_version += 1;
        let target = fx.next_version as u64;
        fx.rcu_writer.store(target).expect("container alive");
        while *fx.rcu_reader.pin() != target {
            std::hint::spin_loop();
        }
    });
}

/// End-to-end compare: store then immediately read back through the container.
#[tourbillon::bench(name = "mixed/mw-rcu-store-and-read")]
fn mixed_mw_rcu() {
    FX.with_borrow_mut(|fx| {
        fx.next_version += 1;
        let target = fx.next_version;
        fx.rcu_writer.store(target as u64).expect("container alive");
        let guard = fx.rcu_reader.pin();
        black_box(&*guard);
    });
}

fn main() {
    tourbillon::main();
}
