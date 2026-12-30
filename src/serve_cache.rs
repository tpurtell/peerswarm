//! In-process caches that only a running `peerswarm serve` turns on (#528).
//!
//! CLI commands and tests that call the library directly never call [`enable`], so they always read fresh data. The
//! server process calls it once at start-up; from then on the budget report, the latest-GPU lookup and the GPU history
//! series may be reused for a short time (see each cache for its limit).

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

static ENABLED: AtomicBool = AtomicBool::new(false);

#[cfg(test)]
std::thread_local! {
    static TEST_ENABLED_OVERRIDE: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
static TEST_SERVE_CACHE_LOCK: Mutex<()> = Mutex::new(());

/// Turn the caches on for the rest of this process. Called by `server::run_server`.
pub fn enable() {
    ENABLED.store(true, Ordering::SeqCst);
}

pub fn enabled() -> bool {
    #[cfg(test)]
    if let Some(v) = TEST_ENABLED_OVERRIDE.with(|c| c.get()) {
        return v;
    }
    ENABLED.load(Ordering::Relaxed)
}

/// Enable `serve_cache` only on the current test thread (serialized across tests using this helper)
/// so cache-reuse unit tests never leak process-global caching into sibling parallel tests.
#[cfg(test)]
pub(crate) fn with_enabled_for_test<R>(f: impl FnOnce() -> R) -> R {
    let _serial = TEST_SERVE_CACHE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    struct Guard(Option<bool>);
    impl Drop for Guard {
        fn drop(&mut self) {
            TEST_ENABLED_OVERRIDE.with(|c| c.set(self.0));
        }
    }
    let prev = TEST_ENABLED_OVERRIDE.with(|c| c.replace(Some(true)));
    let _guard = Guard(prev);
    f()
}

/// One cached value for one database file, reused for at most `ttl`, and never after [`TtlSlot::invalidate`].
/// Callers that arrive while a value is being computed wait for it instead of computing it again.
pub struct TtlSlot<T> {
    value: Mutex<Option<(PathBuf, u64, Instant, T)>>,
    generation: AtomicU64,
    compute: Mutex<()>,
}

impl<T: Clone> TtlSlot<T> {
    pub const fn new() -> Self {
        Self { value: Mutex::new(None), generation: AtomicU64::new(0), compute: Mutex::new(()) }
    }

    /// Drop the cached value: the next caller computes a fresh one, and a computation already running is not kept.
    pub fn invalidate(&self) {
        self.generation.fetch_add(1, Ordering::SeqCst);
        *self.value.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }

    fn fresh(&self, key: &Path, ttl: Duration, generation: u64) -> Option<T> {
        let guard = self.value.lock().unwrap_or_else(|e| e.into_inner());
        match guard.as_ref() {
            Some((k, g, at, v)) if k == key && *g == generation && at.elapsed() < ttl => Some(v.clone()),
            _ => None,
        }
    }

    pub fn get_or_compute<E>(&self, key: &Path, ttl: Duration, f: impl FnOnce() -> Result<T, E>) -> Result<T, E> {
        let generation = self.generation.load(Ordering::SeqCst);
        if let Some(v) = self.fresh(key, ttl, generation) {
            return Ok(v);
        }
        let _one = self.compute.lock().unwrap_or_else(|e| e.into_inner());
        let generation = self.generation.load(Ordering::SeqCst);
        if let Some(v) = self.fresh(key, ttl, generation) {
            return Ok(v);
        }
        let v = f()?;
        if self.generation.load(Ordering::SeqCst) == generation {
            *self.value.lock().unwrap_or_else(|e| e.into_inner()) =
                Some((key.to_path_buf(), generation, Instant::now(), v.clone()));
        }
        Ok(v)
    }
}

impl<T: Clone> Default for TtlSlot<T> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[test]
    fn ttl_slot_reuses_within_ttl_and_recomputes_after_invalidate_expiry_or_other_db() {
        let slot: TtlSlot<u32> = TtlSlot::new();
        let calls = Cell::new(0u32);
        let next = || -> Result<u32, ()> {
            calls.set(calls.get() + 1);
            Ok(calls.get())
        };
        let a = Path::new("/scratch/a.db");
        let b = Path::new("/scratch/b.db");
        let long = Duration::from_secs(60);
        assert_eq!(slot.get_or_compute(a, long, next), Ok(1));
        assert_eq!(slot.get_or_compute(a, long, next), Ok(1), "reused within the TTL");
        assert_eq!(slot.get_or_compute(b, long, next), Ok(2), "another database never shares a value");
        slot.invalidate();
        assert_eq!(slot.get_or_compute(b, long, next), Ok(3), "recomputed after invalidate");
        assert_eq!(slot.get_or_compute(b, Duration::ZERO, next), Ok(4), "recomputed once the TTL is over");
        assert_eq!(slot.get_or_compute(b, long, || Err::<u32, &str>("boom")), Ok(4));
        slot.invalidate();
        assert_eq!(slot.get_or_compute(b, long, || Err::<u32, &str>("boom")), Err("boom"), "errors are not cached");
        assert_eq!(slot.get_or_compute(b, long, next), Ok(5));
    }

    #[test]
    fn ttl_slot_does_not_keep_a_value_invalidated_while_it_was_computed() {
        let slot: TtlSlot<u32> = TtlSlot::new();
        let a = Path::new("/scratch/a.db");
        let long = Duration::from_secs(60);
        assert_eq!(slot.get_or_compute(a, long, || { slot.invalidate(); Ok::<u32, ()>(1) }), Ok(1));
        assert_eq!(slot.get_or_compute(a, long, || Ok::<u32, ()>(2)), Ok(2), "the racing value was not stored");
    }
}
