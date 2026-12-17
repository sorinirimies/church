//! A small model of the cache's age index and clock/lock ordering, not the production cache itself.
//! Run with `RUSTFLAGS="--cfg loom" LOOM_MAX_PREEMPTIONS=2 cargo test -p church-resilience --release --test loom_cache`.
#![cfg(loom)]

use loom::sync::atomic::{AtomicUsize, Ordering};
use loom::sync::{Arc, Mutex};
use loom::thread;

const TTL: usize = 2;

#[derive(Default)]
struct Model {
    clock: AtomicUsize,
    // In insertion order, like the production by_age index: (key, created_ms).
    entries: Mutex<Vec<(usize, usize)>>,
}

impl Model {
    fn put(&self, key: usize, old_order: bool) {
        // Deliberate mutant: the former implementation sampled before locking.
        let early = old_order.then(|| self.clock.load(Ordering::SeqCst));
        let mut entries = self.entries.lock().unwrap();
        let now = early.unwrap_or_else(|| self.clock.load(Ordering::SeqCst));
        entries.retain(|(k, _)| *k != key);
        assert!(
            entries.last().is_none_or(|(_, created)| *created <= now),
            "age index is not in clock order"
        );
        entries.push((key, now));
    }

    fn get(&self, key: usize) -> bool {
        let mut entries = self.entries.lock().unwrap();
        let now = self.clock.load(Ordering::SeqCst);
        if let Some(i) = entries.iter().position(|(k, _)| *k == key) {
            if now.saturating_sub(entries[i].1) >= TTL {
                entries.remove(i);
                return false;
            }
            return true;
        }
        false
    }

    fn remove(&self, key: usize) {
        self.entries.lock().unwrap().retain(|(k, _)| *k != key);
    }

    fn clean_up(&self) {
        let mut entries = self.entries.lock().unwrap();
        let now = self.clock.load(Ordering::SeqCst);
        while entries
            .first()
            .is_some_and(|(_, created)| now.saturating_sub(*created) >= TTL)
        {
            entries.remove(0);
        }
        assert!(
            entries
                .iter()
                .all(|(_, created)| now.saturating_sub(*created) < TTL),
            "cleanup missed an expired entry"
        );
    }
}

fn exercise(old_order: bool) {
    loom::model(move || {
        let cache = Arc::new(Model::default());
        let a = Arc::clone(&cache);
        let first = thread::spawn(move || {
            a.put(0, old_order);
            let _ = a.get(0);
            a.remove(0);
        });
        let b = Arc::clone(&cache);
        let second = thread::spawn(move || {
            b.clock.store(1, Ordering::SeqCst);
            b.put(1, old_order);
            b.clock.store(2, Ordering::SeqCst);
            b.clean_up();
        });
        first.join().unwrap();
        second.join().unwrap();
        cache.clean_up();
    });
}

#[test]
fn clock_under_lock_preserves_age_order_and_expiry() {
    exercise(false);
}

// Check the model is sensitive to the original bug, not just a tautology.
#[test]
#[should_panic(expected = "age index is not in clock order")]
fn model_finds_clock_before_lock_counterexample() {
    exercise(true);
}
