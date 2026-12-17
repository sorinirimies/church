//! Compare cache operations against a list model of LRU or LFU eviction with expiry, driven by an injected clock. Mirrors `cache_model` (FIFO).
#![no_main]

use church_resilience::{Cache, CacheConfig, EvictionStrategy, ManualClock};
use libfuzzer_sys::fuzz_target;
use std::{sync::Arc, time::Duration};

/// One entry of the model: the same rules as `church-resilience`'s own model test.
#[derive(Clone, Copy)]
struct Entry {
    key: u8,
    value: u8,
    created: u64,
    born: u64,
    last_use: u64,
    count: u64,
}

fuzz_target!(|data: &[u8]| {
    let [strategy, limit, ttl, ops @ ..] = data else {
        return;
    };
    let lfu = strategy % 2 == 1;
    let eviction = if lfu {
        EvictionStrategy::Lfu
    } else {
        EvictionStrategy::Lru
    };
    let limit = usize::from(limit % 8) + 1;
    let ttl_ms = (ttl % 4 != 0).then(|| u64::from(ttl % 16) + 1);
    let clock = ManualClock::new();
    let cache: Cache<u8, u8> = Cache::new(
        CacheConfig {
            max_size: limit,
            ttl: ttl_ms.map(Duration::from_millis),
            eviction,
        },
        Arc::new(clock.clone()),
    );
    let expired = |e: &Entry, now: u64| ttl_ms.is_some_and(|t| now - e.created >= t);
    let mut model: Vec<Entry> = Vec::new();
    let (mut now, mut uses, mut evictions) = (0u64, 0u64, 0u64);
    for op in ops.chunks_exact(3).take(512) {
        let (key, value) = (op[1] % 12, op[2]);
        let pos = model.iter().position(|e| e.key == key);
        match op[0] % 6 {
            0 => {
                if let Some(i) = pos {
                    // replacing is not an eviction
                    model.remove(i);
                } else if model.len() == limit {
                    // an expired entry goes first, the one put first among them; else the strategy's pick
                    let victim = match model
                        .iter()
                        .enumerate()
                        .filter(|(_, e)| expired(e, now))
                        .min_by_key(|(_, e)| e.born)
                    {
                        Some((i, _)) => i,
                        None => (0..model.len())
                            .min_by_key(|&i| {
                                let e = &model[i];
                                if lfu {
                                    (e.count, e.last_use)
                                } else {
                                    (0, e.last_use)
                                }
                            })
                            .expect("a full model holds an entry"),
                    };
                    model.remove(victim);
                    evictions += 1;
                }
                uses += 1;
                model.push(Entry {
                    key,
                    value,
                    created: now,
                    born: uses,
                    last_use: uses,
                    count: 0,
                });
                cache.put(key, value);
            }
            1 => {
                let expected = match pos {
                    Some(i) if expired(&model[i], now) => {
                        model.remove(i);
                        evictions += 1;
                        None
                    }
                    Some(i) => {
                        uses += 1;
                        let e = &mut model[i];
                        e.last_use = uses;
                        e.count += 1;
                        Some(e.value)
                    }
                    None => None,
                };
                assert_eq!(cache.get(&key), expected);
            }
            2 => {
                let expected = pos.map(|i| model.remove(i).value);
                assert_eq!(cache.remove(&key), expected);
            }
            3 => {
                let delta = u64::from(value % 32);
                now += delta;
                clock.advance_ms(delta);
            }
            4 => {
                model.clear();
                cache.clear();
            }
            _ => {
                let before = model.len();
                model.retain(|e| !expired(e, now));
                let removed = before - model.len();
                evictions += u64::try_from(removed).expect("a count fits in u64");
                assert_eq!(cache.clean_up(), removed);
            }
        }
        let stats = cache.statistics();
        assert_eq!(stats.size, model.len());
        assert_eq!(stats.evictions, evictions);
        for key in 0..12 {
            assert_eq!(
                cache.contains_key(&key),
                model.iter().any(|e| e.key == key && !expired(e, now))
            );
        }
    }
});
