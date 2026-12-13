//! Compare cache operations against a simple FIFO + expiry model driven by an injected clock.
#![no_main]

use church_resilience::{Cache, CacheConfig, EvictionStrategy, ManualClock};
use libfuzzer_sys::fuzz_target;
use std::{collections::VecDeque, sync::Arc, time::Duration};

fuzz_target!(|data: &[u8]| {
    let Some((&limit, ops)) = data.split_first() else {
        return;
    };
    let limit = usize::from(limit % 8) + 1;
    let clock = ManualClock::new();
    const TTL: u64 = 16;
    let cache = Cache::new(
        CacheConfig {
            max_size: limit,
            ttl: Some(Duration::from_millis(TTL)),
            eviction: EvictionStrategy::Fifo,
        },
        Arc::new(clock.clone()),
    );
    let mut model: VecDeque<(u8, u8, u64)> = VecDeque::new();
    let mut now = 0u64;
    for op in ops.chunks_exact(3).take(512) {
        let (key, value) = (op[1] % 12, op[2]);
        let pos = model.iter().position(|&(k, _, _)| k == key);
        match op[0] % 6 {
            0 => {
                if let Some(i) = pos {
                    model.remove(i);
                } else if model.len() == limit {
                    model.pop_front();
                }
                model.push_back((key, value, now));
                cache.put(key, value);
            }
            1 => {
                let expected = pos.and_then(|i| {
                    let (_, value, born) = model[i];
                    if now - born >= TTL {
                        model.remove(i);
                        None
                    } else {
                        Some(value)
                    }
                });
                assert_eq!(cache.get(&key), expected);
            }
            2 => {
                let expected = pos.and_then(|i| model.remove(i)).map(|(_, value, _)| value);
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
                model.retain(|&(_, _, born)| now - born < TTL);
                cache.clean_up();
            }
        }
        for key in 0..12 {
            assert_eq!(
                cache.contains_key(&key),
                model
                    .iter()
                    .any(|&(k, _, born)| k == key && now - born < TTL)
            );
        }
    }
});
