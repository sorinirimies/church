//! A tiny random number generator for jitter: no dependency, deterministic when seeded (so a test can pin the jitter down).

use core::sync::atomic::{AtomicUsize, Ordering};

/// Moves on with every seed taken, so two generators made at the same moment differ. A `usize`: 64-bit atomics are missing on many small chips.
static COUNTER: AtomicUsize = AtomicUsize::new(0x9E37_79B9);

/// xorshift64*: fast, small, good enough for spreading retries apart (it is not for anything that needs unpredictability).
#[derive(Debug, Clone)]
pub struct Rng(u64);

impl Rng {
    /// A generator that always gives the same numbers for the same `seed`.
    #[must_use]
    pub fn seeded(seed: u64) -> Self {
        // an all-zero state would stay zero
        Self(if seed == 0 {
            0x2545_F491_4F6C_DD1D
        } else {
            seed
        })
    }

    /// A different seed on every call: the time (with the standard library), a counter and the address of a local. Without the standard library there
    /// is no time, so two runs of a program may start the same way: seed it yourself ([`seeded`](Self::seeded)) from a hardware random source.
    #[must_use]
    pub fn from_entropy() -> Self {
        #[cfg(feature = "std")]
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos() as u64);
        #[cfg(not(feature = "std"))]
        let nanos = 0u64;
        let local = 0u8;
        let addr = core::ptr::addr_of!(local) as usize as u64;
        let c = COUNTER.fetch_add(0x9E37_79B9, Ordering::Relaxed) as u64;
        Self::seeded(nanos ^ addr.rotate_left(17) ^ c.wrapping_mul(0x9E37_79B9_7F4A_7C15))
    }

    /// A number in `[0, 1)`.
    pub fn next_f64(&mut self) -> f64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        let out = x.wrapping_mul(0x2545_F491_4F6C_DD1D);
        // the top 53 bits as a fraction
        (out >> 11) as f64 / (1u64 << 53) as f64
    }
}
