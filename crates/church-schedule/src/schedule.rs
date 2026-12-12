//! The schedule algebra: a recipe that, given what just happened (`I`), says how long to wait before trying again, or that it is done.
//!
//! A [`Schedule`] is a *recipe*: it holds no state, so one schedule can drive any number of runs. [`Schedule::start`] makes the state of one run (how many
//! steps so far, the current delay) as a [`Stepper`]: call it with the input of each round; `Some(delay)` means go again after that long, `None` means stop.
//!
//! Combine them: `exponential(..).jittered(0.1).and(recurs(5))` is "exponential backoff with 10 % jitter, at most 5 retries".

use crate::rng::Rng;
use alloc::boxed::Box;
use alloc::sync::Arc;
use core::time::Duration;

/// The state of one run of a schedule: given the input of a round, the delay before the next round, or `None` to stop.
pub type Stepper<I> = Box<dyn FnMut(&I) -> Option<Duration> + Send>;

/// A recipe for delays between rounds. `I` is what a round produced (the error of a failed attempt for a retry, the value for a repeat).
pub struct Schedule<I> {
    make: Arc<dyn Fn() -> Stepper<I> + Send + Sync>,
}

impl<I> Clone for Schedule<I> {
    fn clone(&self) -> Self {
        Self {
            make: Arc::clone(&self.make),
        }
    }
}

impl<I> core::fmt::Debug for Schedule<I> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Schedule").finish_non_exhaustive()
    }
}

/// `base * factor^n`, saturating at the largest duration instead of overflowing or panicking.
fn scaled(base: Duration, factor: f64, n: u32) -> Duration {
    // zero stays zero however large the factor grows (0 * infinity is not a number, which would otherwise read as "the largest duration")
    if base.is_zero() {
        return Duration::ZERO;
    }
    let exponent = i32::try_from(n).unwrap_or(i32::MAX);
    Duration::try_from_secs_f64(base.as_secs_f64() * powi(factor, exponent))
        .unwrap_or(Duration::MAX)
}

/// `d * by` for a `by` that is not negative, saturating: `Duration::mul_f64` panics when the product does not fit.
fn stretched(d: Duration, by: f64) -> Duration {
    Duration::try_from_secs_f64(d.as_secs_f64() * by).unwrap_or(Duration::MAX)
}

/// `x` to the power `n` by repeated squaring: `f64::powi` needs the standard library.
fn powi(x: f64, n: i32) -> f64 {
    let (mut base, mut e, mut out) = (x, n.unsigned_abs(), 1.0);
    while e > 0 {
        if e & 1 == 1 {
            out *= base;
        }
        base *= base;
        e >>= 1;
    }
    if n < 0 { 1.0 / out } else { out }
}

fn sane_factor(factor: f64) -> f64 {
    if factor.is_finite() && factor > 0.0 {
        factor
    } else {
        1.0
    }
}

impl<I: 'static> Schedule<I> {
    /// A schedule from a function that makes the state of one run.
    pub fn from_fn(make: impl Fn() -> Stepper<I> + Send + Sync + 'static) -> Self {
        Self {
            make: Arc::new(make),
        }
    }

    /// The state of one run: a fresh stepper, starting from the beginning.
    pub fn start(&self) -> Stepper<I> {
        (self.make)()
    }

    /// Adapt the input to reuse this schedule for another input type. Each run has its own stepper.
    ///
    /// ```
    /// use church_schedule::Schedule;
    /// use core::time::Duration;
    /// let schedule = Schedule::constant(Duration::from_millis(5))
    ///     .while_input(|code: &u16| *code == 503)
    ///     .contramap(|error: &(u16, &str)| error.0);
    /// assert_eq!(schedule.start()(&(503, "unavailable")), Some(Duration::from_millis(5)));
    /// ```
    #[must_use]
    pub fn contramap<J: 'static>(self, f: impl Fn(&J) -> I + Send + Sync + 'static) -> Schedule<J> {
        let f = Arc::new(f);
        Schedule::from_fn(move || {
            let mut step = self.start();
            let f = Arc::clone(&f);
            Box::new(move |input| step(&f(input)))
        })
    }

    /// Go again immediately, `n` times, then stop. As a retry schedule this means `n` retries.
    #[must_use]
    pub fn recurs(n: u32) -> Self {
        Self::from_fn(move || {
            let mut done = 0;
            Box::new(move |_| {
                if done < n {
                    done += 1;
                    Some(Duration::ZERO)
                } else {
                    None
                }
            })
        })
    }

    /// Go again immediately, for ever.
    #[must_use]
    pub fn forever() -> Self {
        Self::from_fn(|| Box::new(|_| Some(Duration::ZERO)))
    }

    /// Always the same delay, for ever (stop it with [`and`](Self::and) [`recurs`](Self::recurs) or [`take`](Self::take)).
    #[must_use]
    pub fn constant(delay: Duration) -> Self {
        Self::from_fn(move || Box::new(move |_| Some(delay)))
    }

    /// `base`, `2 * base`, `3 * base`, ...
    #[must_use]
    pub fn linear(base: Duration) -> Self {
        Self::from_fn(move || {
            let mut n = 0u32;
            Box::new(move |_| {
                n = n.saturating_add(1);
                Some(base.saturating_mul(n))
            })
        })
    }

    /// `base`, `base * factor`, `base * factor^2`, ... A `factor` that is not a positive number counts as 1 (a constant delay).
    #[must_use]
    pub fn exponential(base: Duration, factor: f64) -> Self {
        let factor = sane_factor(factor);
        Self::from_fn(move || {
            let mut n = 0u32;
            Box::new(move |_| {
                let d = scaled(base, factor, n);
                n = n.saturating_add(1);
                Some(d)
            })
        })
    }

    /// `base * 1`, `base * 1`, `base * 2`, `base * 3`, `base * 5`, ...
    #[must_use]
    pub fn fibonacci(base: Duration) -> Self {
        Self::from_fn(move || {
            let (mut a, mut b) = (1u64, 1u64);
            Box::new(move |_| {
                let d = base.saturating_mul(u32::try_from(a).unwrap_or(u32::MAX));
                let next = a.saturating_add(b);
                a = b;
                b = next;
                Some(d)
            })
        })
    }

    /// Both schedules must want another round; the delay is the longer of the two. Both advance every round, so their counts stay in step.
    #[must_use]
    pub fn and(self, other: Self) -> Self {
        Self::from_fn(move || {
            let (mut x, mut y) = (self.start(), other.start());
            Box::new(move |i| match (x(i), y(i)) {
                (Some(p), Some(q)) => Some(p.max(q)),
                _ => None,
            })
        })
    }

    /// Either schedule may want another round; the delay is the shorter of the ones that do. Stops when both have stopped.
    #[must_use]
    pub fn or(self, other: Self) -> Self {
        Self::from_fn(move || {
            let (mut x, mut y) = (self.start(), other.start());
            Box::new(move |i| match (x(i), y(i)) {
                (Some(p), Some(q)) => Some(p.min(q)),
                (Some(p), None) | (None, Some(p)) => Some(p),
                (None, None) => None,
            })
        })
    }

    /// At most `n` more rounds: shorthand for `.and(Schedule::recurs(n))`.
    #[must_use]
    pub fn take(self, n: u32) -> Self {
        self.and(Self::recurs(n))
    }

    /// Spread each delay by up to `factor` either way (0.1 is plus or minus 10 %) so that many clients that failed together do not retry together. The random
    /// numbers are different every run; use [`jittered_seeded`](Self::jittered_seeded) for a repeatable sequence.
    #[must_use]
    pub fn jittered(self, factor: f64) -> Self {
        self.jitter_with(factor, None)
    }

    /// [`jittered`](Self::jittered) with a fixed seed: every run of the schedule jitters the same way.
    #[must_use]
    pub fn jittered_seeded(self, factor: f64, seed: u64) -> Self {
        self.jitter_with(factor, Some(seed))
    }

    fn jitter_with(self, factor: f64, seed: Option<u64>) -> Self {
        let factor = if factor.is_finite() {
            factor.clamp(0.0, 1.0)
        } else {
            0.0
        };
        Self::from_fn(move || {
            let mut inner = self.start();
            let mut rng = seed.map_or_else(Rng::from_entropy, Rng::seeded);
            Box::new(move |i| {
                inner(i).map(|d| {
                    let spread = rng.next_f64() * (2.0 * factor) - factor;
                    stretched(d, 1.0 + spread)
                })
            })
        })
    }

    /// **Full jitter**: each delay becomes a random time between 0 and itself. The widest spread (a retry may come at once), which is what separates a crowd of clients
    /// that failed together best. Different every run; [`full_jittered_seeded`](Self::full_jittered_seeded) repeats.
    #[must_use]
    pub fn full_jittered(self) -> Self {
        self.spread_with(0.0, None)
    }

    /// [`full_jittered`](Self::full_jittered) with a fixed seed.
    #[must_use]
    pub fn full_jittered_seeded(self, seed: u64) -> Self {
        self.spread_with(0.0, Some(seed))
    }

    /// **Equal jitter**: each delay becomes half of itself plus a random time up to the other half. Never shorter than half the backoff, never longer than all of it.
    #[must_use]
    pub fn equal_jittered(self) -> Self {
        self.spread_with(0.5, None)
    }

    /// [`equal_jittered`](Self::equal_jittered) with a fixed seed.
    #[must_use]
    pub fn equal_jittered_seeded(self, seed: u64) -> Self {
        self.spread_with(0.5, Some(seed))
    }

    /// Each delay is `keep` of itself plus a random part of the rest: `keep` 0 is full jitter, 0.5 equal jitter, 1 none.
    fn spread_with(self, keep: f64, seed: Option<u64>) -> Self {
        let keep = if keep.is_finite() {
            keep.clamp(0.0, 1.0)
        } else {
            1.0
        };
        Self::from_fn(move || {
            let mut inner = self.start();
            let mut rng = seed.map_or_else(Rng::from_entropy, Rng::seeded);
            Box::new(move |i| inner(i).map(|d| stretched(d, keep + rng.next_f64() * (1.0 - keep))))
        })
    }

    /// **Decorrelated jitter** (the AWS "exponential backoff and jitter" variant): each delay is a random time between `base` and three times the one before it, never
    /// above `cap`. Delays grow like a backoff but do not follow a fixed curve, so clients that failed together drift apart. It stands alone: it does not take
    /// another schedule's delays (stop it with [`take`](Self::take)). Different every run; [`decorrelated_seeded`](Self::decorrelated_seeded) repeats.
    #[must_use]
    pub fn decorrelated(base: Duration, cap: Duration) -> Self {
        Self::decorrelated_with(base, cap, None)
    }

    /// [`decorrelated`](Self::decorrelated) with a fixed seed.
    #[must_use]
    pub fn decorrelated_seeded(base: Duration, cap: Duration, seed: u64) -> Self {
        Self::decorrelated_with(base, cap, Some(seed))
    }

    fn decorrelated_with(base: Duration, cap: Duration, seed: Option<u64>) -> Self {
        let cap = cap.max(base);
        Self::from_fn(move || {
            let mut rng = seed.map_or_else(Rng::from_entropy, Rng::seeded);
            let mut previous = base;
            Box::new(move |_| {
                let high = previous.saturating_mul(3).min(cap);
                // between base and three times the last, then capped
                let next = base + stretched(high.saturating_sub(base), rng.next_f64());
                previous = next;
                Some(next.min(cap))
            })
        })
    }

    /// No delay longer than `max`.
    #[must_use]
    pub fn capped(self, max: Duration) -> Self {
        self.map_delay(move |d| d.min(max))
    }

    /// Change every delay with `f`.
    #[must_use]
    pub fn map_delay(self, f: impl Fn(Duration) -> Duration + Send + Sync + 'static) -> Self {
        let f = Arc::new(f);
        Self::from_fn(move || {
            let mut inner = self.start();
            let f = Arc::clone(&f);
            Box::new(move |i| inner(i).map(|d| f(d)))
        })
    }

    /// Keep going only while `keep` holds for what the last round produced; the first input it rejects ends the schedule.
    #[must_use]
    pub fn while_input(self, keep: impl Fn(&I) -> bool + Send + Sync + 'static) -> Self {
        let keep = Arc::new(keep);
        Self::from_fn(move || {
            let mut inner = self.start();
            let keep = Arc::clone(&keep);
            Box::new(move |i| if keep(i) { inner(i) } else { None })
        })
    }

    /// Stop as soon as `done` holds for what the last round produced.
    #[must_use]
    pub fn until_input(self, done: impl Fn(&I) -> bool + Send + Sync + 'static) -> Self {
        self.while_input(move |i| !done(i))
    }

    /// Let `choose` set the delay from what the last round produced; where it answers `None` the schedule's own delay is used. Lets a server's own
    /// `Retry-After` win over the backoff.
    #[must_use]
    pub fn delay_from_input(
        self,
        choose: impl Fn(&I) -> Option<Duration> + Send + Sync + 'static,
    ) -> Self {
        let choose = Arc::new(choose);
        Self::from_fn(move || {
            let mut inner = self.start();
            let choose = Arc::clone(&choose);
            Box::new(move |i| inner(i).map(|d| choose(i).unwrap_or(d)))
        })
    }

    /// Stop once the delays handed out add up to more than `budget`: a retry that may spend at most this long waiting.
    #[must_use]
    pub fn within(self, budget: Duration) -> Self {
        Self::from_fn(move || {
            let mut inner = self.start();
            let mut spent = Duration::ZERO;
            Box::new(move |i| {
                let d = inner(i)?;
                spent = spent.saturating_add(d);
                (spent <= budget).then_some(d)
            })
        })
    }
}
