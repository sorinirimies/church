//! What every circuit breaker shares: the three states, the timeout that moves open to half open, the trial calls of a half-open round, the listeners, and
//! a call dropped mid-way giving its trial slot back. What differs between breakers is only the [`Rule`] that says when a closed breaker opens.
//!
//! The state is two STM variables. The *gate* (state, trial slots, round) is all a call needs to be admitted, and it changes only on a transition; the
//! *counts* (the rule's memory of recent calls) change with the calls. So calls through a closed breaker read the gate and conflict with no one, and a
//! decision and the change it causes are still one transaction: two callers cannot both take the last trial slot, and a failure cannot be counted against a
//! state that has already changed.

use crate::circuit_breaker::{CircuitState, StateListener};
use crate::clock::SharedClock;
use crate::policy::Rejected;
use crate::sync::{Vec, isolate};
use alloc::sync::Arc;
use church_stm::TVar;
use core::future::Future;
use core::time::Duration;

/// What recording a call through a closed breaker did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Recorded {
    /// The counts are as they were (a success with nothing to forget): nothing to write.
    Unchanged,
    /// The counts changed and the breaker stays closed.
    Counted,
    /// The counts changed and the breaker opens.
    Open,
}

/// When a closed breaker opens.
pub(crate) trait Rule: Send + Sync + 'static {
    /// What it remembers of the calls made while closed; the default is "nothing yet".
    type Counts: Clone + Default + Send + Sync + 'static;

    /// Count a call that went through the closed breaker, and say whether that opens it.
    fn record(&self, counts: &mut Self::Counts, ok: bool) -> Recorded;
}

/// The half-open settings every breaker has.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Recovery {
    /// How long it stays open before trial calls are allowed.
    pub reset_timeout: Duration,
    /// Successes while half open that close it.
    pub success_threshold: u32,
    /// Trial calls at the same time while half open.
    pub max_calls: u32,
}

/// What admitting a call needs to know.
#[derive(Debug, Clone, Copy)]
struct Gate {
    state: CircuitState,
    /// Successes of the half-open round going on.
    successes: u32,
    opened_at_ms: Option<u64>,
    /// Trial calls running.
    in_flight: u32,
    /// Counts the times it went half open. A trial call carries the round it was admitted in, so one that outlives its round (the breaker opened again
    /// and went half open again meanwhile, or was reset) neither frees a slot nor counts as a success of the new round.
    trial_round: u64,
}

impl Gate {
    /// Closed; the round is kept so a trial still running stays recognisable as stale.
    const fn closed(trial_round: u64) -> Self {
        Self {
            state: CircuitState::Closed,
            successes: 0,
            opened_at_ms: None,
            in_flight: 0,
            trial_round,
        }
    }

    fn is_current_trial(&self, round: u64) -> bool {
        self.state == CircuitState::HalfOpen && self.trial_round == round
    }
}

/// How a call was admitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Admission {
    Closed,
    /// A trial call of the half-open round with this number.
    Trial(u64),
    Refused,
}

/// The listeners of one breaker, shared by its clones.
#[derive(Clone)]
struct Listeners(TVar<Arc<Vec<StateListener>>>);

impl Default for Listeners {
    fn default() -> Self {
        Self(TVar::new(Arc::default()))
    }
}

impl Listeners {
    /// Tell every listener about a change, each isolated from the others' panics.
    fn notify(&self, change: Option<(CircuitState, CircuitState)>) {
        let Some((old, new)) = change else { return };
        for l in self.0.read_atomic().iter() {
            isolate(|| l(old, new));
        }
    }
}

/// A circuit breaker whose closed state follows `R`. Clones share the state.
pub(crate) struct Machine<R: Rule> {
    rule: R,
    recovery: Recovery,
    clock: SharedClock,
    gate: Arc<TVar<Gate>>,
    counts: Arc<TVar<R::Counts>>,
    listeners: Listeners,
    /// A call that took at least this long (ms on the breaker's clock) counts as failed, whatever it returned.
    slow_ms: Option<u64>,
}

impl<R: Rule + Clone> Clone for Machine<R> {
    fn clone(&self) -> Self {
        Self {
            rule: self.rule.clone(),
            recovery: self.recovery,
            clock: Arc::clone(&self.clock),
            gate: Arc::clone(&self.gate),
            counts: Arc::clone(&self.counts),
            listeners: self.listeners.clone(),
            slow_ms: self.slow_ms,
        }
    }
}

impl<R: Rule> Machine<R> {
    /// A closed breaker that has seen nothing.
    pub(crate) fn new(rule: R, recovery: Recovery, clock: SharedClock) -> Self {
        Self {
            rule,
            recovery,
            clock,
            gate: Arc::new(TVar::new(Gate::closed(0))),
            counts: Arc::new(TVar::new(R::Counts::default())),
            listeners: Listeners::default(),
            slow_ms: None,
        }
    }

    /// Count a call that took at least `threshold` as failed, even when it succeeded.
    pub(crate) fn slow_calls_fail(&mut self, threshold: Duration) {
        self.slow_ms = Some(
            u64::try_from(threshold.as_millis())
                .unwrap_or(u64::MAX)
                .max(1),
        );
    }

    pub(crate) fn add_listener(&self, listener: StateListener) {
        self.listeners.0.modify_atomic(|known| {
            let mut all = Vec::clone(&known);
            all.push(Arc::clone(&listener));
            Arc::new(all)
        });
    }

    /// The state now (an open breaker whose timeout has passed reads as half open only once a call arrives).
    pub(crate) fn state(&self) -> CircuitState {
        self.gate.read_atomic().state
    }

    /// The state and the counts, as they were at one moment.
    pub(crate) fn snapshot(&self) -> (CircuitState, R::Counts) {
        church_stm::atomically_now(|tx| Ok((tx.read(&self.gate)?.state, tx.read(&self.counts)?)))
    }

    /// Open the breaker now, whatever it was.
    pub(crate) fn trip(&self) {
        let now = self.clock.now_ms();
        let change = church_stm::atomically_now(|tx| {
            let mut g = tx.read(&self.gate)?;
            let old = g.state;
            g.state = CircuitState::Open;
            g.opened_at_ms = Some(now);
            g.in_flight = 0;
            tx.write(&self.gate, g);
            Ok((old != CircuitState::Open).then_some((old, CircuitState::Open)))
        });
        self.listeners.notify(change);
    }

    /// Close the breaker and forget its counts.
    pub(crate) fn reset(&self) {
        let change = church_stm::atomically_now(|tx| {
            let g = tx.read(&self.gate)?;
            tx.write(&self.gate, Gate::closed(g.trial_round));
            tx.write(&self.counts, R::Counts::default());
            Ok((g.state != CircuitState::Closed).then_some((g.state, CircuitState::Closed)))
        });
        self.listeners.notify(change);
    }

    /// Decide whether a call may go through, moving open to half open when the timeout has passed, in one transaction. A call through a closed breaker
    /// changes nothing, so it only reads.
    fn admit(&self) -> Admission {
        let now = self.clock.now_ms();
        let timeout_ms = u64::try_from(self.recovery.reset_timeout.as_millis()).unwrap_or(u64::MAX);
        let max_trials = self.recovery.max_calls;
        let (admission, change) = church_stm::atomically_now(|tx| {
            let mut g = tx.read(&self.gate)?;
            let mut change = None;
            if g.state == CircuitState::Open
                && g.opened_at_ms
                    .is_some_and(|t| now.saturating_sub(t) >= timeout_ms)
            {
                g.state = CircuitState::HalfOpen;
                g.successes = 0;
                g.in_flight = 0;
                g.trial_round += 1;
                change = Some((CircuitState::Open, CircuitState::HalfOpen));
            }
            let admission = match g.state {
                CircuitState::Closed => Admission::Closed,
                CircuitState::Open => Admission::Refused,
                CircuitState::HalfOpen if g.in_flight < max_trials => {
                    g.in_flight += 1;
                    Admission::Trial(g.trial_round)
                }
                CircuitState::HalfOpen => Admission::Refused,
            };
            if change.is_some() || matches!(admission, Admission::Trial(_)) {
                tx.write(&self.gate, g);
            }
            Ok((admission, change))
        });
        self.listeners.notify(change);
        admission
    }

    /// Record how a call ended, and move the state if that decides it. Not a future: once the call has ended, a caller that is dropped cannot leave
    /// its result uncounted or its trial slot taken.
    fn record(&self, admission: Admission, ok: bool) {
        let now = self.clock.now_ms();
        let change = church_stm::atomically_now(|tx| {
            let mut g = tx.read(&self.gate)?;
            let before = g.state;
            match admission {
                Admission::Closed if g.state == CircuitState::Closed => {
                    let mut counts = tx.read(&self.counts)?;
                    match self.rule.record(&mut counts, ok) {
                        Recorded::Unchanged => return Ok(None),
                        Recorded::Counted => {
                            tx.write(&self.counts, counts);
                            return Ok(None);
                        }
                        Recorded::Open => {
                            tx.write(&self.counts, counts);
                            g.state = CircuitState::Open;
                            g.opened_at_ms = Some(now);
                        }
                    }
                }
                Admission::Trial(round) if g.is_current_trial(round) => {
                    g.in_flight = g.in_flight.saturating_sub(1);
                    if ok {
                        g.successes += 1;
                        if g.successes >= self.recovery.success_threshold {
                            g = Gate::closed(g.trial_round);
                            tx.write(&self.counts, R::Counts::default());
                        }
                    } else {
                        g.successes = 0;
                        g.opened_at_ms = Some(now);
                        g.state = CircuitState::Open;
                        g.in_flight = 0;
                    }
                }
                // a call admitted in an earlier state (or an earlier half-open round) that finishes after the state moved on does not decide the new one
                _ => return Ok(None),
            }
            let after = g.state;
            tx.write(&self.gate, g);
            Ok((before != after).then_some((before, after)))
        });
        self.listeners.notify(change);
    }

    /// Free the slot of a trial that ended without a verdict, if its round is still the one going on.
    fn release_trial(&self, round: u64) {
        church_stm::atomically_now(|tx| {
            let mut g = tx.read(&self.gate)?;
            if g.is_current_trial(round) {
                g.in_flight = g.in_flight.saturating_sub(1);
                tx.write(&self.gate, g);
            }
            Ok(())
        });
    }

    /// Run `op` if the breaker admits it, and count how it ended. Only the operation's own failures (`Failed`, `TimedOut`) count against the breaker: a
    /// refusal from a policy further in (full, rate limited, another open circuit) is not the dependency's fault, and a call dropped before it finishes
    /// counts as nothing. Both give a trial slot back.
    pub(crate) async fn run<T, E, F, Fut>(&self, op: F) -> Result<T, Rejected<E>>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T, Rejected<E>>>,
    {
        let admission = self.admit();
        if admission == Admission::Refused {
            return Err(Rejected::CircuitOpen);
        }
        let mut guard = TrialGuard {
            machine: self,
            round: match admission {
                Admission::Trial(round) => Some(round),
                _ => None,
            },
        };
        // the clock is read only by a breaker that was asked to time its calls
        let began = self.slow_ms.map(|limit| (self.clock.now_ms(), limit));
        let result = op().await;
        let trial = guard.round.take();
        let in_time =
            began.is_none_or(|(at, limit)| self.clock.now_ms().saturating_sub(at) < limit);
        match &result {
            // an answer that came too late is a failing dependency all the same: the caller still gets the answer
            Ok(_) => self.record(admission, in_time),
            Err(Rejected::Failed(_) | Rejected::TimedOut) => self.record(admission, false),
            Err(Rejected::Full | Rejected::RateLimited | Rejected::CircuitOpen) => {
                if let Some(round) = trial {
                    self.release_trial(round);
                }
            }
        }
        result
    }
}

/// Gives the trial slot back when a trial call is dropped before it ends.
struct TrialGuard<'a, R: Rule> {
    machine: &'a Machine<R>,
    /// The round of the trial slot it holds, if it holds one.
    round: Option<u64>,
}

impl<R: Rule> Drop for TrialGuard<'_, R> {
    fn drop(&mut self) {
        if let Some(round) = self.round {
            self.machine.release_trial(round);
        }
    }
}
