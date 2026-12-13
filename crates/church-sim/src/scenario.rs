use crate::Sim;

/// A fault or time advance to replay in order against a configured simulation.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Fault {
    /// Disconnect two peers in both directions.
    Partition(String, String),
    /// Clear network partitions.
    Heal,
    /// Stop a node without changing the others.
    Crash(String),
    /// Start a new session for a node.
    Restart(String),
    /// Advance simulation time by this many milliseconds.
    Advance(u64),
    /// Drop this percentage of traffic on one link, starting with subsequent sends.
    Loss {
        /// Sending node.
        from: String,
        /// Receiving node.
        to: String,
        /// Packet loss percentage.
        percent: u8,
    },
}

/// A bounded sequence of repeatable faults. Recreate the same topology and sends on each run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Scenario {
    seed: u64,
    faults: Vec<Fault>,
}

impl Scenario {
    /// Maximum recorded actions in one scenario.
    pub const MAX_FAULTS: usize = 1024;

    /// Construct a scenario or return `None` if the sequence exceeds its limit.
    #[must_use]
    pub fn new(seed: u64, faults: Vec<Fault>) -> Option<Self> {
        (faults.len() <= Self::MAX_FAULTS).then_some(Self { seed, faults })
    }

    /// Recreate the simulation from its seed and play each action in order.
    /// `after_step` can drive traffic or record assertions between actions.
    pub fn replay(
        &self,
        setup: impl FnOnce(&mut Sim),
        mut after_step: impl FnMut(usize, &mut Sim),
    ) -> Sim {
        let mut sim = Sim::new(self.seed);
        setup(&mut sim);
        for (step, fault) in self.faults.iter().enumerate() {
            match fault {
                Fault::Partition(a, b) => sim.partition(a, b),
                Fault::Heal => sim.heal(),
                Fault::Crash(node) => sim.crash(node),
                Fault::Restart(node) => sim.restart(node),
                Fault::Advance(ms) => sim.run_until(sim.now().saturating_add(*ms)),
                Fault::Loss { from, to, percent } => {
                    sim.link(from, to).loss_percent(*percent);
                }
            }
            after_step(step, &mut sim);
        }
        sim
    }
}
