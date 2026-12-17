use crate::Sim;

/// The first line of a fixture: the format and its version. A reader of another version rejects the fixture rather than guess.
const FIXTURE_HEADER: &str = "church-sim scenario 1";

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

    /// Write the scenario as a fixture: the version line, the seed, one line per fault, then `end`. Text, so it can be reviewed and pasted into a test.
    ///
    /// # Errors
    ///
    /// A node name the format cannot hold (empty, or with whitespace or control characters), or a loss percentage above 100.
    pub fn to_fixture(&self) -> Result<String, FixtureError> {
        let mut out = format!("{FIXTURE_HEADER}\nseed {}\n", self.seed);
        for fault in &self.faults {
            let line = match fault {
                Fault::Partition(a, b) => {
                    format!("partition {} {}", checked_name(a)?, checked_name(b)?)
                }
                Fault::Heal => "heal".to_owned(),
                Fault::Crash(node) => format!("crash {}", checked_name(node)?),
                Fault::Restart(node) => format!("restart {}", checked_name(node)?),
                Fault::Advance(ms) => format!("advance {ms}"),
                Fault::Loss { from, to, percent } => {
                    if *percent > 100 {
                        return Err(FixtureError::Percent(*percent));
                    }
                    format!(
                        "loss {} {} {percent}",
                        checked_name(from)?,
                        checked_name(to)?
                    )
                }
            };
            out.push_str(&line);
            out.push('\n');
        }
        out.push_str("end\n");
        Ok(out)
    }

    /// Read a fixture written by [`Scenario::to_fixture`]. Anything that is not exactly a fixture of this version is rejected, never guessed at: no
    /// blank lines, no extra spaces, no signs on numbers, no `\r`, and nothing after `end`.
    ///
    /// # Errors
    ///
    /// The first problem: a wrong header, input cut short (no final newline or no `end`), a line that is not a seed or a fault, or more than
    /// [`Scenario::MAX_FAULTS`] faults.
    pub fn from_fixture(text: &str) -> Result<Self, FixtureError> {
        // the last line must end with a newline: a fixture cut short never looks complete
        let body = text.strip_suffix('\n').ok_or(FixtureError::Truncated)?;
        let mut lines = body.split('\n').enumerate().map(|(i, line)| (i + 1, line));
        if lines.next().map(|(_, line)| line) != Some(FIXTURE_HEADER) {
            return Err(FixtureError::Header);
        }
        let (line, seed_line) = lines.next().ok_or(FixtureError::Truncated)?;
        let seed = seed_line
            .strip_prefix("seed ")
            .and_then(decimal)
            .ok_or(FixtureError::Syntax { line })?;
        let mut faults = Vec::new();
        let mut ended = false;
        for (line, raw) in lines {
            if ended {
                return Err(FixtureError::TrailingContent { line });
            }
            if raw == "end" {
                ended = true;
            } else if faults.len() == Self::MAX_FAULTS {
                return Err(FixtureError::TooManyFaults);
            } else {
                faults.push(parse_fault(raw).ok_or(FixtureError::Syntax { line })?);
            }
        }
        if !ended {
            return Err(FixtureError::Truncated);
        }
        Self::new(seed, faults).ok_or(FixtureError::TooManyFaults)
    }
}

/// Why a fixture could not be written or read. Line numbers count from 1, the version line being line 1.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum FixtureError {
    /// The first line is not the header of this version of the format.
    Header,
    /// The input is cut short: its last line has no newline, or there is no `end` line.
    Truncated,
    /// A line is not the seed or a fault of this version, or its arguments are wrong.
    Syntax {
        /// The line.
        line: usize,
    },
    /// A line comes after `end`.
    TrailingContent {
        /// The line.
        line: usize,
    },
    /// More faults than [`Scenario::MAX_FAULTS`].
    TooManyFaults,
    /// A node name the format cannot hold: empty, or with whitespace or control characters.
    Name(String),
    /// A loss percentage above 100.
    Percent(u8),
}

impl std::fmt::Display for FixtureError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Header => write!(f, "the first line must be `{FIXTURE_HEADER}`"),
            Self::Truncated => write!(
                f,
                "the fixture is cut short: it must end with `end` and a newline"
            ),
            Self::Syntax { line } => write!(f, "line {line} is not the seed or a fault"),
            Self::TrailingContent { line } => write!(f, "line {line} comes after `end`"),
            Self::TooManyFaults => write!(f, "more than {} faults", Scenario::MAX_FAULTS),
            Self::Name(name) => write!(
                f,
                "node name {name:?} cannot be written: it is empty or has whitespace or control characters"
            ),
            Self::Percent(percent) => write!(f, "loss of {percent} percent: the limit is 100"),
        }
    }
}

impl std::error::Error for FixtureError {}

/// A node name that one word of a fixture line can hold.
fn checked_name(name: &str) -> Result<&str, FixtureError> {
    if name.is_empty() || name.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(FixtureError::Name(name.to_owned()));
    }
    Ok(name)
}

/// The next word of a fixture line as a node name.
fn name_word<'a>(words: &mut impl Iterator<Item = &'a str>) -> Option<String> {
    checked_name(words.next()?).ok().map(str::to_owned)
}

/// A plain run of ASCII digits: no sign, no space, no separator.
fn decimal(text: &str) -> Option<u64> {
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

/// One fault line. Exactly the words of the directive, separated by single spaces.
fn parse_fault(line: &str) -> Option<Fault> {
    let mut words = line.split(' ');
    let fault = match words.next()? {
        "partition" => Fault::Partition(name_word(&mut words)?, name_word(&mut words)?),
        "heal" => Fault::Heal,
        "crash" => Fault::Crash(name_word(&mut words)?),
        "restart" => Fault::Restart(name_word(&mut words)?),
        "advance" => Fault::Advance(decimal(words.next()?)?),
        "loss" => {
            let from = name_word(&mut words)?;
            let to = name_word(&mut words)?;
            let percent = u8::try_from(decimal(words.next()?)?)
                .ok()
                .filter(|&p| p <= 100)?;
            Fault::Loss { from, to, percent }
        }
        _ => return None,
    };
    words.next().is_none().then_some(fault)
}
