use crate::Sim;
use crate::storage::{FRAME_OVERHEAD, Journal};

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
    /// Append a record to the scenario's journal. Its bytes are pending until a later [`Fault::Sync`].
    Append(Vec<u8>),
    /// Append a record, and the write fails before any byte reaches the journal.
    FailAppend(Vec<u8>),
    /// Append a record, but only the first `kept` bytes of its frame reach the journal before the write fails: a torn write.
    TornAppend {
        /// The payload of the record.
        record: Vec<u8>,
        /// Bytes of the frame that reach the journal. Fewer than the frame's length.
        kept: usize,
    },
    /// Make the pending bytes durable.
    Sync,
    /// A sync that fails: the pending bytes are lost, and a retry cannot bring them back.
    FailSync,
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

    /// Largest payload of a journal record, in bytes. A record holds at least one byte.
    pub const MAX_RECORD: usize = 256;

    /// Construct a scenario or return `None` if the sequence exceeds its limit, or a journal record is empty or larger than
    /// [`Scenario::MAX_RECORD`], or a torn write keeps all of its frame.
    #[must_use]
    pub fn new(seed: u64, faults: Vec<Fault>) -> Option<Self> {
        (faults.len() <= Self::MAX_FAULTS && faults.iter().all(valid))
            .then_some(Self { seed, faults })
    }

    /// Recreate the simulation from its seed and play each action in order.
    /// `after_step` can drive traffic or record assertions between actions.
    pub fn replay(
        &self,
        setup: impl FnOnce(&mut Sim),
        after_step: impl FnMut(usize, &mut Sim),
    ) -> Sim {
        self.replay_with_journal(setup, after_step).0
    }

    /// As [`Scenario::replay`], and also return the journal the storage faults wrote to. The journal starts empty for each run.
    pub fn replay_with_journal(
        &self,
        setup: impl FnOnce(&mut Sim),
        mut after_step: impl FnMut(usize, &mut Sim),
    ) -> (Sim, Journal) {
        let mut sim = Sim::new(self.seed);
        let mut journal = Journal::default();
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
                Fault::Append(record) => journal.write(step, record, None),
                Fault::FailAppend(record) => journal.write(step, record, Some(0)),
                Fault::TornAppend { record, kept } => {
                    journal.write(step, record, Some(*kept));
                }
                Fault::Sync => journal.sync(),
                Fault::FailSync => journal.fail_sync(step),
            }
            after_step(step, &mut sim);
        }
        (sim, journal)
    }

    /// Write the scenario as a fixture: the version line, the seed, one line per fault, then `end`. Text, so it can be reviewed and pasted into a test.
    /// A node name is escaped where a word of the line would break: whitespace and control characters become `\u{h}` and a backslash `\\`.
    ///
    /// # Errors
    ///
    /// An empty node name, or a loss percentage above 100.
    pub fn to_fixture(&self) -> Result<String, FixtureError> {
        let mut out = format!("{FIXTURE_HEADER}\nseed {}\n", self.seed);
        for fault in &self.faults {
            let line = match fault {
                Fault::Partition(a, b) => {
                    format!("partition {} {}", write_name(a)?, write_name(b)?)
                }
                Fault::Heal => "heal".to_owned(),
                Fault::Crash(node) => format!("crash {}", write_name(node)?),
                Fault::Restart(node) => format!("restart {}", write_name(node)?),
                Fault::Advance(ms) => format!("advance {ms}"),
                Fault::Loss { from, to, percent } => {
                    if *percent > 100 {
                        return Err(FixtureError::Percent(*percent));
                    }
                    format!("loss {} {} {percent}", write_name(from)?, write_name(to)?)
                }
                Fault::Append(record) => format!("append {}", hex(record)),
                Fault::FailAppend(record) => format!("fail-append {}", hex(record)),
                Fault::TornAppend { record, kept } => {
                    format!("torn-append {kept} {}", hex(record))
                }
                Fault::Sync => "sync".to_owned(),
                Fault::FailSync => "fail-sync".to_owned(),
            };
            out.push_str(&line);
            out.push('\n');
        }
        out.push_str("end\n");
        Ok(out)
    }

    /// Read a fixture written by [`Scenario::to_fixture`]. Anything that is not exactly a fixture of this version is rejected, never guessed at: no
    /// blank lines, no extra spaces, no signs or leading zeros on numbers, no `\r`, no escape that is not the canonical one, and nothing after `end`.
    ///
    /// Fixtures written before the storage faults existed read unchanged. A reader that predates them rejects a line such as `append` as a
    /// [`FixtureError::Syntax`] rather than skipping it.
    ///
    /// # Errors
    ///
    /// The first problem: a wrong header, input cut short (no final newline or no `end`), a line that is not a seed or a fault, a record or torn
    /// write out of bounds, or more than [`Scenario::MAX_FAULTS`] faults.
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
    /// An empty node name, which a fixture cannot hold.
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
            Self::Syntax { line } => write!(
                f,
                "line {line} is not the seed or a fault, or has invalid arguments (decimal numbers must not have leading zeros)"
            ),
            Self::TrailingContent { line } => write!(f, "line {line} comes after `end`"),
            Self::TooManyFaults => write!(f, "more than {} faults", Scenario::MAX_FAULTS),
            Self::Name(name) => write!(f, "node name {name:?} is empty"),
            Self::Percent(percent) => write!(f, "loss of {percent} percent: the limit is 100"),
        }
    }
}

impl std::error::Error for FixtureError {}

/// Whether a fault can be recorded: a journal record holds 1 to [`Scenario::MAX_RECORD`] bytes, and a torn write keeps less than its whole frame.
fn valid(fault: &Fault) -> bool {
    match fault {
        Fault::Append(record) | Fault::FailAppend(record) => record_ok(record),
        Fault::TornAppend { record, kept } => {
            record_ok(record) && *kept < record.len() + FRAME_OVERHEAD
        }
        _ => true,
    }
}

fn record_ok(record: &[u8]) -> bool {
    (1..=Scenario::MAX_RECORD).contains(&record.len())
}

/// A node name as one word of a fixture line: escaped, and empty is refused.
fn write_name(name: &str) -> Result<String, FixtureError> {
    if name.is_empty() {
        return Err(FixtureError::Name(name.to_owned()));
    }
    Ok(escape_name(name))
}

/// Escape what would split a word of a line or be read as another character: a backslash, whitespace and control characters.
fn escape_name(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for c in name.chars() {
        if c == '\\' {
            out.push_str("\\\\");
        } else if c.is_whitespace() || c.is_control() {
            out.push_str(&format!("\\u{{{:x}}}", u32::from(c)));
        } else {
            out.push(c);
        }
    }
    out
}

/// Undo [`escape_name`]. Callers check that the result escapes back to the same word, which refuses raw whitespace and any other spelling.
fn unescape_name(word: &str) -> Option<String> {
    let mut out = String::with_capacity(word.len());
    let mut chars = word.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next()? {
            '\\' => out.push('\\'),
            'u' => {
                if chars.next()? != '{' {
                    return None;
                }
                let mut digits = String::new();
                loop {
                    match chars.next()? {
                        '}' => break,
                        digit => digits.push(digit),
                    }
                }
                let code = u32::from_str_radix(&digits, 16).ok()?;
                out.push(char::from_u32(code)?);
            }
            _ => return None,
        }
    }
    Some(out)
}

/// The next word of a fixture line as a node name: non-empty, and in the one spelling [`escape_name`] writes.
fn name_word<'a>(words: &mut impl Iterator<Item = &'a str>) -> Option<String> {
    let word = words.next()?;
    let name = unescape_name(word)?;
    (!name.is_empty() && escape_name(&name) == word).then_some(name)
}

/// A journal record as the next word of a fixture line: its payload in lowercase hex, one to [`Scenario::MAX_RECORD`] bytes.
fn record_word<'a>(words: &mut impl Iterator<Item = &'a str>) -> Option<Vec<u8>> {
    let record = unhex(words.next()?)?;
    record_ok(&record).then_some(record)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Lowercase hex, two digits a byte, and nothing else: no sign, no upper case, no odd length.
fn unhex(word: &str) -> Option<Vec<u8>> {
    if word.is_empty()
        || !word.len().is_multiple_of(2)
        || !word.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return None;
    }
    word.as_bytes()
        .chunks(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok())
        .collect()
}

/// A canonical run of ASCII digits: no sign, space, separator or leading zeros.
fn decimal(text: &str) -> Option<u64> {
    if text.is_empty()
        || (text.len() > 1 && text.starts_with('0'))
        || !text.bytes().all(|b| b.is_ascii_digit())
    {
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
        "append" => Fault::Append(record_word(&mut words)?),
        "fail-append" => Fault::FailAppend(record_word(&mut words)?),
        "torn-append" => {
            let kept = usize::try_from(decimal(words.next()?)?).ok()?;
            Fault::TornAppend {
                record: record_word(&mut words)?,
                kept,
            }
        }
        "sync" => Fault::Sync,
        "fail-sync" => Fault::FailSync,
        _ => return None,
    };
    (words.next().is_none() && valid(&fault)).then_some(fault)
}
