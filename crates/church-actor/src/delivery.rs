//! The delivery core: at-least-once delivery with de-duplication as a **state machine with no I/O, no clock and no runtime**.
//!
//! [`Core`] is what [`Node`](crate::Node) runs on. You give it frames that arrived ([`Core::on_frame`]), messages to send ([`Core::send`]) and the time
//! ([`Core::poll`], with the `now_ms` of your clock); it gives back the frames to put on the wire ([`Core::poll_transmit`]), what happened to the messages
//! you sent ([`Core::poll_event`]) and when it next needs the time ([`Core::next_deadline`]). It never waits, never sleeps and never spawns, so a test drives a
//! whole network of them by hand and a program with no tokio can run it on a thread, an interrupt or a microcontroller's main loop.
//!
//! `now_ms` is monotonic milliseconds since any fixed start (what `church_clock::Clock` gives), never the wall clock.
//!
//! What a frame does for the actor it is for is the caller's: [`Inbox::deliver`] puts the message in a mailbox (or does not: a full mailbox is not
//! acknowledged, so the sender tries again, and back-pressure crosses the network). The core decides everything else: numbering, resending on the
//! [`Schedule`], acknowledging, de-duplicating within a bounded memory, ordering, and giving up. The guarantees are those described in [`crate::node`].
//!
//! Handlers given to [`Core::on_frame`] run inside it: they must be quick and must not call back into the core.

use crate::wire::{Frame, Kind, NodeId};
use church_schedule::{Deadlines, Schedule, Stepper, TimerId};
use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

/// Why saved receiver memory could not be taken back ([`Core::import_dedupe`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DedupeError {
    /// Not memory of this version (or not memory at all).
    Format,
    /// The checksum does not match, or the bytes end where more were said: cut short or damaged.
    Damaged,
}

impl std::fmt::Display for DedupeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Format => "saved memory of seen messages in another format",
            Self::Damaged => "saved memory of seen messages damaged",
        })
    }
}

impl std::error::Error for DedupeError {}

/// The most entries one count in a saved snapshot can hold (a `u32`).
const MAX_COUNT: usize = u32::MAX as usize;

/// FNV-1a: tells whole bytes from cut ones (not a defence against someone who can write the file).
pub(crate) fn checksum(bytes: &[u8]) -> u32 {
    bytes.iter().fold(0x811c_9dc5u32, |h, b| {
        (h ^ u32::from(*b)).wrapping_mul(0x0100_0193)
    })
}

/// What the actor side did with a message that arrived.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// It is in the actor's mailbox: acknowledge it.
    Delivered,
    /// It does not decode and never will: acknowledged and dropped, so it is not sent again.
    Undecodable,
    /// The authorizer refused it: acknowledged and dropped.
    Denied,
    /// The mailbox is full or closed: not acknowledged, the sender will try again.
    Full,
}

/// The actor side of delivery: what the core asks when a message arrives.
pub trait Inbox {
    /// Whether an actor is exposed under `actor`. A frame for one that is not is dropped unacknowledged, and nothing is remembered of it.
    fn accepts(&self, actor: &str) -> bool;
    /// Hand the message to its actor.
    fn deliver(&mut self, from: &NodeId, actor: &str, payload: &[u8]) -> Verdict;
}

/// Bytes to put on the wire.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Transmit {
    /// The node to send them to.
    pub to: NodeId,
    /// An encoded [`Frame`].
    pub bytes: Vec<u8>,
}

/// What became of a message given to [`Core::send`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Event {
    /// The receiver has it in the actor's mailbox.
    Acked {
        /// The token given to [`Core::send`].
        token: u64,
        /// The node it was for.
        to: NodeId,
        /// Its number.
        seq: u64,
    },
    /// The schedule ran out without an acknowledgement.
    Undelivered {
        /// The token given to [`Core::send`].
        token: u64,
        /// The node it was for.
        to: NodeId,
        /// The actor it was for.
        actor: String,
        /// Its number.
        seq: u64,
    },
}

/// Settings of a [`Core`].
#[derive(Clone)]
pub struct CoreConfig {
    /// When to send a message again while it is not acknowledged: one delay per resend; when the schedule ends the last resend gets the last delay once more for
    /// its acknowledgement, then the message is given up on. Delays below one millisecond take one tick.
    pub resend: Schedule<()>,
    /// How many message numbers per sender the receiver remembers beyond the contiguous run.
    pub dedupe_window: usize,
    /// Frames larger than this are dropped unread.
    pub max_frame_bytes: usize,
    /// How many senders are remembered; a frame from one beyond that is refused.
    pub max_senders: usize,
    /// When set, frames from any other node are dropped.
    pub accept_from: Option<Arc<HashSet<NodeId>>>,
    /// Hand an actor the messages of each sender in the order they were sent.
    pub ordered: bool,
}

impl std::fmt::Debug for CoreConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CoreConfig")
            .field("dedupe_window", &self.dedupe_window)
            .field("max_frame_bytes", &self.max_frame_bytes)
            .field("max_senders", &self.max_senders)
            .field("accept_from", &self.accept_from)
            .field("ordered", &self.ordered)
            .finish_non_exhaustive()
    }
}

impl Default for CoreConfig {
    fn default() -> Self {
        Self {
            resend: Schedule::exponential(Duration::from_millis(50), 2.0)
                .capped(Duration::from_secs(2))
                .take(30),
            dedupe_window: 4096,
            max_frame_bytes: 1 << 20,
            max_senders: 4096,
            accept_from: None,
            ordered: false,
        }
    }
}

/// Counters of a [`Core`]. More may be added: build one from [`Default`] and set fields, do not write it out whole.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct CoreStats {
    /// Messages handed to [`Core::send`].
    pub sent: u64,
    /// Frames sent again.
    pub resent: u64,
    /// Messages acknowledged by their receiver.
    pub acked: u64,
    /// Messages given up on.
    pub undelivered: u64,
    /// Messages put into an actor's mailbox.
    pub received: u64,
    /// Copies of a message already seen (acknowledged again, not delivered again).
    pub duplicates: u64,
    /// Frames for an actor that is not exposed (not acknowledged).
    pub unrouted: u64,
    /// Frames refused because a mailbox was full, or because too many numbers of that sender are held while an earlier one is missing.
    pub backpressure: u64,
    /// Frames of a session older than the one already seen from that sender.
    pub stale: u64,
    /// Frames dropped by a limit: too large, from a node not accepted, or from one sender more than allowed.
    pub refused: u64,
    /// Messages that arrived and did not decode.
    pub undecodable: u64,
    /// Messages the authorizer refused.
    pub denied: u64,
    /// Bytes received that were not a frame.
    pub bad_frames: u64,
}

/// What a sender keeps for one receiving node.
#[derive(Clone)]
struct Outgoing {
    /// The number of the next message to that node.
    next: u64,
    /// The numbers that are finished (acknowledged or given up on): a run from 1, and the few beyond it.
    done: Seen,
}

impl Outgoing {
    fn new() -> Self {
        Self {
            next: 1,
            done: Seen::new(0),
        }
    }

    /// The lowest number still being delivered: every lower one is finished.
    fn low(&self) -> u64 {
        self.done.floor + 1
    }
}

/// What a receiver remembers of one sender: the contiguous run of numbers seen (everything up to `floor`), and the ones seen beyond it.
#[derive(Clone)]
struct Seen {
    session: u64,
    floor: u64,
    above: BTreeSet<u64>,
    /// With ordered delivery: the frames that arrived ahead of an earlier one, waiting for it.
    held: BTreeMap<u64, Frame>,
    held_bytes: usize,
}

// Charge retained buffers as well as fixed frame storage. Count limits separately bound tree entries.
fn held_size(frame: &Frame) -> usize {
    size_of::<Frame>() + frame.actor.capacity() + frame.payload.capacity()
}

impl Seen {
    fn new(session: u64) -> Self {
        Self {
            session,
            floor: 0,
            above: BTreeSet::new(),
            held: BTreeMap::new(),
            held_bytes: 0,
        }
    }

    fn hold(&mut self, frame: Frame, total: &mut usize) {
        let bytes = held_size(&frame);
        self.held_bytes += bytes;
        *total += bytes;
        self.held.insert(frame.seq, frame);
    }

    fn take_held(&mut self, seq: u64, total: &mut usize) -> Option<Frame> {
        let frame = self.held.remove(&seq)?;
        let bytes = held_size(&frame);
        self.held_bytes -= bytes;
        *total -= bytes;
        Some(frame)
    }

    fn discard_finished(&mut self, total: &mut usize) {
        while let Some((&seq, _)) = self.held.first_key_value() {
            if seq > self.floor {
                break;
            }
            self.take_held(seq, total);
        }
    }

    /// What identifies how much this remembers: it only grows within a session.
    fn mark_of(&self) -> (u64, u64, usize) {
        (self.session, self.floor, self.above.len())
    }

    fn contains(&self, seq: u64) -> bool {
        seq <= self.floor || self.above.contains(&seq)
    }

    fn absorb(&mut self) {
        while self.above.remove(&(self.floor + 1)) {
            self.floor += 1;
        }
    }

    /// The sender says every number below `low` is finished: none of them needs remembering one by one.
    fn finished_below(&mut self, low: u64) {
        let floor = low.saturating_sub(1);
        if floor > self.floor {
            self.floor = floor;
            self.above = self.above.split_off(&(floor + 1));
            self.absorb();
        }
    }

    /// Whether `seq` (not seen yet) can be remembered within `window` numbers beyond the run. The next number of the run always can: it costs nothing.
    fn has_room_for(&self, seq: u64, window: usize) -> bool {
        window_has_room(self.floor, seq, self.above.len(), window)
    }

    fn mark(&mut self, seq: u64) {
        if seq > self.floor {
            self.above.insert(seq);
            self.absorb();
        }
    }
}

fn window_has_room(floor: u64, seq: u64, stored: usize, window: usize) -> bool {
    seq == floor + 1 || stored < window
}

#[cfg(kani)]
#[path = "kani_delivery.rs"]
mod kani_delivery;

/// A message sent and not yet finished.
struct Sent {
    actor: String,
    encoded: Vec<u8>,
    step: Stepper<()>,
    last_delay: Option<Duration>,
    /// The wait now running is the last one: when it ends the message is given up on.
    final_wait: bool,
    token: u64,
    timer: Option<TimerId>,
}

/// The delivery state machine. See the [module](self).
pub struct Core {
    id: NodeId,
    session: u64,
    config: CoreConfig,
    peers: BTreeMap<NodeId, Outgoing>,
    sent: BTreeMap<(NodeId, u64), Sent>,
    seen: BTreeMap<NodeId, Seen>,
    held_bytes: usize,
    held_per_sender_limit: usize,
    held_total_limit: usize,
    timers: Deadlines<(NodeId, u64)>,
    transmits: VecDeque<Transmit>,
    events: VecDeque<Event>,
    stats: CoreStats,
    /// Whether what the receiver remembers changed since it was last taken ([`take_dedupe_if_changed`](Core::take_dedupe_if_changed)).
    dedupe_dirty: bool,
}

impl std::fmt::Debug for Core {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Core")
            .field("id", &self.id)
            .field("session", &self.session)
            .field("outstanding", &self.sent.len())
            .field("stats", &self.stats)
            .finish_non_exhaustive()
    }
}

fn push_ack(transmits: &mut VecDeque<Transmit>, to: &NodeId, frame: &Frame) {
    transmits.push_back(Transmit {
        to: to.clone(),
        bytes: Frame::ack(frame.session, frame.seq).encode(),
    });
}

/// Give one frame to its actor; whether it is dealt with (in the mailbox, or never deliverable because it does not decode).
fn hand_over(stats: &mut CoreStats, inbox: &mut impl Inbox, from: &NodeId, frame: &Frame) -> bool {
    match inbox.deliver(from, &frame.actor, &frame.payload) {
        Verdict::Delivered => stats.received += 1,
        Verdict::Undecodable => stats.undecodable += 1,
        Verdict::Denied => stats.denied += 1,
        Verdict::Full => {
            // not in a mailbox: say nothing, the sender will try again
            stats.backpressure += 1;
            return false;
        }
    }
    true
}

impl Core {
    /// A core for node `id`. `session` must be higher than the one of every earlier life of this node (the time it was made, in nanoseconds since 1970, is what
    /// [`Node`](crate::Node) uses): a receiver tells a frame of an earlier life from one of the present by it.
    #[must_use]
    pub fn new(id: NodeId, session: u64, config: CoreConfig) -> Self {
        Self {
            id,
            session,
            config,
            peers: BTreeMap::new(),
            sent: BTreeMap::new(),
            seen: BTreeMap::new(),
            held_bytes: 0,
            held_per_sender_limit: 8 * 1024 * 1024,
            held_total_limit: 64 * 1024 * 1024,
            timers: Deadlines::new(),
            transmits: VecDeque::new(),
            events: VecDeque::new(),
            stats: CoreStats::default(),
            dedupe_dirty: false,
        }
    }

    /// This node's name.
    #[must_use]
    pub fn id(&self) -> &NodeId {
        &self.id
    }

    /// This node's session.
    #[must_use]
    pub fn session(&self) -> u64 {
        self.session
    }

    /// The latest session remembered for a sender, or `None` if no routable data from it has been seen or restored from a deduplication snapshot.
    ///
    /// The session can change even if the inbox is full or refuses a message. ACKs do not identify their sender's session and do not change this value. A node name
    /// and session do not authenticate a peer; use an authenticated transport when the network is not trusted.
    #[must_use]
    pub fn peer_session(&self, peer: &NodeId) -> Option<u64> {
        self.seen.get(peer).map(|seen| seen.session)
    }

    /// The counters so far.
    #[must_use]
    pub fn stats(&self) -> CoreStats {
        self.stats
    }

    /// Messages sent and not yet acknowledged or given up on.
    #[must_use]
    pub fn outstanding(&self) -> usize {
        self.sent.len()
    }

    /// Number a message for `actor` of `peer` and start delivering it: its first frame is ready for [`poll_transmit`](Self::poll_transmit). `token` is yours:
    /// it comes back in the [`Event`] that says how the message ended. The number it was given.
    pub fn send(
        &mut self,
        now_ms: u64,
        peer: &NodeId,
        actor: &str,
        payload: Vec<u8>,
        token: u64,
    ) -> u64 {
        self.send_with(now_ms, peer, actor, payload, token, None)
    }

    /// [`send`](Self::send) with a resend schedule of its own for this message instead of [`CoreConfig::resend`]: a probe that should try once more and
    /// then say so, a message that matters more and is tried for longer.
    pub fn send_with(
        &mut self,
        now_ms: u64,
        peer: &NodeId,
        actor: &str,
        payload: Vec<u8>,
        token: u64,
        resend: Option<&Schedule<()>>,
    ) -> u64 {
        let out = self.peers.entry(peer.clone()).or_insert_with(Outgoing::new);
        let seq = out.next;
        out.next += 1;
        self.stats.sent += 1;
        let key = (peer.clone(), seq);
        let frame = Frame::data(self.session, seq, actor, payload);
        let encoded = frame.encode();
        self.sent.insert(
            key.clone(),
            Sent {
                actor: frame.actor,
                encoded,
                step: resend.unwrap_or(&self.config.resend).start(),
                last_delay: None,
                final_wait: false,
                token,
                timer: None,
            },
        );
        self.attempt(now_ms, &key);
        seq
    }

    /// Send the frame of `key` (again) and set what happens next: the next resend, the last wait, or giving up.
    fn attempt(&mut self, now_ms: u64, key: &(NodeId, u64)) {
        // each send says anew how far the sender has got, so the receiver's memory follows
        let low = self.peers.get(&key.0).map_or(1, Outgoing::low);
        let Some(s) = self.sent.get_mut(key) else {
            return;
        };
        let mut bytes = s.encoded.clone();
        Frame::set_encoded_low(&mut bytes, low);
        self.transmits.push_back(Transmit {
            to: key.0.clone(),
            bytes,
        });
        // the schedule is over: the send just made still gets the time of the last delay for its acknowledgement
        let delay = match ((s.step)(&()), s.last_delay) {
            (Some(d), _) => {
                s.final_wait = false;
                Some(d)
            }
            (None, Some(d)) => {
                s.final_wait = true;
                Some(d)
            }
            (None, None) => None,
        };
        match delay {
            Some(d) if now_ms < u64::MAX => {
                // The clock ticks in milliseconds. Never reinsert a timer due in this same poll.
                let d = d.max(Duration::from_millis(1));
                s.last_delay = Some(d);
                s.timer = Some(self.timers.after(now_ms, d, key.clone()));
            }
            _ => self.give_up(key),
        }
    }

    /// Take a message out of what is open: it is acknowledged or given up on. `None` when it already was.
    fn finish(&mut self, key: &(NodeId, u64)) -> Option<Sent> {
        let sent = self.sent.remove(key)?;
        if let Some(timer) = sent.timer {
            self.timers.cancel(timer);
        }
        if let Some(out) = self.peers.get_mut(&key.0) {
            out.done.mark(key.1);
        }
        Some(sent)
    }

    fn give_up(&mut self, key: &(NodeId, u64)) {
        if let Some(s) = self.finish(key) {
            self.stats.undelivered += 1;
            self.events.push_back(Event::Undelivered {
                token: s.token,
                to: key.0.clone(),
                actor: s.actor,
                seq: key.1,
            });
        }
    }

    /// The time is `now_ms`: send again what is due, and give up on what has waited its last wait. Call it when [`next_deadline`](Self::next_deadline)
    /// has come (calling it earlier or more often does no harm). What is due goes out in the order of the deadlines.
    pub fn poll(&mut self, now_ms: u64) {
        while let Some(key) = self.timers.pop_due(now_ms) {
            let Some(s) = self.sent.get_mut(&key) else {
                continue;
            };
            s.timer = None;
            if s.final_wait {
                self.give_up(&key);
            } else {
                self.stats.resent += 1;
                self.attempt(now_ms, &key);
            }
        }
    }

    /// When [`poll`](Self::poll) next has something to do (`now_ms` of the same clock), or `None` when nothing waits: sleep until then.
    #[must_use]
    pub fn next_deadline(&self) -> Option<u64> {
        self.timers.next()
    }

    /// What the receiver remembers of each sender (the session, the run of numbers seen, and the ones beyond it) as bytes, to keep across a restart: see
    /// [`DedupeStore`](crate::DedupeStore). Numbers held back for **ordered** delivery are not in it: they were never acknowledged, so their senders send them again.
    /// Sender names are limited to [`NodeId::MAX_BYTES`] bytes; older snapshots with ambiguous truncated names are rejected on import.
    #[must_use]
    pub fn export_dedupe(&self) -> Vec<u8> {
        Self::encode_dedupe(self.seen.len(), self.seen.iter())
    }

    fn encode_dedupe<'a>(
        count: usize,
        records: impl IntoIterator<Item = (&'a NodeId, &'a Seen)>,
    ) -> Vec<u8> {
        let mut out = b"CDD1".to_vec();
        // Each count is written after the entries it counts, as the number actually written: a count past u32::MAX keeps the first u32::MAX entries,
        // so the header and the entries always agree.
        let at = out.len();
        out.extend_from_slice(&[0; 4]);
        let mut written: u32 = 0;
        for (name, seen) in records.into_iter().take(count.min(MAX_COUNT)) {
            written += 1;
            let name = name.as_str();
            let name = name.as_bytes();
            out.extend_from_slice(
                &u16::try_from(name.len())
                    .expect("valid node name")
                    .to_le_bytes(),
            );
            out.extend_from_slice(name);
            out.extend_from_slice(&seen.session.to_le_bytes());
            out.extend_from_slice(&seen.floor.to_le_bytes());
            let above_at = out.len();
            out.extend_from_slice(&[0; 4]);
            let mut above_written: u32 = 0;
            for n in seen.above.iter().take(MAX_COUNT) {
                above_written += 1;
                out.extend_from_slice(&n.to_le_bytes());
            }
            out[above_at..above_at + 4].copy_from_slice(&above_written.to_le_bytes());
        }
        out[at..at + 4].copy_from_slice(&written.to_le_bytes());
        let sum = checksum(&out);
        out.extend_from_slice(&sum.to_le_bytes());
        out
    }

    // Called immediately after processing one sender's frame; only that sender could have changed.
    pub(crate) fn take_sender_dedupe(&mut self, sender: &NodeId, retry: bool) -> Option<Vec<u8>> {
        (std::mem::take(&mut self.dedupe_dirty) || retry)
            .then(|| self.seen.get(sender))
            .flatten()
            .map(|seen| Self::encode_dedupe(1, [(sender, seen)]))
    }

    pub(crate) fn retry_dedupe_snapshot(&mut self) {
        self.dedupe_dirty = true;
    }

    /// [`export_dedupe`](Self::export_dedupe), only when something changed since this was last called.
    pub fn take_dedupe_if_changed(&mut self) -> Option<Vec<u8>> {
        if !std::mem::take(&mut self.dedupe_dirty) {
            return None;
        }
        Some(self.export_dedupe())
    }

    /// Take back what [`export_dedupe`](Self::export_dedupe) gave: for each sender, what was seen. Never forgets what this already knows of a sender in the **same**
    /// session (it keeps the higher run); a sender seen in a **later** session than the saved one is left as it is. At most `max_senders` are taken.
    ///
    /// # Errors
    ///
    /// The bytes are not saved memory of this version, or are damaged. Nothing is changed then.
    pub fn import_dedupe(&mut self, bytes: &[u8]) -> Result<(), DedupeError> {
        let body_len = bytes.len().checked_sub(4).ok_or(DedupeError::Format)?;
        let (body, sum) = bytes.split_at(body_len);
        let rest = body.strip_prefix(b"CDD1").ok_or(DedupeError::Format)?;
        if checksum(body).to_le_bytes() != *sum {
            return Err(DedupeError::Damaged);
        }
        let take = |r: &mut &[u8], n: usize| -> Option<Vec<u8>> {
            let (a, b) = r.split_at_checked(n)?;
            *r = b;
            Some(a.to_vec())
        };
        let mut rest = rest;
        let count = u32::from_le_bytes(
            take(&mut rest, 4)
                .ok_or(DedupeError::Damaged)?
                .try_into()
                .map_err(|_| DedupeError::Damaged)?,
        );
        let mut parsed = Vec::new();
        for _ in 0..count {
            let len = u16::from_le_bytes(
                take(&mut rest, 2)
                    .ok_or(DedupeError::Damaged)?
                    .try_into()
                    .map_err(|_| DedupeError::Damaged)?,
            );
            if usize::from(len) > NodeId::MAX_BYTES {
                return Err(DedupeError::Damaged);
            }
            let name =
                String::from_utf8(take(&mut rest, usize::from(len)).ok_or(DedupeError::Damaged)?)
                    .map_err(|_| DedupeError::Damaged)?;
            let num = |r: &mut &[u8]| -> Option<u64> {
                Some(u64::from_le_bytes(take(r, 8)?.try_into().ok()?))
            };
            let (session, floor) = (
                num(&mut rest).ok_or(DedupeError::Damaged)?,
                num(&mut rest).ok_or(DedupeError::Damaged)?,
            );
            let above_len = u32::from_le_bytes(
                take(&mut rest, 4)
                    .ok_or(DedupeError::Damaged)?
                    .try_into()
                    .map_err(|_| DedupeError::Damaged)?,
            );
            let mut above = BTreeSet::new();
            for _ in 0..above_len {
                above.insert(num(&mut rest).ok_or(DedupeError::Damaged)?);
            }
            parsed.push((NodeId::new(&name), session, floor, above));
        }
        if !rest.is_empty() {
            return Err(DedupeError::Damaged);
        }
        for (name, session, floor, above) in parsed {
            match self.seen.get_mut(&name) {
                Some(have) if have.session == session => {
                    have.floor = have.floor.max(floor);
                    have.above.extend(above);
                    have.absorb();
                    have.discard_finished(&mut self.held_bytes);
                }
                Some(have) if have.session > session => {}
                _ => {
                    if self.seen.len() >= self.config.max_senders && !self.seen.contains_key(&name)
                    {
                        continue;
                    }
                    let mut s = Seen::new(session);
                    s.floor = floor;
                    s.above = above;
                    s.absorb();
                    if let Some(old) = self.seen.insert(name, s) {
                        self.held_bytes -= old.held_bytes;
                    }
                }
            }
        }
        Ok(())
    }

    /// Whether a frame or an event is waiting to be taken ([`poll_transmit`](Self::poll_transmit), [`poll_event`](Self::poll_event)).
    #[must_use]
    pub fn has_output(&self) -> bool {
        !self.transmits.is_empty() || !self.events.is_empty()
    }

    /// The next frame to put on the wire.
    pub fn poll_transmit(&mut self) -> Option<Transmit> {
        self.transmits.pop_front()
    }

    /// Process a frame and detach its acknowledgements before a driver can drain them.
    pub(crate) fn on_frame_deferred(
        &mut self,
        now_ms: u64,
        from: &NodeId,
        bytes: &[u8],
        inbox: &mut impl Inbox,
    ) -> VecDeque<Transmit> {
        let queued = self.transmits.len();
        self.on_frame(now_ms, from, bytes, inbox);
        self.transmits.split_off(queued)
    }

    /// The next thing that became of a message.
    pub fn poll_event(&mut self) -> Option<Event> {
        self.events.pop_front()
    }

    /// Bytes arrived from `from`. Single and batched acknowledgements finish messages (an [`Event`]); data goes to `inbox` and is acknowledged when accepted.
    pub fn on_frame(&mut self, _now_ms: u64, from: &NodeId, bytes: &[u8], inbox: &mut impl Inbox) {
        if bytes.len() > self.config.max_frame_bytes
            || self
                .config
                .accept_from
                .as_ref()
                .is_some_and(|allowed| !allowed.contains(from))
        {
            self.stats.refused += 1;
            return;
        }
        if let Some((session, seqs)) = crate::wire::decode_ack_batch(bytes) {
            for seq in seqs {
                self.acknowledged(from, session, seq);
            }
            return;
        }
        let Ok(frame) = Frame::decode(bytes) else {
            self.stats.bad_frames += 1;
            return;
        };
        match frame.kind {
            Kind::Ack => self.on_ack(from, &frame),
            Kind::Data => self.on_data(from, frame, inbox),
        }
    }

    fn on_ack(&mut self, from: &NodeId, frame: &Frame) {
        self.acknowledged(from, frame.session, frame.seq);
    }

    fn acknowledged(&mut self, from: &NodeId, session: u64, seq: u64) {
        if session != self.session {
            return; // an ack for a message of an earlier life of this node
        }
        let key = (from.clone(), seq);
        if let Some(s) = self.finish(&key) {
            self.stats.acked += 1;
            self.events.push_back(Event::Acked {
                token: s.token,
                to: key.0,
                seq: key.1,
            });
        }
    }

    fn on_data(&mut self, from: &NodeId, frame: Frame, inbox: &mut impl Inbox) {
        let before = self.seen.get(from).map(Seen::mark_of);
        self.take_data(from, frame, inbox);
        if self.seen.get(from).map(Seen::mark_of) != before {
            self.dedupe_dirty = true;
        }
    }

    fn take_data(&mut self, from: &NodeId, frame: Frame, inbox: &mut impl Inbox) {
        if !inbox.accepts(&frame.actor) {
            self.stats.unrouted += 1;
            return;
        }
        match self.seen.get(from).map(|s| s.session) {
            Some(session) if session == frame.session => {}
            Some(session) if session > frame.session => {
                // a late frame of an earlier life of the sender: it must not wipe what is known of the present one
                self.stats.stale += 1;
                return;
            }
            Some(_) => {
                if let Some(old) = self.seen.insert(from.clone(), Seen::new(frame.session)) {
                    self.held_bytes -= old.held_bytes;
                }
            }
            None => {
                // one sender more to remember: only while there is room
                if self.seen.len() >= self.config.max_senders {
                    self.stats.refused += 1;
                    return;
                }
                self.seen.insert(from.clone(), Seen::new(frame.session));
            }
        }
        let Self {
            seen,
            stats,
            transmits,
            config,
            held_bytes,
            held_per_sender_limit,
            held_total_limit,
            ..
        } = self;
        let Some(seen) = seen.get_mut(from) else {
            return;
        };
        seen.finished_below(frame.low);
        seen.discard_finished(held_bytes);
        if seen.contains(frame.seq) {
            stats.duplicates += 1;
            push_ack(transmits, from, &frame);
            return;
        }
        if config.ordered {
            // a frame not seen before waits with the others that came ahead of their turn, and whatever is next in line is handed over, one after the
            // other, each acknowledged as it goes. A frame is acknowledged only once it is in a mailbox, so one that waits here is sent again meanwhile.
            let is_next = seen.floor.checked_add(1) == Some(frame.seq);
            if !seen.held.contains_key(&frame.seq) {
                // Offer the next frame directly, even when the retained buffer is full.
                if is_next && hand_over(stats, inbox, from, &frame) {
                    seen.floor = frame.seq;
                    push_ack(transmits, from, &frame);
                } else {
                    let bytes = held_size(&frame);
                    if (is_next || seen.held.len() < config.dedupe_window)
                        && bytes <= held_per_sender_limit.saturating_sub(seen.held_bytes)
                        && bytes <= held_total_limit.saturating_sub(*held_bytes)
                    {
                        seen.hold(frame, held_bytes);
                    } else if !is_next {
                        stats.backpressure += 1;
                    }
                    if is_next {
                        return; // Already refused; retry on new input instead of calling the inbox twice.
                    }
                }
            }
            while let Some(next) = seen
                .floor
                .checked_add(1)
                .and_then(|seq| seen.take_held(seq, held_bytes))
            {
                if !(inbox.accepts(&next.actor) && hand_over(stats, inbox, from, &next)) {
                    seen.hold(next, held_bytes);
                    break;
                }
                seen.floor = next.seq;
                push_ack(transmits, from, &next);
            }
            return;
        }
        if !seen.has_room_for(frame.seq, config.dedupe_window) {
            // taking it would mean forgetting a number: say nothing, the sender will try again when the missing one has come or was given up on
            stats.backpressure += 1;
            return;
        }
        if hand_over(stats, inbox, from, &frame) {
            seen.mark(frame.seq);
            push_ack(transmits, from, &frame);
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn ack_batch_rejects_wrong_session_and_malformed_tail() {
        use super::*;

        struct NoData;
        impl Inbox for NoData {
            fn accepts(&self, _: &str) -> bool {
                false
            }
            fn deliver(&mut self, _: &NodeId, _: &str, _: &[u8]) -> Verdict {
                panic!("not a data frame")
            }
        }
        let peer = NodeId::new("peer");
        let mut core = Core::new(NodeId::new("local"), 7, CoreConfig::default());
        let a = core.send(0, &peer, "sink", vec![], 10);
        let b = core.send(0, &peer, "sink", vec![], 11);
        core.on_frame(
            0,
            &peer,
            &crate::wire::encode_ack_batch(6, &[a, b]),
            &mut NoData,
        );
        let batch = crate::wire::encode_ack_batch(7, &[a, b]);
        let mut truncated = batch.clone();
        truncated.pop();
        core.on_frame(0, &peer, &truncated, &mut NoData);
        assert_eq!(core.outstanding(), 2);
        assert_eq!(core.stats().bad_frames, 1);
        for _ in 0..2 {
            core.on_frame(0, &peer, &batch, &mut NoData);
        }
        assert_eq!(core.outstanding(), 0);
        assert_eq!(std::iter::from_fn(|| core.poll_event()).count(), 2);
    }

    #[test]
    fn ordered_buffers_limit_bytes_and_still_accept_the_gap_filler() {
        use super::*;

        #[derive(Default)]
        struct Log(Vec<u8>);
        impl Inbox for Log {
            fn accepts(&self, _: &str) -> bool {
                true
            }
            fn deliver(&mut self, _: &NodeId, _: &str, payload: &[u8]) -> Verdict {
                self.0.push(payload[0]);
                Verdict::Delivered
            }
        }
        let mut core = Core::new(
            NodeId::new("receiver"),
            1,
            CoreConfig {
                ordered: true,
                ..CoreConfig::default()
            },
        );
        let send = |core: &mut Core, inbox: &mut Log, who: &str, session, seq, low| {
            let frame = Frame {
                kind: Kind::Data,
                session,
                seq,
                low,
                actor: "sink".into(),
                payload: vec![seq as u8; 128],
            };
            core.on_frame(0, &NodeId::new(who), &frame.encode(), inbox);
        };
        let mut inbox = Log::default();
        send(&mut core, &mut inbox, "a", 1, 2, 1);
        let one = core.held_bytes;
        assert!(one > 128);
        core.held_per_sender_limit = one;
        core.held_total_limit = 2 * one;
        send(&mut core, &mut inbox, "a", 1, 3, 1);
        assert_eq!(core.held_bytes, one);
        send(&mut core, &mut inbox, "b", 1, 2, 1);
        assert_eq!(core.held_bytes, 2 * one);
        send(&mut core, &mut inbox, "c", 1, 2, 1);
        assert_eq!(core.held_bytes, 2 * one);
        send(&mut core, &mut inbox, "a", 1, 1, 1);
        assert_eq!(inbox.0, [1, 2]);
        assert_eq!(core.held_bytes, one);
        send(&mut core, &mut inbox, "b", 2, 1, 1);
        assert_eq!(
            core.held_bytes, 0,
            "a new sender session releases the old buffer"
        );
        send(&mut core, &mut inbox, "c", 1, 2, 1);
        send(&mut core, &mut inbox, "c", 1, 3, 3);
        assert_eq!(
            core.held_bytes, 0,
            "the low watermark releases abandoned frames"
        );
    }

    #[test]
    fn marking_a_number_already_inside_the_run_remembers_nothing_more() {
        let mut seen = Seen::new(0);
        seen.mark(1);
        seen.mark(1);
        seen.mark(2);
        seen.mark(1);
        assert_eq!((seen.floor, seen.above.len()), (2, 0));
    }

    use super::{Outgoing, Seen};

    #[test]
    fn the_contiguous_run_collapses_into_the_floor() {
        let mut s = Seen::new(1);
        for n in [1, 2, 3] {
            s.mark(n);
        }
        assert_eq!((s.floor, s.above.len()), (3, 0));
        assert!(s.contains(2) && !s.contains(4));
    }

    #[test]
    fn a_number_ahead_of_a_gap_is_remembered_and_absorbed_when_the_gap_fills() {
        let mut s = Seen::new(1);
        s.mark(1);
        s.mark(3);
        s.mark(4);
        assert_eq!(
            (s.floor, s.above.iter().copied().collect::<Vec<_>>()),
            (1, vec![3, 4])
        );
        assert!(s.contains(3) && !s.contains(2));
        s.mark(2);
        assert_eq!((s.floor, s.above.len()), (4, 0));
    }

    #[test]
    fn marking_an_old_number_again_changes_nothing() {
        let mut s = Seen::new(1);
        s.mark(1);
        s.mark(2);
        s.mark(1);
        assert_eq!((s.floor, s.above.len()), (2, 0));
    }

    #[test]
    fn a_full_window_has_room_only_for_the_next_of_the_run_and_never_calls_a_missing_number_seen() {
        let mut s = Seen::new(1);
        // 1 is missing; 2, 3 and 4 came
        for n in [2, 3, 4] {
            assert!(s.has_room_for(n, 3));
            s.mark(n);
        }
        assert!(!s.has_room_for(5, 3), "a fourth number beyond the run");
        assert!(!s.contains(1), "the missing one is still missing");
        assert!(s.has_room_for(1, 3), "and is always welcome");
        s.mark(1);
        assert_eq!((s.floor, s.above.len()), (4, 0));
        assert!(s.has_room_for(6, 3));
    }

    #[test]
    fn what_the_sender_calls_finished_is_forgotten_one_by_one_and_known_as_a_whole() {
        let mut s = Seen::new(1);
        for n in [2, 4, 5, 9] {
            s.mark(n);
        }
        // 1 and 3 were given up on: the sender is at 6 now
        s.finished_below(6);
        assert_eq!(
            (s.floor, s.above.iter().copied().collect::<Vec<_>>()),
            (5, vec![9])
        );
        assert!(
            s.contains(1) && s.contains(3),
            "finished: not to be delivered late"
        );
        // an older frame says less: nothing goes back
        s.finished_below(2);
        s.finished_below(0);
        assert_eq!(s.floor, 5);
        // and the run goes on through what was held
        s.finished_below(9);
        assert_eq!((s.floor, s.above.len()), (9, 0));
    }

    #[test]
    fn a_sender_reports_the_first_number_that_is_not_finished() {
        let mut out = Outgoing::new();
        assert_eq!(out.low(), 1);
        out.next = 6;
        // 2 and 3 are acknowledged, 1 is still being sent
        out.done.mark(2);
        out.done.mark(3);
        assert_eq!(out.low(), 1);
        out.done.mark(1);
        assert_eq!(out.low(), 4);
        out.done.mark(5);
        out.done.mark(4);
        assert_eq!((out.low(), out.done.above.len()), (6, 0));
    }

    #[test]
    fn legacy_truncated_names_are_rejected_without_changing_state() {
        use super::{Core, CoreConfig, DedupeError, NodeId, checksum};
        let mut core = Core::new(NodeId::new("receiver"), 1, CoreConfig::default());
        // Recreate the legacy encoder for each possible UTF-8 truncation boundary.
        for (len, next) in [(65_532, "💠"), (65_533, "€"), (65_534, "é"), (65_535, "a")] {
            let mut original = "a".repeat(len) + next;
            original.push_str(&"b".repeat(70_000 - original.len()));
            assert_eq!(original.len(), 70_000);
            let mut end = usize::from(u16::MAX);
            while !original.is_char_boundary(end) {
                end -= 1;
            }
            assert_eq!(end, len);
            let mut snapshot = b"CDD1\x02\0\0\0".to_vec();
            // A valid record before the bad one must not be partially imported.
            snapshot.extend(5u16.to_le_bytes());
            snapshot.extend(b"short");
            snapshot.extend(8u64.to_le_bytes());
            snapshot.extend(1u64.to_le_bytes());
            snapshot.extend(0u32.to_le_bytes());
            snapshot.extend((len as u16).to_le_bytes());
            snapshot.extend(&original.as_bytes()[..end]);
            snapshot.extend(1u64.to_le_bytes());
            snapshot.extend(1u64.to_le_bytes());
            snapshot.extend(0u32.to_le_bytes());
            snapshot.extend(checksum(&snapshot).to_le_bytes());
            assert_eq!(core.import_dedupe(&snapshot), Err(DedupeError::Damaged));
            assert_eq!(core.export_dedupe().len(), 12);
        }
        assert!(std::panic::catch_unwind(|| NodeId::new(&"a".repeat(70_000))).is_err());
    }

    /// The header of a snapshot counts the entries after it, whatever count the caller gives: a count past what the format holds keeps the first
    /// `u32::MAX` entries, and never claims more than it writes. (Tested with small counts: 4 billion senders would take far too much memory.)
    #[test]
    fn the_dedupe_snapshot_counts_the_entries_it_writes() {
        use super::{Core, NodeId, Seen};
        let (a, b) = (NodeId::new("a"), NodeId::new("b"));
        let mut seen_a = Seen::new(3);
        seen_a.above.extend([5, 7]);
        let seen_b = Seen::new(4);
        let count_at = |bytes: &[u8]| u32::from_le_bytes(bytes[4..8].try_into().expect("header"));
        // a count smaller than the records: only that many are written
        let one = Core::encode_dedupe(1, [(&a, &seen_a), (&b, &seen_b)]);
        assert_eq!(count_at(&one), 1);
        // 4 magic + 4 count + (2 + 1 name) + 8 session + 8 floor + 4 above count + 2 * 8 above + 4 checksum
        assert_eq!(one.len(), 4 + 4 + 3 + 8 + 8 + 4 + 16 + 4);
        // a count larger than the records: the header says how many there are, not what was asked
        let two = Core::encode_dedupe(usize::MAX, [(&a, &seen_a), (&b, &seen_b)]);
        assert_eq!(count_at(&two), 2);
        let empty = Core::encode_dedupe(0, std::iter::empty());
        assert_eq!(count_at(&empty), 0);
        assert_eq!(empty.len(), 4 + 4 + 4);
    }
}
