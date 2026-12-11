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
    /// its acknowledgement, then the message is given up on.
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

/// Counters of a [`Core`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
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
}

impl Seen {
    fn new(session: u64) -> Self {
        Self {
            session,
            floor: 0,
            above: BTreeSet::new(),
            held: BTreeMap::new(),
        }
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
            self.held = self.held.split_off(&(floor + 1));
            self.absorb();
        }
    }

    /// Whether `seq` (not seen yet) can be remembered within `window` numbers beyond the run. The next number of the run always can: it costs nothing.
    fn has_room_for(&self, seq: u64, window: usize) -> bool {
        seq == self.floor + 1 || self.above.len() < window
    }

    fn mark(&mut self, seq: u64) {
        if seq > self.floor {
            self.above.insert(seq);
            self.absorb();
        }
    }
}

/// A message sent and not yet finished.
struct Sent {
    frame: Frame,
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
    timers: Deadlines<(NodeId, u64)>,
    transmits: VecDeque<Transmit>,
    events: VecDeque<Event>,
    stats: CoreStats,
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
            timers: Deadlines::new(),
            transmits: VecDeque::new(),
            events: VecDeque::new(),
            stats: CoreStats::default(),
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
        self.sent.insert(
            key.clone(),
            Sent {
                frame: Frame::data(self.session, seq, actor, payload),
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
        s.frame.low = low;
        self.transmits.push_back(Transmit {
            to: key.0.clone(),
            bytes: s.frame.encode(),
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
            Some(d) => {
                s.last_delay = Some(d);
                s.timer = Some(self.timers.after(now_ms, d, key.clone()));
            }
            None => self.give_up(key),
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
                actor: s.frame.actor,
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

    /// Whether a frame or an event is waiting to be taken ([`poll_transmit`](Self::poll_transmit), [`poll_event`](Self::poll_event)).
    #[must_use]
    pub fn has_output(&self) -> bool {
        !self.transmits.is_empty() || !self.events.is_empty()
    }

    /// The next frame to put on the wire.
    pub fn poll_transmit(&mut self) -> Option<Transmit> {
        self.transmits.pop_front()
    }

    /// The next thing that became of a message.
    pub fn poll_event(&mut self) -> Option<Event> {
        self.events.pop_front()
    }

    /// Bytes arrived from `from`. Acknowledgements finish messages (an [`Event`]); data goes to `inbox`, and is acknowledged when it is in a mailbox.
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
        if frame.session != self.session {
            return; // an ack for a message of an earlier life of this node
        }
        let key = (from.clone(), frame.seq);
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
                self.seen.insert(from.clone(), Seen::new(frame.session));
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
            ..
        } = self;
        let Some(seen) = seen.get_mut(from) else {
            return;
        };
        seen.finished_below(frame.low);
        if seen.contains(frame.seq) {
            stats.duplicates += 1;
            push_ack(transmits, from, &frame);
            return;
        }
        if config.ordered {
            // a frame not seen before waits with the others that came ahead of their turn, and whatever is next in line is handed over, one after the
            // other, each acknowledged as it goes. A frame is acknowledged only once it is in a mailbox, so one that waits here is sent again meanwhile.
            let is_next = frame.seq == seen.floor + 1;
            if !seen.held.contains_key(&frame.seq) {
                // the next in line always has a place; the others only while there is room
                if is_next || seen.held.len() < config.dedupe_window {
                    seen.held.insert(frame.seq, frame);
                } else {
                    stats.backpressure += 1;
                }
            }
            while let Some(next) = seen.held.get(&(seen.floor + 1)).cloned() {
                if !(inbox.accepts(&next.actor) && hand_over(stats, inbox, from, &next)) {
                    break;
                }
                seen.held.remove(&next.seq);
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
}
