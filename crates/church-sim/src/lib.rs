//! A deterministic simulation of nodes running [`church_actor::delivery::Core`]: no sockets, no threads, no real time. A virtual clock moves only when the
//! simulation says, a network loses, repeats, delays, reorders, throttles and partitions frames as it is told, and **one seed** makes a whole run repeat exactly:
//! a failing run is a number you can paste into a test.
//!
//! ```
//! use church_sim::Sim;
//!
//! let mut sim = Sim::new(42);
//! sim.add_node("a");
//! sim.add_node("b").expose("sink");
//! sim.link_all().loss_percent(30).duplicate_percent(10).delay_ms(1, 40);
//! for n in 0..20u8 {
//!     sim.send("a", "b", "sink", vec![n]);
//! }
//! sim.run_until_idle(60_000);
//! // lost, repeated and reordered on the way, every message reached the actor once
//! assert_eq!(sim.received("b").len(), 20);
//! assert_eq!(sim.acked("a"), 20);
//! ```
//!
//! What it exercises is the delivery core (numbering, acknowledgements, resends, de-duplication, ordering), not `Node`, actors or a transport. Time is
//! milliseconds from 0; everything is a method on [`Sim`].

mod scenario;
mod storage;

pub use scenario::{Fault, FixtureError, Scenario};
pub use storage::{Journal, Recovered, StorageError, StorageFailure};

use church_actor::NodeId;
use church_actor::delivery::{Core, CoreConfig, Event, Inbox, Verdict};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashSet};

/// How a link (one direction between two nodes) treats frames.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Link {
    loss: u8,
    duplicate: u8,
    delay: (u64, u64),
    bytes_per_ms: Option<u64>,
    /// Frames of this link may not leave before this time (a link that is busy): what bandwidth is.
    free_at: u64,
    cut: bool,
}

impl Link {
    /// Lose this percent of frames (0 to 100).
    pub fn loss_percent(&mut self, percent: u8) -> &mut Self {
        self.loss = percent.min(100);
        self
    }

    /// Deliver this percent of frames twice.
    pub fn duplicate_percent(&mut self, percent: u8) -> &mut Self {
        self.duplicate = percent.min(100);
        self
    }

    /// Delay each frame by a time between `min` and `max` ms, picked at random for each: frames sent in order can arrive out of order when `max > min`.
    pub fn delay_ms(&mut self, min: u64, max: u64) -> &mut Self {
        self.delay = (min, max.max(min));
        self
    }

    /// Carry at most this many bytes a millisecond: a frame waits for the ones before it. `None` is no limit.
    pub fn bandwidth(&mut self, bytes_per_ms: Option<u64>) -> &mut Self {
        self.bytes_per_ms = bytes_per_ms.map(|b| b.max(1));
        self
    }
}

/// A message that reached an actor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Received {
    /// Who sent it.
    pub from: String,
    /// The actor it was for.
    pub actor: String,
    /// The bytes.
    pub payload: Vec<u8>,
    /// When it arrived.
    pub at: u64,
}

/// What a node's actors look like to its core: names that exist, and a mailbox that can be made full.
#[derive(Debug, Default)]
struct Mailbox {
    exposed: HashSet<String>,
    got: Vec<Received>,
    full: bool,
    now: u64,
}

impl Inbox for Mailbox {
    fn accepts(&self, actor: &str) -> bool {
        self.exposed.contains(actor)
    }
    fn deliver(&mut self, from: &NodeId, actor: &str, payload: &[u8]) -> Verdict {
        if self.full {
            return Verdict::Full;
        }
        self.got.push(Received {
            from: from.to_string(),
            actor: actor.to_string(),
            payload: payload.to_vec(),
            at: self.now,
        });
        Verdict::Delivered
    }
}

/// A node being simulated.
#[derive(Debug)]
struct SimNode {
    core: Core,
    mailbox: Mailbox,
    events: Vec<Event>,
    /// The sessions it has had: a restarted node gets a higher one.
    session: u64,
    down: bool,
}

/// A frame on the wire.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct InFlight {
    due: u64,
    seq: u64,
    from: String,
    to: String,
    bytes: Vec<u8>,
}

/// The seeded random numbers of a run (xorshift64*): the same seed, the same run.
#[derive(Debug, Clone)]
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: u64) -> u64 {
        if n == 0 { 0 } else { self.next() % n }
    }

    fn percent(&mut self, p: u8) -> bool {
        p > 0 && self.below(100) < u64::from(p)
    }
}

/// Settings for every link at once (see [`Sim::link_all`]).
#[derive(Debug)]
pub struct AllLinks<'a> {
    sim: &'a mut Sim,
}

impl AllLinks<'_> {
    /// See [`Link::loss_percent`].
    pub fn loss_percent(&mut self, p: u8) -> &mut Self {
        self.sim.defaults.loss_percent(p);
        for l in self.sim.links.values_mut() {
            l.loss_percent(p);
        }
        self
    }

    /// See [`Link::duplicate_percent`].
    pub fn duplicate_percent(&mut self, p: u8) -> &mut Self {
        self.sim.defaults.duplicate_percent(p);
        for l in self.sim.links.values_mut() {
            l.duplicate_percent(p);
        }
        self
    }

    /// See [`Link::delay_ms`].
    pub fn delay_ms(&mut self, min: u64, max: u64) -> &mut Self {
        self.sim.defaults.delay_ms(min, max);
        for l in self.sim.links.values_mut() {
            l.delay_ms(min, max);
        }
        self
    }

    /// See [`Link::bandwidth`].
    pub fn bandwidth(&mut self, bytes_per_ms: Option<u64>) -> &mut Self {
        self.sim.defaults.bandwidth(bytes_per_ms);
        for l in self.sim.links.values_mut() {
            l.bandwidth(bytes_per_ms);
        }
        self
    }
}

/// Settings of one node, returned by [`Sim::add_node`].
#[derive(Debug)]
pub struct NodeHandle<'a> {
    node: &'a mut SimNode,
}

impl NodeHandle<'_> {
    /// Make an actor of this node reachable under `name`.
    pub fn expose(&mut self, name: &str) -> &mut Self {
        self.node.mailbox.exposed.insert(name.to_string());
        self
    }
}

/// The simulation. See the crate documentation.
pub struct Sim {
    now: u64,
    rng: Rng,
    nodes: BTreeMap<String, SimNode>,
    wire: BinaryHeap<Reverse<InFlight>>,
    seq: u64,
    defaults: Link,
    links: BTreeMap<(String, String), Link>,
    next_token: u64,
    config: Box<dyn Fn() -> CoreConfig>,
    sessions: u64,
    /// Frames put on the wire, lost, and delivered: what the network did.
    sent: u64,
    lost: u64,
    delivered: u64,
}

impl std::fmt::Debug for Sim {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sim")
            .field("now", &self.now)
            .field("nodes", &self.nodes.keys().collect::<Vec<_>>())
            .field("in_flight", &self.wire.len())
            .finish_non_exhaustive()
    }
}

impl Sim {
    /// A simulation whose every random choice comes from `seed`. Nodes use [`CoreConfig::default`] with a resend every 50 ms up to 200 times, until
    /// [`node_config`](Self::node_config) says otherwise.
    #[must_use]
    pub fn new(seed: u64) -> Self {
        Self {
            now: 0,
            // a seed of 0 would stay 0 for ever
            rng: Rng(seed ^ 0x9E37_79B9_7F4A_7C15 | 1),
            nodes: BTreeMap::new(),
            wire: BinaryHeap::new(),
            seq: 0,
            defaults: Link::default(),
            links: BTreeMap::new(),
            next_token: 1,
            config: Box::new(|| CoreConfig {
                resend: church_schedule::Schedule::constant(std::time::Duration::from_millis(50))
                    .take(200),
                ..CoreConfig::default()
            }),
            sessions: 0,
            sent: 0,
            lost: 0,
            delivered: 0,
        }
    }

    /// The settings of the cores made from now on.
    pub fn node_config(&mut self, config: impl Fn() -> CoreConfig + 'static) -> &mut Self {
        self.config = Box::new(config);
        self
    }

    /// The time, in milliseconds.
    #[must_use]
    pub fn now(&self) -> u64 {
        self.now
    }

    /// Add a node named `name` (replacing one of that name).
    pub fn add_node(&mut self, name: &str) -> NodeHandle<'_> {
        self.sessions += 1;
        let session = self.sessions * 1_000;
        let core = Core::new(NodeId::new(name), session, (self.config)());
        self.nodes.insert(
            name.to_string(),
            SimNode {
                core,
                mailbox: Mailbox::default(),
                events: Vec::new(),
                session,
                down: false,
            },
        );
        NodeHandle {
            node: self.nodes.get_mut(name).expect("just added"),
        }
    }

    /// Settings for every link: the ones made already and the ones made later.
    pub fn link_all(&mut self) -> AllLinks<'_> {
        AllLinks { sim: self }
    }

    /// The link from `from` to `to` (one direction; the other is its own).
    pub fn link(&mut self, from: &str, to: &str) -> &mut Link {
        let defaults = self.defaults;
        self.links
            .entry((from.to_string(), to.to_string()))
            .or_insert(defaults)
    }

    /// Cut every frame between `a` and `b`, both ways, until [`heal`](Self::heal).
    pub fn partition(&mut self, a: &str, b: &str) {
        self.link(a, b).cut = true;
        self.link(b, a).cut = true;
    }

    /// Mend every cut link.
    pub fn heal(&mut self) {
        for l in self.links.values_mut() {
            l.cut = false;
        }
    }

    /// Make the mailboxes of `node` refuse messages (or take them again).
    pub fn mailbox_full(&mut self, node: &str, full: bool) {
        self.node_mut(node).mailbox.full = full;
    }

    /// Stop `node` as a crash does: its core and what it knew are gone, frames to it are lost, and what it had in its mailboxes stays (the actors' side is not
    /// simulated). [`restart`](Self::restart) brings it back with a new session.
    pub fn crash(&mut self, node: &str) {
        self.node_mut(node).down = true;
    }

    /// Bring a crashed `node` back: a new core with a higher session, numbering from 1 again, remembering nothing.
    pub fn restart(&mut self, node: &str) {
        self.sessions += 1;
        let session = self.sessions * 1_000;
        let config = (self.config)();
        let n = self.node_mut(node);
        n.session = session;
        n.core = Core::new(NodeId::new(node), session, config);
        n.down = false;
    }

    fn node_mut(&mut self, name: &str) -> &mut SimNode {
        self.nodes
            .get_mut(name)
            .unwrap_or_else(|| panic!("no node called {name:?} in this simulation"))
    }

    /// `from` sends a message to `actor` of `to`. The token that identifies it in the events.
    pub fn send(&mut self, from: &str, to: &str, actor: &str, payload: Vec<u8>) -> u64 {
        let token = self.next_token;
        self.next_token += 1;
        let now = self.now;
        let n = self.node_mut(from);
        n.core.send(now, &NodeId::new(to), actor, payload, token);
        self.flush(from);
        token
    }

    /// Put what the core of `from` wants sent on the wire, through the link.
    fn flush(&mut self, from: &str) {
        while let Some(t) = self
            .nodes
            .get_mut(from)
            .and_then(|n| n.core.poll_transmit())
        {
            self.sent += 1;
            let to = t.to.to_string();
            let mut link = *self
                .links
                .get(&(from.to_string(), to.clone()))
                .unwrap_or(&self.defaults);
            if link.cut || self.rng.percent(link.loss) || self.nodes.get(&to).is_none_or(|n| n.down)
            {
                self.lost += 1;
                continue;
            }
            let copies = if self.rng.percent(link.duplicate) {
                2
            } else {
                1
            };
            for _ in 0..copies {
                let (min, max) = link.delay;
                // The inclusive range can span all u64 values, whose size is not itself a u64.
                let offset = match (max - min).checked_add(1) {
                    Some(width) => self.rng.below(width),
                    None => self.rng.next(),
                };
                let delay = min + offset;
                // a link with a bandwidth sends one frame after another: this one leaves when the link is free
                let leaves = if let Some(rate) = link.bytes_per_ms {
                    let start = link.free_at.max(self.now);
                    let busy = (t.bytes.len() as u64).div_ceil(rate);
                    link.free_at = start.saturating_add(busy);
                    link.free_at
                } else {
                    self.now
                };
                self.seq += 1;
                self.wire.push(Reverse(InFlight {
                    due: leaves.saturating_add(delay),
                    seq: self.seq,
                    from: from.to_string(),
                    to: to.clone(),
                    bytes: t.bytes.clone(),
                }));
            }
            self.links.insert((from.to_string(), to), link);
        }
        if let Some(n) = self.nodes.get_mut(from) {
            while let Some(e) = n.core.poll_event() {
                n.events.push(e);
            }
        }
    }

    /// The time of the next thing that happens: a frame arriving, or a core wanting the time.
    #[must_use]
    pub fn next_event_at(&self) -> Option<u64> {
        let frame = self.wire.peek().map(|Reverse(f)| f.due);
        let timer = self
            .nodes
            .values()
            .filter(|n| !n.down)
            .filter_map(|n| n.core.next_deadline())
            .min();
        frame.into_iter().chain(timer).min()
    }

    /// Move the time to the next thing that happens and do everything that is due then. Whether there was anything.
    pub fn step(&mut self) -> bool {
        let Some(at) = self.next_event_at() else {
            return false;
        };
        self.now = self.now.max(at);
        // frames first: a frame and a resend due at the same moment let the acknowledgement in before the resend
        while self.wire.peek().is_some_and(|Reverse(f)| f.due <= self.now) {
            let Reverse(f) = self.wire.pop().expect("peeked");
            let now = self.now;
            let Some(node) = self.nodes.get_mut(&f.to) else {
                continue;
            };
            if node.down {
                self.lost += 1;
                continue;
            }
            self.delivered += 1;
            node.mailbox.now = now;
            let SimNode { core, mailbox, .. } = node;
            core.on_frame(now, &NodeId::new(&f.from), &f.bytes, mailbox);
            self.flush(&f.to);
        }
        let names: Vec<String> = self.nodes.keys().cloned().collect();
        for name in names {
            let now = self.now;
            let node = self.node_mut(&name);
            if node.down {
                continue;
            }
            node.core.poll(now);
            self.flush(&name);
        }
        true
    }

    /// Run until time `t` ms (frames and timers due up to then happen), and leave the clock at `t`.
    pub fn run_until(&mut self, t: u64) {
        while self.next_event_at().is_some_and(|at| at <= t) {
            self.step();
        }
        self.now = self.now.max(t);
    }

    /// Run until nothing is on the wire and no core is waiting for the time, or until `limit` ms of simulated time have passed. Whether it went quiet.
    /// Times beyond `u64::MAX` saturate at the end of the simulated clock.
    pub fn run_until_idle(&mut self, limit: u64) -> bool {
        let end = self.now.saturating_add(limit);
        while self.next_event_at().is_some_and(|at| at <= end) {
            self.step();
        }
        self.next_event_at().is_none()
    }

    /// What reached the actors of `node`, in the order it arrived.
    #[must_use]
    pub fn received(&self, node: &str) -> &[Received] {
        &self.nodes[node].mailbox.got
    }

    /// What became of the messages `node` sent, in the order it happened, **over all its lives**: a restart does not clear it (the counters of [`core`](Self::core) are the
    /// present life's).
    #[must_use]
    pub fn events(&self, node: &str) -> &[Event] {
        &self.nodes[node].events
    }

    /// How many messages of `node` were acknowledged.
    #[must_use]
    pub fn acked(&self, node: &str) -> usize {
        self.events(node)
            .iter()
            .filter(|e| matches!(e, Event::Acked { .. }))
            .count()
    }

    /// How many were given up on.
    #[must_use]
    pub fn undelivered(&self, node: &str) -> usize {
        self.events(node)
            .iter()
            .filter(|e| matches!(e, Event::Undelivered { .. }))
            .count()
    }

    /// The core of `node`, to read its counters.
    #[must_use]
    pub fn core(&self, node: &str) -> &Core {
        &self.nodes[node].core
    }

    /// The session of `node` now.
    #[must_use]
    pub fn session(&self, node: &str) -> u64 {
        self.nodes[node].session
    }

    /// What the network did: frames put on it, lost, and delivered (a repeated frame counts each time).
    #[must_use]
    pub fn wire_counts(&self) -> (u64, u64, u64) {
        (self.sent, self.lost, self.delivered)
    }

    /// The names of the nodes.
    #[must_use]
    pub fn names(&self) -> BTreeSet<String> {
        self.nodes.keys().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The generator is part of what "one seed is one run" promises across versions: its first numbers are fixed.
    #[test]
    fn the_generator_gives_the_numbers_it_always_gave() {
        let mut rng = Rng(0x2545_F491_4F6C_DD1D);
        let first: Vec<u64> = (0..4).map(|_| rng.next()).collect();
        assert_eq!(
            first,
            [
                0xAD5D_B60B_4C5D_45D4,
                0xBEDA_F65D_8707_906E,
                0x0A1F_E02D_6C6D_D3D0,
                0x9706_F44D_6F0B_43B4,
            ],
            "golden values"
        );
    }

    #[test]
    fn percent_is_never_at_zero_always_at_a_hundred_and_about_right_between() {
        let mut rng = Rng(12345);
        assert!((0..1_000).all(|_| !rng.percent(0)));
        assert!((0..1_000).all(|_| rng.percent(100)));
        let hits = (0..10_000).filter(|_| rng.percent(25)).count();
        assert!(
            (2_300..2_700).contains(&hits),
            "25 percent of 10 000: {hits}"
        );
        // exactly the threshold: below(100) < p, so a draw of 24 hits at 25 and a draw of 25 does not
        let mut draws = Rng(777);
        let mut probe = draws.clone();
        for _ in 0..5_000 {
            let d = probe.below(100);
            assert_eq!(draws.percent(25), d < 25);
        }
        assert_eq!(Rng(1).below(0), 0);
    }

    #[test]
    fn sessions_and_tokens_count_up_from_the_start_in_the_order_things_happen() {
        let mut sim = Sim::new(1);
        sim.add_node("a");
        sim.add_node("b").expose("sink");
        assert_eq!((sim.session("a"), sim.session("b")), (1_000, 2_000));
        sim.restart("a");
        assert_eq!(sim.session("a"), 3_000);
        assert_eq!(sim.send("a", "b", "sink", vec![1]), 1);
        assert_eq!(sim.send("a", "b", "sink", vec![2]), 2);
        assert_eq!(sim.send("b", "a", "x", vec![3]), 3);
    }
}
