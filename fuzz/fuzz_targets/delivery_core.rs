#![no_main]
//! Two sans-io delivery cores over a network the input controls: frames are lost, duplicated, delivered out of order, flipped by a byte, injected; a mailbox is full for a while;
//! time jumps. Then the network is mended and drained. Whatever happened: no panic, a message reaches an actor **at most once**, every message that was reported
//! acknowledged was delivered, no message gets two outcomes, and with a mended network nothing is left outstanding. All of that but "no panic" and "no two outcomes" is promised only when no frame was damaged on the way.

use church_actor::NodeId;
use church_actor::delivery::{Core, CoreConfig, Event, Inbox, Verdict};
use libfuzzer_sys::fuzz_target;
use std::collections::{BTreeMap, VecDeque};

const CHECK: u64 = 0xA5A5_A5A5_5A5A_5A5A;

#[derive(Default)]
struct Mailbox {
    delivered: Vec<u64>,
    full: bool,
}

impl Inbox for Mailbox {
    fn accepts(&self, actor: &str) -> bool {
        actor == "x"
    }

    fn deliver(&mut self, _from: &NodeId, _actor: &str, payload: &[u8]) -> Verdict {
        if self.full {
            return Verdict::Full;
        }
        // a token and its check: what a codec with a checksum would do with a damaged payload
        match <[u8; 16]>::try_from(payload) {
            Ok(b) => {
                let token = u64::from_le_bytes(b[..8].try_into().expect("8 bytes"));
                let check = u64::from_le_bytes(b[8..].try_into().expect("8 bytes"));
                if check != token ^ CHECK {
                    return Verdict::Undecodable;
                }
                self.delivered.push(token);
                Verdict::Delivered
            }
            Err(_) => Verdict::Undecodable,
        }
    }
}

struct World {
    cores: [Core; 2],
    boxes: [Mailbox; 2],
    net: VecDeque<(usize, Vec<u8>)>,
    now: u64,
    /// token -> (the core that sent it, whether it is for a known actor)
    sent: BTreeMap<u64, (usize, bool)>,
    outcome: BTreeMap<u64, &'static str>,
    next_token: u64,
    /// A frame was damaged in flight: this layer has no integrity check (the seal and auth layers have), so what a damaged frame does is not promised.
    damaged: bool,
}

impl World {
    fn new() -> Self {
        let (a, b) = (NodeId::new("a"), NodeId::new("b"));
        Self {
            cores: [
                Core::new(a, 1, CoreConfig::default()),
                Core::new(b, 1, CoreConfig::default()),
            ],
            boxes: [Mailbox::default(), Mailbox::default()],
            net: VecDeque::new(),
            now: 1_000,
            sent: BTreeMap::new(),
            outcome: BTreeMap::new(),
            next_token: 1,
            damaged: false,
        }
    }

    fn name(i: usize) -> NodeId {
        NodeId::new(if i == 0 { "a" } else { "b" })
    }

    /// Everything the cores want on the wire goes into the network; their events are noted.
    fn collect(&mut self) {
        for i in 0..2 {
            while let Some(t) = self.cores[i].poll_transmit() {
                let to = usize::from(t.to.as_str() == "b");
                self.net.push_back((to, t.bytes));
            }
            while let Some(e) = self.cores[i].poll_event() {
                let (token, what) = match e {
                    Event::Acked { token, .. } => (token, "acked"),
                    Event::Undelivered { token, .. } => (token, "undelivered"),
                    _ => continue,
                };
                assert!(
                    self.sent.contains_key(&token),
                    "an event for a token never sent"
                );
                assert!(
                    self.outcome.insert(token, what).is_none(),
                    "token {token} had two outcomes"
                );
            }
        }
    }

    fn deliver(&mut self, to: usize, bytes: &[u8]) {
        let from = Self::name(1 - to);
        let (cores, boxes) = (&mut self.cores, &mut self.boxes);
        cores[to].on_frame(self.now, &from, bytes, &mut boxes[to]);
    }

    fn send(&mut self, from: usize, actor: &str) {
        let token = self.next_token;
        self.next_token += 1;
        self.sent.insert(token, (from, actor == "x"));
        let to = Self::name(1 - from);
        let mut payload = token.to_le_bytes().to_vec();
        payload.extend((token ^ CHECK).to_le_bytes());
        self.cores[from].send(self.now, &to, actor, payload, token);
    }
}

fuzz_target!(|data: &[u8]| {
    let mut w = World::new();
    for chunk in data.chunks(2) {
        let (kind, arg) = (chunk[0], usize::from(chunk.get(1).copied().unwrap_or(0)));
        match kind % 10 {
            0 => w.send(arg % 2, "x"),
            1 => w.send(arg % 2, "nobody"),
            2 | 3 => {
                if let Some((to, bytes)) = w.net.pop_front() {
                    w.deliver(to, &bytes);
                }
            }
            4 => {
                w.net.pop_front();
            }
            5 => {
                if let Some(f) = w.net.front().cloned() {
                    w.net.push_back(f);
                }
            }
            6 => {
                // the front frame goes to the back: out of order
                if let Some(f) = w.net.pop_front() {
                    w.net.push_back(f);
                }
            }
            7 => {
                w.now += u64::try_from(arg).unwrap_or(0) * 20 + 1;
                let now = w.now;
                w.cores.iter_mut().for_each(|c| c.poll(now));
            }
            8 => {
                // a byte of the front frame flipped, delivered
                if let Some((to, mut bytes)) = w.net.pop_front() {
                    if !bytes.is_empty() {
                        w.damaged = true;
                        let at = arg % bytes.len();
                        bytes[at] ^= 1 << (arg % 8);
                    }
                    w.deliver(to, &bytes);
                }
            }
            _ => w.boxes[arg % 2].full = arg / 2 % 2 == 0,
        }
        w.collect();
    }

    // the network is mended: mailboxes have room, every frame arrives, and time passes until nothing is outstanding
    w.boxes.iter_mut().for_each(|b| b.full = false);
    // A fixed step budget can expire on perfectly healthy inputs: each unanswered send
    // can retry thirty times, and every retry can cost a timer poll and a frame delivery.
    // Scale the guard by workload, with headroom for queued duplicates and acknowledgements.
    let drain_budget = (w.sent.len() + w.net.len() + 1).saturating_mul(128);
    for _ in 0..drain_budget {
        w.collect();
        if let Some((to, bytes)) = w.net.pop_front() {
            w.deliver(to, &bytes);
            continue;
        }
        let due = w.cores.iter().filter_map(Core::next_deadline).min();
        let Some(due) = due else { break };
        w.now = w.now.max(due);
        let now = w.now;
        w.cores.iter_mut().for_each(|c| c.poll(now));
    }
    w.collect();

    // the promises hold when no frame was damaged on the way
    if !w.damaged {
        for i in 0..2 {
            let mut seen = std::collections::BTreeSet::new();
            for t in &w.boxes[i].delivered {
                assert!(seen.insert(*t), "token {t} reached the actor twice");
                assert_eq!(
                    w.sent.get(t).map(|s| s.0),
                    Some(1 - i),
                    "a token reached the wrong node, or one never sent"
                );
            }
        }
        for (token, (from, known)) in &w.sent {
            let delivered = w.boxes[1 - from].delivered.contains(token);
            match w.outcome.get(token) {
                Some(&"acked") => assert!(
                    delivered || !known,
                    "token {token} was reported acknowledged and never delivered"
                ),
                Some(_) => {}
                None => {
                    panic!("token {token} was never given an outcome though the network was mended")
                }
            }
        }
        assert!(
            w.cores.iter().all(|c| c.outstanding() == 0),
            "messages are still outstanding after the drain"
        );
    }
});
