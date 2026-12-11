//! [`Monitor`]: is that node there? A task sends a small probe to a node every so often and reports when the answer changes: [`PeerState::Up`] after one is
//! acknowledged, [`PeerState::Down`] after `down_after` probes in a row came to nothing. What Erlang's `monitor(process, ...)` gives for a node, and what a
//! coordinator needs to know which of its peers to trust with work.
//!
//! The probe is a message to a name every [`Node`] accepts and acknowledges (so the peer must be [`start`](Node::start)ed, and a transport that drops frames
//! is a node that is down as far as anyone can tell). Each probe is sent once more after `timeout` before it counts as failed, so a single lost datagram is
//! not a death. A node is **down when it cannot be told to be up**: a partition looks the same as a crash, and that is the honest answer.
//!
//! Time is tokio's, so a test that pauses it moves the monitor by hand.

use crate::node::{Keep, Node, PING_ROUTE, Status};
use crate::transport::Transport;
use crate::wire::NodeId;
use church_schedule::Schedule;
use std::time::Duration;
use tokio::sync::watch;

/// What a [`Monitor`] knows of a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum PeerState {
    /// No probe has finished yet.
    Unknown,
    /// The last probe was acknowledged.
    Up,
    /// `down_after` probes in a row were not.
    Down,
}

/// How a [`Monitor`] probes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MonitorConfig {
    /// Time between the start of one probe and the next. Default 1 s.
    pub interval: Duration,
    /// How long a probe waits for its acknowledgement before it is sent once more, and then again before it counts as failed (so a probe that fails takes twice this).
    /// Keep it under `interval`. Default 400 ms.
    pub timeout: Duration,
    /// Failed probes in a row before the node is [`Down`](PeerState::Down). Default 3.
    pub down_after: u32,
}

impl Default for MonitorConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(1),
            timeout: Duration::from_millis(400),
            down_after: 3,
        }
    }
}

/// Watches one node. Dropping it (or [`stop`](Self::stop)) ends the probing.
#[derive(Debug)]
pub struct Monitor {
    peer: NodeId,
    state: watch::Receiver<PeerState>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Monitor {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Monitor {
    /// The node watched.
    #[must_use]
    pub fn peer(&self) -> &NodeId {
        &self.peer
    }

    /// What is known now.
    #[must_use]
    pub fn state(&self) -> PeerState {
        *self.state.borrow()
    }

    /// Wait until the state differs from what it was when this was last looked at, and say what it is now. `None` when the monitor has stopped.
    pub async fn changed(&mut self) -> Option<PeerState> {
        self.state.changed().await.ok()?;
        Some(*self.state.borrow_and_update())
    }

    /// Stop probing.
    pub fn stop(&self) {
        self.task.abort();
    }
}

impl<T: Transport> Node<T> {
    /// Start watching `peer`. The first probe is sent at once.
    #[must_use]
    pub fn monitor(&self, peer: &NodeId, config: MonitorConfig) -> Monitor {
        let (tx, rx) = watch::channel(PeerState::Unknown);
        let node = self.clone();
        let target = peer.clone();
        let task = tokio::spawn(async move {
            let mut failed = 0u32;
            let mut ticker = tokio::time::interval(config.interval.max(Duration::from_millis(1)));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                let acked = node.probe(&target, config.timeout).await;
                let next = if acked {
                    failed = 0;
                    Some(PeerState::Up)
                } else {
                    failed = failed.saturating_add(1);
                    (failed >= config.down_after.max(1)).then_some(PeerState::Down)
                };
                if let Some(state) = next {
                    tx.send_if_modified(|now| std::mem::replace(now, state) != state);
                }
                if tx.is_closed() {
                    return;
                }
            }
        });
        Monitor {
            peer: peer.clone(),
            state: rx,
            task,
        }
    }

    /// One probe: sent, once more after `timeout`, and given up on after `timeout` again. Whether it was acknowledged.
    async fn probe(&self, peer: &NodeId, timeout: Duration) -> bool {
        let schedule = Schedule::constant(timeout).take(1);
        let Ok(mut status) = self
            .post_with(peer, PING_ROUTE, Vec::new(), Keep::No, Some(schedule))
            .await
        else {
            return false;
        };
        loop {
            match *status.borrow_and_update() {
                Status::Acked => return true,
                Status::Undelivered => return false,
                Status::InFlight => {}
            }
            if status.changed().await.is_err() {
                return false;
            }
        }
    }
}
