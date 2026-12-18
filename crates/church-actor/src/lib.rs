//! Actors on software transactional memory, and message passing between nodes.
//!
//! - **Actors** ([`spawn`], [`Actor`], [`Addr`]): state owned by one task, a bounded mailbox, [`Addr::ask`], and supervision that restarts a crashed actor ([`RestartPolicy`]: a backoff
//!   [schedule](church_schedule::Schedule), a window, a healthy period, a hook that is told what the panic said). Timers an actor sets ([`Context::send_after`], [`Context::send_interval`])
//!   end with its life. Nothing you write holds a lock: an actor handles one message at a time from a channel, and is one task.
//! - **Questions across nodes** ([`Node::expose_ask`], [`Asker`]): ask an actor on another machine and get its answer, with the same delivery guarantees.
//! - **Nodes** ([`Node`], [`Remote`], [`Transport`]): an actor on another machine is a [`Remote`] you `send` to. Delivery is **at-least-once with de-duplication** (acknowledgements,
//!   resends on a [schedule](church_schedule::Schedule), the receiver remembers what it has seen), so a lost or repeated frame still reaches the actor once. It is not a distributed
//!   transaction and does not order messages while frames are lost; see [`node`] for exactly what is and is not promised.
//! - **Limits and trust**: a node bounds what a peer can make it hold ([`NodeConfig::max_frame_bytes`], [`NodeConfig::max_senders`], [`NodeConfig::dedupe_window`]) and can
//!   refuse nodes it does not know ([`NodeConfig::accept_from`]). A name on the wire proves nothing: behind the `auth` feature, `Authenticated` wraps any transport so that
//!   only holders of a shared key can make a frame this node will read. [`NodeId`] names are limited to 65,531 UTF-8 bytes; snapshots containing ambiguous legacy
//!   truncated names are rejected. [`NodeLimits::max_waiting_asks`] bounds local remote-ask admission (4,096 by default).
//!   Behind the `secure` feature, `Sealed` gives every node its own identity and encrypts every frame, with keys agreed by X25519 and ML-KEM-768 together (post-quantum).
//! - **Order and restarts**: [`NodeConfig::ordered`] hands an actor each sender's messages in the order they were sent; a [`Journal`] ([`FileJournal`]) keeps what is being
//!   delivered, so a node that restarts sends it after all ([`Node::recover`]).
//! - **Is that node there?** [`Node::monitor`] probes a node and says when it goes [`Down`](PeerState::Down) and when it is [`Up`](PeerState::Up) again.
//! - **The delivery core** ([`delivery::Core`]): numbering, acknowledgements, resends, de-duplication and ordering as a state machine with no I/O, no clock and no runtime: what [`Node`]
//!   runs on, and what a program with no tokio can drive by hand.
//! - **Who may ask what** ([`Node::expose_if`], [`Node::expose_ask_if`]), and a map that survives a restart ([`DurableMap`]).
//! - **Transports**: [`MemoryNetwork`] (in one process, with injectable loss, duplication and partitions), [`UdpTransport`] (with [`Segmented`] for frames larger than a datagram), and, behind the `mqtt` feature, MQTT.

// `Actor::handle` and `Transport` return `impl Future + Send` so an implementor's `async fn` must be `Send`: that is the point, and clippy would prefer `async fn` in the trait.
#![allow(
    clippy::manual_async_fn,
    reason = "the returned futures must be Send, which an async fn in a trait does not promise"
)]

mod actor;
#[cfg(feature = "auth")]
mod auth;
mod dedupe;
pub mod delivery;
mod durable;
mod journal;
mod monitor;
#[cfg(feature = "mqtt")]
mod mqtt;
pub mod node;
mod pool;
#[cfg(feature = "secure")]
mod secure;
mod transport;
mod udp;
mod wire;

pub use actor::{
    Actor, ActorHandle, Addr, AskByError, AskError, Context, Crash, CrashHook, DeadLetter, Exit,
    Group, Guard, Reply, RestartPolicy, SendError, Strategy, Supervision, Timer, spawn,
    spawn_guarded, spawn_supervised, spawn_with_policy,
};
#[cfg(feature = "auth")]
pub use auth::Authenticated;
#[cfg(feature = "secure")]
pub use church_seal::FileStateStore;
#[cfg(feature = "secure")]
pub use church_seal::{Channel, Identity, PublicIdentity, Settings as SealSettings, StateStore};
pub use dedupe::{DedupeStore, FileDedupeStore, IncrementalDedupeStore};
pub use delivery::DedupeError;
pub use durable::{DurableMap, Persist, Recovery};
pub use journal::{Entry, FileJournal, Journal};
pub use monitor::{Monitor, MonitorConfig, PeerState};
#[cfg(feature = "mqtt")]
pub use mqtt::{MqttError, MqttTransport};
/// The MQTT client under [`MqttTransport`]: its `ConnectOptions` and `TlsOptions` are what [`MqttTransport::with_options`] and
/// [`MqttTransport::connect_tls`] take.
#[cfg(feature = "mqtt")]
pub use mqtt_client;
pub use node::{
    Asker, Confirmation, Node, NodeConfig, NodeHandle, NodeLimits, NodeStats, Remote,
    RemoteAskError, RemoteError, Undelivered, UndeliveredHook,
};
pub use pool::{Failover, FailoverError, Pick, Pool, RemotePool};
#[cfg(feature = "secure")]
pub use secure::Sealed;
pub use transport::{
    BoundedMemoryError, BoundedMemoryNetwork, BoundedMemoryTransport, MemoryError, MemoryNetwork,
    MemoryTransport, Transport,
};
pub use udp::{SegmentError, Segmented, UdpError, UdpTransport};
pub use wire::{Codec, CodecError, FnCodec, Frame, FrameError, Kind, NodeId, Versioned};

/// The README's examples are compiled and run with the doc tests, so they cannot go stale.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
