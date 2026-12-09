//! Actors on software transactional memory, and message passing between nodes.
//!
//! - **Actors** ([`spawn`], [`Actor`], [`Addr`]): state owned by one task, a bounded mailbox, [`Addr::ask`], and supervision that restarts a crashed actor. Nothing you write holds a
//!   lock: an actor handles one message at a time, and the mailbox is transactional memory (`church-stm`).
//! - **Nodes** ([`Node`], [`Remote`], [`Transport`]): an actor on another machine is a [`Remote`] you `send` to. Delivery is **at-least-once with de-duplication** (acknowledgements,
//!   resends on a [schedule](church_schedule::Schedule), the receiver remembers what it has seen), so a lost or repeated frame still reaches the actor once. It is not a distributed
//!   transaction and does not order messages while frames are lost; see [`node`] for exactly what is and is not promised.
//! - **Transports**: [`MemoryNetwork`] (in one process, with injectable loss, duplication and partitions) and, behind the `mqtt` feature, MQTT.

// `Actor::handle` and `Transport` return `impl Future + Send` so an implementor's `async fn` must be `Send`: that is the point, and clippy would prefer `async fn` in the trait.
#![allow(
    clippy::manual_async_fn,
    reason = "the returned futures must be Send, which an async fn in a trait does not promise"
)]

mod actor;
#[cfg(feature = "mqtt")]
mod mqtt;
pub mod node;
mod transport;
mod wire;

pub use actor::{
    Actor, ActorHandle, Addr, AskError, Context, Exit, Reply, SendError, Supervision, spawn,
    spawn_supervised,
};
#[cfg(feature = "mqtt")]
pub use mqtt::{MqttError, MqttTransport};
pub use node::{
    Confirmation, Node, NodeConfig, NodeHandle, NodeStats, Remote, RemoteError, Undelivered,
    UndeliveredHook,
};
pub use transport::{MemoryError, MemoryNetwork, MemoryTransport, Transport};
pub use wire::{Codec, CodecError, FnCodec, Frame, FrameError, Kind, NodeId};
