//! A broadcast channel: every receiver gets every message sent after it subscribed, in order.
//!
//! The classic `TChan` of Haskell's STM: a linked list of transactional variables. The sender holds the empty variable at the end and fills it; each
//! receiver holds its own place in the list. So sending never waits for a receiver, a receiver that is behind slows no one, and a message is freed
//! when the last receiver has passed it. Receiving is a transaction step, which is what a lock-free queue cannot give: take a message **and** change
//! other state in one step, or wait on two channels at once with [`or_else`](crate::Tx::or_else).

use crate::tvar::TVar;
use crate::tx::{Abort, Stm, Tx};
use alloc::sync::Arc;

/// A place in the list: empty until the next message is sent.
type Link<T> = TVar<Option<Arc<Item<T>>>>;

struct Item<T> {
    message: T,
    next: Link<T>,
}

/// The sending side of a broadcast channel. Cheap to clone: clones send into the same channel.
pub struct TChan<T> {
    /// The empty link at the end of the list.
    end: TVar<Link<T>>,
}

impl<T> Clone for TChan<T> {
    fn clone(&self) -> Self {
        Self {
            end: self.end.clone(),
        }
    }
}

impl<T: Send + Sync + 'static> Default for TChan<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> core::fmt::Debug for TChan<T> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("TChan").finish_non_exhaustive()
    }
}

impl<T: Send + Sync + 'static> TChan<T> {
    /// A channel with no receivers yet: what is sent before the first [`subscribe`](Self::subscribe) is seen by no one.
    #[must_use]
    pub fn new() -> Self {
        Self {
            end: TVar::new(TVar::new(None)),
        }
    }

    /// Send `message` to every receiver. Never waits; visible to the receivers when the transaction commits.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn send(&self, tx: &mut Tx, message: T) -> Stm<()> {
        let end = tx.read(&self.end)?;
        let next: Link<T> = TVar::new(None);
        tx.write(
            &end,
            Some(Arc::new(Item {
                message,
                next: next.clone(),
            })),
        );
        tx.write(&self.end, next);
        Ok(())
    }

    /// A receiver of everything sent from now on (from when this transaction commits).
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn subscribe_in(&self, tx: &mut Tx) -> Stm<TReceiver<T>> {
        Ok(TReceiver {
            at: TVar::new(tx.read(&self.end)?),
        })
    }

    /// [`subscribe_in`](Self::subscribe_in) as a transaction of its own.
    #[must_use]
    pub fn subscribe(&self) -> TReceiver<T> {
        crate::run::atomically_now(|tx| self.subscribe_in(tx))
    }
}

/// One receiver of a [`TChan`]. Clones share the place: a message goes to one of them (workers sharing a subscription); use
/// [`fork`](Self::fork) for a second receiver that sees everything again from here.
pub struct TReceiver<T> {
    /// The link of the next message for this receiver.
    at: TVar<Link<T>>,
}

impl<T> Clone for TReceiver<T> {
    fn clone(&self) -> Self {
        Self {
            at: self.at.clone(),
        }
    }
}

impl<T> core::fmt::Debug for TReceiver<T> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("TReceiver").finish_non_exhaustive()
    }
}

impl<T: Clone + Send + Sync + 'static> TReceiver<T> {
    /// The next message, waiting while there is none.
    ///
    /// # Errors
    ///
    /// A retry while nothing new was sent.
    pub fn recv(&self, tx: &mut Tx) -> Stm<T> {
        self.try_recv(tx)?.ok_or_else(Abort::retry)
    }

    /// The next message if there is one; never waits.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn try_recv(&self, tx: &mut Tx) -> Stm<Option<T>> {
        let at = tx.read(&self.at)?;
        let Some(item) = tx.read(&at)? else {
            return Ok(None);
        };
        tx.write(&self.at, item.next.clone());
        Ok(Some(item.message.clone()))
    }

    /// The next message without taking it, waiting while there is none.
    ///
    /// # Errors
    ///
    /// A retry while nothing new was sent.
    pub fn peek(&self, tx: &mut Tx) -> Stm<T> {
        let at = tx.read(&self.at)?;
        tx.read(&at)?
            .map(|item| item.message.clone())
            .ok_or_else(Abort::retry)
    }

    /// Whether nothing is waiting for this receiver.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn is_empty(&self, tx: &mut Tx) -> Stm<bool> {
        let at = tx.read(&self.at)?;
        Ok(tx.read(&at)?.is_none())
    }

    /// A second receiver at the same place: both see every message from here on.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn fork(&self, tx: &mut Tx) -> Stm<Self> {
        Ok(Self {
            at: TVar::new(tx.read(&self.at)?),
        })
    }
}

impl<T> Drop for Item<T> {
    /// A receiver far behind holds a long list. Free it in a loop: the default would go one call deeper per message and overflow the stack.
    fn drop(&mut self) {
        let mut next = self.next.take_last_value();
        while let Some(Some(item)) = next {
            match Arc::try_unwrap(item) {
                Ok(alone) => next = alone.next.take_last_value(),
                // another receiver still needs the rest
                Err(_) => break,
            }
        }
    }
}
