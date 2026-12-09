//! Policies around a stream: the whole run of the stream goes through one [`Policy`] (a breaker admits or refuses the *subscription* and counts it a failure if the stream
//! errors; a bulkhead holds a slot until the stream ends; a rate limiter takes one permit per subscription). Ported from the Kotlin `Flow.through*` extensions, as one function for any policy.

use crate::policy::{Policy, Rejected};
use futures_core::Stream;
use futures_util::StreamExt;

/// Aborts the producer task when the consumer drops the stream.
struct Guard(tokio::task::JoinHandle<()>);

impl Drop for Guard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Run `make()`'s stream under `policy` and yield its items. If the policy turns the call away, or the stream yields an error (which the policy counts as the operation's failure),
/// the stream yields that as its last item, `Err(Rejected::..)`, and ends. If the consumer drops the stream early, the upstream stops and that is not a failure.
///
/// A policy that runs the operation again (a retry, a hedge) subscribes again with `make()`, and the items of every subscription are yielded: the consumer sees the
/// first items twice. To continue a stream after an error use `church_schedule::retry_stream`; here, prefer breakers, limiters and bulkheads.
///
/// Items are passed one at a time (the producer waits for the consumer), so a slow consumer holds a bulkhead slot for as long as it takes. Needs a tokio runtime, and the policy
/// must be `Clone` (every policy of this crate is, and clones share state).
pub fn through_policy<P, T, E, S, M>(
    policy: P,
    make: M,
) -> impl Stream<Item = Result<T, Rejected<E>>> + Send
where
    P: Policy + Clone + 'static,
    T: Send + 'static,
    E: Send + Sync + 'static,
    S: Stream<Item = Result<T, E>> + Send + 'static,
    M: Fn() -> S + Send + Sync + 'static,
{
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<T, Rejected<E>>>(1);
    let task = tokio::spawn(async move {
        let sender = tx.clone();
        let outcome = policy
            .execute(|| {
                let sender = sender.clone();
                let upstream = make();
                async move {
                    let mut upstream = Box::pin(upstream);
                    while let Some(item) = upstream.next().await {
                        match item {
                            Ok(v) => {
                                if sender.send(Ok(v)).await.is_err() {
                                    // the consumer is gone: stop quietly
                                    return Ok(());
                                }
                            }
                            Err(e) => return Err(Rejected::Failed(e)),
                        }
                    }
                    Ok(())
                }
            })
            .await;
        if let Err(r) = outcome {
            let _ = tx.send(Err(r)).await;
        }
    });
    futures_util::stream::unfold((rx, Guard(task)), |(mut rx, guard)| async move {
        rx.recv().await.map(|item| (item, (rx, guard)))
    })
}
