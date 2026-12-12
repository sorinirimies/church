//! Retrying a stream: when the stream yields an error, wait as the schedule says and **subscribe again** (call the factory for a new stream). Items already yielded stay yielded; the
//! error is not yielded while a retry remains, and is yielded, ending the stream, when the schedule gives up. Ported from the Kotlin `Flow.retryWithBackoff`.

use crate::schedule::{Schedule, Stepper};
use futures_core::Stream;
use futures_util::StreamExt;
use std::pin::Pin;

type Upstream<T, E> = Pin<Box<dyn Stream<Item = Result<T, E>> + Send>>;

struct State<T, E, M, W> {
    make: M,
    sleep: W,
    stepper: Stepper<E>,
    current: Option<Upstream<T, E>>,
    done: bool,
}

/// A stream that yields what `make()` yields and, when it yields an error, retries by calling `make()` again after the delay `schedule` gives for that error. When the schedule has
/// no more delays the error is yielded and the stream ends. The first stream is made when this one is first polled.
pub fn retry_stream<T, E, S, M>(
    schedule: &Schedule<E>,
    make: M,
) -> impl Stream<Item = Result<T, E>> + Send + use<T, E, S, M>
where
    T: Send + 'static,
    E: Send + 'static,
    S: Stream<Item = Result<T, E>> + Send + 'static,
    M: FnMut() -> S + Send + 'static,
{
    retry_stream_with_sleep(schedule, make, tokio::time::sleep)
}

/// Retry a stream using the supplied asynchronous sleep instead of Tokio's timer.
pub fn retry_stream_with_sleep<T, E, S, M, W, Sleep>(
    schedule: &Schedule<E>,
    make: M,
    sleep: W,
) -> impl Stream<Item = Result<T, E>> + Send + use<T, E, S, M, W, Sleep>
where
    T: Send + 'static,
    E: Send + 'static,
    S: Stream<Item = Result<T, E>> + Send + 'static,
    M: FnMut() -> S + Send + 'static,
    W: FnMut(core::time::Duration) -> Sleep + Send + 'static,
    Sleep: Future<Output = ()> + Send + 'static,
{
    let state = State {
        make,
        sleep,
        stepper: schedule.start(),
        current: None,
        done: false,
    };
    futures_util::stream::unfold(state, |mut st| async move {
        if st.done {
            return None;
        }
        loop {
            let upstream = st.current.get_or_insert_with(|| Box::pin((st.make)()));
            match upstream.next().await {
                Some(Ok(v)) => return Some((Ok(v), st)),
                None => return None,
                Some(Err(e)) => match (st.stepper)(&e) {
                    Some(delay) => {
                        st.current = None;
                        (st.sleep)(delay).await;
                    }
                    None => {
                        st.done = true;
                        return Some((Err(e), st));
                    }
                },
            }
        }
    })
}
