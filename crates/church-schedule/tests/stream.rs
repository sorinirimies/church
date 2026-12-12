//! `retry_stream`: resubscribe on error following a schedule; items already yielded stay.
#![cfg(feature = "stream")]

use church_schedule::{Schedule, retry_stream, retry_stream_with_sleep};
use futures_util::StreamExt;
use futures_util::stream;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

#[tokio::test]
async fn stream_retry_uses_the_caller_supplied_wait() {
    let waits = Arc::new(AtomicU32::new(0));
    let recorder = Arc::clone(&waits);
    let items: Vec<Result<u32, &str>> = retry_stream_with_sleep(
        &Schedule::constant(Duration::from_millis(5)).take(2),
        || stream::iter(vec![Err("failed")]),
        move |duration| {
            assert_eq!(duration, Duration::from_millis(5));
            recorder.fetch_add(1, Ordering::SeqCst);
            async {}
        },
    )
    .collect()
    .await;
    assert_eq!(items, [Err("failed")]);
    assert_eq!(waits.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn a_failing_stream_is_resubscribed_after_the_delay_and_the_error_is_not_yielded() {
    let subs = Arc::new(AtomicU32::new(0));
    let s2 = Arc::clone(&subs);
    let items: Vec<Result<u32, String>> = retry_stream(
        &Schedule::constant(Duration::from_secs(1)).take(5),
        move || {
            let n = s2.fetch_add(1, Ordering::SeqCst);
            if n < 2 {
                stream::iter(vec![Ok(n * 10), Err(format!("fail {n}"))])
            } else {
                stream::iter(vec![Ok(100), Ok(101)])
            }
        },
    )
    .collect()
    .await;
    // items from the failed subscriptions stay; the errors were retried, not yielded
    assert_eq!(items, vec![Ok(0), Ok(10), Ok(100), Ok(101)]);
    assert_eq!(subs.load(Ordering::SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn when_the_schedule_gives_up_the_error_is_yielded_and_the_stream_ends() {
    let subs = Arc::new(AtomicU32::new(0));
    let s2 = Arc::clone(&subs);
    let t = tokio::time::Instant::now();
    let items: Vec<Result<u32, String>> = retry_stream(
        &Schedule::constant(Duration::from_secs(2)).take(2),
        move || {
            let n = s2.fetch_add(1, Ordering::SeqCst);
            stream::iter(vec![Err(format!("fail {n}"))])
        },
    )
    .collect()
    .await;
    assert_eq!(
        items,
        vec![Err("fail 2".to_string())],
        "two retries, then the last error"
    );
    assert_eq!(t.elapsed(), Duration::from_secs(4), "two delays of 2 s");
}

#[tokio::test]
async fn a_stream_that_ends_cleanly_is_not_resubscribed_and_nothing_is_made_before_the_first_poll()
{
    let subs = Arc::new(AtomicU32::new(0));
    let s2 = Arc::clone(&subs);
    let st = retry_stream(&Schedule::<String>::forever(), move || {
        s2.fetch_add(1, Ordering::SeqCst);
        stream::iter(vec![Ok::<_, String>(1), Ok(2)])
    });
    assert_eq!(subs.load(Ordering::SeqCst), 0, "lazy");
    let v: Vec<_> = st.collect().await;
    assert_eq!(v, vec![Ok(1), Ok(2)]);
    assert_eq!(subs.load(Ordering::SeqCst), 1);
}
