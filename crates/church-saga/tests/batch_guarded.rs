//! Cancellation and completion of independent guarded sagas.
#![cfg(feature = "std")]
use church_saga::{Rollback, Saga, run_all_guarded};
use std::sync::{Arc, Mutex};
use std::time::Duration;

type Handed = Arc<Mutex<Vec<(usize, Rollback<'static, &'static str>)>>>;
fn saga(hang: bool) -> Saga<'static, (), u32, &'static str> {
    Saga::start(
        "reserve",
        |()| async { Ok::<_, &str>(1) },
        |_| async { Ok(()) },
    )
    .then(
        "next",
        move |n| async move {
            if hang {
                core::future::pending::<()>().await;
            }
            Ok(n + 1)
        },
        |_| async { Ok(()) },
    )
}

#[tokio::test(start_paused = true)]
async fn dropping_a_batch_hands_over_only_pending_sagas_with_their_indices() {
    let handed: Handed = Arc::default();
    let slot = Arc::clone(&handed);
    let batch = run_all_guarded(
        [(saga(true), ()), (saga(false), ()), (saga(true), ())],
        move |index, rollback| {
            slot.lock().expect("slot").push((index, rollback));
        },
    );
    assert!(
        tokio::time::timeout(Duration::from_secs(1), batch)
            .await
            .is_err()
    );
    let items = std::mem::take(&mut *handed.lock().expect("slot"));
    assert_eq!(items.iter().map(|(i, _)| *i).collect::<Vec<_>>(), [0, 2]);
    for (_, rollback) in items {
        assert_eq!(rollback.steps(), ["reserve"]);
        assert_eq!(rollback.run().await.0, ["reserve"]);
    }
}

#[tokio::test]
async fn completed_batches_return_outcomes_in_order_and_empty_batches_finish() {
    let outcomes = run_all_guarded([(saga(false), ()), (saga(false), ())], |_, _| {
        panic!("completed")
    })
    .await;
    assert_eq!(
        outcomes.into_iter().map(|o| o.result).collect::<Vec<_>>(),
        [Ok(2), Ok(2)]
    );
    let empty: Vec<(Saga<'static, (), u32, &'static str>, ())> = Vec::new();
    assert!(
        run_all_guarded(empty, |_, _| panic!("empty"))
            .await
            .is_empty()
    );
}
