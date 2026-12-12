//! Observable policy composition laws: order, results and refusals.
use church_resilience::{Identity, Policy, PolicyExt, Rejected};
use std::future::Future;
use std::sync::{Arc, Mutex};

#[derive(Clone)]
struct Trace(&'static str, Arc<Mutex<Vec<String>>>);
impl Policy for Trace {
    async fn execute<'a, T, E, F, Fut>(&'a self, op: F) -> Result<T, Rejected<E>>
    where
        F: Fn() -> Fut + Send + Sync + 'a,
        Fut: Future<Output = Result<T, Rejected<E>>> + Send + 'a,
        T: Send + 'a,
        E: Send + Sync + 'a,
    {
        self.1
            .lock()
            .expect("trace")
            .push(format!("{} enter", self.0));
        let result = op().await;
        self.1
            .lock()
            .expect("trace")
            .push(format!("{} exit", self.0));
        result
    }
}

#[tokio::test]
async fn identity_and_associativity_preserve_order_and_results() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let a = Trace("a", Arc::clone(&log));
    let b = Trace("b", Arc::clone(&log));
    let c = Trace("c", Arc::clone(&log));
    for result in [Ok(7), Err(Rejected::Failed("failed")), Err(Rejected::Full)] {
        let op = || std::future::ready(result.clone());
        let left = a.clone().then(b.clone()).then(c.clone()).execute(op).await;
        let first = std::mem::take(&mut *log.lock().expect("trace"));
        let right = a.clone().then(b.clone().then(c.clone())).execute(op).await;
        let second = std::mem::take(&mut *log.lock().expect("trace"));
        assert_eq!(left, right);
        assert_eq!(first, second);
        assert_eq!(
            first,
            [
                "a enter", "b enter", "c enter", "c exit", "b exit", "a exit"
            ]
        );
        let plain = a.execute(op).await;
        let first = std::mem::take(&mut *log.lock().expect("trace"));
        assert_eq!(Identity.then(a.clone()).execute(op).await, plain);
        assert_eq!(std::mem::take(&mut *log.lock().expect("trace")), first);
        assert_eq!(a.clone().then(Identity).execute(op).await, plain);
        assert_eq!(std::mem::take(&mut *log.lock().expect("trace")), first);
    }
}
