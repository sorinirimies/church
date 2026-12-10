//! Failover: provider order, skipping open circuits, healing back to the preferred provider, the exhausted error, background probing and the registry.
#![cfg(feature = "tokio")]

use church_resilience::{
    AttemptFailure, CircuitBreakerConfig, CircuitState, Failover, FailoverConfigError,
    FailoverRegistry, ManualClock,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

type Fo = Failover<&'static str, String>;

fn tight() -> CircuitBreakerConfig {
    CircuitBreakerConfig {
        failure_threshold: 1,
        reset_timeout: Duration::from_secs(10),
        half_open_success_threshold: 1,
        half_open_max_calls: 1,
    }
}

/// A provider whose health the test controls, counting its calls.
struct Switch {
    healthy: Arc<AtomicBool>,
    calls: Arc<AtomicU32>,
}
impl Switch {
    fn new(healthy: bool) -> Self {
        Self {
            healthy: Arc::new(AtomicBool::new(healthy)),
            calls: Arc::default(),
        }
    }
    fn op(
        &self,
        answer: &'static str,
    ) -> impl Fn() -> std::future::Ready<Result<&'static str, String>> + Send + Sync + 'static {
        let (h, c) = (Arc::clone(&self.healthy), Arc::clone(&self.calls));
        move || {
            c.fetch_add(1, Ordering::SeqCst);
            std::future::ready(if h.load(Ordering::SeqCst) {
                Ok(answer)
            } else {
                Err(format!("{answer} is down"))
            })
        }
    }
    fn calls(&self) -> u32 {
        self.calls.load(Ordering::SeqCst)
    }
}

fn three(clock: &ManualClock) -> (Fo, Switch, Switch, Switch) {
    let (ws, mqtt, http) = (Switch::new(true), Switch::new(true), Switch::new(true));
    let f = Failover::builder()
        .clock(Arc::new(clock.clone()))
        .provider_with("websocket", tight(), ws.op("ws"))
        .provider_with("mqtt", tight(), mqtt.op("mqtt"))
        .provider_with("http", tight(), http.op("http"))
        .build()
        .expect("three distinct providers");
    (f, ws, mqtt, http)
}

#[tokio::test]
async fn the_first_healthy_provider_in_priority_order_answers_and_the_rest_are_not_called() {
    let clock = ManualClock::new();
    let (f, ws, mqtt, http) = three(&clock);
    assert_eq!(f.provider_names(), ["websocket", "mqtt", "http"]);
    assert_eq!(f.execute().await, Ok("ws"));
    assert_eq!((ws.calls(), mqtt.calls(), http.calls()), (1, 0, 0));
    ws.healthy.store(false, Ordering::SeqCst);
    assert_eq!(
        f.execute().await,
        Ok("mqtt"),
        "websocket failed: mqtt answers"
    );
    assert_eq!((ws.calls(), mqtt.calls()), (2, 1));
}

#[tokio::test]
async fn a_provider_whose_circuit_is_open_is_skipped_without_being_called() {
    let clock = ManualClock::new();
    let (f, ws, mqtt, _) = three(&clock);
    ws.healthy.store(false, Ordering::SeqCst);
    assert_eq!(f.execute().await, Ok("mqtt")); // ws fails once: its breaker (threshold 1) opens
    assert_eq!(f.state_of("websocket"), Some(CircuitState::Open));
    let before = ws.calls();
    for _ in 0..5 {
        assert_eq!(f.execute().await, Ok("mqtt"));
    }
    assert_eq!(
        ws.calls(),
        before,
        "five more calls never touched the open provider"
    );
    assert_eq!(mqtt.calls(), 6);
    let s = f.statistics();
    assert_eq!(
        (s[0].failures, s[0].skipped, s[0].state),
        (1, 5, CircuitState::Open)
    );
    assert_eq!((s[1].successes, s[1].failures), (6, 0));
    assert_eq!(f.state_of("nope"), None);
}

#[tokio::test]
async fn it_heals_back_to_the_preferred_provider_once_it_recovers_and_the_timeout_has_passed() {
    let clock = ManualClock::new();
    let (f, ws, _, _) = three(&clock);
    ws.healthy.store(false, Ordering::SeqCst);
    assert_eq!(f.execute().await, Ok("mqtt"));
    ws.healthy.store(true, Ordering::SeqCst);
    assert_eq!(
        f.execute().await,
        Ok("mqtt"),
        "recovered, but the circuit is still open: skipped"
    );
    clock.advance_ms(10_000);
    assert_eq!(
        f.execute().await,
        Ok("ws"),
        "the timeout passed: a trial call, which succeeds and closes the circuit"
    );
    assert_eq!(f.state_of("websocket"), Some(CircuitState::Closed));
    assert_eq!(f.execute().await, Ok("ws"));
}

#[tokio::test]
async fn when_every_provider_is_down_the_error_says_why_for_each() {
    let clock = ManualClock::new();
    let (f, ws, mqtt, http) = three(&clock);
    for s in [&ws, &mqtt, &http] {
        s.healthy.store(false, Ordering::SeqCst);
    }
    let first = f.execute().await.unwrap_err();
    assert_eq!(first.attempts.len(), 3);
    assert!(matches!(&first.attempts[0].failure, AttemptFailure::Failed(e) if e == "ws is down"));
    // now all three circuits are open: nothing is even called
    let second = f.execute().await.unwrap_err();
    assert!(
        second
            .attempts
            .iter()
            .all(|a| a.failure == AttemptFailure::CircuitOpen)
    );
    let text = second.to_string();
    assert!(
        text.contains("websocket (circuit open)") && text.contains("http (circuit open)"),
        "{text}"
    );
    assert!(first.to_string().contains("websocket (failed: ws is down)"));
    assert_eq!(
        ws.calls() + mqtt.calls() + http.calls(),
        3,
        "the second round called nobody"
    );
}

#[test]
fn the_builder_refuses_a_blank_or_repeated_name_and_an_empty_list() {
    let op = || std::future::ready(Ok::<&'static str, String>("x"));
    assert_eq!(
        Failover::builder().provider("  ", op).build().unwrap_err(),
        FailoverConfigError::BlankName
    );
    assert_eq!(
        Failover::builder()
            .provider("a", op)
            .provider("a", op)
            .build()
            .unwrap_err(),
        FailoverConfigError::DuplicateName("a".into())
    );
    assert_eq!(
        Fo::builder().build().unwrap_err(),
        FailoverConfigError::NoProviders
    );
    assert!(
        FailoverConfigError::NoProviders
            .to_string()
            .contains("at least one")
    );
    assert!(FailoverConfigError::BlankName.to_string().contains("blank"));
    assert!(
        FailoverConfigError::DuplicateName("a".into())
            .to_string()
            .contains("\"a\"")
    );
    let ok = Failover::builder().provider("only", op).build().unwrap();
    assert!(
        format!("{ok:?}").contains("only")
            && format!("{:?}", Fo::builder()).contains("FailoverBuilder")
    );
    let _default: church_resilience::FailoverBuilder<u8, u8> =
        church_resilience::FailoverBuilder::default();
}

#[tokio::test(start_paused = true)]
async fn background_probing_brings_the_preferred_provider_back_without_a_caller() {
    // real time under paused tokio time: the probe sleeps on tokio's clock, the breaker reads the manual one
    let clock = ManualClock::new();
    let (f, ws, _, _) = three(&clock);
    ws.healthy.store(false, Ordering::SeqCst);
    assert_eq!(f.execute().await, Ok("mqtt"));
    assert_eq!(f.state_of("websocket"), Some(CircuitState::Open));
    ws.healthy.store(true, Ordering::SeqCst);
    clock.advance_ms(10_000); // the reset timeout has passed on the breaker's clock
    let probe = f.start_health_probing(Duration::from_secs(5));
    assert!(probe.is_running());
    tokio::time::sleep(Duration::from_secs(6)).await; // one probe interval
    assert_eq!(
        f.state_of("websocket"),
        Some(CircuitState::Closed),
        "the probe succeeded and closed it, with no caller"
    );
    assert_eq!(f.statistics()[0].successes, 1);
    // a probe of a provider that is still down counts a failure and leaves it open
    ws.healthy.store(false, Ordering::SeqCst);
    let _ = f.execute().await;
    assert_eq!(f.state_of("websocket"), Some(CircuitState::Open));
    clock.advance_ms(10_000);
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(f.state_of("websocket"), Some(CircuitState::Open));
    probe.stop();
    tokio::task::yield_now().await;
    drop(probe);
}

#[tokio::test(start_paused = true)]
async fn dropping_the_probe_stops_it() {
    let clock = ManualClock::new();
    let (f, ws, _, _) = three(&clock);
    ws.healthy.store(false, Ordering::SeqCst);
    let _ = f.execute().await;
    clock.advance_ms(10_000);
    ws.healthy.store(true, Ordering::SeqCst);
    drop(f.start_health_probing(Duration::from_secs(1)));
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(
        f.state_of("websocket"),
        Some(CircuitState::Open),
        "no probe ran: the handle was dropped at once"
    );
}

#[test]
fn the_registry_creates_once_hands_back_the_same_one_and_checks_the_types() {
    let reg = FailoverRegistry::new();
    assert!(reg.names().is_empty() && !reg.contains("pay"));
    let a = reg
        .get_or_create::<&'static str, String>("pay", |b| {
            b.provider("stripe", || std::future::ready(Ok("stripe")))
        })
        .unwrap()
        .unwrap();
    let again = reg
        .get_or_create::<&'static str, String>("pay", |b| {
            b.provider("other", || std::future::ready(Ok("other")))
        })
        .unwrap()
        .unwrap();
    assert_eq!(
        again.provider_names(),
        ["stripe"],
        "the second call got the first one, not a new one"
    );
    assert_eq!(a.provider_names(), again.provider_names());
    // the same name with other types is `None`, not a crash
    assert!(
        reg.get_or_create::<u32, String>("pay", |b| b)
            .unwrap()
            .is_none()
    );
    assert!(
        reg.get::<u32, String>("pay").is_none() && reg.get::<&'static str, String>("pay").is_some()
    );
    assert!(reg.get::<&'static str, String>("missing").is_none());
    // a bad builder is an error and registers nothing
    assert_eq!(
        reg.get_or_create::<u8, u8>("bad", |b| b).unwrap_err(),
        FailoverConfigError::NoProviders
    );
    assert!(!reg.contains("bad"));
    assert_eq!(reg.names().len(), 1);
    assert!(reg.remove("pay") && !reg.remove("pay"));
    assert!(reg.names().is_empty());
    assert!(format!("{:?}", FailoverRegistry::default()).contains("FailoverRegistry"));
}

#[test]
fn many_threads_racing_to_create_the_same_name_all_get_one_failover() {
    let reg = FailoverRegistry::new();
    let results: Vec<_> = (0..8)
        .map(|i| {
            let reg = reg.clone();
            std::thread::spawn(move || {
                let name: &'static str = Box::leak(format!("p{i}").into_boxed_str());
                reg.get_or_create::<&'static str, String>("shared", move |b| {
                    b.provider(name, move || std::future::ready(Ok(name)))
                })
                .unwrap()
                .unwrap()
                .provider_names()
            })
        })
        .collect::<Vec<_>>()
        .into_iter()
        .map(|h| h.join().unwrap())
        .collect();
    assert!(
        results.windows(2).all(|w| w[0] == w[1]),
        "every thread saw the one that won: {results:?}"
    );
    assert_eq!(reg.names().len(), 1);
}
