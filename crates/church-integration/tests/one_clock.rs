//! One clock for everything. A single `ManualClock` is the only source of time for a secure channel (key age, answer spacing), a circuit breaker (its reset time),
//! a delivery core (resends and giving up) and a set of deadlines (a rekey every 30 s). The test moves it by hand to the instants that matter, one millisecond either
//! side, and every crate must agree on what "now" is: a crate that read the wall clock, or counted from another start, would be off at once.

use church_actor::NodeId;
use church_actor::delivery::{Core, CoreConfig, Event};
use church_clock::{Clock, ManualClock};
use church_resilience::{CircuitBreaker, CircuitBreakerConfig, CircuitState, Policy, Rejected};
use church_schedule::{Deadlines, Schedule};
use church_seal::{Channel, Identity};
use std::sync::Arc;
use std::time::Duration;

/// Carry frames between two channels, in turn, until neither has anything to say; what `a` ends up with is what `b` sent it.
fn pump(
    a: &mut Channel,
    b: &mut Channel,
    from_a: Vec<Vec<u8>>,
    clock: &ManualClock,
) -> Vec<Vec<u8>> {
    let (mut to_b, mut to_a, mut got_by_a) = (from_a, Vec::new(), Vec::new());
    for _ in 0..16 {
        if to_b.is_empty() && to_a.is_empty() {
            break;
        }
        for frame in std::mem::take(&mut to_b) {
            let o = b.open_by("a", &frame, clock);
            to_a.extend(o.reply);
            if let Some(m) = o.message {
                // b answers any message, which proves the keys to a
                to_a.extend(b.seal("a", &m).frames);
            }
        }
        for frame in std::mem::take(&mut to_a) {
            let o = a.open_by("b", &frame, clock);
            to_b.extend(o.reply);
            if let Some(m) = o.message {
                got_by_a.push(m);
            }
        }
    }
    got_by_a
}

fn channels() -> (Channel, Channel) {
    let (ia, ib) = (Identity::generate(), Identity::generate());
    let (pa, pb) = (ia.public(), ib.public());
    let (mut a, mut b) = (Channel::new("a", ia), Channel::new("b", ib));
    assert!(a.trust("b", &pb) && b.trust("a", &pa));
    (a, b)
}

#[tokio::test]
async fn every_crate_reads_one_hand_moved_clock_the_same_way_to_the_millisecond() {
    let clock = ManualClock::new();

    // the secure channel: keys agreed at time 0
    let (mut a, mut b) = channels();
    // a frame sealed before there are keys is replaced by a hello: the handshake crosses, and the message is sent again, as a node's resend does
    let hello = a.seal("b", b"first").frames;
    assert!(pump(&mut a, &mut b, hello, &clock).is_empty());
    let first = a.seal("b", b"first").frames;
    assert_eq!(
        pump(&mut a, &mut b, first, &clock),
        [b"first".to_vec()],
        "echoed by b under the new keys"
    );
    assert_eq!(a.key_age_by("b", &clock), Some(0));

    // the breaker: one failure opens it; it tries again 30 s later
    let breaker = CircuitBreaker::new(
        CircuitBreakerConfig {
            failure_threshold: 1,
            reset_timeout: Duration::from_secs(30),
            half_open_success_threshold: 1,
            half_open_max_calls: 1,
        },
        Arc::new(clock.clone()),
    );
    let failed: Result<u32, Rejected<&str>> = breaker
        .execute(|| async { Err(Rejected::Failed("down")) })
        .await;
    assert!(failed.is_err());
    assert_eq!(breaker.state(), CircuitState::Open);

    // the delivery core: a message to a node that never answers, resent every second three times, then given up on
    let mut core = Core::new(
        NodeId::new("a"),
        1,
        CoreConfig {
            resend: Schedule::constant(Duration::from_secs(1)).take(3),
            ..CoreConfig::default()
        },
    );
    core.send(clock.now_ms(), &NodeId::new("z"), "sink", vec![1], 1);

    // the deadlines: rekey every 30 s, counted from the start
    let mut timers = Deadlines::new();
    timers.after(clock.now_ms(), Duration::from_secs(30), "rekey");
    assert_eq!(timers.next(), Some(30_000));

    let sent = |core: &mut Core| std::iter::from_fn(|| core.poll_transmit()).count();
    assert_eq!(sent(&mut core), 1, "the first send");

    // time passes: each instant, one millisecond before and at the moment each crate says it acts
    let mut resends = 0;
    let mut gave_up_at = None;
    for t in [999, 1_000, 1_999, 2_000, 2_999, 3_000, 3_999, 4_000] {
        clock.set_ms(t);
        core.poll(clock.now_ms());
        let n = sent(&mut core);
        resends += n;
        if gave_up_at.is_none() && matches!(core.poll_event(), Some(Event::Undelivered { .. })) {
            gave_up_at = Some(t);
        }
        assert_eq!(
            n,
            usize::from([1_000, 2_000, 3_000].contains(&t)),
            "a resend exactly at each second, none a millisecond before ({t})"
        );
    }
    assert_eq!(
        (resends, gave_up_at),
        (3, Some(4_000)),
        "three resends, and given up on after the last wait"
    );
    assert_eq!(
        breaker.state(),
        CircuitState::Open,
        "the breaker is waiting for its 30 s"
    );
    assert!(
        timers.pop_due(clock.now_ms()).is_none(),
        "and the rekey timer for its 30 s"
    );

    // 29 999 ms: nothing is due anywhere, one millisecond before
    clock.set_ms(29_999);
    let refused: Result<u32, Rejected<&str>> = breaker.execute(|| async { Ok(1) }).await;
    assert!(
        matches!(refused, Err(Rejected::CircuitOpen)),
        "the breaker refuses at 29 999 ms"
    );
    assert!(timers.pop_due(clock.now_ms()).is_none());
    assert_eq!(a.key_age_by("b", &clock), Some(29_999));
    assert_eq!(b.key_age_by("a", &clock), Some(29_999));

    // 30 000 ms: the breaker lets one call through and closes; the timer is due; the keys are 30 s old, and the timer's job is to make new ones
    clock.set_ms(30_000);
    let trial: Result<u32, Rejected<&str>> = breaker.execute(|| async { Ok(1) }).await;
    assert_eq!(trial.ok(), Some(1), "the trial call at 30 000 ms");
    assert_eq!(breaker.state(), CircuitState::Closed);
    assert_eq!(timers.pop_due(clock.now_ms()), Some("rekey"));
    assert_eq!(a.key_age_by("b", &clock), Some(30_000));
    let hellos = a.rekey("b");
    assert!(pump(&mut a, &mut b, hellos, &clock).is_empty());
    let proof = a.seal("b", b"under the new keys").frames;
    assert_eq!(
        pump(&mut a, &mut b, proof, &clock),
        [b"under the new keys".to_vec()]
    );
    let age = a.key_age_by("b", &clock).expect("keys");
    assert!(
        age < 30_000,
        "new keys, made at the moment the timer was due: {age}"
    );
    assert_eq!(age, 0);
    timers.after(clock.now_ms(), Duration::from_secs(30), "rekey");
    assert_eq!(
        timers.next(),
        Some(60_000),
        "and the next rekey a period later"
    );
}
