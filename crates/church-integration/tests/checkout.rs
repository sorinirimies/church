//! A checkout across three services on three nodes: a saga whose steps are questions to actors on other nodes, each behind resilience policies,
//! over a network that loses and repeats frames. When a later step fails, what the earlier ones did is undone on the nodes that did it.

use church_actor::{
    Actor, Codec, CodecError, Context, FnCodec, MemoryNetwork, MemoryTransport, Node, NodeConfig,
    NodeId, RemoteAskError, Reply, spawn,
};
use church_resilience::{
    CircuitBreaker, CircuitBreakerConfig, CircuitState, ManualClock, Policy, PolicyExt, Rejected,
    Retry, RetryConfig, TimeLimiter,
};
use church_saga::Saga;
use church_schedule::Schedule;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

/// What a service is asked: do something for an order, undo it, or say what it holds.
#[derive(Debug, Clone, PartialEq)]
enum Ask {
    Do(u32),
    Undo(u32),
    Count,
}

fn ask_codec() -> impl Codec<Ask> {
    FnCodec::new(
        |a: &Ask| match a {
            Ask::Do(n) => [&[0u8][..], &n.to_le_bytes()].concat(),
            Ask::Undo(n) => [&[1u8][..], &n.to_le_bytes()].concat(),
            Ask::Count => vec![2],
        },
        |b: &[u8]| {
            let n = || {
                <[u8; 4]>::try_from(&b[1..])
                    .map(u32::from_le_bytes)
                    .map_err(|_| CodecError("not 4 bytes".into()))
            };
            match b.first() {
                Some(0) => Ok(Ask::Do(n()?)),
                Some(1) => Ok(Ask::Undo(n()?)),
                Some(2) => Ok(Ask::Count),
                _ => Err(CodecError("no such question".into())),
            }
        },
    )
}

/// An answer: how many orders the service holds now, or that it refused.
fn answer_codec() -> impl Codec<Result<u32, String>> {
    FnCodec::new(
        |a: &Result<u32, String>| match a {
            Ok(n) => [&[0u8][..], &n.to_le_bytes()].concat(),
            Err(e) => [&[1u8][..], e.as_bytes()].concat(),
        },
        |b: &[u8]| match b.split_first() {
            Some((0, n)) => <[u8; 4]>::try_from(n)
                .map(|n| Ok(u32::from_le_bytes(n)))
                .map_err(|_| CodecError("not 4 bytes".into())),
            Some((1, e)) => Ok(Err(String::from_utf8_lossy(e).into_owned())),
            _ => Err(CodecError("no such answer".into())),
        },
    )
}

/// A service that holds orders; it refuses an order number it is told to refuse. Doing and undoing are idempotent: a question asked twice (the
/// network repeated it) changes nothing the second time.
struct Service {
    held: HashMap<u32, ()>,
    refuse: Option<u32>,
}

impl Actor for Service {
    type Message = (Ask, Reply<Result<u32, String>>);
    async fn handle(&mut self, (ask, reply): Self::Message, _: &Context<Self::Message>) {
        let answer = match ask {
            Ask::Do(n) if Some(n) == self.refuse => Err(format!("order {n} refused")),
            Ask::Do(n) => {
                self.held.insert(n, ());
                Ok(self.held.len() as u32)
            }
            Ask::Undo(n) => {
                self.held.remove(&n);
                Ok(self.held.len() as u32)
            }
            Ask::Count => Ok(self.held.len() as u32),
        };
        reply.send(answer);
    }
}

struct World {
    net: MemoryNetwork,
    shop: Node<MemoryTransport>,
    _keep: Vec<Box<dyn std::any::Any + Send>>,
}

const STOCK: &str = "stock";
const PAYMENTS: &str = "payments";
const SHIPPING: &str = "shipping";

fn quick() -> NodeConfig {
    NodeConfig {
        resend: Schedule::constant(Duration::from_millis(20)).take(20),
        ..NodeConfig::default()
    }
}

/// The shop's node, and one node per service; `shipping_refuses` is the order the shipping service will not take.
fn world(shipping_refuses: Option<u32>) -> World {
    let net = MemoryNetwork::new();
    let mut keep: Vec<Box<dyn std::any::Any + Send>> = Vec::new();
    for name in [STOCK, PAYMENTS, SHIPPING] {
        let id = NodeId::new(name);
        let node = Node::new(id.clone(), net.endpoint(&id), quick());
        let actor = spawn(
            Service {
                held: HashMap::new(),
                refuse: if name == SHIPPING {
                    shipping_refuses
                } else {
                    None
                },
            },
            64,
        );
        node.expose_ask(
            "service",
            &actor.addr(),
            ask_codec(),
            answer_codec(),
            |q, r| (q, r),
        );
        keep.push(Box::new(node.start()));
        keep.push(Box::new(actor));
    }
    let id = NodeId::new("shop");
    let shop = Node::new(id.clone(), net.endpoint(&id), quick());
    keep.push(Box::new(shop.start()));
    World {
        net,
        shop,
        _keep: keep,
    }
}

/// A question to a service, behind the given policy: a failure of the service is `Failed`, a network that did not answer in time is `TimedOut`.
async fn ask(
    shop: &Node<MemoryTransport>,
    policy: &impl Policy,
    service: &str,
    question: Ask,
) -> Result<u32, Rejected<String>> {
    let asker = shop.remote_ask(
        &NodeId::new(service),
        "service",
        ask_codec(),
        answer_codec(),
    );
    policy
        .execute(|| {
            let (asker, question) = (asker.clone(), question.clone());
            async move {
                match asker.ask(&question, Duration::from_millis(400)).await {
                    Ok(Ok(n)) => Ok(n),
                    Ok(Err(refused)) => Err(Rejected::Failed(refused)),
                    Err(RemoteAskError::TimedOut | RemoteAskError::Undelivered) => {
                        Err(Rejected::TimedOut)
                    }
                    Err(e) => Err(Rejected::Failed(e.to_string())),
                }
            }
        })
        .await
}

fn retry() -> Retry {
    Retry::new(RetryConfig {
        retries: 3,
        base: Duration::from_millis(50),
        factor: 2.0,
        max_delay: Duration::from_millis(200),
        jitter: 0.0,
    })
}

/// One policy per service: a breaker must count the failures of one dependency, not of everything the shop talks to.
struct Policies<P> {
    stock: P,
    payments: P,
    shipping: P,
}

impl<P> Policies<P> {
    fn all(make: impl Fn() -> P) -> Self {
        Self {
            stock: make(),
            payments: make(),
            shipping: make(),
        }
    }
}

/// The checkout of `order`, every remote step through the policy of its service.
async fn checkout<P: Policy + Sync>(
    world: &World,
    policies: &Policies<P>,
    order: u32,
) -> church_saga::Outcome<u32, Rejected<String>> {
    let shop = &world.shop;
    let (stock, payments, shipping) = (&policies.stock, &policies.payments, &policies.shipping);
    Saga::start(
        "reserve stock",
        move |n: u32| async move { ask(shop, stock, STOCK, Ask::Do(n)).await.map(|_| n) },
        move |n: u32| async move { ask(shop, stock, STOCK, Ask::Undo(n)).await.map(drop) },
    )
    .then(
        "charge card",
        move |n: u32| async move { ask(shop, payments, PAYMENTS, Ask::Do(n)).await.map(|_| n) },
        move |n: u32| async move { ask(shop, payments, PAYMENTS, Ask::Undo(n)).await.map(drop) },
    )
    .then_irreversible("ship", move |n: u32| async move {
        ask(shop, shipping, SHIPPING, Ask::Do(n)).await
    })
    .run(order)
    .await
}

async fn held(world: &World, service: &str) -> u32 {
    ask(&world.shop, &retry(), service, Ask::Count)
        .await
        .expect("a count")
}

#[tokio::test(start_paused = true)]
async fn orders_go_through_and_a_refused_one_is_undone_on_every_node_that_did_something() {
    let w = world(Some(3));
    let policy = Policies::all(|| retry().then(TimeLimiter::new(Duration::from_secs(2))));
    for order in [1, 2] {
        let outcome = checkout(&w, &policy, order).await;
        assert!(outcome.is_success(), "{:?}", outcome.result.err());
    }
    let refused = checkout(&w, &policy, 3).await;
    assert!(!refused.is_success() && refused.fully_compensated());
    assert_eq!(refused.compensated, ["charge card", "reserve stock"]);
    // the two good orders stay, the refused one left nothing anywhere
    for service in [STOCK, PAYMENTS, SHIPPING] {
        assert_eq!(held(&w, service).await, 2, "{service}");
    }
}

#[tokio::test(start_paused = true)]
async fn through_a_network_that_loses_and_repeats_frames_every_order_ends_once() {
    let w = world(None);
    let policy = Policies::all(|| retry().then(TimeLimiter::new(Duration::from_secs(2))));
    for order in 0..20u32 {
        match order % 3 {
            0 => w.net.drop_next(2),
            1 => w.net.duplicate_next(3),
            _ => w.net.drop_next_acks(2),
        }
        let outcome = checkout(&w, &policy, order).await;
        assert!(
            outcome.is_success(),
            "order {order}: {:?}",
            outcome.result.err()
        );
    }
    for service in [STOCK, PAYMENTS, SHIPPING] {
        assert_eq!(held(&w, service).await, 20, "{service}: each order once");
    }
    assert!(w.shop.stats().resent > 0, "the network did lose frames");
}

#[tokio::test(start_paused = true)]
async fn a_breaker_stops_asking_a_node_that_is_gone_and_the_saga_undoes_what_was_done() {
    let w = world(None);
    let clock = Arc::new(ManualClock::new());
    let breaker = || {
        CircuitBreaker::new(
            CircuitBreakerConfig {
                failure_threshold: 2,
                half_open_success_threshold: 1,
                ..CircuitBreakerConfig::default()
            },
            clock.clone(),
        )
    };
    let payments = breaker();
    // a breaker per service, outside the retry: one failed order (its retries spent) counts once
    let policy = Policies {
        stock: breaker().then(retry()),
        payments: payments.clone().then(retry()),
        shipping: breaker().then(retry()),
    };
    w.net
        .partition(&NodeId::new("shop"), &NodeId::new(PAYMENTS));
    for order in [10, 11] {
        let outcome = checkout(&w, &policy, order).await;
        assert!(!outcome.is_success() && outcome.fully_compensated());
        assert_eq!(outcome.compensated, ["reserve stock"]);
    }
    assert_eq!(payments.state(), CircuitState::Open);
    // now payments are not even asked: refused at once, and the stock reserved for the order is given back
    let started = tokio::time::Instant::now();
    let outcome = checkout(&w, &policy, 12).await;
    assert!(matches!(
        outcome.result.as_ref().map_err(|f| &f.error),
        Err(Rejected::CircuitOpen)
    ));
    assert_eq!(outcome.compensated, ["reserve stock"]);
    assert!(started.elapsed() < Duration::from_millis(10));
    // the node comes back; after the reset timeout a trial goes through and the breaker closes
    w.net.heal();
    clock.advance_ms(60_000);
    assert!(checkout(&w, &policy, 13).await.is_success());
    assert_eq!(payments.state(), CircuitState::Closed);
    assert_eq!(held(&w, STOCK).await, 1, "only order 13 is held");
    assert_eq!(held(&w, PAYMENTS).await, 1);
}
