//! Frames over real UDP sockets and in segments: a big message crosses a small datagram, lost and hostile segments never make a wrong frame, and the
//! reliability of a node still holds on top.

use church_actor::{
    Actor, Codec, CodecError, Context, FnCodec, MemoryNetwork, Node, NodeConfig, NodeId,
    SegmentError, Segmented, Transport, UdpError, UdpTransport, spawn,
};
use church_schedule::Schedule;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::net::UdpSocket;

fn id(s: &str) -> NodeId {
    NodeId::new(s)
}

const T: Duration = Duration::from_secs(5);

async fn recv<X: Transport>(t: &X) -> Option<(NodeId, Vec<u8>)> {
    tokio::time::timeout(T, t.receive())
        .await
        .expect("a frame in time")
        .ok()
        .flatten()
}

async fn udp_pair() -> (UdpTransport, UdpTransport) {
    let a = UdpTransport::bind(id("a"), "127.0.0.1:0")
        .await
        .expect("a socket");
    let b = UdpTransport::bind(id("b"), "127.0.0.1:0")
        .await
        .expect("a socket");
    a.add_peer(id("b"), b.local_addr().expect("a socket"));
    b.add_peer(id("a"), a.local_addr().expect("a socket"));
    (a, b)
}

#[tokio::test]
async fn a_frame_crosses_a_real_socket_with_the_senders_name() {
    let (a, b) = udp_pair().await;
    a.send(&id("b"), b"hello".to_vec()).await.unwrap();
    assert_eq!(recv(&b).await, Some((id("a"), b"hello".to_vec())));
    b.send(&id("a"), vec![]).await.unwrap();
    assert_eq!(recv(&a).await, Some((id("b"), vec![])));
    assert!(format!("{a:?}").contains("UdpTransport"));
}

#[tokio::test]
async fn an_unknown_peer_and_a_long_name_are_errors_and_noise_on_the_port_is_skipped() {
    let (a, b) = udp_pair().await;
    let err = a.send(&id("nobody"), vec![1]).await.unwrap_err();
    assert!(matches!(err, UdpError::UnknownPeer(_)));
    assert!(err.to_string().contains("nobody"));
    assert!(
        UdpTransport::bind(id(&"n".repeat(256)), "127.0.0.1:0")
            .await
            .is_err()
    );
    // 255 bytes is the longest that fits the header
    let long = UdpTransport::bind(id(&"n".repeat(255)), "127.0.0.1:0")
        .await
        .expect("a name of 255 bytes");
    long.add_peer(id("b"), b.local_addr().expect("an address"));
    long.send(&id("b"), vec![1]).await.expect("sent");
    assert_eq!(recv(&b).await, Some((id(&"n".repeat(255)), vec![1])));
    // an empty datagram, a name that runs past the end, a name that is not text: nothing is delivered, and the next good frame still is
    let stranger = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let to = b.local_addr().unwrap();
    for junk in [&[][..], &[200, 1, 2][..], &[2, 0xFF, 0xFE, 9][..]] {
        stranger.send_to(junk, to).await.unwrap();
    }
    a.send(&id("b"), b"after".to_vec()).await.unwrap();
    assert_eq!(recv(&b).await, Some((id("a"), b"after".to_vec())));
    // a forged source address changes nothing about where replies go
    stranger.send_to(&[1, b'a', 7], to).await.unwrap();
    assert_eq!(recv(&b).await, Some((id("a"), vec![7])));
    b.send(&id("a"), vec![1]).await.unwrap();
    assert_eq!(recv(&a).await, Some((id("b"), vec![1])));
}

fn memory_pair(
    mtu: usize,
) -> (
    Segmented<church_actor::MemoryTransport>,
    Segmented<church_actor::MemoryTransport>,
    MemoryNetwork,
) {
    let net = MemoryNetwork::new();
    (
        Segmented::new(net.endpoint(&id("a")), mtu),
        Segmented::new(net.endpoint(&id("b")), mtu),
        net,
    )
}

#[tokio::test]
async fn frames_of_every_size_come_out_whole_whatever_the_segment_size() {
    for mtu in [13, 20, 100, 1200] {
        let (a, b, _) = memory_pair(mtu);
        for len in [
            0usize,
            1,
            mtu - 12 - 1,
            mtu - 12,
            mtu - 12 + 1,
            3 * (mtu - 12),
            2_000,
        ] {
            if len.div_ceil(mtu - 12) > 65_535 {
                continue;
            }
            let frame: Vec<u8> = (0..len).map(|i| u8::try_from(i % 251).unwrap()).collect();
            a.send(&id("b"), frame.clone()).await.unwrap();
            assert_eq!(
                recv(&b).await,
                Some((id("a"), frame)),
                "mtu {mtu} len {len}"
            );
        }
    }
}

#[tokio::test]
async fn a_frame_missing_a_segment_is_never_delivered_and_the_ones_after_it_are() {
    let (a, b, net) = memory_pair(32);
    net.drop_next(1); // the first segment of the first frame
    a.send(&id("b"), vec![9; 100]).await.unwrap();
    a.send(&id("b"), vec![5; 100]).await.unwrap();
    assert_eq!(recv(&b).await, Some((id("a"), vec![5; 100])));
    // and it is not delivered later out of the leftovers
    assert!(
        tokio::time::timeout(Duration::from_millis(100), b.receive())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn duplicated_and_reordered_segments_make_one_frame_once() {
    let (a, b, net) = memory_pair(32);
    net.duplicate_next(4);
    let frame: Vec<u8> = (0..100).collect();
    a.send(&id("b"), frame.clone()).await.unwrap();
    assert_eq!(recv(&b).await, Some((id("a"), frame)));
    assert!(
        tokio::time::timeout(Duration::from_millis(100), b.receive())
            .await
            .is_err(),
        "once"
    );
}

fn segment(msg: u64, index: u16, count: u16, body: &[u8]) -> Vec<u8> {
    let mut s = msg.to_le_bytes().to_vec();
    s.extend_from_slice(&index.to_le_bytes());
    s.extend_from_slice(&count.to_le_bytes());
    s.extend_from_slice(body);
    s
}

#[tokio::test]
async fn hostile_segments_are_ignored_and_never_make_a_wrong_frame() {
    let net = MemoryNetwork::new();
    let b = Segmented::new(net.endpoint(&id("b")), 32).max_frame(1_000);
    let raw = net.endpoint(&id("evil"));
    let good = |i, c, body: &[u8]| segment(7, i, c, body);
    let junk = vec![
        vec![1, 2, 3],               // shorter than a header
        segment(1, 0, 0, b"x"),      // a count of zero
        segment(1, 5, 2, b"x"),      // an index past the count
        segment(1, 0, 2, &[0; 21]),  // a body larger than a segment holds
        segment(1, 0, 60_000, b"x"), // a frame far over max_frame
    ];
    for j in junk {
        raw.send(&id("b"), j).await.unwrap();
    }
    // two parts of one frame, between them a part that says the frame is of another size, and a repeat: the frame is what the first and last said
    raw.send(&id("b"), good(0, 2, b"ab")).await.unwrap();
    raw.send(&id("b"), good(1, 3, b"zz")).await.unwrap();
    raw.send(&id("b"), good(0, 2, b"XX")).await.unwrap();
    raw.send(&id("b"), good(1, 2, b"cd")).await.unwrap();
    assert_eq!(recv(&b).await, Some((id("evil"), b"abcd".to_vec())));
    // the same message number from another sender is another frame
    let other = net.endpoint(&id("other"));
    other.send(&id("b"), good(0, 2, b"12")).await.unwrap();
    raw.send(&id("b"), good(1, 2, b"34")).await.unwrap(); // not "12" + "34"
    other.send(&id("b"), good(1, 2, b"56")).await.unwrap();
    assert_eq!(recv(&b).await, Some((id("other"), b"1256".to_vec())));
}

#[tokio::test]
async fn half_joined_frames_are_bounded_and_the_oldest_makes_room() {
    let net = MemoryNetwork::new();
    let b = Segmented::new(net.endpoint(&id("b")), 32).max_pending(2);
    let raw = net.endpoint(&id("x"));
    // three frames start; the room is for two: the first is dropped
    for m in 1..=3u64 {
        raw.send(&id("b"), segment(m, 0, 2, b"a")).await.unwrap();
    }
    raw.send(&id("b"), segment(1, 1, 2, b"b")).await.unwrap(); // the end of the dropped one: starts a new, never finishes
    raw.send(&id("b"), segment(3, 1, 2, b"b")).await.unwrap();
    assert_eq!(recv(&b).await, Some((id("x"), b"ab".to_vec())));
    raw.send(&id("b"), segment(2, 1, 2, b"b")).await.unwrap();
    // 2 was kept until the dropped frame's tail took its place: it is gone too, which is the price of a bound
    assert!(
        tokio::time::timeout(Duration::from_millis(100), b.receive())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_frame_of_one_segment_is_held_to_the_limit_too() {
    // the limit is smaller than what one segment carries (20 bytes at an mtu of 32): found by the `actor_segments` fuzz target
    let net = MemoryNetwork::new();
    let b = Segmented::new(net.endpoint(&id("b")), 32).max_frame(8);
    let raw = net.endpoint(&id("evil"));
    raw.send(&id("b"), segment(1, 0, 1, &[7; 16]))
        .await
        .unwrap();
    raw.send(&id("b"), segment(2, 0, 1, &[7; 8])).await.unwrap();
    assert_eq!(recv(&b).await, Some((id("evil"), vec![7; 8])));
}

#[tokio::test]
async fn a_zero_frame_limit_still_allows_an_empty_frame() {
    let (a, b, _) = memory_pair(32);
    let (a, b) = (a.max_frame(0), b.max_frame(0));
    a.send(&id("b"), vec![]).await.unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_millis(100), b.receive())
            .await
            .unwrap()
            .unwrap(),
        Some((id("a"), vec![]))
    );
    assert!(matches!(
        a.send(&id("b"), vec![1]).await,
        Err(SegmentError::TooLarge)
    ));
}

#[tokio::test]
async fn a_hostile_segment_cannot_overflow_the_configured_mtu() {
    let net = MemoryNetwork::new();
    let b = Segmented::new(net.endpoint(&id("b")), usize::MAX);
    let raw = net.endpoint(&id("evil"));
    raw.send(&id("b"), segment(1, 0, 3, b"")).await.unwrap();
    raw.send(&id("b"), segment(2, 0, 1, b"")).await.unwrap();
    assert_eq!(recv(&b).await, Some((id("evil"), vec![])));
}

#[tokio::test]
async fn a_frame_over_the_limit_is_refused_when_sent() {
    let (a, _b, _) = memory_pair(13);
    let a = a.max_frame(100);
    assert!(matches!(
        a.send(&id("b"), vec![0; 101]).await,
        Err(SegmentError::TooLarge)
    ));
    assert!(a.send(&id("b"), vec![0; 100]).await.is_ok());
    // more segments than the header can count
    let (big, _b, _) = memory_pair(13);
    let big = big.max_frame(usize::MAX);
    let err = big.send(&id("b"), vec![0; 65_536]).await.unwrap_err();
    assert_eq!(err.to_string(), "a frame too large to segment");
}

enum Msg {
    Put(Vec<u8>),
}

struct Sink(Arc<AtomicU64>);

impl Actor for Sink {
    type Message = Msg;
    async fn handle(&mut self, m: Msg, _: &Context<Msg>) {
        let Msg::Put(bytes) = m;
        self.0.fetch_add(
            bytes.iter().map(|b| u64::from(*b)).sum::<u64>(),
            Ordering::SeqCst,
        );
    }
}

fn bytes_codec() -> impl Codec<Msg> {
    FnCodec::new(
        |m: &Msg| match m {
            Msg::Put(b) => b.clone(),
        },
        |b: &[u8]| {
            if b.is_empty() {
                Err(CodecError("empty".into()))
            } else {
                Ok(Msg::Put(b.to_vec()))
            }
        },
    )
}

/// Two nodes on real UDP sockets in 1 200-byte segments: a 100 kB message is delivered once, through a socket that also receives noise.
#[tokio::test]
async fn nodes_on_udp_deliver_a_message_far_larger_than_a_datagram() {
    let (a, b) = udp_pair().await;
    let (a, b) = (Segmented::new(a, 1_200), Segmented::new(b, 1_200));
    let config = || NodeConfig {
        resend: Schedule::constant(Duration::from_millis(50)).take(40),
        ..NodeConfig::default()
    };
    let (na, nb) = (
        Node::new(id("a"), a, config()),
        Node::new(id("b"), b, config()),
    );
    let sum = Arc::new(AtomicU64::new(0));
    let sink = spawn(Sink(Arc::clone(&sum)), 16);
    nb.expose("sink", &sink.addr(), bytes_codec());
    let (_ha, _hb) = (na.start(), nb.start());
    let payload: Vec<u8> = (0..100_000u32)
        .map(|i| u8::try_from(i % 7).unwrap())
        .collect();
    let want: u64 = payload.iter().map(|b| u64::from(*b)).sum();
    let remote = na.remote(&id("b"), "sink", bytes_codec());
    remote.send(&Msg::Put(payload)).await.unwrap();
    tokio::time::timeout(T, async {
        while sum.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("delivered");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(sum.load(Ordering::SeqCst), want, "once, and whole");
}

#[tokio::test]
async fn a_frame_that_would_be_too_large_is_never_started_and_costs_no_room() {
    let net = MemoryNetwork::new();
    let b = Segmented::new(net.endpoint(&id("b")), 32)
        .max_frame(1_000)
        .max_pending(2);
    let raw = net.endpoint(&id("x"));
    raw.send(&id("b"), segment(1, 0, 2, b"a")).await.unwrap();
    raw.send(&id("b"), segment(2, 0, 2, b"a")).await.unwrap();
    // 50 segments of 20 bytes make exactly 1 000: allowed; 51 do not fit. The second would push out the first if it were started.
    raw.send(&id("b"), segment(3, 0, 51, b"a")).await.unwrap();
    raw.send(&id("b"), segment(1, 1, 2, b"b")).await.unwrap();
    assert_eq!(recv(&b).await, Some((id("x"), b"ab".to_vec())));
}

#[tokio::test]
async fn a_frame_that_completes_leaves_the_others_waiting_in_their_turn() {
    let net = MemoryNetwork::new();
    let b = Segmented::new(net.endpoint(&id("b")), 32).max_pending(2);
    let raw = net.endpoint(&id("x"));
    raw.send(&id("b"), segment(1, 0, 2, b"a")).await.unwrap();
    raw.send(&id("b"), segment(2, 0, 2, b"a")).await.unwrap();
    raw.send(&id("b"), segment(1, 1, 2, b"b")).await.unwrap(); // 1 completes
    assert_eq!(recv(&b).await, Some((id("x"), b"ab".to_vec())));
    raw.send(&id("b"), segment(3, 0, 2, b"a")).await.unwrap(); // room for it: 2 and 3
    raw.send(&id("b"), segment(4, 0, 2, b"a")).await.unwrap(); // 2, the oldest, goes
    raw.send(&id("b"), segment(3, 1, 2, b"b")).await.unwrap();
    assert_eq!(
        recv(&b).await,
        Some((id("x"), b"ab".to_vec())),
        "3 was kept, not 2"
    );
}

#[tokio::test(start_paused = true)]
async fn pacing_waits_between_bursts_of_segments_and_not_before_the_first_or_after_the_last() {
    let net = MemoryNetwork::new();
    let a = Segmented::new(net.endpoint(&id("a")), 32).pacing(4, Duration::from_millis(10));
    let b = Segmented::new(net.endpoint(&id("b")), 32);
    // 20-byte chunks: 200 bytes is 10 segments, sent as 4 + 4 + 2 with two pauses
    let t0 = tokio::time::Instant::now();
    a.send(&id("b"), vec![7; 200]).await.expect("sent");
    assert_eq!(
        t0.elapsed(),
        Duration::from_millis(20),
        "two pauses between three bursts"
    );
    assert_eq!(recv(&b).await, Some((id("a"), vec![7; 200])));
    // one burst: no pause at all
    let t1 = tokio::time::Instant::now();
    a.send(&id("b"), vec![7; 80]).await.expect("sent");
    assert_eq!(t1.elapsed(), Duration::ZERO);
    // exactly a multiple of the burst: the pause is between bursts, not after the last
    let t2 = tokio::time::Instant::now();
    a.send(&id("b"), vec![7; 160]).await.expect("sent");
    assert_eq!(t2.elapsed(), Duration::from_millis(10));
    // a burst of zero is one segment at a time
    let slow = Segmented::new(net.endpoint(&id("c")), 32).pacing(0, Duration::from_millis(5));
    let t3 = tokio::time::Instant::now();
    slow.send(&id("b"), vec![7; 60]).await.expect("sent");
    assert_eq!(t3.elapsed(), Duration::from_millis(10));
}

#[tokio::test]
async fn a_frame_of_300_kb_that_never_arrived_unpaced_arrives_paced_over_real_sockets() {
    let (a, b) = udp_pair().await;
    let a = Segmented::new(a, 1_200).pacing(16, Duration::from_millis(1));
    let b = Arc::new(Segmented::new(b, 1_200));
    let frame: Vec<u8> = (0..300_000u32)
        .map(|i| u8::try_from(i % 251).expect("small"))
        .collect();
    // the receiver reads while the sender sends, as a node's receiving task does
    let reader = {
        let b = Arc::clone(&b);
        tokio::spawn(async move { tokio::time::timeout(T, b.receive()).await })
    };
    a.send(&id("b"), frame.clone()).await.expect("sent");
    let got = reader
        .await
        .expect("joined")
        .expect("in time")
        .expect("a frame");
    assert_eq!(got, Some((id("a"), frame)));
}
