#![no_main]
//! `church_actor::Segmented` joining segments from strangers: any header, any order, any sender. No panic, no frame larger than the limit comes out, and a frame
//! it split itself is joined back to the same bytes when its segments arrive backwards and one of them twice.

use church_actor::{NodeId, Segmented, Transport};
use libfuzzer_sys::fuzz_target;
use std::collections::VecDeque;
use std::convert::Infallible;
use std::future::Future;
use std::pin::pin;
use std::sync::Mutex;
use std::task::{Context, Poll, Waker};

/// What was sent is kept, and what is queued is received; nothing ever waits.
#[derive(Default)]
struct Wire {
    sent: Mutex<Vec<Vec<u8>>>,
    arriving: Mutex<VecDeque<(NodeId, Vec<u8>)>>,
}

impl Transport for Wire {
    type Error = Infallible;
    async fn send(&self, _: &NodeId, frame: Vec<u8>) -> Result<(), Infallible> {
        self.sent.lock().expect("a wire").push(frame);
        Ok(())
    }
    async fn receive(&self) -> Result<Option<(NodeId, Vec<u8>)>, Infallible> {
        Ok(self.arriving.lock().expect("a wire").pop_front())
    }
}

/// The transport above never waits, so one poll finishes any of its futures.
fn now<F: Future>(future: F) -> F::Output {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(out) => out,
        Poll::Pending => panic!("a wire that never waits made a future wait"),
    }
}

fuzz_target!(|data: &[u8]| {
    let [mtu, frame_limit, pending, rest @ ..] = data else {
        return;
    };
    let mtu = 13 + usize::from(*mtu % 64);
    let max_frame = usize::from(*frame_limit) * 8;
    let make = || {
        Segmented::new(Wire::default(), mtu)
            .max_frame(max_frame)
            .max_pending(1 + usize::from(*pending % 4))
    };

    // segments from strangers: [sender, length, bytes..] again and again
    let joiner = make();
    let mut bytes = rest;
    while let [sender, len, tail @ ..] = bytes {
        let (segment, tail) = tail.split_at(usize::from(*len).min(tail.len()));
        joiner
            .inner()
            .arriving
            .lock()
            .expect("a wire")
            .push_back((NodeId::new(&format!("n{}", sender % 3)), segment.to_vec()));
        bytes = tail;
    }
    while let Some((_, frame)) = now(joiner.receive()).expect("the wire cannot fail") {
        assert!(
            frame.len() <= max_frame,
            "a frame of {} bytes came out of a limit of {max_frame}",
            frame.len()
        );
    }

    // its own segments, backwards and with the first one twice, are the frame again
    let frame = &rest[..rest.len().min(max_frame)];
    let sender = make();
    let to = NodeId::new("b");
    now(sender.send(&to, frame.to_vec())).expect("a frame within the limit is sent");
    let mut segments = std::mem::take(&mut *sender.inner().sent.lock().expect("a wire"));
    assert!(
        segments.iter().all(|s| s.len() <= mtu),
        "a segment over the mtu"
    );
    segments.reverse();
    segments.push(segments[0].clone());
    let receiver = make();
    let from = NodeId::new("a");
    receiver
        .inner()
        .arriving
        .lock()
        .expect("a wire")
        .extend(segments.into_iter().map(|s| (from.clone(), s)));
    let got = now(receiver.receive()).expect("the wire cannot fail");
    assert_eq!(got, Some((from, frame.to_vec())), "split and joined");
});
