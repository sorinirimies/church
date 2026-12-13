//! What a channel costs: sealing and opening a message of a typical size, the handshake, and a proof of possession. Next to them, a bare
//! ChaCha20-Poly1305 encryption of the same size: the floor any AEAD-based channel sits on.

use chacha20poly1305::aead::{Aead, KeyInit};
use chacha20poly1305::{ChaCha20Poly1305, Nonce};
use church_seal::{Channel, Identity};
use criterion::{BatchSize, Criterion, Throughput};
use std::hint::black_box;

/// Two channels that have done their handshake.
fn pair() -> (Channel, Channel) {
    let (ia, ib) = (Identity::generate(), Identity::generate());
    let (pa, pb) = (ia.public(), ib.public());
    let (mut a, mut b) = (Channel::new("a", ia), Channel::new("b", ib));
    a.trust("b", &pb);
    b.trust("a", &pa);
    handshake(&mut a, &mut b);
    (a, b)
}

/// Carry the hellos until both sides are quiet.
fn handshake(a: &mut Channel, b: &mut Channel) {
    let mut frames = a.seal("b", b"").frames;
    let mut to_b = true;
    while !frames.is_empty() {
        let mut next = Vec::new();
        for f in frames {
            let opened = if to_b {
                b.open("a", &f, 0)
            } else {
                a.open("b", &f, 0)
            };
            next.extend(opened.reply);
        }
        frames = next;
        to_b = !to_b;
    }
}

fn bench(c: &mut Criterion) {
    for size in [64usize, 1_400] {
        let mut g = c.benchmark_group(format!("{size} bytes"));
        g.throughput(Throughput::Bytes(size as u64));
        let message = vec![7u8; size];
        g.bench_function("ChaCha20-Poly1305 alone", |bench| {
            let aead = ChaCha20Poly1305::new(&[1u8; 32].into());
            bench.iter(|| aead.encrypt(&Nonce::default(), black_box(message.as_slice())));
        });
        g.bench_function("seal", |bench| {
            let (mut a, _) = pair();
            bench.iter(|| a.seal("b", black_box(&message)));
        });
        for retained in [0, 256] {
            g.bench_function(format!("open only ({retained} retained keys)"), |bench| {
                let (mut a, mut b) = pair();
                for _ in 0..retained {
                    let _ = a.seal("b", &message);
                }
                let first = a.seal("b", &message).frames.remove(0);
                assert!(b.open("a", &first, 0).message.is_some());
                bench.iter_batched(
                    || a.seal("b", &message).frames.remove(0),
                    |frame| b.open("a", black_box(&frame), 0),
                    BatchSize::SmallInput,
                );
            });
        }
        g.bench_function("seal and open", |bench| {
            let (mut a, mut b) = pair();
            bench.iter(|| {
                let mut sealing = a.seal("b", black_box(&message));
                b.open("a", &sealing.frames.remove(0), 0)
            });
        });
        g.finish();
    }
    let mut g = c.benchmark_group("once");
    g.sample_size(20);
    g.bench_function(
        "handshake (both sides, three hellos and a confirm)",
        |bench| {
            let (ia, ib) = (Identity::generate(), Identity::generate());
            let (pa, pb) = (ia.public(), ib.public());
            let (mut a, mut b) = (Channel::new("a", ia), Channel::new("b", ib));
            // trusting again forgets the keys, so each round is a whole handshake
            bench.iter(|| {
                a.trust("b", &pb);
                b.trust("a", &pa);
                handshake(&mut a, &mut b);
            });
        },
    );
    g.bench_function("proof of possession (challenge, prove, verify)", |bench| {
        let id = Identity::generate();
        let public = id.public();
        bench.iter(|| {
            let (challenge, expected) = public.challenge(b"ctx").expect("a challenge");
            expected.verify(&id.prove(&challenge, b"ctx").expect("an answer"))
        });
    });
    g.finish();
}

#[allow(
    missing_docs,
    reason = "criterion_group! generates a public function that cannot carry docs"
)]
mod entry {
    use super::bench;
    criterion::criterion_group!(group, bench);
}

criterion::criterion_main!(entry::group);
