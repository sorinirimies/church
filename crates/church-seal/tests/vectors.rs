//! Test vectors for the church-seal wire protocol (`docs/church-seal-spec.md`): a whole session from fixed secrets and a fixed random stream, every byte on the wire
//! checked against `tests/vectors.json`. Another implementation that reproduces these bytes from the same inputs speaks the protocol; if this test fails after a
//! change, the wire format changed (a minor version at least, and the spec with it).
//!
//! To write the file again after a change that is meant: `CHURCH_SEAL_WRITE_VECTORS=1 cargo test -p church-seal --test vectors`.
#![cfg(feature = "std")]

use church_seal::rand_core::{CryptoRng, Error, RngCore};
use church_seal::{Channel, Identity, Settings};

/// The random numbers of the vectors: SplitMix64 from a seed, so that anyone can make the same stream. Every `fill_bytes` takes 8 bytes at a time from `next_u64`,
/// little endian, the last chunk cut to fit.
struct Stream(u64);

impl RngCore for Stream {
    fn next_u32(&mut self) -> u32 {
        u32::try_from(self.next_u64() & 0xFFFF_FFFF).expect("masked")
    }
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn fill_bytes(&mut self, dest: &mut [u8]) {
        for chunk in dest.chunks_mut(8) {
            let n = self.next_u64().to_le_bytes();
            chunk.copy_from_slice(&n[..chunk.len()]);
        }
    }
    fn try_fill_bytes(&mut self, dest: &mut [u8]) -> Result<(), Error> {
        self.fill_bytes(dest);
        Ok(())
    }
}

impl CryptoRng for Stream {}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// A secret of 96 bytes from a pattern: byte `i` is `base + i`.
fn secret(base: u8) -> [u8; 96] {
    std::array::from_fn(|i| base.wrapping_add(u8::try_from(i).expect("small")))
}

/// One line of the vectors: what, and the bytes.
type Line = (String, Vec<u8>);

/// Run the session of the vectors and return every line: the inputs, then each frame in the order it is sent.
fn session() -> Vec<Line> {
    let (alice, bob) = (
        Identity::from_secret_bytes(&secret(0x00)),
        Identity::from_secret_bytes(&secret(0x80)),
    );
    let mut lines: Vec<Line> = vec![
        ("alice secret".into(), alice.secret_bytes().to_vec()),
        ("alice public".into(), alice.public().to_bytes()),
        (
            "alice fingerprint".into(),
            alice.public().fingerprint().to_vec(),
        ),
        ("bob secret".into(), bob.secret_bytes().to_vec()),
        ("bob public".into(), bob.public().to_bytes()),
        (
            "bob fingerprint".into(),
            bob.public().fingerprint().to_vec(),
        ),
    ];
    let (pa, pb) = (alice.public(), bob.public());
    // the hello numbers are fixed too: 1 for the first of each
    // resumption is on: it changes nothing in the first session, and the second part of the vectors is a resumption of it
    let settings = Settings {
        resume: true,
        ..Settings::default()
    };
    let (alice_secret, bob_secret) = (alice.secret_bytes(), bob.secret_bytes());
    let mut a = Channel::with("alice", alice, settings, Stream(1)).numbering_hellos_from(0);
    let mut b = Channel::with("bob", bob, settings, Stream(2)).numbering_hellos_from(0);
    assert!(a.trust("bob", &pb) && b.trust("alice", &pa));

    // alice's first message finds no keys: a hello goes instead
    let hello1 = a.seal("bob", b"one").frames.remove(0);
    lines.push(("1 alice -> bob hello".into(), hello1.clone()));
    // bob answers with his own offer and his answer to hers
    let hello2 = b.open("alice", &hello1, 0).reply.remove(0);
    lines.push(("2 bob -> alice hello".into(), hello2.clone()));
    // alice has the keys now: she answers (confirming), and her message can go
    let reply = a.open("bob", &hello2, 0).reply;
    for (i, f) in reply.iter().enumerate() {
        lines.push((
            format!("3.{i} alice -> bob (answer to the hello)"),
            f.clone(),
        ));
        let o = b.open("alice", f, 0);
        for (j, r) in o.reply.iter().enumerate() {
            lines.push((format!("3.{i}.{j} bob -> alice"), r.clone()));
            let _ = a.open("bob", r, 0);
        }
    }
    // data, both ways
    let data1 = a.seal("bob", b"hello bob").frames.remove(0);
    lines.push(("4 alice -> bob data \"hello bob\"".into(), data1.clone()));
    let opened = b.open("alice", &data1, 0);
    assert_eq!(opened.message.as_deref(), Some(&b"hello bob"[..]));
    let data2 = b.seal("alice", b"hello alice").frames.remove(0);
    lines.push(("5 bob -> alice data \"hello alice\"".into(), data2.clone()));
    assert_eq!(
        a.open("bob", &data2, 0).message.as_deref(),
        Some(&b"hello alice"[..])
    );
    // a second message under the same keys: the next number, a new message key
    let data3 = a.seal("bob", b"again").frames.remove(0);
    lines.push(("6 alice -> bob data \"again\"".into(), data3.clone()));
    assert_eq!(
        b.open("alice", &data3, 0).message.as_deref(),
        Some(&b"again"[..])
    );
    // an empty message is a frame too
    let data4 = b.seal("alice", b"").frames.remove(0);
    lines.push(("7 bob -> alice data \"\"".into(), data4.clone()));
    assert_eq!(a.open("bob", &data4, 0).message.as_deref(), Some(&b""[..]));

    // a restart that kept the identities and the sessions (one root per peer), and a resumption: 49, 65 and 25 bytes
    let (sessions_a, sessions_b) = (a.export_sessions(), b.export_sessions());
    lines.push(("8 alice sessions (secret)".into(), sessions_a.clone()));
    lines.push(("9 bob sessions (secret)".into(), sessions_b.clone()));
    let mut a2 = Channel::with(
        "alice",
        Identity::from_secret_bytes(&alice_secret),
        settings,
        Stream(3),
    )
    .numbering_hellos_from(100);
    let mut b2 = Channel::with(
        "bob",
        Identity::from_secret_bytes(&bob_secret),
        settings,
        Stream(4),
    )
    .numbering_hellos_from(200);
    assert!(a2.trust("bob", &pb) && b2.trust("alice", &pa));
    a2.import_sessions(&sessions_a).expect("alice's sessions");
    b2.import_sessions(&sessions_b).expect("bob's sessions");
    let request = a2.seal("bob", b"resumed").frames.remove(0);
    lines.push(("10 alice -> bob resume request".into(), request.clone()));
    let ack = b2.open("alice", &request, 0).reply.remove(0);
    lines.push(("11 bob -> alice resume answer".into(), ack.clone()));
    let confirm = a2.open("bob", &ack, 0).reply.remove(0);
    lines.push(("12 alice -> bob confirm".into(), confirm.clone()));
    assert!(b2.open("alice", &confirm, 0).reply.is_empty());
    let data5 = a2.seal("bob", b"hello again").frames.remove(0);
    lines.push((
        "13 alice -> bob data \"hello again\" under the resumed keys".into(),
        data5.clone(),
    ));
    assert_eq!(
        b2.open("alice", &data5, 0).message.as_deref(),
        Some(&b"hello again"[..])
    );
    let data6 = b2.seal("alice", b"welcome back").frames.remove(0);
    lines.push((
        "14 bob -> alice data \"welcome back\"".into(),
        data6.clone(),
    ));
    assert_eq!(
        a2.open("bob", &data6, 0).message.as_deref(),
        Some(&b"welcome back"[..])
    );
    lines
}

fn render(lines: &[Line]) -> String {
    let mut out = String::from("{\n");
    for (i, (name, bytes)) in lines.iter().enumerate() {
        out.push_str(&format!(
            "  {:?}: {{\"length\": {}, \"hex\": \"{}\"}}{}\n",
            name,
            bytes.len(),
            hex(bytes),
            if i + 1 == lines.len() { "" } else { "," }
        ));
    }
    out.push_str("}\n");
    out
}

const FILE: &str = "tests/vectors.json";

#[test]
fn the_session_of_the_vectors_is_byte_for_byte_what_is_committed() {
    let rendered = render(&session());
    if std::env::var("CHURCH_SEAL_WRITE_VECTORS").is_ok() {
        std::fs::write(FILE, &rendered).expect("vectors written");
        return;
    }
    let committed = std::fs::read_to_string(FILE).expect("tests/vectors.json is committed");
    assert!(
        committed == rendered,
        "the wire bytes changed: if that is meant, rewrite the vectors (see the top of this file) and say so in the spec"
    );
}

#[test]
fn the_session_is_the_same_every_time_and_its_sizes_are_the_ones_the_spec_states() {
    let (one, two) = (session(), session());
    assert_eq!(one, two, "no input but the fixed ones");
    let size = |what: &str| {
        one.iter()
            .find(|(n, _)| n.starts_with(what))
            .map(|(_, b)| b.len())
            .expect("a line")
    };
    assert_eq!(size("alice public"), 1_216);
    assert_eq!(size("alice secret"), 96);
    // a data frame: kind 1 + key id 8 + number 8 + header tag 16, then the message and a 16-byte AEAD tag
    assert_eq!(size("4 alice"), 1 + 8 + 8 + 16 + 9 + 16);
    assert_eq!(
        size("7 bob"),
        1 + 8 + 8 + 16 + 16,
        "an empty message is the overhead alone: 49 bytes"
    );
    // the hello without an answer: kind, number, the offer (1 088 + 32 + 1 184), 16 + 1 zero bytes, the tag
    assert_eq!(size("1 alice"), 1 + 8 + 2_304 + 16 + 1 + 16);
    // with an answer to the peer's offer: + the 1 088-byte ciphertext
    assert_eq!(size("2 bob"), 1 + 8 + 2_304 + 16 + 1 + 1_088 + 16);
    // a resumption: 49 + 65 + 25 bytes, against the handshake's 2 346 + 3 434 + 3 434 + 25
    assert_eq!(
        (size("10 alice"), size("11 bob"), size("12 alice")),
        (49, 65, 25)
    );
    // CSR2 adds a 32-byte trust binding per peer. This is a disk-format change, not a wire change.
    assert_eq!(size("8 alice sessions"), 4 + 4 + (2 + 3 + 32 + 1 + 32) + 8);
}
