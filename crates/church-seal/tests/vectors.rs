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
    let mut a =
        Channel::with("alice", alice, Settings::default(), Stream(1)).numbering_hellos_from(0);
    let mut b = Channel::with("bob", bob, Settings::default(), Stream(2)).numbering_hellos_from(0);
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
}
