//! The crate built without the standard library (`--no-default-features`), run on the host: no system random numbers and no clock, so the caller
//! gives a generator and a starting hello number, as firmware would (from a hardware random source and a counter in flash).
#![cfg(not(feature = "std"))]

use church_seal::rand_core::{CryptoRng, Error, RngCore};
use church_seal::{Channel, Identity, Settings};

/// A stand-in for a hardware random source.
struct Hardware(u64);

impl RngCore for Hardware {
    fn next_u32(&mut self) -> u32 {
        self.next_u64() as u32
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

impl CryptoRng for Hardware {}

#[test]
fn two_chips_agree_on_keys_and_talk_with_a_given_generator_and_hello_counter() {
    let (ia, ib) = (
        Identity::generate_with(&mut Hardware(1)),
        Identity::generate_with(&mut Hardware(2)),
    );
    let (pa, pb) = (ia.public(), ib.public());
    // the counters a device keeps in flash: the next hello numbers above every one it sent before
    let mut a =
        Channel::with("a", ia, Settings::default(), Hardware(3)).numbering_hellos_from(1_000);
    let mut b =
        Channel::with("b", ib, Settings::default(), Hardware(4)).numbering_hellos_from(5_000);
    assert!(a.trust("b", &pb) && b.trust("a", &pa));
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
    let sealed = a.seal("b", b"from the sensor");
    assert!(sealed.sealed);
    let got: Vec<Vec<u8>> = sealed
        .frames
        .iter()
        .filter_map(|f| b.open("a", f, 0).message)
        .collect();
    assert_eq!(got, [b"from the sensor".to_vec()]);
    // and the proof of possession
    let (challenge, expected) = pa
        .challenge_with(b"gateway", &mut Hardware(5))
        .expect("a challenge");
    let answer = Identity::generate_with(&mut Hardware(1))
        .prove(&challenge, b"gateway")
        .expect("an answer");
    assert!(expected.verify(&answer));
}
