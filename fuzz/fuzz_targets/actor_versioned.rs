#![no_main]
//! A versioned codec reading bytes from a stranger: any version byte, any body. No panic, an unknown version is an error, and what is written in the current version reads back.

use church_actor::{Codec, CodecError, FnCodec, Versioned};
use libfuzzer_sys::fuzz_target;

fn number() -> impl Codec<u32> {
    FnCodec::new(
        |n: &u32| n.to_le_bytes().to_vec(),
        |b: &[u8]| {
            <[u8; 4]>::try_from(b)
                .map(u32::from_le_bytes)
                .map_err(|_| CodecError("not 4 bytes".into()))
        },
    )
}

fuzz_target!(|data: &[u8]| {
    let codec = Versioned::new(3, number())
        .older(2, |b| {
            core::str::from_utf8(b)
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| CodecError("not a number".into()))
        })
        .older(1, |b| Ok(u32::try_from(b.len()).unwrap_or(u32::MAX)));
    let got = codec.decode(data);
    match data.first() {
        Some(1..=3) => {}
        _ => assert!(got.is_err(), "an unknown or missing version was read"),
    }
    if data.first() == Some(&3) {
        if let Ok(n) = got {
            assert_eq!(
                codec.encode(&n),
                data,
                "the current version does not round-trip"
            );
        }
    }
    if let Some(n) = data
        .get(..4)
        .and_then(|b| <[u8; 4]>::try_from(b).ok())
        .map(u32::from_le_bytes)
    {
        assert_eq!(codec.decode(&codec.encode(&n)).expect("own output"), n);
    }
});
