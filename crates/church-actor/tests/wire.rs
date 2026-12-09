//! The frame format and codecs: round trips, and bytes that are not a frame.

use church_actor::{Codec, CodecError, FnCodec, Frame, FrameError, Kind, NodeId};
use proptest::prelude::*;

#[test]
fn a_frame_survives_the_wire_and_has_a_fixed_header() {
    let f = Frame::data(7, 9, "billing", b"hello".to_vec()).with_low(4);
    let bytes = f.encode();
    assert_eq!(&bytes[..3], &[0xC4, 2, 0], "magic, version 2, data");
    assert_eq!(
        bytes.len(),
        29 + "billing".len() + 5,
        "a header of 29 bytes"
    );
    assert_eq!(
        &bytes[19..27],
        &4u64.to_le_bytes(),
        "the lowest open number"
    );
    assert_eq!(Frame::decode(&bytes), Ok(f));
    let ack = Frame::ack(7, 9);
    assert_eq!(Frame::decode(&ack.encode()), Ok(ack.clone()));
    assert_eq!(ack.kind, Kind::Ack);
}

#[test]
fn bytes_that_are_not_a_frame_are_errors_not_panics() {
    let good = Frame::data(1, 2, "a", vec![1, 2, 3]).encode();
    for cut in 0..29 {
        assert_eq!(
            Frame::decode(&good[..cut]),
            Err(FrameError::Truncated),
            "header cut at {cut}"
        );
    }
    let mut short_name = Frame::data(1, 2, "abcd", vec![]).encode();
    short_name.truncate(short_name.len() - 2);
    assert_eq!(
        Frame::decode(&short_name),
        Err(FrameError::Truncated),
        "the name is longer than what is left"
    );
    let mut bad_magic = good.clone();
    bad_magic[0] = 0;
    assert_eq!(Frame::decode(&bad_magic), Err(FrameError::BadHeader));
    let mut bad_version = good.clone();
    bad_version[1] = 1;
    assert_eq!(Frame::decode(&bad_version), Err(FrameError::BadHeader));
    let mut bad_kind = good;
    bad_kind[2] = 9;
    assert_eq!(Frame::decode(&bad_kind), Err(FrameError::BadHeader));
    let mut bad_name = Frame::data(1, 2, "ab", vec![]).encode();
    let at = bad_name.len() - 2;
    bad_name[at] = 0xFF;
    assert_eq!(Frame::decode(&bad_name), Err(FrameError::BadName));
    for e in [
        FrameError::Truncated,
        FrameError::BadHeader,
        FrameError::BadName,
    ] {
        assert!(!e.to_string().is_empty());
    }
}

#[test]
fn an_actor_name_longer_than_a_u16_is_cut_not_corrupting() {
    let long = "x".repeat(70_000);
    let f = Frame::data(1, 2, &long, b"payload".to_vec());
    let back = Frame::decode(&f.encode()).expect("still a frame");
    assert_eq!(back.actor.len(), usize::from(u16::MAX));
    assert_eq!(
        back.payload, b"payload",
        "the payload is not eaten by the long name"
    );
}

proptest! {
    #[test]
    fn any_frame_round_trips(session: u64, seq: u64, actor in "[a-zA-Z0-9_./-]{0,40}", payload in proptest::collection::vec(any::<u8>(), 0..200)) {
        let f = Frame::data(session, seq, &actor, payload).with_low(seq / 2);
        prop_assert_eq!(Frame::decode(&f.encode()), Ok(f));
    }

    #[test]
    fn arbitrary_bytes_never_panic_the_decoder(bytes in proptest::collection::vec(any::<u8>(), 0..300)) {
        let _ = Frame::decode(&bytes);
    }

    #[test]
    fn a_decoded_frame_encodes_to_the_bytes_it_came_from(bytes in proptest::collection::vec(any::<u8>(), 0..120)) {
        if let Ok(f) = Frame::decode(&bytes) {
            prop_assert_eq!(f.encode(), bytes);
        }
    }
}

#[test]
fn a_node_id_is_a_name_that_prints_and_compares() {
    let a = NodeId::new("edge-1");
    assert_eq!(a, NodeId::from("edge-1"));
    assert_eq!(a.as_str(), "edge-1");
    assert_eq!(a.to_string(), "edge-1");
    assert_eq!(format!("{a:?}"), "NodeId(\"edge-1\")");
    assert!(NodeId::new("a") < NodeId::new("b"));
}

#[test]
fn a_codec_from_two_functions_works_both_ways_and_reports_bad_bytes() {
    let codec = FnCodec::new(
        |n: &u32| n.to_le_bytes().to_vec(),
        |b: &[u8]| {
            <[u8; 4]>::try_from(b)
                .map(u32::from_le_bytes)
                .map_err(|_| CodecError(format!("{} bytes, not 4", b.len())))
        },
    );
    assert_eq!(codec.decode(&codec.encode(&258)), Ok(258));
    let err = codec.decode(&[1, 2]).unwrap_err();
    assert!(err.to_string().contains("2 bytes, not 4"));
    assert!(format!("{codec:?}").contains("FnCodec"));
}
