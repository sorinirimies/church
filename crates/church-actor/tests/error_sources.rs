//! Error chains retain the typed causes exposed by the public API.

use church_actor::{CodecError, RemoteAskError, SegmentError, UdpError};
use std::error::Error;
use std::io;

#[test]
fn udp_io_error_has_its_original_source() {
    let error = UdpError::Io(io::Error::new(io::ErrorKind::PermissionDenied, "socket"));
    let source = error.source().expect("I/O cause");
    assert_eq!(
        source.downcast_ref::<io::Error>().unwrap().kind(),
        io::ErrorKind::PermissionDenied
    );
    assert!(UdpError::NameTooLong.source().is_none());
}

#[test]
fn segmented_error_exposes_its_inner_error() {
    let error = SegmentError::Inner(UdpError::Io(io::Error::other("socket")));
    let source = error.source().expect("transport cause");
    assert!(source.downcast_ref::<UdpError>().is_some());
    assert!(
        source
            .source()
            .unwrap()
            .downcast_ref::<io::Error>()
            .is_some()
    );
    assert!(SegmentError::<UdpError>::TooLarge.source().is_none());
}

#[test]
fn remote_ask_decode_error_exposes_the_codec_error() {
    let error = RemoteAskError::Undecodable(CodecError("bad data".into()));
    assert_eq!(
        error
            .source()
            .unwrap()
            .downcast_ref::<CodecError>()
            .unwrap()
            .0,
        "bad data"
    );
    assert!(RemoteAskError::TimedOut.source().is_none());
}
