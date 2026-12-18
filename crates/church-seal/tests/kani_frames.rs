//! Bounded checks of the parsing used by the channel, before any key-dependent operations.
//!
//! Included as a macro in the library so the harnesses can call its private parsers without
//! widening the public API. Checksums, authentication and allocation are not modelled.
#![cfg(kani)]

#[allow(unused_macros)] // used through the library; unused when built as its own test target
macro_rules! frame_proofs {
    () => {
        mod frame_proofs {
            use super::{
                OFFER, hello_has_length, hello_number, parse_data, parse_hello_offer, resume, state,
            };

            /// All buffers of 0..=40 bytes; the smallest complete hello is 2346 bytes.
            #[kani::proof]
            #[kani::unwind(2)]
            fn hello_length() {
                let bytes: [u8; 40] = kani::any();
                let len: usize = kani::any();
                kani::assume(len <= bytes.len());
                assert!(!hello_has_length(&bytes[..len]));
            }

            /// Every 0..=40-byte hello prefix, including the little-endian number field.
            #[kani::proof]
            #[kani::unwind(2)]
            fn hello_number_layout() {
                let bytes: [u8; 40] = kani::any();
                let len: usize = kani::any();
                kani::assume(len <= bytes.len());
                let number = hello_number(&bytes[..len]);
                if len < 9 {
                    assert!(number.is_none());
                } else {
                    assert_eq!(
                        number,
                        Some(u64::from_le_bytes(
                            bytes[1..9].try_into().expect("eight bytes")
                        ))
                    );
                }
            }

            /// Every hello offer-region prefix of 0..=40 bytes (the offer itself is 2304 bytes).
            #[kani::proof]
            #[kani::unwind(2)]
            fn hello_offer_layout() {
                let bytes: [u8; 40] = kani::any();
                let len: usize = kani::any();
                kani::assume(len <= bytes.len());
                assert!(parse_hello_offer(&bytes[..len]).is_none());
            }

            /// A fixed 2304-byte zero offer followed by 0..=40 zero answer-field bytes.
            #[kani::proof]
            #[kani::unwind(2)]
            fn hello_answer_layout() {
                let bytes = [0u8; OFFER + 40];
                let len: usize = kani::any();
                kani::assume(len <= 40);
                let result = parse_hello_offer(&bytes[..OFFER + len]);
                if len < 17 {
                    assert!(result.is_none());
                } else {
                    assert!(result.is_some());
                }
            }

            /// All buffers of 0..=40 bytes, including incomplete 33-byte data headers.
            #[kani::proof]
            #[kani::unwind(2)]
            fn data_layout() {
                let bytes: [u8; 40] = kani::any();
                let len: usize = kani::any();
                kani::assume(len <= bytes.len());
                let parsed = parse_data(&bytes[..len]);
                if len < 33 {
                    assert!(parsed.is_none());
                } else {
                    assert!(parsed.is_some());
                }
            }

            /// Every export buffer of 0..=40 bytes, for both state format magics.
            #[kani::proof]
            #[kani::unwind(5)]
            fn export_envelope_layout() {
                let bytes: [u8; 40] = kani::any();
                let len: usize = kani::any();
                kani::assume(len <= bytes.len());
                let magic = if kani::any() { b"CSS1" } else { b"CSR2" };
                let result = state::split_export(&bytes[..len], magic);
                if len < 12 {
                    assert!(result.is_err());
                }
            }

            /// Every 0..=40-byte export, composing envelope and header with checksum bypassed.
            #[kani::proof]
            #[kani::unwind(5)]
            fn state_fixed_headers() {
                let bytes: [u8; 40] = kani::any();
                let len: usize = kani::any();
                kani::assume(len <= bytes.len());
                if let Ok((_, _, rest)) = state::split_export(&bytes[..len], b"CSS1") {
                    let header = state::split_replay_header(rest);
                    if len < 24 {
                        assert!(header.is_err());
                    }
                }
                if let Ok((_, _, rest)) = state::split_export(&bytes[..len], b"CSR2") {
                    let header = resume::split_sessions_header(rest);
                    if len < 16 {
                        assert!(header.is_err());
                    }
                }
            }

            /// Every replay header body of 0..=40 bytes, excluding magic and checksum.
            #[kani::proof]
            #[kani::unwind(2)]
            fn replay_header_layout() {
                let bytes: [u8; 40] = kani::any();
                let len: usize = kani::any();
                kani::assume(len <= bytes.len());
                let result = state::split_replay_header(&bytes[..len]);
                if len < 12 {
                    assert!(result.is_err());
                } else {
                    assert!(result.is_ok());
                }
            }

            /// Every resume header body of 0..=40 bytes, excluding magic and checksum.
            #[kani::proof]
            #[kani::unwind(2)]
            fn resume_header_layout() {
                let bytes: [u8; 40] = kani::any();
                let len: usize = kani::any();
                kani::assume(len <= bytes.len());
                let result = resume::split_sessions_header(&bytes[..len]);
                if len < 4 {
                    assert!(result.is_err());
                } else {
                    assert!(result.is_ok());
                }
            }

            /// Every replay entry of 0..=40 bytes, including any 16-bit name length.
            #[kani::proof]
            #[kani::unwind(2)]
            fn replay_entry_layout() {
                let bytes: [u8; 40] = kani::any();
                let len: usize = kani::any();
                kani::assume(len <= bytes.len());
                let result = state::split_replay_entry(&bytes[..len]);
                if len < 10 {
                    assert!(result.is_err());
                }
            }

            /// Every resume entry prefix of 0..=40 bytes, including any 16-bit name length.
            #[kani::proof]
            #[kani::unwind(2)]
            fn resume_entry_layout() {
                let bytes: [u8; 40] = kani::any();
                let len: usize = kani::any();
                kani::assume(len <= bytes.len());
                let result = resume::split_session_entry(&bytes[..len]);
                if len < 35 {
                    assert!(result.is_err());
                }
            }

            /// Every root-region buffer of 0..=40 bytes, independent of key material.
            #[kani::proof]
            #[kani::unwind(2)]
            fn resume_root_layout() {
                let bytes: [u8; 40] = kani::any();
                let len: usize = kani::any();
                kani::assume(len <= bytes.len());
                let result = resume::split_session_root(&bytes[..len]);
                if len < 32 {
                    assert!(result.is_err());
                } else {
                    assert!(result.is_ok());
                }
            }

            /// All buffers of 0..=40 bytes and all 64-bit checkpoint length fields.
            #[kani::proof]
            #[kani::unwind(5)]
            fn checkpoint_layout() {
                let bytes: [u8; 40] = kani::any();
                let len: usize = kani::any();
                kani::assume(len <= bytes.len());
                let result = state::split_checkpoint(&bytes[..len]);
                if len < 12 {
                    assert!(result.is_err());
                }
            }

            /// Tool sanity check on buffers of 0..=40 bytes: indexing byte 28 unchecked must fail.
            #[kani::proof]
            #[kani::should_panic]
            #[kani::unwind(2)]
            fn unchecked_index_is_caught() {
                let bytes: [u8; 40] = kani::any();
                let len: usize = kani::any();
                kani::assume(len <= bytes.len());
                let _ = bytes[..len][28];
            }
        }
    };
}
