# Church Seal: remaining protocol work and verification

The current development wire already uses directional header and confirmation keys, both resumption nonces and ordered resumption roles, and a per-direction message cap. Older peers must upgrade together. This document lists remaining design and verification work; the wire spec and vectors describe the implemented format.

## Decide whether to keep a custom handshake

| Candidate | Fit | What to verify before choosing |
|---|---|---|
| Hybrid TLS 1.3 or QUIC with an X25519/ML-KEM group | Best when the transport can own a connection. Uses established TLS transcript and key-confirmation rules. | Mutual authentication and credential algorithms, retry and fragmentation costs, runtime and `no_std` support, and whether this replaces rather than wraps Church's datagram state machine. A hybrid key exchange alone does not make certificate authentication post-quantum. |
| Reviewed datagram-oriented hybrid AKE | Best if it supplies offline peer identity binding without making the transport reliable. | A stable suite and wire spec, an interoperable implementation, and review for the exact hybrid pattern. A DH-only Noise pattern or an HPKE encapsulation by itself is not a drop-in replacement for mutually authenticated, replay-aware sessions. |
| Revised Church handshake | Preserves the sans-I/O datagram API and provisioned identities. | Highest verification burden. Require independent review of the transcript and combiner, and a second implementation before recommending this profile for new deployments. |

Use FIPS 203 for ML-KEM validation and SP 800-227 for KEM usage guidance. Document what authenticity survives classical-key compromise, what is bound to a PSK, and which endpoints can authenticate before expensive work. Measure datagrams, peak memory, CPU, and packet-loss behavior on a host and a representative embedded device. A lower byte count is not a reason to weaken peer authentication or skip confirmation.

## Invariants for a new suite

- Bind suite/version, both identities and roles, and a canonical length-delimited transcript. Domain-separate directional data, header authentication, confirmation, and resumption keys. A received confirmation is evidence only for the sender's role, the exact transcript, and the pending link it names. A duplicate is idempotent and never refreshes liveness.
- Allow sends under exactly one confirmed link. Keep an earlier receive link only for a bounded grace window. Model both directions initiating at once. Retransmit control state on loss without reusing a message key or sending application data under multiple candidate links.
- Include fresh CSPRNG contributions from **both** sides in resumption and bind them into the authenticated exchange. Do not promise rollback protection from either a checksum or authenticated encryption at rest; require a trusted monotonic store, or discard resumptions and run a fresh full handshake after an uncertain restart. Cap root age and resumptions between full handshakes. A symmetric resumption chain cannot heal a stolen current root.
- Start from explicit deployment policy for key lifetime, messages per key, pending-link expiry, and per-peer/global work budgets. Inject a monotonic clock for live limits; do not derive persisted age from a clock that resets on reboot.
- Distinguish routing, authenticated acceptance, and proof of liveness. Never migrate a transport address from a candidate lookup. A receiver must remain bounded even when the sender is authenticated.
- Support v2 only by explicit policy. Do not fall back to v2 because an unauthenticated frame or timeout says v3 is unavailable. Bind any negotiated policy into the transcript and test downgrade refusal.

## Evidence required

1. Model channel and checkpoint transitions separately from cryptography. Enumerate loss, duplication, reordering, simultaneous initiation, rotation, trust changes, and crash boundaries before/after persist and transmit. Assert no application send before peer confirmation, no message-key reuse, no revival of revoked roots, and bounded pending state. Check eventual progress only under explicit delivery and storage assumptions.
2. Analyze the chosen AKE in a symbolic protocol model and document its assumptions. Test the actual implementation with standardized ML-KEM known-answer inputs as well as project-specific vectors. An independent implementation must check both directions, rejection and expiry, and full versus resumed sessions. Vectors emitted by Church alone are regression fixtures, not interoperability evidence.
3. Run a focused independent cryptographic review of the exact suite and commit, including persistence and transport glue. Publish scope and unresolved findings with the review; do not infer an audit from unit-test or fuzz coverage.
