# church-seal: post-quantum hello authentication without a pre-shared key

Status: design. No source was changed; nothing here is a security claim until the verification steps of [church-seal-v3.md](../church-seal-v3.md) have been done. Roadmap item: "Post-quantum hello authentication without a pre-shared key" (the roadmap points at spec section 6A; the existing analysis is in section 9, "Post-quantum authentication, and what is not").

**Assumption this design stands on.** The custom handshake stays (the first row of the "decide whether to keep a custom handshake" table in church-seal-v3.md is open). If the decision is hybrid TLS 1.3/QUIC or a reviewed AKE, this document is moot; Layer 1 below is small enough to be dropped without loss.

## 1. Problem

Today (`crates/church-seal/src/lib.rs`):

* `hello_key(peer, sender, receiver)` (l. 827) is `HKDF-SHA256(salt "church-seal v2 hello", ikm = agreed || psk, info = names(sender, receiver))`, where `agreed` is the X25519 static-static agreement. The 16-byte hello tag (`hello()` l. 867, checked by `hello_is_from()` l. 888) is `HMAC(hello_key, hello bytes)`.
* Someone who can break X25519 (a quantum computer, or the recovered static secret of one peer) computes `agreed` and forges tags. Consequences, per the spec (section 9) and `tests.rs:2279` (`someone_with_the_classical_secret_of_a_peer_forges_hellos_but_never_gets_working_keys`): the forged hello passes the cheap checks and spends receiver CPU on key agreement (about 300 µs, bounded by `max_hellos_per_window`, spec 6.3); it is **not** an authentication break, because the session keys also need the ML-KEM secret of the identity. A PSK removes the exposure; without a PSK it remains.
* The spec's remark that "a post-quantum tag for the hello would need a secret both sides already share ... deriving one from a KEM would cost a round trip" is the question: which hellos can carry a tag a quantum adversary cannot forge, with which cost?

What a KEM *cannot* do (the argument everything below rests on): anyone can encapsulate to a public key, so `ct_id` (the ciphertext to the receiver's identity key in every offer, `OFFER = CT_LEN + 32 + EK_LEN`) proves nothing about its **sender**. A KEM proves possession of a *decapsulation key* to whoever chose the ciphertext. To authenticate flight X from A to B with a KEM, **B must have encapsulated to A's key first**. So a hello that answers nothing (flight 1) cannot be PQ-authenticated in one message with a KEM; a hello that answers an offer can.

## 2. The handshake, restated for authentication

```
1  A -> B  hello:   offer_A = ct_id_A (to B's identity) || once_x_A || once_ek_A      answers = 0
2  B -> A  hello:   offer_B = ct_id_B (to A's identity) || ...   answers = H(offer_A)  answer_B (to once_ek_A)
3  A -> B  hello:   answers = H(offer_B), flag = 1, answer_A (to once_ek_B)
4  B -> A  confirm
```

`s_A` = secret in `ct_id_A` (made by A, stored in `Mine.secret`; B learns it by decapsulating with its identity key, today only in `make_link`). `s_B` likewise. Flight 2 answers `offer_A`; flight 3 answers `offer_B`. Key observation: **flight 2 can be tagged with `s_A` and flight 3 with `s_B`.** Who can compute them:

* `s_A`: A (it made it) and B (decapsulates `ct_id_A` with its ML-KEM identity key). An attacker has `s_A` only if it chose `offer_A` itself, in which case it is talking to B as itself, which proves nothing and does nothing (it has no `s_B`).
* `s_B`: B (made it) and A (decapsulates with its identity key). So a flight-3 tag keyed with `s_B` can be produced **only by a holder of A's ML-KEM identity key**: PQ-authenticated, no extra message, no extra bytes.

Flight 1 answers nothing: no secret yet exists that the receiver chose for the sender.

## 3. Options

| Option | Wire cost | Round trips | Protects | Cost / risk |
|---|---|---|---|---|
| **O0** status quo (classical tag + optional PSK) | 0 | 0 | nothing against a quantum forger except PSK | documented residual |
| **O1** key the tag of an *answering* hello with the secret in the answered offer's `ct_id` (flights 2 and 3, and every hello with `answers != 0`) | **0** (same layout, same 2 346 / 3 434 bytes) | **0** | forged flights 2 and 3: rejected by an HMAC, before `answer()` or `make_link` (key agreement) runs; the initiator's work on a forged flight 2 and the responder's on a forged flight 3 | Needs `s` earlier: the answerer decapsulates `ct_id` when it answers instead of in `make_link` (the same decapsulation, moved earlier and cached, not added); the keys of a v2 peer no longer verify (wire break, bundle with v3). Does **not** protect flight 1, which is where the responder pays (`answer()` = one encapsulation, plus the offer), so the responder's DoS exposure to a quantum forger is unchanged |
| **O2** stateless KEM **challenge** for flight 1 ("retry"): B answers an unverifiable flight 1 with `Encaps(A's identity ek)` made deterministically from a rotating secret (nothing stored); A decapsulates and repeats flight 1 keyed with that secret | +1 125 B (challenge) and 2 350 B (repeated hello) per first contact | **+1** | forged flight 1: B spends one deterministic encapsulation and a 1 125-byte reply to a 2 346-byte input (no amplification), no key agreement, no state; an on-path quantum forger cannot answer (needs A's dk) | New frame kinds, new state (cookie secret, epoch, one outstanding hello per peer), a deterministic-encapsulation caveat (section 7) |
| O2-lite: HMAC cookie like DTLS `HelloVerifyRequest` | about 40 B | +1 | address validation only (off-path forgers, reflection) | Not identity-bound: an on-path adversary (this project's stated threat model) reads and returns it. Rejected |
| **O3** larger hello: ML-DSA (or SLH-DSA) signature in flight 1 | hello 1 about 5.7 kB (ML-DSA-65 signature 3 309 B; sizes from memory, unverified); public identity 1 216 B to about 3 168 B | 0 | flight 1 authenticated by a PQ signature at verification cost (not a MAC) | New primitive and dependency (`ml-dsa 0.1.3` is in the local registry cache; maturity unverified), new identity format (secret 96 B to 128 B, fingerprint changes: every pin and every `Identity::derive` user breaks), `no_std` build cost, a signature scheme to review. Not KEM-based, so not what the roadmap item asked for |
| O4 resumption root as the flight-1 key | 0 | 0 | flight 1 of every *re*connect that still holds a root: `REQ`/`ACK` (6A) already use a symmetric root, which a quantum adversary cannot forge | Only after a first full handshake; not for first contact or lost state; already built (`Settings::resume`) |

## 4. Recommendation

1. **O1 now** (Layer 1): any hello with `answers != 0` is tagged with a key that mixes the secret of the answered offer. Zero wire growth, zero round trips; closes two of three flights.
2. **O2 as an opt-in policy** (Layer 2) for responders that want flight 1 authenticated: a stateless KEM challenge, enabled by `Settings`, always or only under pressure (the hello budget is above a threshold), never negotiated by the peer.
3. **O4 already exists**; document it as the way to avoid the extra round trip after the first contact.
4. Rejected: O3 (new primitive and identity break for something O2 achieves with the primitive already in the build); O2-lite (does not meet the threat model); any scheme where the *sender* picks a field that tells the receiver which tag to expect (a downgrade vector, section 7).
5. State the residual honestly: with Layer 1 only, a quantum-capable forger can still make a responder do `answer()` per flight 1 (bounded by the hello budget, as today); with Layer 2 on, that becomes one deterministic encapsulation. Neither changes the claim that session keys need the ML-KEM identity secret.

## 5. Wire format (draft; version byte by frame kind, no negotiation)

All integers little endian; `tag()` as in spec section 2. New labels carry `v3`.

**Kinds.** Keep 1 = hello, 4/5 = resume, 2 = data, 3 = confirm unchanged *for v2*. A v3 peer uses new kinds so a v2 frame can never be parsed as v3 and vice versa: `6` = HELLO3, `7` = CHALLENGE, `8` = HELLO3C. (If the v3 track decides to change other layouts, take the kind bytes from there; the point is a distinct kind per suite.)

**HELLO3 (kind 6)**: byte-for-byte the layout of the v2 hello (`0x06 | number | offer(2 304) | answers(16) | flag(1) | [answer (1 088)] | htag(16)`), 2 346 or 3 434 bytes. Only the tag key differs:

```
hello_key3(s, r)  = HKDF(salt "church-seal v3 hello",        ikm = agreed || psk,              info = names(s, r))
if answers == 0:           htag = tag(hello_key3(s, r), body)                                    # flight 1 (see HELLO3C)
else:                      K    = HKDF(salt "church-seal v3 hello answer",
                                       ikm  = agreed || psk || s_ans,
                                       info = names(s, r) || answers || SHA-256(ct_id of the answered offer))
                           htag = tag(K, body)
```

`s_ans` is the secret inside the `ct_id` of the **answered offer**, i.e. the receiver's own current offer (`answers == receiver.mine.hash`). The receiver verifies with the secret it stored (`Mine.secret`): an HMAC, no KEM operation. The sender obtains it by decapsulating that `ct_id` with its identity key (so the tag proves possession of the sender's ML-KEM identity key). Both `agreed` and `s_ans` are mixed (a hybrid: forging needs to break X25519 **and** ML-KEM, or hold the PSK). `info` binds the offer so a tag cannot move to another offer.

A receiver **decides which key to check from its own state**, never from a sender field: all-zero `answers` selects `hello_key3` (and, if challenging is on, the challenge path); `answers == mine.hash` selects `K`; anything else is refused unread (v2 accepted such a "late copy" and only recorded its number; v3 cannot verify it, so it records nothing, which costs one retransmission at worst).

**CHALLENGE (kind 7)**, B to A, 1 125 bytes:

```
0x07 | epoch (u32) | offer_hash (16) | ct (1 088) | tag (16)
ct       = ML-KEM-768 Encaps_deterministic(ek of A's identity, m)
m        = HMAC-SHA256(cookie_key(epoch), "church-seal v3 challenge" || names(B, A) || offer_hash)
s_c      = the shared secret of that encapsulation          (B recomputes it later; nothing is stored)
tag      = tag(hello_key3(B, A), everything before it)     (A checks it first, cheaply)
cookie_key(epoch) = HMAC(cookie_root, epoch), cookie_root = 32 random bytes per Channel, never persisted
epoch    = now_ms / challenge_epoch_ms (default 10 000), accepted: current and previous
```

**HELLO3C (kind 8)**, A to B, flight 1 repeated with the proof, 2 350 bytes: `0x08 | number | epoch (u32) | offer | 17 zero bytes | htag`, `htag = tag(K_c, body)`, `K_c = HKDF(salt "church-seal v3 hello challenged", ikm = agreed || psk || s_c, info = names(A, B) || epoch || SHA-256(offer))`. `number` is a fresh hello number above A's last (the existing counter rule holds: a repeat is a new hello). B recomputes `m`, `ct`, `s_c` from `(epoch, A, offer_hash)` (one deterministic encapsulation), checks the tag, then the number against `hello_seen`, then the budget, then proceeds as for a verified flight 1.

**Session key schedule** (spec 5.2): salt `church-seal v3`, and the context gets the suite byte and the hello-auth mode of each side (below), so two peers that disagree about the policy derive different keys and never confirm.

**Frames from A's side**: A keeps per peer `(offer_hash, number)` of its outstanding flight 1 and accepts a CHALLENGE only if `offer_hash` matches, **before** any decapsulation; at most one decapsulation per outstanding hello.

Sizes at a glance: flight 1 2 346 (unchanged), flights 2 and 3 3 434 (unchanged), confirm 25; with challenge on, first contact adds 1 125 + 2 350 bytes and one round trip (6 frames instead of 4 on the wire for a first-contact full handshake; later reconnects use resumption where configured).

## 6. Specification changes (`docs/church-seal-spec.md`)

* 1: name the new frame kinds and the policy; keep "no I/O, no clock" (the epoch uses the caller's `now_ms`).
* 2: add the derived keys; add `names()` reuse note.
* **4.2**: replace the tag definition by the rule above; state that the key is chosen by the receiver from its own state; sizes unchanged.
* **4.4 (new)**: CHALLENGE and HELLO3C with the layouts above; 4.3 renumbered if needed.
* **5.1**: a numbered step for "(optional) the responder challenges flight 1"; 5.2: new salt, suite and mode bytes in `context`.
* **6.3**: the check order becomes: kind and length; known name; **tag (HMAC; for an answering hello against the stored secret)**; number against `hello_seen`; budget; only then KEM and DH work. A challenged flight 1 costs one deterministic encapsulation and one HMAC. State that challenge replies are never sent to a name that is unknown.
* 6A: `REQ`/`ACK` key schedule label bumps with the schedule (`root` derives from the v3 schedule); persisted roots are `CSR3`; `CSR2` is not imported (precedent: `CSR1`).
* **9**: rewrite "Post-quantum authentication, and what is not": what a quantum forger can and cannot do per flight; the residual of flight 1 without challenge; the deterministic-encapsulation note; remove "would cost a round trip" in favour of the table of section 3. **Do not strengthen the security claims until the model and review of v3.md exist**; until then mark the section "implemented, unreviewed".
* **10**: compatibility: v2 and v3 are distinct kinds; no fallback; per-peer policy only (section 7).
* 7: new vectors (section 9).

## 7. Downgrade analysis

Threat model as in spec section 9: active adversary controls the transport and can break X25519 and Ed25519; cannot break ML-KEM-768, HKDF, HMAC; cannot replace the out-of-band pins.

| Attack | Why it fails, or what is left |
|---|---|
| Replace a v3 hello with a v2 one (or the reverse) to get a weaker tag | Different kind bytes and different labels; a peer configured for v3 ignores kind 1, 4, 5 from that peer (**explicit policy only**, as church-seal-v3.md requires: "do not fall back to v2 because an unauthenticated frame or timeout says v3 is unavailable"). There is no timer or counter that switches suites. |
| Strip or flip a field to make the receiver expect the classical tag | The receiver's choice of tag key depends on its **own** `mine.hash` and policy, not on a sender field. `answers == 0` selects the weaker path, but that is the case where no secret exists to bind; policy `Challenge` makes the receiver refuse it unchallenged. The sender's only lever is to *claim to answer*, which then demands the PQ key it does not have. |
| Quantum forger sends flight 1 as A | Layer 1 alone: accepted, B pays `answer()`, as today (budgeted). Layer 2: B sends a challenge only A's decapsulation key can open; the forger cannot produce HELLO3C; B stores nothing. |
| Forger sends flights 2 or 3 | Rejected by one HMAC; needs `s_ans`, which needs the identity decapsulation key of the real receiver or sender. |
| Mixed fleet (some peers v2) | Per-peer policy `allow_v2` listed in configuration; a v2 peer's flight 1 is exactly as exposed as today; never auto-enabled; keeping one peer name in both modes is a configuration error (refuse it when the peer is added). |
| Disagreement hidden in the transcript | Suite byte and mode are in `context`; mismatch means different session keys and no confirm (fail closed). |
| Replay of CHALLENGE / HELLO3C | A drops a challenge with no matching outstanding `offer_hash` before any KEM work; B refuses a repeated HELLO3C by `number <= hello_seen`; epochs expire in two periods. |
| Reflection or amplification via forged source | Challenge (1 125 B) is smaller than the flight 1 that caused it (2 346 B); a challenge is only sent for a known name with a tag that verified under `hello_key3` (a quantum forger passes that, so the bound is: no amplification, one encapsulation per forged hello, counted in the budget). |
| Challenge oracle | `m` is a PRF of a secret key and public inputs; ciphertext and secret are a deterministic function of them; the attacker learns nothing it could not get by sending the same hello again. Caveat below. |
| Cookie secret loss or restart | Pending challenges fail, A retries its flight 1; nothing persisted, nothing to roll back. |

**Open caveats**: (a) deterministic encapsulation with `m` derived from a PRF: the crate already calls `encapsulate_deterministic` with RNG output (`encapsulate()` l. 469, feature `hazmat`), but FIPS 203's external `Encaps` draws `m` from an approved RBG; check against SP 800-227 guidance and, if unacceptable, fall back to a bounded stateful challenge cache (state per outstanding flight 1, a few hundred bytes with a small `m`). (b) ML-KEM implicit rejection: a wrong ciphertext decapsulates to a pseudorandom secret, so a bad challenge shows only as a tag mismatch; tests must not expect a decapsulation error. (c) Include `ct` and `ek` hash in the KDF `info` where the key is mixed (ciphertext binding; SP 800-227): done above through `offer_hash`/`ct_id` hash for O1; add `SHA-256(ct)` to `K_c`'s info for O2.

## 8. Implementation plan (file-level, in order)

**0. Decisions (blocking).** (i) Keep the custom handshake (church-seal-v3.md). (ii) Bundle with the other v3 wire changes (this one changes tag keys, so it is a wire break by itself). (iii) Policy names. Acceptance: an entry in `docs/church-seal-v3.md`.

**1. Spec first.** Edit `docs/church-seal-spec.md` as in section 6, marked "draft". Acceptance: a reader can implement HELLO3 from the text.

**2. Layer 1 in `crates/church-seal/src/lib.rs`.** `Theirs` gets `identity_secret: Zeroizing<[u8; 32]>`; `answer(offer, rng)` takes the identity decapsulation key and fills it (the decapsulation moves out of `make_link`, l. 917, which reads it from `Theirs`); `hello_key` (l. 827) becomes `hello_key3` plus `hello_key_answer(peer, s, r, answers, ct_hash, s_ans)`; `hello()` (l. 867) picks the key by `peer.theirs.last()` as today (it already knows when it answers); `hello_is_from()` (l. 888) picks the key from the frame's `answers` and `peer.mine` and refuses an unknown answered offer; `take_hello` (l. 1806) is otherwise unchanged (tag, number, budget order is already the cheap-first order). Kind constants `HELLO3 = 6`. `resume.rs` l. 52 (`hello_key` use) follows the rename. Acceptance: the v3 session of the vectors reproduces; every existing behavioural test in `tests.rs` passes with its constants updated; a flight 2 or 3 with a classical-only tag is refused with no `answer()`/`make_link` call (counter or instrumented test).

**3. Layer 2.** `Settings`: `hello_auth: HelloAuth { Classical, Hybrid }` (v2 wire or v3), `challenge: Challenge { Never, UnderPressure { percent: u8 }, Always }`, `challenge_epoch_ms: u64` (all in `Settings`, `Copy`, so `Settings::exposed()` sets `UnderPressure`). `Channel`: `cookie_root: [u8; 32]` drawn at `with()`; `peer.pending_flight1: Option<(offer_hash, number)>`; `take_challenge`, `take_hello3c`; counters `hellos_challenged()`. Dispatch for kinds 6, 7, 8 in `open` (l. 1482, 1765). The sender side: `seal` with no keys builds HELLO3; on a matching CHALLENGE it decapsulates once and returns HELLO3C. Acceptance: forged flight 1 with the classical secret yields one CHALLENGE and no key agreement (assert `hellos_shed`/work counters), the genuine pair completes in 6 frames, restart of B between challenge and HELLO3C ends in a retry that succeeds.

**4. Persistence.** `state.rs`: no new persisted field (cookie root and pending challenges are memory only); `CSR3` magic and rejection of `CSR2`; `StateStore` tests updated.

**5. Vectors and tests (section 9).**

**6. Fuzz and integration.** `fuzz/fuzz_targets/seal_open.rs` (frames from a stranger: kinds 6-8 and mutations of genuine v3 frames are covered by the existing byte mutation; add seeds); `fuzz/fuzz_targets/seal_state.rs`/`seal_resume.rs` follow the `CSR3` change; `crates/church-integration/tests/hello_flood_udp.rs`: a variant where the flooder holds the classical secret and the real peer still connects while challenged.

**7. Benchmarks.** `crates/church-seal/benches/seal.rs`: CPU per hello by flight (1, 2, 3), per challenge and per HELLO3C, per forged flight 2/3 refusal, on the host and a representative embedded target (v3 doc asks for datagrams, peak memory, CPU, loss behaviour). Acceptance: refusal of a forged flight 2/3 and of a forged flight 1 under challenge is at least 5x cheaper than today's forged-hello cost (today about 300 µs per the code comments; to be measured, not assumed).

**8. Verification track.** Extend the channel model and the symbolic AKE model of church-seal-v3.md with the three frames; the claims of spec section 9 are rewritten only after that and an independent implementation reproduces the vectors in both directions.

## 9. Test vectors needed

All in `crates/church-seal/tests/` (`vectors.json` is produced by `CHURCH_SEAL_WRITE_VECTORS=1 cargo test -p church-seal --test vectors`; a v3 file next to it, not replacing it until v2 is retired):

1. **KAT for the primitives used the new way**: ML-KEM-768 `Encaps_internal` with fixed `m` and `ek` (take NIST ACVP ML-KEM encapsulation vectors from the ACVP-Server repository; source and file hash to be pinned when fetched, unverified here) so a second implementation can check `ct` and `s`; HKDF/HMAC vectors for each new `info` string.
2. **Key derivation vector** for `hello_key3`, `K` (O1) and `K_c` (O2) from fixed `agreed`, `psk`, `s_ans`/`s_c`, names, hashes.
3. **Whole v3 session** (alice/bob as in section 7 of the spec, same SplitMix64 streams): HELLO3 flight 1 (2 346), HELLO3 flight 2 (3 434), flight 3 (3 434), confirm (25), data frames; and a **challenged session**: flight 1, CHALLENGE (1 125) with the fixed cookie root and epoch, HELLO3C (2 350), flights 2, 3, confirm, data. The cookie root and epoch are test inputs.
4. **Negative vectors** (each must be refused, with the counter it must bump): a v2 hello to a v3 channel and the reverse; flight 3 with the classical key only; flight 2 with `s_ans` of another offer; HELLO3C with a wrong epoch / expired epoch / another peer's `s_c`; CHALLENGE with no outstanding hello; replayed HELLO3C (`number <= hello_seen`); tag bit flips per field; `answers` naming an offer the receiver no longer holds.
5. **Property tests** (`proptest` in `tests.rs`): any hello with `answers != 0` verifies only under the PQ key; the receiver never performs KEM work before the tag check (instrument with a counter); mixed policies never confirm.
6. Interop: no Kotlin/Swift peer exists in the tree for seal (`interop/kotlin` does not touch it); the vectors file plus the spec are the contract. Vectors emitted by Church alone are regression fixtures, not interoperability evidence (church-seal-v3.md): item 1 and an independent implementation of items 2-3 are what change that.

## 10. Risks

* **A wire break** for a gain on two of three flights unless Layer 2 is turned on; justified only inside the v3 bundle.
* **Layer 2 costs a round trip** on first contact and adds state machines and frames to a handshake that is already the most delicate code; every added path needs the model of step 8 before any claim.
* **Deterministic encapsulation** compliance (caveat a).
* **Behavioural regression risk in `take_hello`**: refusing unverifiable "late copies" changes which numbers are recorded; covered by the negative vectors and the existing hello-number tests.
* **Cost estimates are unmeasured** (300 µs from code comments; ML-KEM decapsulation cost not measured here); step 7 measures.
* **Memory-sourced facts, unverified**: ML-DSA-65 sizes, ACVP file layout, the KEM-authentication argument's literature (KEMTLS, Schwabe-Stebila-Wiggers 2020). The design depends on none of them: only on FIPS 203 behaviour and the code paths cited above.
