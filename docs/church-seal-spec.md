# church-seal wire protocol, version 2

**Status: a description of what the code does, with test vectors. Not reviewed by a cryptographer.** The cryptography of church-seal has had no audit and this document has not been reviewed by one: it says what the implementation does so that it can be reviewed, and so that a second implementation (Kotlin, Swift, firmware) can be checked against it. It does not claim the design is secure beyond the reasoning in section 9, which is the author's.

The reference is `crates/church-seal`. Where this document and the code disagree, the code is what runs and this document is wrong: that is a bug in the document, to report. `crates/church-seal/tests/vectors.json` holds a whole session as bytes, and `tests/vectors.rs` fails when the code stops producing them, so the vectors cannot drift from the code unseen.

Key words (MUST, MUST NOT, MAY) are used as in RFC 2119.

---

## 1. What it is

A secure channel between two **named peers** over any transport that moves datagrams (UDP, MQTT, a file). It gives each message confidentiality, integrity and replay protection, and agrees keys with a **hybrid** of X25519 and ML-KEM-768 (FIPS 203) so that the keys stay safe if either one is broken. There is a fresh key for **every message** (a hash ratchet).

It has **no I/O, no clock and no threads**: a peer is a state machine that is given bytes and the time, and returns bytes. The caller moves the bytes. Time is monotonic milliseconds from any fixed start, given by the caller; nothing here reads the wall clock except where noted in 5.4.

It does not hide who is talking to whom, the sizes of messages (beyond the fixed overhead), or when they are sent.

## 2. Primitives

| Name | What |
|---|---|
| X25519 | RFC 7748. A shared secret of all zeros (a low-order point) MUST be refused. |
| ML-KEM-768 | FIPS 203. Encapsulation key 1 184 bytes, ciphertext 1 088 bytes, shared secret 32 bytes. Key generation from two 32-byte seeds (`d`, `z`) as in FIPS 203. |
| HMAC-SHA256 | RFC 2104. |
| HKDF-SHA256 | RFC 5869, extract with the salt given, expand with the `info` given. |
| ChaCha20-Poly1305 | RFC 8439, 16-byte tag. |
| SHA-256 | FIPS 180-4. |

`tag(k, parts...)` is the **first 16 bytes** of HMAC-SHA256 with key `k` over the concatenation of `parts`. A tag MUST be compared in constant time.

`names(a, b)` is, for the two node names as UTF-8 strings, `u64le(len(a)) || a || u64le(len(b)) || b`. The lengths make two different pairs of names never give the same bytes.

All integers on the wire are **little endian**.

## 3. Identities

A peer has one long-term **identity** made of two key pairs, a classical one and a post-quantum one, from **96 secret bytes**:

| Bytes | Use |
|---|---|
| 0..32 | the X25519 static secret |
| 32..64 | the ML-KEM-768 seed `d` |
| 64..96 | the ML-KEM-768 seed `z` |

The **public identity** is **1 216 bytes**: the X25519 public key (32) followed by the ML-KEM-768 encapsulation key (1 184). Its **fingerprint** is SHA-256 of those 1 216 bytes.

Public identities are exchanged **out of band** (a configuration file, not the network being protected). A peer talks only to peers whose public identity it has been given, and **names a peer by a string** it chooses: a frame from a peer is attributed by that name. Two peers MUST NOT have the same name.

For a pair, `agreed` is the X25519 agreement of the two static keys (the same on both sides). An optional **pre-shared key** `psk` (32 bytes, all zeros when there is none) may be given for a pair out of band.

## 4. Frames

Three kinds, told by the first byte.

### 4.1 Data (kind 2)

```
 0       1        9        17       33
 +-------+--------+--------+--------+-----------------------------+
 | 0x02  | key id | number | htag   | ciphertext (len + 16)       |
 +-------+--------+--------+--------+-----------------------------+
   1       8        8        16
```

- `key id`: 8 bytes naming the key set (5.3).
- `number`: `u64le`, the message's place in the sender's chain, from 0.
- `header` = bytes `0..17` (kind, key id, number).
- `htag` = `tag(sender_header_key, header)`. It is checked **before** any message key is derived, so that a forged frame cannot make the receiver do work for a number far ahead.
- `ciphertext` = ChaCha20-Poly1305 of the message under the message key for `number`, **nonce all zeros**, associated data `header`. The nonce can be a constant because every message has a key of its own and a key is used once.

The fixed overhead is 1 + 8 + 8 + 16 + 16 = **49 bytes**; an empty message is exactly 49 bytes.

### 4.2 Hello (kind 1)

A hello carries an **offer** and, when the sender has received one, an **answer** to the peer's newest offer.

```
 0       1        9                                   2313
 +-------+--------+-----------------------------------+
 | 0x01  | number | offer (2 304 bytes)               |
 +-------+--------+-----------------------------------+
   1       8        1088 + 32 + 1184
 2313        2329     2330      [2330 .. 3418)       end-16   end
 +-----------+--------+---------+----------------------+--------+
 | answers   | flag   | answer  (only if present)       | htag   |
 +-----------+--------+---------+----------------------+--------+
   16          1        1 088 (or 0)                      16
```

- `number`: `u64le`. Every hello a peer makes has a number **higher than the last** it made, and a restarted peer MUST number above its earlier life (the reference starts from microseconds since 1970 when it has a clock; a device without one keeps a counter in flash). A receiver refuses a hello numbered **no higher than the highest it has taken** from that peer, **before doing any work** on it: that is what makes a recorded hello worthless to replay.
- `offer` (2 304 bytes) = `ct_id || once_x || once_ek`:
  - `ct_id` (1 088): an ML-KEM-768 encapsulation **to the receiver's identity** key; the secret inside is `s_id` (32 bytes).
  - `once_x` (32): a fresh one-time X25519 public key.
  - `once_ek` (1 184): a fresh one-time ML-KEM-768 encapsulation key.
- `answers` (16): the first 16 bytes of SHA-256 of **the peer's offer this hello answers** (the peer's newest offer the sender holds); 16 zero bytes when the sender holds none.
- `flag` (1): `1` when the sender **has the keys** for the peer's offer, made with the offer in this very hello; else `0`. 17 zero bytes (`answers` and `flag`) when there is no offer to answer.
- `answer` (1 088, present only when the sender still holds the secret inside it, so only while it has not yet moved to keys in use): an ML-KEM-768 encapsulation **to the peer's `once_ek`**; the secret inside is `s_ans` (32 bytes).
- `htag` = `tag(hello_key(sender, receiver), everything before it)`.

So a first hello is 1 + 8 + 2 304 + 17 + 16 = **2 346 bytes**, and one that carries an answer is **3 434 bytes**.

`hello_key(sender, receiver)` = HKDF-SHA256 extract with salt `"church-seal v2 hello"` over `agreed || psk`, expand with info `names(sender, receiver)` to 32 bytes. Only the two peers (who know `agreed`) can make or check it, and it is **directional**.

The **hash of an offer** is the first 16 bytes of SHA-256 of its 2 304 bytes.

### 4.3 Confirm (kind 3)

```
 0       1        9        25
 +-------+--------+--------+
 | 0x03  | key id | ctag   |
 +-------+--------+--------+
   1       8        16
```

`ctag = tag(sender_confirmation_key, kind || key id)`; the reverse direction uses a different key. It tells the other side "I have the keys named `key id`", so that it may start sealing under them. 25 bytes.

## 5. The handshake

Two peers, **A** and **B**, each have a current offer (made when the channel is created, and again after each handshake completes) with its one-time secrets `once_x`, `once_dk` and the secret `s_id` it encapsulated to the other's identity.

### 5.1 The flow

1. **A** has a message and no keys: it sends **hello 1** (its offer; nothing to answer yet) instead, and keeps the message to send again. The first frame of a session is therefore always lost to the handshake: the caller sends it again.
2. **B** checks the tag and the number, and **answers**: it encapsulates to A's `once_ek` (making `s_ans_B`) and sends **hello 2** with its own offer, `answers` = hash of A's offer, and the answer. B does not yet have keys: it needs A's answer to its offer.
3. **A** takes hello 2. It now has everything for keys (5.2) and its own answer to B's offer: it sends **hello 3** with `flag = 1` and its answer to B's offer. A keeps these keys pending for sending until it receives confirmation or opens data under them (5.3).
4. **B** takes hello 3, derives the same keys, and sends a **confirm** (4.3). Receiving a confirm, or any data frame under the keys that opens, tells a side the other has them.
5. The channel has **keys in use** when a data frame under them has **opened**. Only then is the offer's secret material discarded and a new offer made for the next handshake.

A hello that arrives for an offer the receiver no longer holds, a **late copy**, is taken (its number is recorded) and changes nothing.

### 5.2 Key derivation

When a side has the other's offer (`theirs`) and the other's answer to **its own** offer (`their_answer`), it derives (both sides compute the same, in the same order):

Let `i_am_first` = `me < node` (byte-wise comparison of the two names as UTF-8 strings); `first` and `second` are the names in that order. `pick(mine, theirs)` is `mine || theirs` when `i_am_first`, else `theirs || mine`.

The secrets:

- `s_id_mine`: the secret inside **my** offer's `ct_id` (I made it, encapsulating to the peer's identity).
- `s_id_theirs`: the secret I get by decapsulating **their** offer's `ct_id` with **my identity's ML-KEM key**.
- `s_ans_mine`: the secret inside **my answer** to their offer (to their `once_ek`).
- `s_ans_theirs`: the secret I get by decapsulating **their answer** with **my** one-time ML-KEM key.
- `dh_once`: X25519 of **my** `once_x` secret with **their** `once_x` public key (MUST be refused if all zeros).

```
ikm     = agreed
       || psk
       || pick(s_id_mine,  s_id_theirs)
       || dh_once
       || pick(s_ans_mine, s_ans_theirs)

exchanged = pick(my offer, their offer) || pick(my answer, their answer)

context = names(first, second)
       || pick(my fingerprint, their fingerprint)
       || SHA-256(exchanged)

prk = HKDF-Extract(salt = "church-seal v2", ikm)
key(label) = HKDF-Expand(prk, info = context || label, 32 bytes)
```

| Label (ASCII) | Gives |
|---|---|
| `first to second` | the first chain key of the direction from `first` to `second` |
| `second to first` | the first chain key of the other direction |
| `key id` | the first 8 bytes are the **key id** |
| `header first to second`, `header second to first` | directional data-header MAC keys |
| `confirm first to second`, `confirm second to first` | directional key-confirmation MAC keys |
| `resumption` | the symmetric root used only by resumption |

A side sends with the chain key of its own direction and receives with the other. The keys are bound to the **names, both identities, and every byte exchanged**, so a hello from another session or another pair cannot produce them.

### 5.3 Using keys

A side seals under a key set only when **the other is known to have it**: it said so (a hello's `flag`), or a frame under it came from it, or a confirm arrived. If a confirmation is lost during initial setup, retry the hello and return a rate-limited repeat confirmation. A v2 confirmation has no freshness and does not reset the silence timer. A side never sends one message under two key sets. A frame under **older** keys than those in use still opens, but never makes them the keys in use again. When new keys are proven, the keys they replace are kept **for receiving** until yet newer ones are proven (frames under them may still be on their way); nothing older is.

### 5.4 Time

`now_ms` is given to the channel on each call and is **monotonic milliseconds since any fixed start**. It is only ever subtracted from an earlier `now_ms` given to the same channel. It spaces the answers to frames that cannot be opened, counts the window of the hello budget (6.3), and dates keys. The one wall-clock reading is the **initial hello number** (4.2), which is internal.

## 6. The ratchet and the data path

### 6.1 Chains

Each direction has a chain `(key, next)` starting at `(first chain key, 0)`. For the message `n = next`:

```
message_key = HMAC-SHA256(key, "message")
key'        = HMAC-SHA256(key, "chain")     next' = next + 1
```

The old chain key is discarded: the key before cannot be worked out from the key after (forward secrecy within a session).

### 6.2 Receiving

For a data frame with number `n` under key set `K`: check `htag` first. If `n < next`: use the **kept** key for `n` if there is one (a message that was jumped over), else refuse (it was opened already, or is too old to have been kept). If `n - next > max_jump`: refuse and **start new keys** (a long gap is a lost peer or an attack; deriving that many keys would be work for the attacker). Otherwise step the chain to `n`, **keeping the message keys of the numbers jumped over** (at most `max_skipped`, the newest). Then decrypt; **the chain moves only if it opens**, so a frame with a good header and a forged body costs the receiver nothing it keeps.

Defaults: `max_skipped` 256, `max_jump` 65 536 (`Settings::exposed()` lowers the jump to 4 096). A directional chain carries at most 2^32 message numbers (0 through 2^32−1); at the limit, send control frames to establish fresh keys instead of using that chain. Hello counters cannot wrap; recovery from hello exhaustion needs a new trust context, not reuse of counter values.

### 6.3 Limits on unauthenticated work

- A frame for **unknown keys** MAY be answered with a hello (so a restarted peer is reached again). This costs a reply of about 3.4 kB to a few hundred bytes of input, so on an open endpoint it is **off** (`Settings::exposed()`): a forged source address could aim that reply at someone else. A peer that holds keys the other dropped then retries into silence; the sender notices by **sending and hearing nothing for `silent_rekey_ms`** and starts new keys itself.
- A hello costs key agreement (about 300 µs). Hellos are checked in this order, cheapest first: **a known name; the tag; the number against the highest taken**; only then is a **budget** of at most `max_hellos_per_window` per `hello_window_ms` (all peers together) spent, and over it a hello is refused unread **without being marked taken**, so the peer's next try is looked at. A flood of forged hellos therefore uses none of the budget and cannot lock a real peer out.

## 6A. Resumption (optional extension)

Off unless `Settings::resume` is on. It gives two peers that had keys **new** keys from a secret they both kept, in two frames of 49 and 65 bytes and the usual 25-byte confirm, instead of the 9 kB handshake: for devices that sleep and for restarts.

**The root.** Every set of keys made by the handshake also gets a 32-byte `root` = `key("resumption")` of the key schedule of 5.2. When keys are **proven** (a data frame under them opened) the peer keeps the roots of them and of any set made as recently (two peers that resume at once each prove a different one), at most 4, newest first, and discards every older root. The roots are **secret**: whoever holds one can resume as that peer, as whoever holds the identity can. They can be exported separately from hello counters (`export_sessions` and `export_state`) or committed together using `Channel::persist_checkpoint`. Keep roots in a protected store. `CSR2` binds root records to local and peer identities and their PSK; legacy `CSR1` is not imported. An invalid or incompatible root requires a fresh full handshake. Checksums diagnose corruption, not rollback. Restore only trusted current checkpoints.

```
 REQ  (A -> B)   0x04 | rid (8) | n (8, u64le) | nonce_a (16) | tag (16)                  49 bytes
 ACK  (B -> A)   0x05 | rid (8) | n (8) | nonce_a (16) | nonce_b (16) | tag (16)           65 bytes
 then            CONFIRM under the new keys (4.3), from A                         25 bytes
```

- `rid = HMAC-SHA256(root, "resume id")[..8]`: which root.
- `n` is a hello number of A's (it must be above every one B has taken from A, and B records it): a recorded REQ is refused before any key is made.
- `nonce_a` and `nonce_b` are 16 fresh CSPRNG bytes from A and B respectively. A requires its outstanding `rid`, `n` and `nonce_a` to match the authenticated ACK.
- `tag_key = HMAC-SHA256(root, "resume tag")`. The REQ tag is `tag(tag_key, REQ-bytes || names(A, B))`; the ACK tag is `tag(tag_key, ACK-bytes || names(B, A))` (names as in section 2, the sender first).

**Keys.** Both sides compute `prk = HKDF-Extract(salt "church-seal resume both nonces", ikm = root || n || nonce_a || nonce_b)` and, with the context `names(initiator, responder) || rid`, derive the same labelled outputs as 5.2, assigning directions by the sorted peer names. Initiator/responder order in the context is not sorted. B makes its keys when it answers; A when the ACK arrives (A then knows B has them: A may seal at once, and its CONFIRM tells B). The new keys are **not** in use until a data frame under them opens, as for any keys (5.3).

**A peer that cannot resume.** A sends a REQ when it has no keys and holds a root, instead of a hello. B, if it holds no root named by `rid`, answers with a hello (the full handshake) when it answers unknown keys, and says nothing otherwise (an exposed peer: a 3.4 kB answer to a 49-byte request is what it refuses to give). A that gets no ACK sends another REQ (a new `n`, and the next root if it holds several), and after `resume_attempts` (3) unanswered drops its roots and falls back to the hello.

**Forward secrecy.** The root of a resumed session is new, and the old root is discarded once the new keys are proven: a root stolen at one time does not open sessions resumed before it, and a copy of a root taken before a resumption cannot start another one after it (tested). What a stolen root does give is the **next** resumption (it can be the peer), exactly as a stolen identity can; and the resumed chains start fresh, but nothing here makes a resumption as strong as a full handshake against someone who has the root: the full handshake needs both ML-KEM secrets of the identity, a resumption needs only the root. Use it where that trade is wanted.

**Not claimed.** Like the rest of this document it has had no review. The REQ/ACK pair has no formal model; its replay protection (the hello numbers) and its key separation (HKDF with `n` and both nonces, the ordered roles and `rid` in the context) are the author's reasoning.

## 7. Test vectors

`crates/church-seal/tests/vectors.json`. Inputs:

- Identities from secrets where byte `i` is `base + i` (mod 256), with `base` = `0x00` for **alice** and `0x80` for **bob**. The file gives each secret, public identity and fingerprint.
- The random stream of each peer is **SplitMix64**: state starts at the seed (alice 1, bob 2), each draw does `state += 0x9E3779B97F4A7C15`, then `z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9`, `z = (z ^ (z >> 27)) * 0x94D049BB133111EB`, output `z ^ (z >> 31)`. `fill_bytes` takes 8 bytes (little endian) from each draw in turn, the last chunk cut. The **order in which the reference draws** from it (ML-KEM encapsulation randomness, the one-time X25519 secret, the one-time ML-KEM key generation) is part of what the vectors pin: an implementation that wants to reproduce the **offer** bytes must draw in the same order; one that only wants to **check** a session can ignore the offers and use the bytes in the file as given.
- Hello numbers start from 0 for both (the first hello is number 1).
- Node names `alice` and `bob`.

The session, in order: alice's hello 1 (2 346 bytes), bob's hello 2 (3 434), alice's hello 3 (3 434), bob's confirm (25), then data frames both ways ("hello bob" 58 bytes, "hello alice" 60, "again" 54, and the empty message 49).

**How to use them without reproducing the handshake**: take the secrets, the public identities and the frames from the file; check that the sizes and layouts in section 4 hold; check each `htag` and `ctag` once you hold the header key; and check that a data frame opens to the plaintext in its label. The handshake checks are done by running both sides.

The reference's own tests also **compute the data-frame fields a second way** from a real session's keys (`tests/`: the header tag, the message key, the chain step and the AEAD), so the formulas of section 6 are checked against the code and not only described.

## 8. What an implementation MUST do

1. Refuse an all-zero X25519 agreement, anywhere it is computed.
2. Compare every tag in constant time, and check a tag before doing work that depends on the frame.
3. Refuse a hello numbered no higher than the highest taken from that peer, before any key agreement, and never answer a recorded hello more than once per `hello_again_ms`.
4. Seal under a key set only when the peer is known to have it.
5. Move the receiving chain **only** for a frame that decrypts.
6. Zeroize secrets when they are no longer needed: one-time secrets once the keys they led to are in use, chain keys when stepped, message keys after use.
7. Use a **cryptographically secure** random source for the one-time keys and the encapsulation randomness. A predictable source breaks the keys (the seeded stream of section 7 is for vectors only).

## 9. Reasoning, and what is not claimed

**Why a hybrid.** The session keys are an HKDF over the X25519 agreement of the static keys, the ML-KEM secret to the static identity, an ephemeral X25519 agreement, and the ML-KEM secrets of both answers. Breaking the session keys needs all of the classical and the post-quantum secrets of a kind: a quantum computer that breaks X25519 still faces ML-KEM, and a flaw found in ML-KEM still faces X25519.

**Post-quantum authentication, and what is not.** The hello tag (4.2) comes from the X25519 agreement of the static keys and the pre-shared key, so against someone who can break X25519 (and so recover a peer's static X25519 secret) the tag is **forged easily**: a forged hello is accepted and answered, and costs the receiver key agreement. That is a denial-of-service exposure, bounded by the budget of 6.3, and a pre-shared key (which is not quantum-exposed) removes it. It is **not** an authentication break: the session keys (5.2) also need the ML-KEM secret of the peer's identity (the secret in the peer's `ct_id` is only known to someone who can decapsulate it, and the answer to the peer's offer is made to the peer's identity key too), which the attacker does not have, so it never gets working keys and nothing it seals opens (tested: `someone_with_the_classical_secret_of_a_peer_forges_hellos_but_never_gets_working_keys`). A post-quantum tag for the hello would need a secret both sides already share, which is what a pre-shared key is; deriving one from a KEM would cost a round trip, and the key schedule already provides the authentication.

**Authentication** comes from the static identities: only a holder of the peer's **two** secret keys can decapsulate `ct_id` (so only it can derive `s_id`), and only the pair can make a hello tag (it needs `agreed`). Possession is also provable alone: `PublicIdentity::challenge` and `Identity::prove` give a challenge only the holder of both secrets can answer.

**Pinned-peer threat model.** Assume an active adversary controls the transport, can recover X25519 secrets and forge Ed25519 signatures, but cannot compromise endpoints, replace out-of-band pins, break ML-KEM-768, or defeat HKDF/HMAC/AEAD. The full-handshake design is intended to prevent impersonation of **either** pinned peer at session-key confirmation under these assumptions. Ed25519 is not part of Seal; an outer transport's identity is not a substitute for the Seal pin. Without a secret PSK the adversary can still forge hello tags, consume the handshake budget, and cause denial of service. An accepted hello or `is_ready` is not an identity-authentication event. This is a security claim to review, not a proof established by vectors or tests.

**Resumption is different.** A resumed session confirms possession of a retained symmetric root, not fresh possession of either ML-KEM identity key. A stolen current root can permit resumed impersonation; fresh nonces do not repair that compromise. A stale but valid checkpoint can also revive revoked state unless the deployment supplies trusted freshness. Use full handshakes only where fresh identity authentication is required.

**Transport integration.** For a reliable ordered connection, create a fresh `Channel`, pin the peer out of band, disable resumption, send a hello with `rekey_at`, then drive `open_authenticated` on both ends. Send all replies before application data. Authorize only after a `FullHandshake` event for the expected fingerprint, and still enforce application grants independently. Bound frame lengths before allocating, use a handshake deadline, and discard the channel on disconnect or failure. No fallback to outer-transport identity. `open_authenticated` adds reciprocal confirmations using the existing frame format; the original `open` behavior is unchanged.

**Not claimed.**

- **No audit.** Nothing here has been reviewed by a cryptographer. ML-KEM comes from the `ml-kem` crate, which describes itself as unaudited. Treat the design as a proposal.
- **No formal proof** (no Tamarin or ProVerif model). The reasoning above is informal.
- **The first message of a session is lost** to the handshake and sent again; a caller that cannot resend should not use it that way.
- **No anonymity**: node names, sizes and timing are visible. Hello frames are large and recognisable.
- **Denial of service** is bounded (section 6.3), not prevented: an attacker who can **drop** frames can stop a session; one who holds a peer's hello key can spend its budget.
- **Identity compromise.** A stolen identity secret lets the thief be that peer from then on, and read what it recorded **if** it also has the session's one-time secrets (it does not, after the keys are in use: that is the forward secrecy). There is no revocation beyond not trusting the identity any more.
- **Replay of data** is refused by the chain (a number is used once) and by the hello numbers; a **replay across restarts** of a peer that did not keep its highest taken hello number is possible for one hello (the reference stores `hellos_seen_from` and gives it back with `remember_hellos_from`).

**Independent review checklist.** Review the handshake and resumption state machines against the security claims in this section, including state after restart or failed persistence. Check implementation conformance against the wire specification and `crates/church-seal/tests/vectors.json`. Record scope, revision, assumptions, findings, and unresolved questions before describing any part as independently reviewed. The vectors are conformance checks, not evidence of cryptographic security.

See the [verification plan](church-seal-v3.md) for alternative AKEs and required independent evidence.

## 10. Compatibility

Peers must use the same wire and key schedule. The development format uses directional authentication keys and both resumption nonces; it is incompatible with 0.8.0. Upgrade peers together and establish fresh sessions. There is no wire negotiation or fallback. The existing `church-seal v2` strings are literal labels, not a version advertised by the handshake.
