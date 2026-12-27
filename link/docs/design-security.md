# Link security in the Go core: design note

Status: design of link#19 (spec side: link#18), written 2026-12-28. The code follows this note step by step; where the code differs, the note is changed in the same commit. Models: the C core (runtime-cpp, docs/security.md) and the Kotlin core (runtime-kotlin, docs/security.md), both written from the same spec; this note is written again from spec.md sections 3.4, 3.7, 8 and 10, not translated.

**An independent review is needed before a product relies on any of this** (spec.md section 10, first paragraph). Nothing here has had one, and nothing in this repository is called secure. What is Link's own and needs the review first: the prologue, the SEALED packet, the replay window, the plain packets of the handshake, and the glue of the state machine below.

## 1. Rules of this work

- Link writes no cryptography. X25519, ChaCha20-Poly1305, SHA-256, HMAC-SHA-256, the random source, the constant-time compare and the wipe are called through the interface `core.Crypto` that the application supplies. The packages `wire` and `core` import no crypto package, not even in a test. The core holds the Noise state machine and Link's framing of spec.md section 10, nothing else.
- A provider in its own package, `link/crypto`, is the only code that names the standard library's `crypto/ecdh`, `crypto/sha256`, `crypto/hmac`, `crypto/subtle`, `crypto/rand` and `golang.org/x/crypto/chacha20poly1305`. It does not import `core` (a Go interface is satisfied by shape), so a test of `core` can use it.
- Off by default. A `Config` without `Security` is an off side: every byte, counter and event is as before this work, and every existing test stays as it is, with the 1,476 passing vector cases.
- Never plain by accident. A required side never sends or accepts a plain SETUP, message, PING or CLOSE (spec.md 3.7). A fault of the crypto interface refuses the handshake or loses the session; nothing falls back, and `core.New` refuses a configuration that cannot protect (no crypto interface, no key lookup).
- Keys: the application supplies them (`Security.Keys`); Link stores none and logs none. The 32-byte pre-shared key is read into a local array when it is mixed in and wiped at once. Go cannot promise that no copy of a secret is left (the garbage collector and the stack are not under the program's control); the wipes below are best effort and the doc comments say so.

## 2. Files

| Part | Where |
|---|---|
| The interface and the configuration | `core/secure.go` (`Crypto`, `Security`, `KeyLookup`) |
| Noise: symmetric state, HKDF, the four messages and Split | `core/noise_sym.go`, `core/noise_hs.go` (unexported) |
| Link's framing: prologue, state, replay window | `core/sec_prologue.go`, `core/sec_state.go`, `core/sec_replay.go` |
| The handshake: start, SECURE messages, refusals | `core/sec_start.go`, `core/sec_deliver.go`, `core/sec_refuse.go` |
| SEALED packets: sealing, opening, the plain rule | `core/sec_seal.go`, `core/sec_open.go` |
| Hooks in the old files | `hello.go`, `hellorx.go`, `session.go`, `rx.go`, `tx.go`, `control.go`, `receiver.go`, `rxstate.go`, `sender.go`, `besend.go`, `counter.go`, `events.go`, `types.go`, `status.go` |
| Provider | `crypto/` (package `crypto`) |
| Test hook for the vector step `send_counter` | `internal/sechook` (importable only inside this module) |

## 3. The interface

`core.Crypto` has: `KeyPair(priv, pub *[32]byte) error` (the only place where randomness enters), `DH(out, priv, pub *[32]byte) (ok bool, err error)` (ok false: the library rejected the point), `SHA256(out *[32]byte, a, b []byte) error` and `HMAC(out *[32]byte, key, a, b []byte) error` (two input parts, so `h || data` needs no copy; any key length; the output may alias an input), `Seal(dst []byte, key *[32]byte, nonce *[12]byte, aad, plain []byte) ([]byte, error)` and `Open(dst []byte, key *[32]byte, nonce *[12]byte, aad, sealed []byte) (plain []byte, ok bool, err error)` (ChaCha20-Poly1305; the shape of `cipher.AEAD`; ok false: the tag failed), `Equal(a, b []byte) bool` (constant time) and `Wipe(b []byte)`. A non-nil error is a fault that is neither a failed tag nor a rejected point (section 8). HKDF is built by the core from HMAC (RFC 5869, as Noise section 4.3 uses it). The core checks for the all-zero X25519 result itself, with `Equal`, because libraries differ (spec.md 10.3).

## 4. Configuration

`Config.Security *Security`: `Crypto`, `KeyID uint8` (the key_id of this side's own handshakes) and `Keys KeyLookup` (`func(keyID uint8, key *[32]byte) bool`: fills the array and says whether the key exists). A non-nil `Security` makes the side required; nothing else turns it on. The program layer passes it on (section 12); the vector keys `security=required key_id=N keys=ID:KEY,...` map to it in the runner. `core.New` copies the struct and refuses a nil `Crypto` or `Keys` with `ErrInvalidArgument`.

## 5. Where the handshake sits

HELLO is untouched except bit 1 (SECURE) of the capabilities byte, set at a required side; bytes 1 and 10 to 17 are built by one function for every HELLO of a nonce, and the same function gives the own half of the prologue. The peer's half is the raw bytes of the HELLO that took the side to ESTABLISHED, kept at that moment. When the state becomes ESTABLISHED (`establish`), a required side runs `secEstablished` instead of `queueSetup`:

1. the peer's SECURE bit is 0: SECURITY_DIFFERS once (a hint, nothing else changes);
2. unit floor: min(usable size, peer max_packet) below 41: do not start, secure_refused, SECURITY_REFUSED(TOO_LARGE); the answer to the peer's SECURE message is TOO_LARGE;
3. role: the larger my_nonce is the Noise initiator;
4. initiator only: `Keys(key_id)`: none: do not start, UNKNOWN_ID. Then the key pair is asked for once, message 1 is built once and queued on channel 0 as opcode 3 with ACKREQ (seq 0). The responder queues nothing. A fault while building message 1: do not start, UNSUPPORTED.

SECURE messages use the ordinary channel 0 paths (admission with the 64-byte limit, final ACK, retransmission, BUSY resend, the 9-send rule); the bytes of a message are the payload of the channel 0 buffer, so a resend is the same bytes. Opcode 3 is delivered to `secDeliver`, which runs the checks of spec.md 10.3 in order and returns the final status:

- not started: the status that was reported (TOO_LARGE, UNKNOWN_ID or UNSUPPORTED); secure_refused or keyed: UNSUPPORTED, nothing processed (a keyed side only gets here with a sealed one: a plain one is stopped by the PLAIN rule);
- responder, first SECURE message: fewer than 2 bytes MALFORMED; suite not 1 UNSUPPORTED; no key UNKNOWN_ID; not 50 bytes MALFORMED; the Noise read, the X25519 rejection or the all-zero result AUTH. Then it builds message 2 (key pair, DH, zero check, tag, Split) before it answers OK, queues message 2, and is keyed. A fault in this work: UNSUPPORTED and a refusal;
- initiator, only after message 1 was taken: the same, and suite and key_id must be those of message 1; otherwise UNSUPPORTED (initiator before message 1: not expected, no refusal).

The SETUP (seq 1) is queued by `trySetup` when the side is keyed and its own SECURE message has final ACK OK, whichever comes last; a side with secure_refused queues none. A refusal (the five statuses, given or received, the unit floor, the own key, a fault) sets secure_refused, wipes every key, reports SECURITY_REFUSED once and leaves setup_timeout running (spec.md 8.6). An unexpected SECURE message is answered UNSUPPORTED and is no refusal. PING is refused with NOT_OPEN at a required side until it is keyed.

## 6. SEALED packets

Send (`poll`, when a packet is taken): the packet is built as today and classified. Plain: HELLO, SECURE messages (all fragments), the ACKs of channel 0 of a SECURE message (a note per channel 0 receiver, kept in `rxState`: the last finished message was a SECURE message that arrived plain; and a progress ACK while the channel 0 slot holds a SECURE message). Every other packet is sealed at a keyed side: control `30`, the counter, ciphertext, tag. A required side that is not keyed sends no other packet: it is dropped at that point and nothing leaves. The counter is used up at FFFFFFFF: the session is lost with the cause SECURITY inside the call and no packet is taken; a failing `Seal` does the same.

The packet size of a message that travels sealed is the usable size minus 21 (cut size); the size kept for the MTU rule stays the size of the outer packet, so a usable size below 41 loses the session with the cause MTU, with or without a message in flight (spec.md 4.2).

Receive (`unit`): type 3 at an off side stays BAD_TYPE before the CRC. At a required side it passes steps 1 to 4 of 3.5 and `sealedRx` runs the nine checks of 3.7 in order: flag bit, state, not keyed (NO_KEYS), shorter than 24 (TRUNCATED), replay, tag (AUTH), mark, inner type, the inner packet from step 5 on, in a scratch buffer the core owns (the caller's input is never written). Plain DATA and ACK packets in ESTABLISHED and OPEN meet the PLAIN rule (3.7 table) before sections 5.1 and 6.3.

CLOSE: sealed when keyed. A local close keeps the send key until the CLOSE is taken, then wipes it; a required side that is not keyed sends no CLOSE.

## 7. State per link

`secState`, one value in `Core`, with no allocation after `New` but the scratch buffers: the configuration pointer, the flags (required, started, taken, keyed, refused, reported twice, ownAcked, setupQueued), the status of a side that did not start, the two raw HELLO halves (9 bytes each), the send key and counter, the receive key, the replay window (highest counter and a 64-bit map), and the Noise state during the handshake (h, ck, k, n, e, re). The session-lost procedure wipes and clears all of it, through `Crypto.Wipe`.

## 8. Errors and events

Status AUTH (8) joins the ACK statuses; events SECURITY_REFUSED (13, Arg the status) and SECURITY_DIFFERS (14); the cause SECURITY (7); the counters PLAIN, NO_KEYS, REPLAY and AUTH (39 in all; an off side counts none). A SECURE message answered AUTH is counted in AUTH. A fault of the interface: the responder answers UNSUPPORTED and refuses; the initiator building message 1 does not start (UNSUPPORTED); on message 2 it answers UNSUPPORTED; a failed seal loses the session (SECURITY); a failed open that is not a failed tag is dropped as AUTH and not marked. Nothing is sent plain because of a fault.

## 9. Key lookup

`Keys` is called by the initiator for its own key_id and by the responder for the key_id of message 1, only while a handshake runs; the copy is wiped after MixKeyAndHash. It must not call into the link.

## 10. Vector runner

`internal/vec` learns the link keys `security`, `key_id`, `keys`; the steps `ephemeral` (a queue of private keys behind a wrapper of the provider: the public value is X25519 of the base point through the interface; an empty queue fails the case) and `send_counter` (through `internal/sechook`: a package that only code of this module can import, so a product cannot set a counter); the events, the cause and the counters above. No case is skipped for security.

## 11. Test plan

1. Primitives through the interface against RFC 7748 (5.2 and 6.1), RFC 8439 (2.8.2), FIPS 180 SHA-256, RFC 4231 (cases 1, 2, 3, 6) and RFC 5869 (case 3 for the Noise HKDF, cases 1 and 2 for extract and expand from HMAC), the values copied from the Mbed TLS test data (named in each test).
2. The Noise object alone against `testdata/vectors/noise` (the cacophony entry, copied by `tools/sync-vectors.sh` with its sha256 and README): messages 1 and 2 byte for byte, the handshake hash, the four transport messages.
3. The vector runner on both files: 196 and 2 cases, none skipped.
4. Negative tests over the memory pair of `core` (two cores and a wire the test can change): wrong key, unknown key id, every byte of each HELLO and each SECURE message changed, replayed, reordered and changed SEALED packets, the all-zero and the rejected X25519 result at each side, a provider that fails at each step, downgrade, the unit floor, required against off in both roles; each also checks that nothing leaves plain but HELLO, SECURE and ACKs of channel 0. A fuzz target for the SEALED receive path, 30 s.
5. Program layer, interop and MQTT: section 12.

## 12. The program layer

`link.Config.Security` (the same three fields) for `Connect` and `Use`; a link that is asked to protect and cannot is not started and returns the error. Events `EventSecurityRefused` (with the status) and `EventSecurityDiffers`, and the lost cause `LostSecurity`, as Go values. The peer takes `--key HEX64`, `--key-id N` and `--wrong-key`, prints `event SECURITY_REFUSED STATUS`, `event SECURITY_DIFFERS 0` and `event LOST 7` and exits 2 as interop.md section 10 says. The MQTT test runs a protected session through the test broker and looks at every PUBLISH payload its hook sees.
