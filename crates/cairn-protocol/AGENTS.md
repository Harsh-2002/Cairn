# cairn-protocol

The S3 protocol layer: request dispatch, the 7 request lifecycles (ARCH 21.1–21.7), the streaming
chunked-upload decoder, and the total `Error`→S3-XML translator. Handlers reach the storage stack
ONLY through the `cairn-types` trait spine (`Arc<dyn MetadataStore/BlobStore/AuthorizationEngine/
Clock/Crypto>`) — never a concrete engine.

## Layout (`src/`)
- `service.rs` — **the entire S3 surface** (~6k lines, one `impl S3Service`): `dispatch` →
  `bucket_op`/`object_op` → per-operation handlers (PUT/GET/HEAD/DELETE, ranges, conditionals,
  multipart, copy, listing, every subresource incl. `?encryption`), plus the free-function helpers
  below the impl. The central `authorize` and all SSE seal/open live here: `resolve_object_encryption`
  (explicit header > bucket default > transparent `AtRest` > plaintext) mints the object DEK across
  `SseMode {SseS3, AtRest, Kms}`; `open_sse_cipher`/`seal_part_cipher`/`open_part_cipher` carry the
  persisted CRNB version declaration together with each read key.
- `put_timing.rs` — bounded one-in-32 ordinary PUT handler-stage wall samples;
  each selected request covers admission, blob, publication and post-commit waits
  with fixed labels and interrupted-stage reporting. The server's existing metrics
  task drains these samples; this is diagnostic timing, not a change to durability.
- `overlay.rs` — `Overlay`: the bounded acknowledged-write overlay keyed by (bucket, key), its
  per-key stripes and its FIFO fold task. An ordinary PUT inserts its row before the ACK; GET/HEAD
  read the overlay before the index, and mutations and listings drain it first. Waiters use a watch
  notification (no polling), an empty overlay fast-paths without cloning the key, the fold task is
  retained so `shutdown()` can drain and join it before the final checkpoint. Publish the fast-path
  count under the same write lock as every map mutation, before separate fold-failure bookkeeping.
  The cached row identity compares the bucket's immutable `incarnation_id` (schema v48; legacy plans without the
  field keep the conservative owner+creation-time fallback). Fold items store an `Arc<Mutation>` and
  submit through `MetadataStore::submit_shared` on success and retry, so the publication mutation is
  never deep-cloned by the fold path (PERF-16).
- `keyprovider.rs` — the SSE-KMS `KeyProvider` trait + `LocalRingProvider` (v1). Maps a KMS key id
  to DEK-sealing crypto and gates writes via the `CAIRN_KMS_KEY_IDS` allow-list. **Label-only**: every
  DEK is sealed under the same node master ring regardless of key id — the id is a label, not
  cryptographic isolation (removing an id does not lock existing objects). Shaped so a real external
  provider (AWS KMS/Vault) can slot in later without touching the S3 surface.
- `chunked.rs` — the SigV4 streaming `aws-chunked` decoder (`ChunkDecoder`, `ChunkVerifier`,
  `decode_stream`). The single highest-risk ingest component (F-5); fuzzed via the `chunked_decoder`
  target under `fuzz/`, proptested in `mod fuzz_props`. Rejects trailing bytes, missing trailer
  terminators, malformed trailer lines, and raw framing above `max_payload * 2 + 64 KiB`.
- `error_map.rs` — `map`/`error_response`: `Error`→(`StatusCode`, S3 code, XML). **Exhaustive
  match, no wildcard arm** — every variant maps explicitly.
- `request.rs` — library-neutral `S3Request`/`S3Response`/`S3Body` (no hyper here; `cairn-server`
  adapts hyper to these, tests build them directly). `httpdate.rs` — RFC 1123 date parse/format.

## Invariants & rules
- **Authorize centrally, before the handler.** `bucket_op`/`object_op` map the request to an
  `Action`, then call `authorize` BEFORE dispatching to the operation. New operations route through
  `bucket_action`/`object_action`; do not add a handler that skips this chokepoint.
- Preserve `S3Request.source`'s typed direct/forwarded/unavailable provenance unchanged when
  assembling `RequestContext`; `aws:SourceIp` must never infer an address inside this crate.
- **An unrecognized subresource MUST NOT fall through to a data-plane handler.** A `PUT object?acl`
  must never overwrite the object body — `unhandled_{object,bucket}_subresource` gates this and
  returns `NotImplemented`. Add new `?subresource` arms *above* those guards (the `?encryption`
  Get/Put/Delete arms sit above the bucket guard, exactly like `cors`).
- **Durability ordering is the contract** (ARCH 8/21.1): obtain a bounded recovery slot,
  plan every fresh filename and arm `StorageWriteGuard`, await durable Writer admission for
  multipart, then stage → fsync file → rename → fsync directories → verify hashes → publish.
  Ordinary writes are fenced at their single publication savepoint instead of admitted before
  staging, and an unconditional one acknowledges after the file barrier. Admission
  publishes no object. Only its typed receipt becomes a move-only creation permit.
- `storage_write.rs` owns the runtime-neutral `StorageWriteRuntime` and guard. Parts and Complete
  capture exact target/generation/path ownership before their first admission await; PUT/Copy
  capture theirs before the publication savepoint.
  `PublishStorageWrite` validates the admitted plan and atomically installs authoritative metadata,
  retires intent and enqueues superseded/temporary/spool cleanup. Disarm only on acknowledged
  publication. Cancellation, validation failures and ambiguous acknowledgements enqueue the same
  recovery record; do not delete directly. Recovery waits for actual backend I/O quiescence,
  resolves through the Writer, then uses exact cleanup claims. Import and replica ingest share
  these ordinary service paths. Absence of an injected storage runtime refuses writes.
- **The Writer is the final Object Lock authority.** PUT/Copy pass validated tags + explicit lock
  intent in the object commit mutation; capture their creation timestamp after staging so upload
  duration cannot shorten a bucket default, and let the Writer resolve/revalidate lock state in the
  same savepoint as the version and outbox. Copy never carries source retention/legal hold.
  Multipart pins tags/explicit intent at initiate but resolves a default at Complete; every
  post-claim lock failure queues exact recovery of the assembly and claim. Permanent deletes and
  sentinel replacements pass `GovernanceBypass::{Denied,Authorized}` and consume it only inside the
  Writer—no protocol pre-read decides protection. A present malformed/disabled lock configuration
  fails closed; only the specialized `PUT ?object-lock` mutation may repair it.
- Abort and Complete have one Writer-owned terminal winner. Complete's admission atomically
  claims `active -> completing` under its fresh token and records the assembled-object plan;
  final publication rechecks that token and the exact intent. Abort removes only `active` and
  records exact part/reservation cleanup debt in its savepoint; an admitted unfinished part stays
  protected until its backend quiesces. Failed Complete recovery conditionally restores `active`
  under its own token and enqueues its unreferenced paths, preserving retryability. A stale
  recovery cannot release a newer completer or delete its bytes. No terminal handler recursively
  deletes a session directory or releases quota before durable physical cleanup.
- **Crypto fails closed** across every SSE seam. `open_sse_cipher`/`open_part_cipher` return an error
  on a bad/missing key, tampered envelope, unknown format marker, or blob/metadata version mismatch
  — never plaintext. New object descriptors stamp CRNB v3; new multipart part envelopes use the
  `crnb3:` prefix. Only an absent object marker or unprefixed legacy part envelope selects v2.
  SSE-S3, transparent `AtRest`, and SSE-KMS are all **label-only** (one master ring seals every DEK,
  so open is symmetric on `self.crypto`); a KMS key id gates writes via the allow-list but is not
  isolation. Part-level multipart seals a per-part DEK *before* `stage_part` (no fallible step after
  staging) and `complete_multipart` opens every part key before claiming the session (a bad key
  leaves the upload retryable). Mandatory-SSE buckets refuse a plaintext client PUT — transparent
  `AtRest` satisfies the data goal but NOT the client contract, so it is force-upgraded to
  advertised SSE-S3. The stored bucket `encryption` aspect is decoded strictly (unknown fields,
  unknown algorithm, or incompatible combinations are `Internal` corruption on every read/default/
  required path), and a malformed stored object SSE descriptor fails closed on GET/HEAD/Copy too.
- **Replication intent fails closed.** A failed replication-config read or malformed stored XML
  must not become an empty outbox. PUT/copy/Complete and marker deletes propagate errors before
  commit; preserve exact-path cleanup and release completion ownership. Bulk delete shares one
  resolution across marker entries while keeping named-version deletes independent.
- **Session credentials never short-circuit.** In `authorize`, `is_session` principals are always
  `AuthenticatedMember` — they get no owner/admin bypass (least-privilege STS, ARCH 14).
- **Owner/admin privilege retains the user id.** Ordinary privileged principals map to
  `OwnerOrAdmin(user_id)`, not an identity-less class, so bucket-policy `Principal` and
  `NotPrincipal` explicit Denies can still name them (ARCH 15.3).
- **Corrupt security configs fail closed** (ARCH 15.3/15.5): an unparseable BPA/policy/ACL doc
  raises `Internal`, never silently opens access.
- **Copy / UploadPartCopy authorize the SOURCE read** against the *source* bucket's policy/ACL
  (audit #1, critical) — owning only the destination must not let you exfiltrate another tenant.
- **The `x-amz-meta-cairn-replica` marker is replication-action-gated** (audit #16): an exact
  marker-bearing body PUT or non-versioned DELETE authorizes as `ReplicateObject` or
  `ReplicateDelete`, and only that successful central authorization classifies it as an inbound
  `Replica` (skips the outbox, preserves source version id). A normal `PutObject`/`DeleteObject`
  grant with a forged marker is denied; a dedicated Member replication credential is supported.
  Multipart initiation pins authenticated `replica_intent`; every later session operation reads
  that immutable capability before authorization. Mirror dispatch precedence so an appended
  uploadId cannot reclassify tagging/ACL reads. Complete preserves source identity and skips
  outbox enqueue, while destination encryption/ownership/Object Lock remain enforced. A marked
  multipart GET/DELETE whose session lookup confirms absence may authorize ReplicateObject only
  to return NoSuchUpload; do not re-read or dispatch after that authorization. Ordinary sessions,
  other methods and higher-precedence subresources cannot gain replication cleanup authority.
- **5xx messages are generalized** (audit #28): `error_response` logs the real cause but returns an
  opaque `InternalError` body; client 4xx keep their descriptive S3 message.
- **Version-scoped authz** (audit #33): a `?versionId` request passes that `VersionId` to
  `authorize` so `s3:ExistingObjectTag`/object-ACL conditions evaluate against the named version.

## Contract / how it fits
- Depends on `cairn-auth`/`cairn-authz` (policy), `cairn-xml` (codec), `cairn-replication`/
  `cairn-lifecycle` (filters). Holds no SQL and no filesystem syscalls — those are `cairn-meta`/
  `cairn-blob`. Stays runtime-agnostic: `with_storage_write_runtime` injects the committed
  generation, node lifetime, bounded async admission and synchronous recovery enqueue. The
  replication wake remains an injected callback. No hook exposes Tokio handles or detached tasks.
- All writes go through `meta.submit(Mutation::…)`; never open an ad-hoc write path. A new mutation
  obeys the 4(+1)-site rule (see the root `../../AGENTS.md`).

## Notes
- The request head is `Sync`; the body is passed *separately* to `handle` so it can borrow across
  awaits — only body-consuming ops (object PUT, `?delete`, `complete-multipart`, config PUTs) take
  it. `streaming_body` de-frames SigV4-streaming bodies; a signed sentinel without `chunk_signing`
  context on the principal is `SignatureDoesNotMatch`. Declared streaming size validation checks
  `x-amz-decoded-content-length` against the object ceiling and raw `Content-Length` against the
  framing bound, while the decoder enforces the decoded payload ceiling (PR-10).
- CORS preflight (`OPTIONS`) is evaluated against stored CORS rules *before* auth — browsers send
  it credential-less (ARCH 18.2). A missing bucket and an existing unauthorized/no-rule bucket both
  return `AccessDenied` (403), and a missing `CopyObject` source bucket does the same, so the
  pre-auth paths do not reveal bucket existence (PR-11).
- `S3Body::ZeroCopy` always carries the portable `stream` too; non-fast paths (TLS, musl, the
  default build) serve byte-identical output. Don't assume the sendfile path engaged.
- **`DeleteObjects` runs its keys bounded-concurrent** (`buffered`), not serially, so the single
  group-committing writer batches the independent per-key mutations into far fewer fsync barriers.
  Each key keeps its own authorize + Object-Lock check + delete-marker/replication logic, and results
  stay in request order. `authorize` loads the object ACL + tags **only** when a bucket/identity
  policy or an enabled ACL can consult them — a default-bucket GET/HEAD/DELETE skips those reads.
- Tests: `tests/protocol_core.rs` (end-to-end against the real SQLite + filesystem backends);
  decoder bench `benches/decode.rs`. service.rs has no inline `#[test]`s.
- Spec: `docs/s3-api.md` (13, 16–19, 21; decoder = 21.7); auth `docs/auth.md` (14–15); errors
  `docs/security-errors.md` (25). See the root `../../AGENTS.md` for the gate and conventions.

- PUT, copy, and multipart completion persist the staged internal plaintext SHA-256 with the
  object row. Imports and replicas share these paths. Do not surface it as an unsolicited S3 checksum.
- **Per-object TTL** (`object_ttl.rs`) is off unless the bucket's `ObjectTtl` aspect is enabled.
  `X-Amz-Meta-Object-Expires` is consumed into `ObjectVersionRow.expire_at` on PUT/COPY/MPU and
  synthesized on reads; a non-opted-in bucket keeps it as ordinary user metadata. GET/HEAD hide an
  expired version and listings filter with `ListQuery.visible_at`; the lifecycle scanner's
  `run_ttl_once` reclaims it. TTL and Object Lock are mutually exclusive per object at the writer.
