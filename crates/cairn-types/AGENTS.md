# cairn-types

The shared domain types, the typed error tree, and the **trait spine** every other crate is written
against. Depends on **no engine** — the protocol/control layers consume only these traits, so
freezing this crate freezes the seams. `#![forbid(unsafe_code)]`.

## Layout (`src/`)
- `traits.rs` — the spine: the **9 traits** `MetadataStore`, `BlobStore`, `ReconcileOracle`,
  `Authenticator`, `AuthorizationEngine`, `Crypto`, `Clock`, `PublicUrl`, `ReplicationSink`. The
  doc comments here are the contracts (e.g. the durable-commit sequence, fail-closed crypto, the
  `submit`-is-the-only-write rule). `MetadataStore::read_probe` is the uncached, constant-row
  readiness seam: every backend exercises a real read-pool connection without enumerating metadata.
  Read the trait doc before changing a method.
  - **`BlobStore` read seam (footgun removed).** There is ONE reader,
    `open_raw(path, range, cipher: BlobCipher, compression, expected_logical_len)`, plus a DEK-free presence probe
    `probe(path) -> BlobProbe`. `BlobCipher` (`blob.rs`, `KnownPlaintext | LegacyV2(DEK) |
    AuthenticatedV3(DEK)`) makes the caller NAME both the cipher and the metadata-backed CRNB
    version. The old default `open` let a caller forget the key and stream ciphertext; the later
    DEK-only seam let a mutable on-disk version byte select the legacy parser. Neither choice is
    representable now: plaintext, legacy v2, and authenticated v3 are distinct declarations, and
    the file must match exactly. `BlobCipher`'s `Debug` is hand-written to redact every key.
    The write seam (`stage`/`stage_part`/`assemble`) consumes a move-only
    `StorageCreationPermit` from exact Writer admission and retains the actual I/O lease. It also
    takes an optional DEK because every encrypted write emits current v3; `PartRef.cipher` carries
    the persisted version declaration when assembly reads an already-staged part.
- `storage.rs` — protocol-2 file-free plans, exact admission/publication validation, move-only
  creation permits and leased cleanup claims; protocol 3's `ObjectMetadataRecord` (the versioned
  per-object record) and `INLINE_TRAILER_MAGIC` (`CRNI`) live here too. `storage/io.rs` owns
  backend-operation leases, node-lock retention and unforgeable quiescence proofs. Cloned plans
  carry metadata only; they never grant a second creation permit.
- `error.rs` — the typed error tree: per-subsystem errors (`BlobError`, `MetaError`, `AuthError`,
  `CryptoError`, `ReplicationError`, `BodyError`, `ConfigError`) **fold into the canonical `Error`**
  via the `From` impls at the bottom. `Error` is the wire-mappable enum the single translator maps
  totally to S3 XML / control JSON (ARCH 25). `AuthError::PolicyUnavailable` is deliberately an
  opaque internal error, not `AccessDenied`: it means valid credentials reached a policy
  read/integrity fault, and callers must stop rather than substitute policy absence.
- `meta.rs` — the largest module: `Mutation` (the write enum), `ListQuery`/`ListPage`, `OutboxEntry`,
  `WebhookEntry`, OIDC config/identity/login/session DTOs (`SetOidcConfig`, `RewrapOidcSecret`,
  `FinishOidcLogin`, `DeleteOidcSession`, `RevokeOidcSessions` and the `oidc_*` shared reads), and
  the metadata DTOs/rollups returned by `MetadataStore`. `MultipartSession`
  carries the multipart SSE intent pinned at initiate (`sse_requested`, `encrypt_parts`,
  `sse_kms_requested`/`sse_kms_key_id`/`sse_bucket_key_enabled`) and `PartRecord.part_dek` the
  per-part DEK label (ARCH 27), plus initial tags and explicit Object Lock intent consumed by the
  writer at completion. `InitialObjectState` carries the corresponding atomic PUT/Copy inputs;
  `GovernanceBypass` is a trusted authorization result and deliberately has no default. Import
  history has its own
  `ImportJobListQuery`/`ImportJobPage`: every backend enforces the 1,000-row ceiling and the
  `(created_at, id)` keyset cursor.
- `id.rs` — validated newtypes: `BucketName`, `ObjectKey`, `StoragePath`, `VersionId`, `UploadId`,
  `UserId`, `InvalidName`. Validation is S3 wire-correctness, **not** path safety — keys never become
  filesystem paths (that lives in `cairn-blob`).
- `sse.rs` — the persisted `sse_descriptor` (`SseDescriptor`/`SseMode`) and the shared DEK/cipher
  helpers: the ONE definition of the envelope layout and metadata-backed CRNB version selection,
  shared by `cairn-protocol`, `cairn-server`'s re-wrap worker, and `cairn-replication`. An absent
  object format marker or unprefixed multipart `part_dek` is the explicit legacy-v2 signal; current
  writes stamp v3, and unknown explicit versions fail closed. `SseDescriptor.extra`
  (`#[serde(flatten)]`) is load-bearing: it stops an older node's read-modify-write from erasing a
  field a newer node wrote.
- `auth.rs` / `authz.rs` / `object.rs` / `bucket.rs` / `blob.rs` / `crypto.rs` / `notification.rs` /
  `replication.rs` / `time.rs` — the per-domain DTOs; `lib.rs` re-exports the most-used items.
  `AuthMethod::OidcConsole` distinguishes OIDC console sessions from local Bearer/SigV4 credentials;
  OIDC config/client-secret DTOs keep sealed `Vec<u8>` opaque and never derive a secret-revealing
  `Debug`.
  SSE additions live here too: `blob.rs` `PartRef.cipher` (the staged part's DEK plus expected CRNB
  version), `authz.rs` the `Get`/`PutBucketEncryption` `Action`s.
- `testing/` — **canonical in-memory doubles** behind `feature = "testing"`: `InMemoryMetadataStore`,
  `InMemoryBlobStore`, `StubCrypto`, `TestClock`, `FakeReplicationSink`, `FixedAuthenticator`,
  `AllowAll`/`DenyAll`. Every other crate enables this as a dev-dependency to unit-test without
  disk or SQLite. `testing/storage.rs` preserves production journal semantics;
  `PublicationFixture` initializes one explicit generation and admits original mutations without
  rewriting rows/paths, implicit recovery or retries. Multipart fixtures capture their plan before
  the original reserve/claim; physical fixtures obtain real admission before staging.

## Notes
- **This is the (+1) site of the 4(+1)-site mutation rule.** A new `Mutation` variant (or a new
  shared read on a trait) MUST be handled in `InMemoryMetadataStore` here, **and** in both
  `cairn-meta/src/apply.rs` and `cairn-meta-async/src/apply.rs`. The in-memory double must stay
  behaviorally faithful — downstream tests trust it as the reference engine.
- **Shared submission (PERF-16).** `MetadataStore::submit_shared(Arc<Mutation>)` has a default
  compatibility fallback that clones and delegates to `submit`, while production stores and the
  in-memory double override it to apply the borrowed mutation directly. Keep the in-memory
  `submit_impl(&Mutation)` reference path and its owned/shared counters in lockstep; do not add a
  full-mutation clone back onto the overlay fold path.
- Multipart terminal outcomes are typed and writer-owned: Complete claims `active -> completing`
  under a fresh persisted `MultipartClaimToken`, Abort removes only `active`, a failed completer
  releases only its exact token, and final completion accepts only that same token. The in-memory
  double must preserve those won/lost outcomes exactly; never turn Abort back into an unconditional
  acknowledgement. Its acknowledgement-loss hooks exist for deterministic downstream cancellation
  tests and must apply the mutation before hanging/failing.
- Physical publication is typed and Writer-owned. `AdmitStorageWrite` joins multipart reserve/
  claim with exact ownership admission; `PublishStorageWrite` preserves the original mutation and
  requires its current, uncancelled admitted plan. Bare physical object/part/completion writes are
  rejected. A stale or absent owner returns `StoragePublicationNotApplied`. The double must commit
  the same reference/side-state/intent/cleanup changes atomically as both SQL backends, including
  rollback when a late part of publication fails.
- Acknowledgement-loss hooks must commit the admitted operation before hanging/failing.
  `ResolveObjectWrite` and `ResolveMultipartPartWrite` retain exact FIFO row/path identity checks
  across sentinel and same-number-part replacement. Their misses do not authorize deletion:
  protocol-2 resolution requires actual I/O quiescence, and reclamation requires exact leased
  cleanup followed by durable absence and matching settlement.
- Lifecycle deletion is typed too: `DeleteMarker`/`Deleted` mean the writer changed metadata, while
  `DeleteNotApplied` means the target was absent, the immutable `expected_row_id`,
  `expected_updated_at`, or sole-marker guard lost a race, or a conditional marker no longer names
  the current version. Listing summaries carry that internal row identity with serde skipped, so it
  never becomes S3/control response data. Protocol DELETE keeps unconditional semantics;
  maintenance must count only writer-confirmed changes.
- Object Lock policy is writer-owned too. Every double/backend must strictly read persisted
  bucket/version lock state inside the mutation, reject protected replacement or retention
  weakening, replace initial tags and lock state atomically with the object and outbox, and preserve
  immutable enablement/versioning. Do not move those decisions back to a caller-side read.
- **Keep it engine-free.** NEVER add a dependency on a concrete `cairn-meta`/`cairn-blob`/
  `cairn-crypto`/etc. crate — the dependency arrow points the other way. Only `serde`/`thiserror`/
  `bytes`/`uuid`/`zeroize`-class leaf deps belong here; the `testing` doubles' extras (`md-5`,
  `hex`, `futures-util`) are gated behind the feature.
- Async traits use `#[async_trait]` to stay object-safe (`dyn`-compatible); zero-copy of object
  *bytes* is a `BlobReadHandle` hint, not part of the futures. Don't make a trait non-dyn-safe.
- `Crypto::open` returns `Zeroizing<Vec<u8>>` — secrets zeroize at the source. A wrong/missing key or
  tampered envelope is a hard `CryptoError`, never plaintext (fail-closed). `CryptoError::UnknownKeyId`
  (the key id is simply not on the ring — a rotation window) is deliberately DISTINCT from
  `Decrypt` (tampering): callers classify the first as transient and the second as permanent, and
  conflating them lets one rotation pass stamp whole buckets terminally failed.
- `secret.rs` owns cross-crate plaintext secrets. Use `SecretString` and the non-`Copy`
  `SecretKey32`; both redact `Debug` and zeroize on drop. Plaintext access must go through the
  explicitly named `expose_secret` method. Do not reintroduce owned `[u8; 32]` DEKs or ordinary
  `String` fields for long-lived credentials.
- `notification.rs` stores webhook signing keys as authenticated `WebhookSecret::Sealed`
  envelopes. `LegacyPlaintext(SecretString)` is deserialize-only compatibility state for the
  mandatory pre-bind migration; control-plane writes must never create or preserve it. Opening
  either representation yields one `Zeroizing<Vec<u8>>`.
- `RequesterClass::OwnerOrAdmin(UserId)` deliberately retains identity alongside privilege.
  Resource-policy named-principal Denies need the id even though this class has a baseline allow;
  do not replace it with an identity-less marker.
- `ClientSource` is deliberately tri-state: `Direct`, `Forwarded`, or `Unavailable`. Preserve the
  provenance variant through `RequestView`, `S3Request`, and `RequestContext`; a trusted proxy with
  unusable forwarding metadata must not be collapsed to its own socket address.
- Spec: trait spine + metadata model in `docs/metadata.md` (11–12); error model in
  `docs/security-errors.md` (25). See the root `../../AGENTS.md` for the gate and workspace-wide rules.

Multipart sessions persist nullable `replica_intent` (source identity, response headers and expected
whole-object checksums). Decode it strictly and preserve it through claim/release/restart recovery;
ordinary and legacy uploads have no replica capability.

- `ObjectVersionRow.internal_sha256` is an internal nullable plaintext digest (serde-skipped);
  `StagedBlob.internal_sha256` is mandatory for new objects. The in-memory blob double computes
  the same SHA-256 at stage/assembly. Neither field changes ETag or S3 checksum negotiation.

`BlobStore::open_raw_guarded` adds caller-owned `ReadBufferLease` retention to the same read seam.
The default retains it with the returned stream; any backend that starts blocking/background I/O
must override it and clone the lease into that work until actual completion, including cancellation.

`BlobStore::read_memory_bound` is a required synchronous, I/O-free backend method. It reports
`ReadMemoryBound { buffer_bytes, max_frame_bytes }` from trusted compression/encryption/length
metadata. Replication uses it before admission; every double/wrapper must report or delegate its
own actual read behavior. Prepared blocking-task results must retain their lease while owning
buffers, even if the awaiting caller has already been cancelled.

Protocol-2 storage state matches schema v36 and v37 across the double, SQLite, libSQL, Turso and
shard routing. Cleanup survives bucket/session deletion, excludes live references and outstanding
intents, and retains multipart quota until every linked alias is durably reclaimed. A newly
attached quota owner invalidates the alias's old claim/lease for immediate retry; an unchanged
owner preserves its claim. Cancellation
closes child-lease admission; only a drained ownership set creates a quiescence proof. Coverage
remains incomplete and startup retains full scans; neither the traits nor test helpers enable
Phase 3D recovery.

`PrepareStorageRestore` is an exclusive staged-image Writer operation. It requires
a fresh generation, atomically clears coverage identity/completion and cleanup claims, and
preserves old intent generations, authoritative references, cleanup debts and multipart charges.
Fan it out to every physical shard. It neither marks coverage complete nor enables journal
recovery. Restore clears release authorization and preserves a copied baseline HOLD and run id.

Schema v38 adds a global legacy-accounting HOLD with exact generation/run authorization. The
baseline first holds every physical shard; ordinary startup refuses any held shard before recovery.
The four legacy release helpers enforce HOLD internally, and shard routing checks every state
before its first release dispatch. Native exact cleanup remains valid; new storage admission does
not. Bounded classification records durable exact debt before deletion. Authorization checks all
intent/path/cleanup rows and all native quota debts with unconditional EXISTS; claimed or protected
work still blocks it. Only a completed blob proof authorizes bounded legacy release while HOLD
remains set. Completion requires all reservations and cleanup charges gone, while live part charges
remain intact. A generation change clears authorization; restore also clears coverage and claims.
Both preserve HOLD. Full startup scans and flat protocol-2 writes remain mandatory.
`storage_baseline_states`, pending work, exact path owners, and authority pages are uncached safety
reads. Authority pages cover every historical object row and live part, including orphan-parent
errors. Path-owner reads fan out across all shards and retain deleted bucket/upload attribution;
only genuinely ownerless staging paths use the stable `cairn-storage-orphans` route.
