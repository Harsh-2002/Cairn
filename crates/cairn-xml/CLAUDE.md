# cairn-xml

The S3-compatible XML request/response codec (quick-xml) — the single place Cairn translates its
domain types to and from the XML wire shapes S3 clients expect. Pure: depends only on `cairn-types`
(no engine); consumed only by `cairn-protocol`.

## Layout (`src/`)
- `lib.rs` — the response **generators**: listings (`list_objects_v2`/`_v1`/`list_object_versions`),
  multipart results, `error_document`, `delete_result`, tagging, versioning, object-lock/retention/
  legal-hold, `get_object_attributes`, copy results, `access_control_policy`,
  `bucket_location`, `server_side_encryption_configuration`
  (GetBucketEncryption). Also the **AWS-STS** docs (own `STS_NAMESPACE`): `get_session_token_response`/
  `assume_role_response` (shared `sts_credentials` block) + `sts_error_document`. Plus the
  `new_doc`/`finish`/`leaf`/`etag_leaf` writer helpers.
- `parse.rs` — the request **parsers**: complete-multipart, delete, tagging (+ `validate_tags`),
  versioning, retention, legal-hold, object-lock-configuration, CORS, ACL,
  `parse_public_access_block_configuration`, `parse_ownership_controls`,
  `parse_server_side_encryption_configuration` (PutBucketEncryption → `ServerSideEncryptionRule`).
  `CorsRule` and `ServerSideEncryptionRule` are defined here.
- `timefmt.rs` — hand-rolled ISO-8601 UTC formatter/parser (`format_iso8601`/`parse_iso8601`); no
  `chrono`/`time`.
- `tests.rs` — the unit suite (`#[path]`-included from `lib.rs`).
- `fuzz/` — a **detached** cargo-fuzz workspace (its own `Cargo.toml`/lock, nightly toolchain, not in
  the cargo workspace); the `request_parsers` target feeds arbitrary bytes through every parser.

## Notes
- **Total parsing is the contract.** Every malformed body — bad UTF-8, unbalanced/unclosed tags,
  missing fields, or a syntactically invalid numeric representation — MUST fold to
  `Error::MalformedXml`; parsers **never** panic. A well-formed value outside a documented semantic
  bound returns its typed client error instead: bucket default-retention zero/over-limit periods
  are `InvalidArgument`. Keep the protocol layer's error translator total.
- **Object Lock has no disable document.** `parse_object_lock_configuration` accepts only an
  explicit `<ObjectLockEnabled>Enabled</ObjectLockEnabled>` value. Missing, empty, or alternate
  values are malformed; never map them to `enabled=false`, because bucket enablement is immutable.
- quick-xml 0.41 emits entity/character references as `Event::GeneralRef`; `drive` resolves only
  numeric references and XML's five predefined entities, and rejects unknown/custom entities.
  The unit suite also pins the dependency's large-attribute and namespace-declaration DoS guards
  (RUSTSEC-2026-0194/-0195).
- Parsers drive quick-xml through the `Sax`/`drive` helper, **not** `read_event` directly: quick-xml
  treats a body that hits EOF with elements still open as a *clean* EOF, so `drive` tracks element
  depth and rejects an unbalanced body, an empty document, multiple roots, DOCTYPE, and processing
  instructions. New parsers MUST go through `drive`. PAB and ownership controls use exact,
  structural event-driven matching (never substring scans), and versioning accepts only explicit
  `Enabled`/`Suspended` values.
- `drive` **coalesces** consecutive `Text`/`CData` into one `Sax::Text` per contiguous run — quick-xml
  splits character data around CDATA boundaries, and emitting chunks separately corrupted keys/ETags
  and split CORS origins (audit #24). Don't reintroduce per-chunk text events.
- Generators return owned `String`s (UTF-8, no BOM, each prefixed with `<?xml … ?>`); buffer is
  in-memory so writes are infallible. All character data is escaped via quick-xml — never hand-format
  XML text. ETags render **quoted** (the one quoting point S3 requires); `StorageClass::ColdTier`
  renders as the S3 token `GLACIER`.
- **`encoding-type=url` is all-or-nothing.** Every listing writer takes `encoding:
  Option<EncodingType>`; when it is `Some`, the writer emits `<EncodingType>url</EncodingType>`
  **and** percent-encodes the key-derived fields (`Key`, `Prefix` incl. `CommonPrefixes`,
  `Delimiter`, `Marker`/`KeyMarker`, `NextMarker`/`NextKeyMarker`, `StartAfter`) via `leaf_enc`.
  Never emit the echo without encoding or vice versa: botocore only URL-decodes a response that
  echoes the element, so a mismatched half silently corrupts keys. Opaque values (continuation
  tokens, version ids, upload ids) are NOT encoded — a client echoes them back verbatim.

## Pointers
- Spec: `docs/s3-api.md` (ARCH 13, plus 21.4 for the request-lifecycle XML). See the root
  `../../CLAUDE.md` for the gate.
