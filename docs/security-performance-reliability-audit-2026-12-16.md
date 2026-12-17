# Cairn security, performance, reliability, and concurrency audit — 2026-12-16

**Target:** `64e96ac93a9ef23f1bb703540dfc79119e401520` (`main`, clean working tree)
**Repository:** `/home/dev/Cairn` — 18 Rust crates, embedded React console, installer, workflows
**Audit date:** 2026-12-16
**Status:** Local audit report; no GitHub issues filed (AUDIT.md §6 requires operator approval before filing, and unpatched security findings should use private reporting). Post-audit remediation implemented on 2026-12-17 — see §15.

## 1. Executive summary

This was a from-scratch, full-repository review with independent verification, not a re-publication of prior audit claims. Seven domain reviewers worked in parallel on `opencode-go/deepseek-v4.1-flash#max`; seven fresh verifier sessions then independently re-checked every candidate against `64e96ac`. The verifiers rejected or corrected several claims and raised the confidence of the remaining set.

**Result: 63 confirmed security, durability, concurrency, protocol, runtime, and console findings (14 High, 8 Medium-High, 19 Medium, 22 Low/Low-Medium), plus 18 confirmed performance findings (2 High, 3 Medium-High, 8 Medium, 3 Low-Medium, 2 Low).** No Critical finding was established (no unauthenticated code execution or full-store takeover). Two findings were additionally reproduced with failing tests in a disposable copy of the repository; the rest are source-verified with exact paths and trigger sequences, and their verification limits are stated below.

The most serious clusters are:

- **Authorization and crypto boundaries:** import-source metadata can spoof reserved `cairn-replica*` control headers (High); authorization and handler reads can disagree across a concurrent overwrite (High); combined bucket subresources can authorize one action while dispatching another; `BlockPublicAcls` is not enforced; a removed highest master-key id is accepted at startup; policy condition evaluation has fail-open cases.
- **Durability and lost-write races:** sidecar rebuild can lose acknowledged overwrites; rebuild drops Object Lock state on the production SQLite backends; rejected uploads can resurrect after a crash; overlay-fast acknowledgement races delete-bucket and quota changes; sidecar rebuild lacks bucket-incarnation binding; overlay cancellation/retry/drain races; sharded per-user quotas are unenforced; rewrapped secrets can be overwritten by stale control RMW.
- **Runtime/data-loss paths:** failed imports exhaust retry budgets and are silently skipped; import job state transitions are non-CAS; lifecycle delete-marker replication and legacy replication routing fail open or misroute.
- **Console/deployment:** PermissionBuilder silently drops `Condition`/`Sid` and widens access; cross-bucket stale dialogs and in-flight uploads can target the wrong bucket; security headers block media/PDF previews; the Kubernetes guide contains an invalid environment variable.
- **Performance:** delimiter listing is quadratic; every ordinary PUT still does two uncached quota reads; shared blocking-pool metadata reads can starve blob I/O; configured notifications add synchronous FULL writer commits; several missing indexes and prepared-statement gaps; docs overstate the writer ceiling and blocking-pool separation.

### Finding count

| Area | Confirmed | High | Medium-High | Medium | Low/Low-Medium |
|---|---:|---:|---:|---:|---:|
| Security & authorization (SEC-01–10) | 10 | 2 | 1 | 4 | 3 |
| Storage, durability & metadata concurrency (STO-01–20) | 20 | 9 | 4 | 4 | 3 |
| Protocol/API edge cases (PR-01–12) | 12 | 0 | 1 | 3 | 8 |
| Runtime reliability (RUN-01–09) | 9 | 2 | 0 | 4 | 3 |
| Console & deployment (CON-01–12) | 12 | 1 | 2 | 4 | 5 |
| **Total security/reliability/concurrency** | **63** | **14** | **8** | **19** | **22** |
| Performance findings (PERF-01–18) | 18 | 2 | 3 | 8 | 5 |

The `Low/Low-Medium` column combines the Low, Medium-Low, and Low-Medium labels used in the individual entries. `PERF-08` is High on notification/Copy/Complete-configured paths and Medium-High overall; it is counted as High for configured paths in the performance list.

### Verification status legend

- **R — runtime-reproduced:** a failing test was executed against the current source in a disposable copy (see §10).
- **S — source-verified:** exact current source path and trigger sequence were independently confirmed by a fresh verifier; no execution was performed.
- All findings in the confirmed sections are at least `S`. `R` is additionally set on **STO-02** and **PR-04**.
- Findings that could not be confirmed, require measurement, or require a product/contract decision are in §9. Refuted candidate claims are listed in §11.

## 2. Scope and method

- **Scope:** all 18 crates (`cairn-auth`, `cairn-authz`, `cairn-crypto`, `cairn-net`, `cairn-xml`, `cairn-types`, `cairn-meta`, `cairn-meta-async`, `cairn-blob`, `cairn-reflink`, `cairn-protocol`, `cairn-server`, `cairn-control`, `cairn-web`, `cairn-replication`, `cairn-lifecycle`, `cairn-webhook`, `cairn-import`), the React console (`web/src`), `install.sh`, `Dockerfile`, release/CI workflows, and relevant specification/threat-model docs. Total audited source is roughly 131k Rust source lines and 21k console lines.
- **Method:** source-first review; no production data, live services, external targets, or shared infrastructure were touched. Reviewers were told to verify current source from scratch and not rely on prior ground-truth claims as proof.
- **Review waves:** seven finders ran in parallel; seven fresh verifiers independently re-checked each domain's candidates, including callers, locks, transaction boundaries, feature gates, and documented accepted behavior. The parent then re-read the decisive source and reconciled duplicates and corrected severities.
- **Execution:** two targeted tests were added only to a disposable `/var/tmp` copy (not the repository) and run with the host Rust 1.97.1 toolchain; both failed as predicted by the findings. The repository verification gate was not run as a whole for this audit; the existing CI state and prior test results are not re-claimed here.
- **Limits:** this is a source-based audit with two runtime reproductions, not a live penetration test, fuzzing campaign, power-loss injection, browser/device QA, or exhaustive formal proof. libSQL/Turso runtime behavior, `fast-io`/io_uring paths, every test file, and all external deployment shapes were not dynamically exercised. The `AUDIT.md` history notes a prior automated pentest; this report does not replace it.

## 3. Security & authorization findings

### SEC-01 — Bucket subresource authorize/dispatch order mismatch — Medium-High (S)

**Where:** `crates/cairn-protocol/src/service.rs:6053-6096` (`bucket_action`) vs `crates/cairn-protocol/src/service.rs:388-529` (`bucket_op` dispatch); central authorize at `:388-407`; handlers `:4327-4447`.

`bucket_action` classifies `?encryption` last for PUT/GET (after ACL, policy, lifecycle, replication, BPA, ownership, object-lock), while `bucket_op` dispatches `?encryption` before all of those arms. A request with two recognized query selectors, such as `PUT /b?acl&encryption`, is authorized as `PutBucketAcl` and then executes `put_bucket_encryption`; similarly `GET ?acl&encryption` returns encryption config and `DELETE ?policy&encryption` clears it. A principal holding only a sibling bucket-config permission (for example `s3:PutBucketAcl`, `s3:GetBucketAcl`, `s3:PutBucketLifecycleConfiguration`, or `s3:PutBucketPolicy`) can therefore read, replace, or clear the bucket's default encryption settings without the encryption action. The mandatory-encryption `required:true` flag is preserved; the affected value is the default algorithm/KMS label.

**Verification:** independently confirmed by two verifiers; source-level proof. The action names are `s3:GetEncryptionConfiguration`/`s3:PutEncryptionConfiguration`.
**Fix/test:** classify and dispatch from one ordered selector table or reject conflicting operation subresources; add a parity matrix test for every selector combination and assert 403 for a principal lacking the actual dispatch action. No `CONTRACT.md` conflict.

### SEC-02 — Import source metadata can spoof reserved `cairn-replica*` headers — High if source untrusted; Medium if trusted (S)

**Where:** `crates/cairn-import/src/source.rs:319-328`; `crates/cairn-server/src/import_dest.rs:50-68,91-113`; `crates/cairn-protocol/src/service.rs:6212-6219,571,649,975-994,1146-1147,1183-1197`; metadata stripping at `:7636-7647`.

`HttpS3Source::get_object` copies every source `x-amz-meta-*` header into `user_metadata` after stripping only the prefix. `LocalDestWriter::put_object` replays every metadata pair as an `x-amz-meta-*` header on an administrator-principal `S3Request`. Reserved keys are filtered only from stored user metadata, after `put_object` has already consumed `x-amz-meta-cairn-replica`, `x-amz-meta-cairn-replica-acl`, and `x-amz-meta-cairn-replica-version-id`. A malicious import source can therefore make an imported object be classified as an inbound replica, suppress its outbound replication, pin an attacker-chosen version id (and overwrite an existing unlockable version if known), and inject an arbitrary ACL in ACL-enabled buckets.

**Preconditions/corrections:** ACL injection requires `BucketOwnerPreferred`/`ObjectWriter`; default `BucketOwnerEnforced` drops ACLs. Version pinning, `Replica` status, and outbox suppression apply generally to versioned buckets.
**Verification:** source-verified by independent security verifier; existing docs explicitly treat the import source as potentially malicious.
**Fix/test:** filter case-insensitively all `cairn-replica*` keys in source and destination import paths (defense in depth), or use an internal trusted import write path that cannot forge control headers. Test fake source with reserved headers into ACL-enabled and ACL-disabled buckets.

### SEC-03 — Authorization/read TOCTOU on current object state — High (S)

**Where:** `crates/cairn-protocol/src/service.rs:5518-5662` (`authorize`, row at `:5577-5600`, tags `:5626-5633`, decision `:5658-5662`), `:588-653` (`object_op`), `:5771-5811` (`resolve_read_target`), GET/HEAD `:1360-1366,:1478-1482`, copy `:3288-3311`, multipart copy `:2311-2334`, delete `:1561-1616,:1656-1707`.

`authorize` resolves the current object's ACL/tags and returns only `Result<()>`, not the authorized row identity. The handler then re-resolves the current version (overlay or SQLite) and reads/mutates whatever is current at that later point. A concurrent overwrite can therefore change an object from public/taggable to private after authorization but before GET/HEAD/Copy/UploadPartCopy/single DeleteObject/ACL/tag mutation resolves the target; the request can read, copy, hide, or mutate the new private version using the old authorization state. The production `DeleteObjects` path is protected by its per-key overlay stripe taken before authorization; the listed single-request paths are not. Copy also mixes overlay-aware authorization with overlay-blind source resolution.

**Verification:** source-verified by independent security verifier; no runtime test.
**Fix/test:** carry the exact row/version snapshot used for authorization into the handler; re-check row identity or use expected-version/row-id preconditions at the Writer; re-evaluate authorization against the exact resolved snapshot before serving/acting. Preserve authorize-before-existence-oracle ordering for copy sources. Deterministic test: block after ACL read, overwrite key with private object, release, assert denial/stale-version handling and no private bytes served.

### SEC-04 — `BlockPublicAcls` is inert; BPA write-time enforcement absent — Medium (S)

**Where:** `crates/cairn-authz/src/lib.rs:99-144` (`block_public_acls` computed but never read; `ignore_public_acls` is the only ACL suppression); write paths `crates/cairn-protocol/src/service.rs:4257-4319,4486-4507,4561-4582,981-994`; management `crates/cairn-control/src/service.rs:1744-1784`.

No write path rejects a public ACL when `block_public_acls=true`, and no write path rejects a public policy when `block_public_policy=true`. With ACL-enabled ownership and `BlockPublicAcls=true, IgnorePublicAcls=false`, a member with `PutObject`/`PutObjectAcl`/`PutBucketAcl` can set a public ACL and anonymous requests succeed. Public bucket policies are stored and only suppressed at read time for anonymous callers.
**Fix/test:** reject public ACL grants at bucket/object ACL and canned-ACL writes when `block_public_acls` is set; reject public policy writes when `block_public_policy` is set (not `restrict_public_buckets` alone). Add S3 and control-API tests asserting 403/BlockPublicAccess and failed anonymous access.

### SEC-05 — Master-key retirement gate accepts removing a previously highest key id — Medium (availability, no remote actor; S)

**Where:** `crates/cairn-server/src/stack.rs:217-231` (`retire_gate_unsafe_ids` only filters removed ids `< active`), `:237-283` (`validate_key_gate_reads`), `:297-325` (`preflight_key_state`); config validation `crates/cairn-server/src/config.rs:1204-1224`; test enshrining current behavior `stack.rs:1319-1320`.

If a node runs with ring `[1,2,3]` active 3 and restarts with `[1,2]` active 2, id 3 is not flagged because it is greater than the new active id. Startup binds listeners with data/secrets still sealed under the missing id 3; all such secrets and object DEKs fail closed and become unreadable until key 3 is restored. This contradicts `docs/security-errors.md:121-129`'s promise that removing an id before all streams move is fatal.
**Fix/test:** a removed id is safe only when `min_done > id` (completed rewrap under a strictly higher active id), not merely `id < active`. Add preflight tests for removed id 3 with `min_done=0` and `min_done=3`.

### SEC-06 — Policy condition evaluation fail-open (`Null` unknown key; multi-value negated Numeric/Date) — Medium (S)

**Where:** `crates/cairn-authz/src/condition.rs:29-46,51-59,132-169`; rules `:1-4`, `docs/auth.md:105`, `cairn-authz/AGENTS.md:29-32`.

`Null: true` on an unknown condition key matches because `eval_null` treats `KeyValue::Unknown` as absent. Multiple values in `NumericNotEquals`/`DateNotEquals` use any-pair semantics rather than none-of semantics, so an actual value equal to one forbidden value can match via another listed value. Both can make Allow statements broader than intended (policy-authority dependent; typical policies are unaffected).
**Fix/test:** `Null` must fail on `KeyValue::Unknown`; negated numeric/date operators must be the complement of equality across all expected values. Keep malformed numeric/date literals fail-closed by validating literals before inversion. Add condition unit tests for unknown key `Null`, known absent key, and `["10","20"]` against actual 10/20.

### SEC-07 — Inline ACL/Object Lock/tag headers bypass dedicated actions — Medium on ACL/Object Lock buckets (S)

**Where:** `crates/cairn-protocol/src/service.rs:1946-1949,2008-2014,3253-3255,3355-3360,4864-4923,6180-6241`.

`PutObject`, `CopyObject`, and `CreateMultipartUpload` authorize only `PutObject`, yet consume `x-amz-acl` (ACL-enabled ownership), inline `x-amz-object-lock-*` retention/legal-hold headers, and `x-amz-tagging`. Dedicated `PutObjectAcl`, `PutObjectRetention`, `PutObjectLegalHold`, and `PutObjectTagging` actions are classified only for their subresource requests. A member with only `PutObject` can therefore store a public ACL (on ACL-enabled ownership), commit a protected Object Lock version, or attach tags without the dedicated action. Normal multipart and Copy do not consume client ACL headers; the ACL path is `PutObject` canned ACL.
**Fix/test:** if AWS-compatible action separation is intended, authorize the extra actions before staging when those headers are present (and preserve/attach the authorization result for multipart completion); add permission-matrix tests. This is a product/parity decision; source bypass is confirmed.

### SEC-08 — `NotPrincipal` Allow not suppressed by BPA for authenticated members — Low (S)

**Where:** `crates/cairn-authz/src/lib.rs:287-295`, `:360-384`.
A bucket-policy `NotPrincipal` Allow is not suppressed by `block_public_policy`/`restrict_public_buckets` for an authenticated member (only anonymous suppression is tested), even though `Principal:"*"` is suppressed. Existing tests cover only the anonymous case; relying on BPA to block an existing `NotPrincipal` Allow leaves a gap.
**Fix/test:** classify `NotPrincipal` public policies in the same BPA suppression path for authenticated requesters; add member vs anonymous tests.

### SEC-09 — SigV4 canonicalization uses raw first `Host` even when authority is ambiguous — Low (S)

**Where:** `crates/cairn-server/src/adapter.rs:1015-1062`; SigV4 parsing uses the raw first Host; protocol N2 `verify-protocol`.
`request_authority` rejects duplicate/conflicting Host/`:authority`, but SigV4 canonicalization uses the raw first Host header. Direct deployment gives no privilege gain to a valid signer; impact requires a proxy that disagrees about authority interpretation. Documented §27.1 fail-closed wording is stronger than implementation.
**Fix/test:** use one canonical resolved host value everywhere; reject empty/mismatch before signing; add duplicate/conflicting Host/authority tests.

### SEC-10 — Corrupt encryption config treated as off/not-required — Low (S)

**Where:** `crates/cairn-protocol/src/service.rs` encryption readers; `docs/security-errors.md`; verifier security N4.
Corrupt stored `Encryption` config is read as absent/off (and `get_bucket_encryption` can 404; rewriting can lose `required`), rather than failing closed. It requires corrupt/tampered metadata and is defense-in-depth, not a remote boundary bypass. Code comments explicitly document lenient reading; it is a hardening/spec decision rather than a confirmed remote exploit.
**Fix/test:** decide fail-closed for malformed stored encryption JSON and add corruption tests.

## 4. Storage, durability, and metadata concurrency findings

### STO-01 — Sidecar metadata uses pre-staging timestamps and UUIDv4 row ids; rebuild can lose an acknowledged overwrite — High (S)

**Where:** `crates/cairn-protocol/src/service.rs:850,980,1005-1031,1064,1129,1178-1179` (PUT); copy `:3252,3430,3455-3481,3502-3503,3560-3561`; complete `:2611,2744,2795,2838-2839,2959-2960`; `crates/cairn-server/src/sidecar_rebuild.rs:98-106,131-149,212-230,380-421`; `crates/cairn-types/src/storage.rs:626-629`.

The durable sidecar/trailer record is created from `ObjectMetadataSeed` before staging: `created_at`/`updated_at` are `intent_validation_now`, while the live row uses `self.clock.now()` after the file barrier. `row_id` is generated with `Uuid::new_v4()` (`service.rs:980`, `:2611`, `:3430`), contradicting the rebuild comments that row ids are time-ordered UUIDv7. The rebuild compares records by `(updated_at, row_id)` to decide which generation supersedes which. Two same-key writes can therefore leave the later-committed/acknowledged generation with an older sidecar timestamp and a random lower id; after an index tail loss, rebuild skips the newer acknowledged file, keeps the older row, and startup reconciliation deletes the newer acknowledged object/sidecar. Versioned rebuild also sorts by preflight-allocated `version_id`, which can make the wrong version current.
**Verification:** source-verified by both storage and metadata verifiers.
**Fix/test:** write final commit metadata (commit-time timestamps, resolved TTL/lock fields) into the durable record after staging validation, and use a time-ordered durable identity or explicit per-key generation. Add a test that advances the clock between preflight and staging completion and asserts rebuild chooses the later-committed row.

### STO-02 — Sidecar rebuild drops Object Lock on SQLite/libSQL/Turso — High (R)

**Where:** `crates/cairn-server/src/sidecar_rebuild.rs:346-355` (`PublishObjectWrite{relaxed:true}`), `crates/cairn-meta/src/apply.rs:74-99,2118-2155`; async mirror `crates/cairn-meta-async/src/apply.rs:76-101,2262-2302`; in-memory double ignores `relaxed` at `crates/cairn-types/src/testing/meta.rs:2230-2236`; existing test `sidecar_rebuild.rs:521-661`.

`relaxed:true` is meant to bypass quota rejection for an already-acknowledged rebuild, but `put_version` puts both quota and Object Lock resolution/protection inside `if strict`. On the production SQLite backends, a rebuilt object receives `ObjectLockState::default()` (no retention, no legal hold); an explicitly WORM-protected object becomes immediately deletable/overwritable. The existing test passes only because `InMemoryMetadataStore` deliberately ignores `relaxed`.

**Runtime reproduction:** in the disposable copy, the same existing test changed to `cairn_meta::open_in_memory()` failed with:

```text
assertion `left == right` failed: a file-loss rebuild must restore the sidecar's exact lock intent
  left: ObjectLockState { retention: None, legal_hold: false }
 right: ObjectLockState { retention: Some(ObjectRetention { mode: Governance, retain_until: Timestamp(100ms) }), legal_hold: true }
```

**Fix/test:** separate quota exemption from lock enforcement for `PublishObjectWrite`; always resolve/validate lock state for rebuild; store resolved lock state or commit-time bucket-default context in the durable record (format-version decision). Add SQLite and async backend tests, not only in-memory.

### STO-03 — Rejected or cancelled ordinary writes can be resurrected after a crash — High (S)

**Where:** `crates/cairn-protocol/src/service.rs:1060-1072,1075-1123,1129-1140,1198-1205,1230-1283,1353-1355,272-278`; `crates/cairn-protocol/src/storage_write.rs:203-227`; `crates/cairn-server/src/multipart_claim_recovery.rs:125-201`; `crates/cairn-server/src/stack.rs:564-574`; `crates/cairn-server/src/sidecar_rebuild.rs:131-177,307-365`.

Ordinary protocol-3 writes are not journaled before creation. After `blob.stage` fsyncs/renames the data and trailer/sidecar, post-stage validation or a Writer precondition can reject the request (for example a failing `If-None-Match: *` 412 or bad checksum 400). On rejection, only an in-process recovery queue is notified; if the process crashes before `AbandonObjectWrite` commits cleanup debt, no durable intent/debt protects the file. On restart, `rebuild_missing_object_rows` treats the surviving sidecar as an acknowledged object, and with a newer timestamp can publish it over the existing object, destroying prior data or exposing a rejected upload.
**Verification:** independently verified by storage verifier.
**Fix/test:** make rejection/cancellation durable before/at the error boundary (e.g. await exact `AbandonObjectWrite` cleanup debt or restore a durable pre-creation/rejection marker; a durable two-phase acceptance marker would be an owner/spec decision because it changes protocol-3 ordering). Test: create object A, issue failing conditional PUT B with recovery worker paused, crash/drop/reopen, run rebuild, assert A remains current and B absent.

### STO-04 — Overlay-fast acknowledgement races DeleteBucket and quota configuration — High (bucket); Medium (quota) (S)

**Where:** `crates/cairn-protocol/src/service.rs:710-723,1214-1272`; `crates/cairn-protocol/src/overlay.rs:145-179,320-336`; `crates/cairn-meta/src/apply.rs:699-724,2118-2129,2181-2280`; `crates/cairn-control/src/service.rs:1323-1345,2508-2532`; `crates/cairn-server/src/adapter.rs:202-212,634-645`.

`overlay_fast` acknowledges after reading bucket/quota state without a common Writer or bucket-level fence. A concurrent `DeleteBucket` can drain the overlay, see no SQLite rows, commit deletion, and then the in-flight PUT's bucket check/acknowledge can still return 200; the fold later gets `StoragePublicationNotApplied` and `settle` forgets the entry without cleanup debt, leaking the durable file (and enabling the same-incarnation resurrection in STO-05). Separately, a quota set after the PUT's quota reads but before ACK is skipped by the relaxed fold, so an acknowledged object can exceed the durable quota. Native control force-delete/delete-prefix has the same window.
**Fix/test:** don't ACK until Writer publication revalidates bucket incarnation, quota, and path availability, or add a bucket/quota fence shared with overlay acknowledgement and exact cleanup on vanished bucket. Deterministic test with a metadata decorator pausing after quota/bucket read, committing delete/quota, then releasing PUT.

### STO-05 — Sidecar rebuild lacks bucket-incarnation, path, and length binding — High (incarnation) / Medium (validation) (S)

**Where:** `crates/cairn-server/src/sidecar_rebuild.rs:45-96,108-166,234-302,307-365`; `crates/cairn-types/src/storage.rs:566-634`; `crates/cairn-types/src/storage.rs:463-513`.

An `ObjectMetadataRecord` contains only bucket name and object timestamps; it has no bucket incarnation id. Rebuild scans every bucket directory, loads the current bucket by name, validates only that a data file exists (`is_file`, no size/identity), and never checks that the sidecar basename/record path/owner belongs to the same bucket incarnation. An old orphan durable file (for example left by STO-04 or another unreferenced file) can be published into a newly recreated same-name bucket with a different owner, making old bytes visible in the new bucket; corrupted/misplaced/short sidecars can also point at another existing file or wrong size. `.meta` read only decodes JSON; inline reads do not verify exact file length against `payload_len + meta_len + 16`.
See STO-11 for the related historical-version promotion in `sidecar_rebuild.rs:380-421`.
**Fix/test:** add bucket incarnation (or conservative rejection) and verify directory/path/filename/size/trailer identity before publishing. Test old sidecar + deleted/recreated bucket with different owner, misplaced sidecar, and wrong data length.

### STO-06 — Overlay-unaware object reads/mutations (Copy/UploadPartCopy/tagging/ACL and tag authorization) — Medium-High (S)

**Where:** `crates/cairn-protocol/src/service.rs:2323-2333,3300-3311,4684-4770,5626-5633` vs overlay-aware helpers `:5734-5811`; `crates/cairn-protocol/src/overlay.rs:24-37,132-179`; `crates/cairn-meta/src/apply.rs:1135-1153,2141-2164`.

Overlay-fast PUTs insert row/tags into the overlay before SQLite fold. `CopyObject` and `UploadPartCopy` source resolution reads `meta.get_version`/`meta.current_version` directly, so a just-acknowledged new key returns `NoSuchKey`/`NoSuchVersion` and an overwritten key can copy old bytes/metadata. Object tagging handlers also read SQLite directly (new key 404, overwritten key old tags); `PutObjectAcl` resolves the overlay row but `SetObjectAcl` UPDATE affects 0 rows for an unindexed version and still returns 200; `authorize` loads current tags from SQLite even when it resolved the row from the overlay, so `s3:ExistingObjectTag` Deny conditions can see stale or missing tags during the fold window. The contract explicitly requires every index-dependent read to drain/observe the overlay first.
**Fix/test:** route every current/named-version lookup through one overlay-aware resolver; carry overlay ACL/tags (or wait/drain) for authorization; serialize tag/ACL mutations with the fold. Test with gated `PublishObjectWrite`: PUT ack, then immediately Copy/UploadPartCopy/Get/Put/DeleteTagging/PutObjectAcl and tag-conditioned authorize; assert new tags/ACL and exact target row.

### STO-07 — CompleteMultipartUpload part snapshot races replacement cleanup — Medium-High (S)

**Where:** `crates/cairn-protocol/src/service.rs:2522-2587,2613-2642,2857`; `crates/cairn-meta/src/apply.rs:2848-2956,3077-3113`; `crates/cairn-meta/src/storage.rs:845-860,898-900`; `crates/cairn-blob/src/lib.rs:969-1061`.

Complete lists parts and builds `refs` before `ClaimMultipart`. A concurrent upload replacing a part records the old part path in cleanup debt; cleanup can unlink that old path after Complete's claim because it is no longer in `multipart_parts` or the completion plan. If unlinked before assembly opens it, a valid completion fails; if already opened, completion publishes superseded bytes/layout while the session's authoritative part is the replacement.
**Fix/test:** make part snapshot and claim atomic, or claim first then re-read authoritative parts under the completion token, and protect referenced part paths from cleanup until completion resolves. Add pause-between-list-and-claim test with concurrent replacement and cleanup drain.

### STO-08 — Sidecar TTL diverges from live row (relative TTL and Copy carry-TTL) — Medium (S)

**Where:** `crates/cairn-protocol/src/service.rs:853,875-879,1001-1029,1064,1129-1140,3336-3354,3502-3525`; `sidecar_rebuild.rs:380-421`.

PUT with relative `X-Amz-Meta-Object-Expires` stores the header-stripped metadata and a sidecar with `expire_at: None`, while the live row gets `Some(commit + ttl)` after staging. Copy with carried TTL sets `seed_expire_at = source.expire_at` even when the destination bucket has no TTL config; the row drops expiry but the sidecar keeps it. After index loss/rebuild, an expiring object can become permanent, or a non-expiring copied object can become expired/reclaimed. The code comment at `service.rs:998-1000` still claims sidecar refresh "after P2" that does not exist.
**Fix/test:** write final resolved TTL into the durable record before ACK; only seed carried TTL when the destination actually opts in. Tests compare sidecar record vs row for relative TTL and Copy into non-TTL bucket, then rebuild.

### STO-09 — CompleteMultipartUpload captures timestamp/TTL/default retention before assembly — Medium-Low (S)

**Where:** `crates/cairn-protocol/src/service.rs:2744,2756-2762,2838-2839,2857,2959-2960`; `crates/cairn-meta/src/apply.rs:630-641,1772-1805`.

`now` is captured before `blob.assemble`; relative TTL and bucket-default Object Lock retention use that time. Long assembly shortens both retention and TTL by the assembly duration. The docs/comment for ordinary PUT/Copy say retention starts when the version is ready to commit; behavior differs for multipart.
**Fix/test:** capture commit timestamp after assembly or resolve defaults with an explicit publication-time timestamp; test with a gated blob reader advancing `TestClock` during assembly.

### STO-10 — Scrub emits false `missing_blob` corruption during concurrent delete/overwrite — Low-Medium (S)

**Where:** `crates/cairn-server/src/background.rs:2110-2153,2265-2279`; cleanup paths in background/multipart cleanup.
Scrub reads a version summary, then later calls `open_raw`; a concurrent delete/overwrite can commit metadata removal and cleanup can unlink the blob before open. `NotFound` is mapped directly to `Corrupt("missing_blob")`, incrementing corruption metrics and error logs for normal lifecycle.
**Fix/test:** on `NotFound`, re-read current version/storage path; classify as superseded/skipped unless the same path row still exists. Add stale-row test with unlink between row read and open.

### STO-11 — Sidecar rebuild promotes a missing historical version to current — Medium (S)

**Where:** `crates/cairn-server/src/sidecar_rebuild.rs:380-421`; `crates/cairn-meta/src/apply.rs:2369-2387`.
`rebuilt_row` always sets `is_latest: true`, and `put_version` demotes current rows accordingly. Rebuilding a missing older version in a versioned bucket can make a historical version current. Fix: derive `is_latest` from version/commit ordering or leave it false when a newer version exists; test multi-version bucket with a missing middle row.

### STO-12 — Overlay cancellation ghost leaves visible row whose blob recovery deletes — High (S)

**Where:** `crates/cairn-protocol/src/overlay.rs:144-179,250-293`; `crates/cairn-server/src/stack.rs:653` (bounded 8192); `crates/cairn-protocol/src/service.rs:1045-1060,1252-1264,1289-1293`; `crates/cairn-server/src/server.rs:948-969`; `crates/cairn-protocol/src/storage_write.rs:203-227`; `multipart_claim_recovery.rs:125-201`.

`Overlay::acknowledge` inserts the latest row into the in-memory map before awaiting `tx.send` on the bounded fold queue. If the request future is cancelled/timeout while the channel is full, the map entry remains but no fold is queued; the `StorageWriteGuard` drop queues recovery that deletes the durable blob. GET/HEAD serve the phantom row, LIST/conditional writes see divergent state, and `wait_key` spins until its 30 s error bound. The client did not receive 200 in this interleaving; the defect is unacknowledged visibility plus blob/row divergence. No rollback guard/test exists; production stack always enables the overlay.
**Fix/test:** reserve the channel permit/fold acceptance before inserting the map entry, or roll back map entry on cancellation and make the queue closed/full policy fail closed. Test with a paused metadata submit, a capacity-1 queue, cancelled third acknowledge, assert `latest` is none and no ghost row.

### STO-13 — `Overlay::drain` fails open after a retained fold failure — High (S)

**Where:** `crates/cairn-protocol/src/overlay.rs:59-61,184-203,254-259,294-296,356-370`; `service.rs:710-723,739-741,4169-4173`; `adapter.rs:634-645`; `apply.rs:699-751`.

`drain` compares only the delta in the monotonic failed counter across its own barrier. A row whose fold exhausted retries remains in `latest` but is not in the inflight set; a later barrier returns `Ok`, so LIST omits it and `DeleteBucket` sees an empty SQLite index and can delete a bucket containing an acknowledged object. Docs say a barrier reports failure if a fold failed while draining, but the code's own correctness intent and S3 semantics require fail-closed on retained failures.
**Fix/test:** track retained failures tied to entries; make drain error when any retained row remains, clearing only when that entry resolves. Test store wrapper failing `PublishObjectWrite`, wait for retry exhaustion, assert `drain()` is Err and DeleteBucket is refused.

### STO-14 — Fold retry reorders same-key writes — High (S)

**Where:** `crates/cairn-protocol/src/overlay.rs:223-289,320-358`; `service.rs:1252-1264,1273-1280`; `crates/cairn-meta/src/writer.rs:531-620`; `apply.rs:2312-2390`.

`FuturesUnordered` retries a failed fold by pushing it to the tail. Overlay-fast PUTs hold the per-key stripe only around acknowledge, so same-key writes A then B can both be queued; if A transiently fails while B succeeds, B commits, then A's retry commits after B. On unversioned keys A replaces/deletes B; on versioned keys A becomes latest. No per-key sequence ordering exists. Trigger requires a transient per-mutation error (`OutOfSpace`, IO, `StoragePublicationNotApplied`).
**Fix/test:** maintain per-key sequence ordering or block later same-key folds behind a retry; test with a metadata wrapper failing A once, committing B, then retrying A, assert B remains final.

### STO-15 — Sharded per-user quota unenforced on nonzero shards; stats partial — High (sharded SQLite mode) (S)

**Where:** `crates/cairn-meta/src/shard.rs:866-885,1255-1257`; `cairn-meta/src/apply.rs:2235-2275,2784-2814,2403-2434`; `cairn-server/src/config.rs:854-865`; docs `scaling-limits.md:54-57,78-80`, `testing-performance.md:165`.

Users and `SetUserQuota` live only on shard 0, but bucket mutations on nonzero shards run `enforce_user_quota` against that shard's local `users` table, which has no user rows; quota enforcement returns `Ok` and `stats` only count shard-local data. Docs say quota is eventually consistent per shard, but it is simply not enforced for nonzero-shard buckets. Applies only to `CAIRN_META_SHARDS>1` SQLite.
**Fix/test:** replicate quota projection or enforce centrally; add append-only schema/4(+1) parity if mutation changes. Add sharding test with user quota 100 and a bucket forced to shard 1, assert `QuotaExceeded`.

### STO-16 — libSQL disables auto-checkpoint with no checkpointer/backpressure — Medium operational (optional backend) (S)

**Where:** `crates/cairn-meta-async/src/lib.rs:120-142` (`wal_autocheckpoint=0`), `crates/cairn-server/src/stack.rs:451-483` (libsql/turso return empty store handles), `background.rs:428-473,1453-1458`, `crates/cairn-meta-async/src/writer.rs:34-53`, config guardrail `config.rs:903-915`.

With `meta-async` and `CAIRN_META_BACKEND=libsql`, the server logs "WAL checkpointer disabled", never runs `checkpoint_loop`, and has no async backpressure/pause hooks. Sustained writes grow the WAL without the configured threshold/backpressure enforcement. Default release builds do not include `meta-async`.
**Fix/test:** remove `wal_autocheckpoint=0` for libSQL or wire a real checkpointer/backpressure path; document long-lived-reader growth if only option 1. Test with file libSQL store + active reader and threshold WAL.

### STO-17 — Rewrap CAS vs control read-modify-write lost update — Medium-High (S)

**Where:** `crates/cairn-server/src/key_rewrap.rs:507-590,596-655`; `crates/cairn-control/src/service.rs:1622-1700,2581-2610,2856-2995`; `cairn-meta/src/apply.rs:752-775`; `cache.rs:368-391`.

Rewrap performs CAS on raw bucket config, but control add/delete target and `set_notifications` load via cached decorator then submit unconditional full `SetBucketConfig`. A control RMW that read old-key ciphertext (or stale cache) before rewrap's CAS can overwrite the newly re-sealed document after rewrap records stream completion under the new active key. Old-key ciphertext remains while the done marker claims K2, so removing K1 breaks targets/webhooks; concurrent admin edits also lose one update. Requires periodic SQLite rewrap (default 300s) or concurrent admin edits.
**Fix/test:** use expected-doc CAS/precondition on control writes or dedicated writer merge mutations; invalidate cache before and after CAS; add concurrent control-vs-rewrap and concurrent target edit tests.

### STO-18 — Control user RMW resurrects deactivated users / loses credentials — Medium-High (S)

**Where:** `crates/cairn-control/src/service.rs:2105-2201,2304-2325,2344-2387`; `cairn-meta/src/apply.rs:1170-1203`; async mirror `:1316-1342`.

`patch_user`/`rotate_credentials` load full `UserRecord` from three independent reads and submit full-row unconditional `UpdateUser` (all mutable columns). A stale rotation or role patch can overwrite a concurrent deactivation and set `is_active=true`; concurrent rotations lose one returned credential hash; deleted-row update can affect 0 rows yet return ACK. `DeactivateUser` is column-scoped, but B's stale full update overwrites it.
**Fix/test:** column-scoped writer mutations or expected `updated_at`/hash preconditions; 4(+1) parity if mutation changes. Test pause rotation after load, deactivate, release; assert inactive remains and credential semantics preserved.

### STO-19 — Millisecond bucket incarnation token collision — Low (S)

**Where:** `crates/cairn-protocol/src/overlay.rs:135-142` checks only `created_at` (not owner); bucket incarnation identity is `(name, created_at_ms, owner)`.
A delete/recreate within the same millisecond can mis-associate overlay rows/plans. Deterministic with a fixed `TestClock`; production likelihood low. Use an explicit immutable bucket incarnation id/UUID. (Related to STO-05's missing sidecar incarnation.)

### STO-20 — Unreadable sidecar is nonfatal and can be reclaimed by reconciliation — Medium policy decision (S)

**Where:** `crates/cairn-server/src/sidecar_rebuild.rs:7-8,90-94,157-177`; `crates/cairn-server/src/stack.rs:569-594,751-761`.
If a sidecar/trailer decode fails, rebuild increments `failed` and proceeds; with the index row missing, startup reconciliation may reclaim the data/sidecar as unreferenced. The code comment says the pass "never deletes anything" but startup proceeds to a separate reconciliation with margin zero. Whether startup should fail closed or quarantine ambiguous bytes is an owner policy decision; the behavior is confirmed.

## 5. Protocol/API edge-case findings

### PR-01 — Expired TTL objects can be copied/read via metadata paths — Medium (S)

**Where:** `service.rs:1360-1375,1478-1493` (GET/HEAD hide expired rows), `:2288-2362` (`upload_part_copy`), `:3264-3397` (`copy_object`), `:3333-3342,3504-3525`, `:4518-4555` (`GetObjectAttributes`), metadata handlers `:4509-4516,4681-4704`.

CopyObject and UploadPartCopy do not reject `expire_at <= now`; a REPLACE copy, explicit new TTL, TTL-disabled destination, or UploadPartCopy can resurrect expired bytes (default COPY into TTL-enabled destination rejects only after opening/staging the source). `GetObjectAttributes` and metadata handlers bypass expiry visibility. GET/HEAD and docs expect expired objects hidden until sweep.
**Fix/test:** apply one visibility predicate after source authorization/precondition checks and before open/stage; add clock-harness tests for Copy/UploadPartCopy/GetObjectAttributes.

### PR-02 — Client-declared upload length drives preallocation before body/quota — Medium-High (S)

**Where:** `config.rs:471-475` (1024 concurrency, 300s timeout, 5 TiB max); `service.rs:861-867,954-968,1032-1039,7904-7906`; `cairn-blob/src/lib.rs:1411-1459`; `staging.rs:38-70`; `raw_io.rs:12-28`; quota enforcement `apply.rs:2118-2129`.

`content-length`/`x-amz-decoded-content-length` is passed as an untrusted preallocation hint before the body is consumed; `Staging::create` calls `fallocate(KEEP_SIZE, len)` for hints >=1 MiB, before commit-time quota checks. A credentialed PutObject principal (or anonymous on publicly writable bucket) can open header-only slow PUTs with huge lengths and hold real blocks; default concurrency/timeout make disk exhaustion plausible. A plain non-streaming body with tiny actual length and large `x-amz-decoded-content-length` triggers it; no streaming sentinel is required.
**Fix/test:** reserve/charge declared bytes or bound/stage preallocation; keep payload and raw-framing limits. Test on a small filesystem with header-only oversized lengths, measure block allocation before bytes, assert no ENOSPC on legitimate writes.

### PR-03 — Unvalidated config text in response headers; render downgrades invalid headers to 200 empty — Medium (S)

**Where:** `parse.rs:711-754` (CORS strings), `:782-837` (KMS id), `service.rs:4257-4320,4384-4424,313-326,7307-7377,6322-6333,6682,6722`; `adapter.rs:2481-2504`.

CORS `AllowedMethod`/`ExposeHeader` and KMS key id accept embedded newlines via character references and reach response headers; `adapter::render` turns an invalid `HeaderValue` into a default **200 OK empty** response, with metrics recording 200. A bucket-config principal can corrupt responses for other users; `PutBucketEncryption` with AES256 + KMS key id silently drops the key id. `required:true` is preserved.
**Fix/test:** validate XML config values at parse/store, use a shared header value guard, and make `render` fall back to a 500/error (not 200 empty). Test newline char refs in CORS/KMS and invalid-header rendering.

### PR-04 — XML `drive` trims/drops significant text; DeleteObjects targets wrong key — Medium (R)

**Where:** `crates/cairn-xml/src/parse.rs:40-124` (`flush_text!` trims and drops empty), `:309-352` (`parse_delete`), `:363-404` (`parse_tagging`); key rules `cairn-types/src/id.rs:101-125`; callers `service.rs:3689-3701,4727-4729`.

Whitespace at either end of valid object keys and tag values is stripped; a DeleteObjects `<Key> x </Key>` deletes `"x"`, not `" x "`; `<Value></Value>`/whitespace-only values are rejected. Authorization and mutation use the same parsed key, so this is wrong-target data loss/client corruption, not cross-principal authz bypass.

**Runtime reproduction:** in the disposable copy, `audit_delete_key_preserves_significant_whitespace` failed:

```text
assertion `left == right` failed
  left: "x"
 right: " x "
```

**Fix/test:** preserve XML character data and represent empty text explicitly; validate per-element whitespace policy only where S3 requires it. Add DeleteObjects/tagging round-trip tests.

### PR-05 — PublicAccessBlock/OwnershipControls raw substring scanners — Medium-Low (S)

**Where:** `service.rs:6001-6019,4633-4651,6039-6049,4661-4676`.
PAB/Ownership use raw string `find`/`contains` instead of XML parsing. Empty/truncated/garbage/namespace-prefixed PAB bodies store all-false flags; truncated or comment-injected Ownership bodies can select a mode; a valid prefixed config is not parsed. Malformed XML should be `MalformedXml`/`InvalidArgument`, not silent defaults. **Fix/test:** parse with `cairn_xml::drive` (namespace-aware exact root/elements/booleans/enum); test malformed/truncated/prefixed bodies.

### PR-06 — ACL XML injection via unescaped owner/grantee IDs — Low-Medium (S)

**Where:** `service.rs:5965-5999` (`acl_to_xml` string interpolation), `parse.rs:862-933` (arbitrary `<ID>`), `UserId` lacks validation; ACL PUTs `service.rs:4486-4507,4561-4582`.
An entity-decoded `<ID>` containing `<`/`&` is stored and later interpolated unescaped into Get ACL XML. Requires non-`BucketOwnerEnforced` ownership and ACL write permission; server authz uses grantee strings and remains intact, but SDKs parsing GET ACL receive attacker-controlled XML. **Fix/test:** use XML writer escaping for all IDs; test literal `<`/`&` round-trip.

### PR-07 — `PutBucketVersioning` missing/empty Status maps to Unversioned downgrade — Low-Medium (S)

**Where:** `parse.rs:472-509`; `service.rs:4137-4167`; `apply.rs:861-884`; docs `s3-api.md:39-46`.
Missing/empty Status (and even plain non-XML) leaves parser default Unversioned; writer accepts Enabled/Suspended → Unversioned for non-Object-Lock buckets, changing DELETE semantics. Empty→Unversioned is documented/tested GET representation; fix must separate GET representation from PUT validation and reject unversioned PUT transitions.
**Fix/test:** exact `VersioningConfiguration` root and explicit Enabled/Suspended; unit/meta transition tests.

### PR-08 — Date/HTTP/SigV4 time parsers lenient; HTTP-date unchecked arithmetic — Low (S)

**Where:** `cairn-protocol/src/httpdate.rs:39-78`; `cairn-xml/src/timefmt.rs:66-97`; `cairn-auth/src/crypto_util.rs:83-103`.
Negative/overflow/malformed fields accepted; release build wraps rather than panics; `parse_iso8601` accepts Feb 31/suffix garbage; `parse_amz_date` accepts negative fields. TTL/retention future/max and SigV4 skew/scope checks still apply; no access bypass demonstrated. **Fix/test:** strict digit/delimiter grammar and checked/range validation; add rejection tests.

### PR-09 — Adapter flattens non-visible-ASCII header values to empty — Low (S)

**Where:** `cairn-server/src/adapter.rs:256-265,298-307` (using `HeaderValue::to_str().unwrap_or("")`), `service.rs` metadata paths.
UTF-8/obs-text headers become empty strings; signed UTF-8 metadata fails signature verification, unsigned metadata is silently lost. **Fix/test:** preserve raw bytes/UTF-8 or reject explicitly with typed 400 before auth; test `café` signed/unsigned headers.

### PR-10 — Streaming PutObject near size ceiling rejected by early raw Content-Length — Low (S)

**Where:** `service.rs:861-867,917,7214-7250`; `chunked.rs:163-178`.
A valid aws-chunked payload near `max_object_size` has framed Content-Length larger than the decoded ceiling and is rejected before the streaming decoder. `ChunkDecoder` enforces only decoded `max_payload`; `x-amz-decoded-content-length` is not passed as a decoder bound. **Fix/test:** use a streaming-aware raw input bound/ceiling that preserves decoded payload limit; test streaming payload == ceiling with framed length > ceiling, and plain oversize.

### PR-11 — Bucket-existence oracles before authentication — Low (S)

**Where:** `service.rs` CORS preflight and copy-source bucket fetch paths; verifier protocol N4.
Unauthenticated CORS preflight and pre-source-auth copy bucket fetches distinguish nonexistent (404) from existing unauthorized (403) bucket names. Information leak/policy decision; standardize error behavior if hiding namespace existence is desired.

### PR-12 — Additional minor protocol/validation gaps — Low (S)

Confirmed via verifier protocol N5: copy-range clamp, copy-source parser leniency, `list_parts` marker→0 behavior, ignored upload delimiter, invalid canned ACL silently ignored, bucket-key header coercion, lossy policy UTF-8, malformed stored SSE treated as off, ACL parser lenience (documented), raw region XML, multi-root/DOCTYPE ignored, and chunked trailer/trailing-byte leniency. These are mostly compatibility/hardening items; none alone demonstrated a boundary bypass. Fix selectively with strict XML/header validation and tests; do not weaken S3 compatibility intentionally supported by docs.

## 6. Runtime reliability findings

### RUN-01 — Import `Unavailable` exhausts retry budget and silently skips objects — High (S)

**Where:** `crates/cairn-import/src/lib.rs:470-547,79-90`; `crates/cairn-server/src/import_run.rs`; docs `cairn-import/AGENTS.md` (stale); verifier runtime F1.
`Unavailable`/retryable source errors consume the same bounded attempt budget as permanent failures; after exhaustion the object is skipped, cursor advances, bucket/job can report `Completed` while failed objects are absent, and resuming completed buckets does not recover them. `objects_failed` never populated; a bucket with `Failed` can still yield job `Completed`. The code comment documents the same-budget choice, contradicting AGENTS.md and docs claiming otherwise.
**Fix/test:** distinguish retryable budget from terminal failures (or fail job/bucket and support explicit resume), surface failures in job/result; test source outage longer than budget then resume.

### RUN-02 — Import state transitions are non-CAS — High (S)

**Where:** `crates/cairn-server/src/import_run.rs:220-237`; `crates/cairn-control/src/service.rs:2800-2851`; `crates/cairn-meta/src/apply.rs:1324-1344`.
Cancel/claim/complete updates are unconditional. Cancel can be overwritten by a concurrent claim; resuming a Running job can spawn a second active run; reclaim/cancel races; terminal Completed can overwrite a cancel. **Fix/test:** conditional transitions with expected status/run token and uniqueness; deterministic barrier test with concurrent cancel/resume/claim.

### RUN-03 — Lifecycle/TTL delete-marker replication fails open — Medium (S)

**Where:** `crates/cairn-lifecycle/src/scanner.rs:768-810,692-726`.
Config read/parse errors for replication in lifecycle delete-marker paths become an empty replication list; a local delete marker commits with no outbox entry, so replica keeps visible object and error is not reported. Normal write-time parse blocks malformed XML via API, so trigger requires corrupt stored config or transient read error. **Fix/test:** propagate config resolution error and fail the mutation (or record explicit failure) as PUT/DELETE paths do; add injected read-error test.

### RUN-04 — Legacy replication routing ignores rule/key and defaults on config errors — Medium (S)

**Where:** `crates/cairn-server/src/background.rs:1017-1049,1302-1341`; `crates/cairn-replication/src/sink.rs:383-391`.
Legacy/env routing uses first enabled rule and ignores `rule_id`/key; multiple plain-destination rules can ship entries to wrong destination bucket and mark completed; config read/parse error falls back to default endpoint/bucket. **Fix/test:** resolve exact matching rule/target or fail closed on ambiguity/error; test multi-rule and transient config failure with sink recording destination.

### RUN-05 — Import listing bodies have no total deadline — Medium (S)

**Where:** `crates/cairn-import/src/source.rs:176-230`; `crates/cairn-server/src/import_run.rs:357-389`.
Per-chunk read timeout resets on each chunk; a trickling source can hold listing indefinitely, pinning job slot and blocking API cancellation. Graceful shutdown is prompt (verifier correction), so impact is runtime pinning/cancel, not 30s shutdown. **Fix/test:** deadline over full listing/body and cancellation select; test trickle with no total deadline.

### RUN-06 — Control forced-resync detached from shutdown supervision — Medium (S)

**Where:** `crates/cairn-control/src/service.rs:3145-3155`.
Forced-resync uses unretained `tokio::spawn` with discarded JoinHandle, no shutdown watch/join; it can run through final checkpoint and be silently truncated on runtime drop without recording incident. **Fix/test:** move into tracked worker/job supervisor with retained handle and shutdown join; cancellation/truncation test.

### RUN-07 — Overlay fold task detached/unjoined on shutdown — Low (S)

**Where:** `crates/cairn-protocol/src/overlay.rs:73-89`; server shutdown/final checkpoint.
Overlay fold task is detached and not joined; final checkpoint can precede fold, and runtime drop kills tail. Startup sidecar rebuild restores object row, but `PutObject` activity row is permanently lost and in-process DB can remain stale at shutdown. **Fix/test:** retain/join fold task before final checkpoint; test in-process shutdown with pending fold.

### RUN-08 — Retention-seconds `as i64` wrap can erase terminal rows early — Low (S)

**Where:** `crates/cairn-server/src/background.rs:863-891`.
A u64 retention seconds value > i64::MAX wraps negative, making prune cutoff future-dated; first prune on clamped hourly tick can erase all terminal/failed rows (pending/claimed protected). **Fix/test:** checked/clamped conversion and max bounds; unit test extreme retention.

### RUN-09 — Small multipart replication skips control allowance while allocating 16 MiB — Low (S)

**Where:** `crates/cairn-replication/src/sink.rs:979-989,1221`.
Reservation adds 32 MiB control allowance only when `size > 64 MiB`, while small layout-bearing multipart objects take multipart path and allocate a 16 MiB XML string without that reservation. Intentional bound but inconsistent; **fix/test:** apply control allowance for multipart layout path; memory-budget test at boundary.

## 7. Console & deployment findings

### CON-01 — PermissionBuilder silently drops `Condition`/`Sid`, widening access — High (S)

**Where:** `web/src/lib/policy.ts:202-234`; `web/src/components/permission-builder.tsx:79-123,126-159`; `web/src/views/user-detail.tsx:69-70,154-170,358-364`; server accepts real Condition in `cairn-authz/src/parse.rs:175-187,278-328`.
`policyToPreset` recognizes any single Allow statement with allowed Action/Resource shape, ignoring extra `Condition`/`Sid` keys. In split mode the mount effect emits `docFor(model)` (stripped) rather than the original seeded policy; saving with no edits posts the stripped policy, removing restrictions such as source-IP/TLS conditions and silently widening access. Clicking **Code** mode re-emits `rawText` and preserves Condition, so that route is unaffected; default mount and visual Builder edits are affected.
**Fix/test:** mark extra document/statement keys as custom and preserve the seed; test render with Condition policy, click Save with no edits, intercept PUT and assert exact preservation.

### CON-02 — Bucket views not keyed by bucket; stale dialogs can act on wrong bucket — Medium-High (S)

**Where:** `web/src/components/app-shell.tsx:88-92`; `web/src/routes.tsx:48-78`; `web/src/views/bucket-browser.tsx:145-149,185-201,459-510,512-549,589-614,690-720,1460-1595`; `web/src/views/multipart-uploads.tsx:42-70,167-187`; `settings` uses keyed wrapper at `bucket-settings.tsx:209-212`.
The outlet is keyed only by first path segment (`buckets`), not bucket name, and `BucketBrowser`/`MultipartUploads` don't reset all per-object dialog state on `[name]` change. Navigating A→B (browser Back/Forward is decisive) with a Delete/Copy/Delete folder/version dialog open keeps A's key/prefix visible while callbacks use current `name=B`; confirming can delete/copy the same key/prefix in B. `UserDetail` has the same unrest keyed confirmation state across user id changes.
**Fix/test:** key `BucketBrowser`, `MultipartUploads`, and `UserDetail` by route param (mirroring `BucketSettings`), capture bucket/id in pending confirmation payload as defense in depth; browser/React test navigating with dialog open asserts no request for B.

### CON-03 — Cross-bucket in-flight upload overwrites new bucket listing — Medium-High (S)

**Where:** `web/src/views/bucket-browser.tsx:181-201,211-242,342-403`; `app-shell.tsx:88-92`.
Old `uploadAll` closure captures A's `name`/`load`; after navigation to B, completion invokes old `load()` which publishes A's listing into the still-mounted B view (ticket/seq is global and A completion is newest). Row actions then use B name with A keys. Upload itself writes to A; progress callbacks don't repopulate upload items (correction), but `uploading` remains true on B until completion. **Fix/test:** key by bucket/generation and ignore stale load results; deferred-promise browser test.

### CON-04 — CSP + COEP block all API-origin media/PDF previews — Medium (S)

**Where:** `crates/cairn-server/src/adapter.rs:654-671,864-899,893-895`; `web/src/components/object-preview.tsx:455-539,542-580,583-616,619-671`; `web/src/lib/s3.ts:74-115,273-287`; `crates/cairn-server/src/adapter.rs:731-743,1953-1957`; endpoints require distinct origins `endpoints.rs:176-213`.
CSP puts API origin only in `connect-src`; `img-src`, `media-src`, `frame-src` fall back to `'self'`, and COEP `require-corp` rejects API-origin media/PDF without CORP/CORS. In normal two-origin deployments image/video/audio/PDF previews fail; text previews via CORS fetch work. No preview E2E test exists.
**Fix/test:** add API origin to img/media/frame CSP and use COEP credentialless or CORP on signed object responses without weakening script/object/base/frame-ancestors; add real dual-origin preview test (do not add PDF iframe `sandbox`; viewer is script-driven per web/AGENTS.md).

### CON-05 — `live.ts` async `openStream` race leaks SSE and duplicates pulses — Medium (S)

**Where:** `web/src/lib/live.ts:38-108,115-126,142-162`.
Concurrent `eventsTicket()` awaits can each create EventSource; the older stream is orphaned (no `source === src` guard on listeners), duplicates refresh pulses and survives `stopLive`; logout/hidden while ticket pending can open a stream after stop/pause. **Fix/test:** generation/open token re-checked after await; close superseded sources; ignore late catch; fake deferred-ticket test.

### CON-06 — Kubernetes guide has invalid env var and unhardened manifest — Medium (S)

**Where:** `docs/deployment-kubernetes.md:42-99,113-116`; `config.rs:27-29,50,52,703-726,1371-1385`; `main.rs:221-233`; `Dockerfile:40-47`.
Guide sets `CAIRN_PUBLIC_URL`, which strict config rejects (should be `CAIRN_API_PUBLIC_URL`/`CAIRN_CONSOLE_PUBLIC_URL`), so TLS-behind-ingress deployment fails startup. Manifest lacks Pod/container `securityContext` (`runAsNonRoot`, `readOnlyRootFilesystem`, no privilege escalation, dropped caps, seccomp, fsGroup for PVC), resource limits, NetworkPolicy; `/data` PVC ownership may block UID 65532. **Fix/test:** correct env, harden/validate manifest and PV ownership; test config reject/accept and manifest fields.

### CON-07 — Special control/STS responses bypass hardened/no-store headers — Low (S)

**Where:** `adapter.rs:2139-2224` (`crypto_status_response` success `:2215-2223`), `:850-861` (`sts_response`), compare hardened builders `:928-992`; STS credentials `sts.rs:167-175,267-277`. `/system/endpoints` is correctly hardened.
Crypto-status success and STS responses bypass `Cache-Control: no-store` and browser hardening headers; STS bodies contain temporary credentials. Low defense-in-depth/doc drift (pentest report overstates coverage). **Fix/test:** route through shared hardened JSON/XML helpers; assert headers over HTTPS/plaintext.

### CON-08 — Control read-after-write overlay gap vs CONTRACT — Medium contract gap (S)

**Where:** `service.rs`/`cairn-control` read paths; only three console routes drain overlay per verifier; `bucket_detail`, overview, and tags bypass. `CONTRACT.md:46-48` promises every index-dependent read drains the overlay first. Runtime stale window deterministic with held fold; fixing either requires draining more control reads or a human decision to relax the contract. Not a violation to narrow unilaterally; listed as confirmed source/contract gap.

### CON-09 — Markdown preview regex worst-case on large text — Low-Medium (S)

**Where:** `web/src/lib/markdown.tsx` parser regex; verifier measured 4 KB 11.4 ms → 16 KB 155.9 ms → 64 KB 2.55 s (~4× per doubling); 2 MiB cap allows ~40+ min extrapolated. Client-side DoS from a large text/markdown object opened by an operator. **Fix/test:** bounded linear parser or stricter length/steps guard; add adversarial input test.

### CON-10 — Preview expiry header omitted from signed CORS expose list — Low (S)

**Where:** `adapter.rs:738-742` expose list omits `x-amz-meta-object-expires`; console origins are required distinct, so `objectExpiry` always null.
**Fix/test:** add header to signed CORS expose list while preserving origin-only/query-marker CORS.

### CON-11 — CLI buffers whole object and duration overflow — Low (S)

**Where:** `cairn-server/src/main.rs` client `send()`/`fs::read` and `parse_duration`; verifier console E. Whole response/upload loaded in memory; `v * mult` unchecked. Operator-triggered; bound/stream and checked parse. **Fix/test:** bounded streaming and checked arithmetic.

### CON-12 — Cargo build/release commands omit `--locked` — Low supply chain (S)

**Where:** `.github/workflows/validate.yml` (`cargo build`, `cargo clippy`, `cargo bench`, `cargo llvm-cov`, `cargo nextest`), `Dockerfile`/release `cargo zigbuild`; only tool installs use `--locked`. A lockfile/registry drift can alter dependency resolution despite committed lock; low reproducibility/supply-chain gap. **Fix/test:** add `--locked` to workspace/release/Docker builds where Cargo accepts it and run CI; no behavior change intended.

## 8. Performance findings

These are source-verified performance issues and complexity findings; actual throughput/tail impact was not measured in this audit except where existing evidence/EXPLAIN is cited. Priority is the verifier-corrected priority.

| ID | Priority | Where | Finding / verification | Next step |
|---|---|---|---|---|
| PERF-01 | High | `cairn-meta/src/store.rs:743-885,892-964` | Delimiter listing re-queries after every common prefix and discards prefetched rows: up to ~500k row decodes/~1000 SQL queries for a 1000-prefix page; flat listing benchmark does not exercise it. Source-proven O(prefixes × batch). | Consume prefetched rows linearly; add one-query/linear test with 1000 prefixes. |
| PERF-02 | Medium-High | `service.rs:1214-1228`; `cairn-meta/src/cache.rs:832-838`; `store.rs:1103-1135` | Every ordinary unconditional PUT performs two uncached quota reads (`get_bucket_quota`, `get_user_quota`) after staging and before overlay ACK; each is a blocking read-pool checkout. | Cache quota presence with bucket/user cache invalidation; A/B PUT 4 KiB/1 MiB. |
| PERF-03 | Medium-High | `cairn-meta/src/store.rs:222-234`; `lib.rs:192-203`; `config.rs:777-794` | Metadata reads await bounded r2d2 checkout inside shared Tokio blocking pool plus `SELECT 1;` checkout validation; default 512 blocking threads vs 1,024 request limit risks blob-I/O starvation under read bursts (starvation needs load measurement; `SELECT 1;` proven). | Separate/adjust blocking budget or avoid blocking checkout wait; measure mixed read/blob load. |
| PERF-04 | Medium | `cairn-meta/src/store.rs:1325` and hot reads; read connection cache | Pool keeps rusqlite default 16 prepared statements; several hot reads are uncached/recompiled; cache pressure evicts `prepare_cached` entries. | Raise/calibrate pool statement cache and prepare missing hot reads; test hit/repare counts. |
| PERF-05 | Medium | `cairn-protocol/src/service.rs` versioned point reads/copies; `overlay.rs` | `?versionId` point reads/copies take the global overlay drain instead of per-key sync; copy source also bypasses overlay (correctness cross-ref STO-06). | Per-key version synchronization; measure versioned GET/copy latency. |
| PERF-06 | Low-Medium | `overlay.rs` `wait_key` | Busy-polls every 1 ms; synchronous/conditional writes pay up to ~1 ms + wakeups. | Replace polling with notification/future. |
| PERF-07 | Low | `overlay.rs` `latest` | Allocates/clones `(BucketName, ObjectKey)` under a global RwLock on every GET/HEAD even when overlay empty. | Fast-path empty check and avoid key clone under lock. |
| PERF-08 | High on configured paths; Medium-High overall | `service.rs:3602-3648,3020-3063,5375-5453,3970-4013`; `cairn-meta/src/writer.rs:553-564` | Copy and Complete await a separate FULL audit commit after publication; notification-enabled PUT/Delete/Complete/Copy await `EnqueueWebhooks`; 1,000-key DeleteObjects can submit up to 1,000 webhook mutations. | Co-commit activity via existing publication fields; read config once/accumulate webhooks; measure batches/latency. |
| PERF-09 | Medium | `background.rs:974-1010,1060-1122,1192-1255`; `replication/sink.rs:336-381,721-799` | Replication workers rebuild routes/TLS sinks (including CA-file reads) on every drain trigger; every write pulse drives this; documented tradeoff, impact unmeasured. | Cache route/sink generation; measure replication throughput/lag at scale. |
| PERF-10 | Medium-High | `service.rs:538-545,1870-1879,2072-2074,2512-2514`; `cairn-meta/src/store.rs:1320-1438`; `schema.rs:93-105` | Multipart requests read session twice with uncached SQL; `multipart_uploads` lacks bucket-oriented index; listing/emptiness scans/sorts active sessions across buckets. `EXPLAIN` proven. | One session read, prepared/cached; append-only index `(bucket_name,status,key,id)` and test. |
| PERF-11 | Medium | `cairn-meta/src/store.rs:1538-1573` etc. | `has_unreplicated_predecessor` scans retained outbox rows for a key; claim queries sort without supporting index; N+1 prepares. `EXPLAIN` proven. | Add/append supporting indexes, prepare/cache queries; benchmark. |
| PERF-12 | Medium | `cairn-lifecycle/src/scanner.rs` | Lifecycle scanner performs N+1 metadata tag reads for every object even when no rule has tag filter. | Batch/skip tag query when no rule uses tags. |
| PERF-13 | Low-Medium | `cairn-blob/src/compress.rs` and callers | New zstd context per block and per-block copies (also encrypted-only path); scope broader than compressed objects. | Reuse context and reduce copies; benchmark compression CPU/alloc. |
| PERF-14 | Medium (High sharded) | `cairn-server/src/background.rs` WAL gate | Global WAL backpressure gate pauses all shards when one shard crosses combined threshold; documented combined gate in configuration docs. | Per-shard gate or document sharded behavior; test. |
| PERF-15 | Medium | bucket config cache/handlers | Cache stores raw config documents; hot requests clone/re-parse config/policies per request. | Cache typed parsed forms with invalidation and versioning; measure config-heavy paths. |
| PERF-16 | Low-Medium | `overlay.rs`/cache decorator | Hot publication path deep-clones full mutations twice (overlay retry copy + cache decorator clone). | Avoid redundant clones using ownership/Arc; benchmark allocation. |
| PERF-17 | Low | `cairn-server/src/server.rs`/metrics aggregator | Per-request allocation/header-copy churn in middleware and metrics aggregator. | Reduce copies; profile under load. |
| PERF-18 | Medium (docs accuracy) | `docs/scaling-limits.md`, `docs/testing-performance.md`, `config.rs:228-230` etc. | Docs contradict code/current evidence on writer ceiling and blocking-pool separation; stale blocking-floor formula and storage-durability citation. | Update docs/evidence with measured current limits. |

Needs-measurement performance candidates: writer savepoint/PRAGMA/mutex overhead (M-1), DeleteObjects per-key amplification (M-3), replication 16 MiB XML allocation/budget (M-4), CompleteMultipart duplicate work (M-5), and linear compressed-index open cost (M-6; documented accepted limitation). Overlay full-queue fallback/cancellation latency (M-2) is tied to STO-12 and should be measured once the cancellation fix exists.

## 9. Needs validation, measurement, or product/contract decisions

| ID | Status | Area / location | Gap / needed action |
|---|---|---|---|
| NV-01 | Needs validation (confirmed behavior, policy decision) | Storage `sidecar_rebuild.rs:7-8,90-94`, `stack.rs:569-594,751-761` | Startup proceeds after unreadable sidecar; decide fail-closed/quarantine vs reconcile reclaim (STO-20). |
| NV-02 | Needs validation | Metadata `cairn-meta/src/overlay.rs:...` / `webhook` claims | Webhook outbox claims have no owner token/fencing; current server has one sequential loop so no supported concurrent claimer. Add fencing or document single-worker invariant. |
| NV-03 | Needs validation | Runtime `background.rs` checkpoint loop | No RAII reset for `writes_paused` if task aborts/panics while paused; cooperative shutdown resets, abort path needs test/fix. |
| NV-04 | Needs validation | Runtime webhook batch vs 30s shutdown grace | Claimed rows with 300s lease can outlive shutdown grace; at-least-once behavior, no data loss; optional hardening/docs note. |
| NV-05 | Needs validation | Runtime import startup reclaim | `reclaim_running` returns on first metadata error with no retry/periodic stale-lease reaper; orphaned Running job remains until restart/manual action. |
| NV-06 | Needs validation | Runtime replication config read→commit TOCTOU | Source-proven; no guard/CAS between config read and writer commit; add conditional retry/config generation without new dependency (CONTRACT scope). |
| NV-07 | Needs validation / design | Protocol body SHA-256 verification for non-PUT/part operations | Only PutObject and UploadPart verify concrete payload SHA-256; docs rely on trusted TLS/plaintext transport boundary for other ops. Decide parity/hardening. |
| NV-08 | Needs validation / design | Console `CON-08` read-after-write vs CONTRACT | Control `bucket_detail`/overview/tags bypass overlay; choose drain all reads or obtain human decision to narrow overlay promise. |
| NV-09 | Accepted design limitation | Console cookie | Stateless long-lived bearer cookie has no server-side expiry/revocation; logarithmic logout does not revoke captured cookie. Documented transport framing; changing requires schema/4(+1) work and is a parent product decision. |
| NV-10 | Needs measurement | Performance M-1/M-3/M-4/M-5/M-6 | Writer savepoint/PRAGMA/mutex overhead; DeleteObjects amplification; replication 16 MiB allocation; Complete duplicate work; linear compressed-index open. Measure representative workloads before claiming defects. |
| NV-11 | Needs validation | Protocol bucket-existence oracle | CORS preflight/copy pre-auth 404 vs 403; policy decision whether to hide names; no auth bypass. |
| NV-12 | Needs validation | Protocol N5 minor validation/compatibility | Copy-range clamp, list marker, upload delimiter, canned ACL, header coercion, lossy policy UTF-8, malformed stored SSE, raw region XML, multi-root/DOCTYPE, chunked trailing bytes; verify compatibility intent before changing. |

## 10. Validation evidence and runtime reproductions

- **Repository state:** started `main` at `64e96ac93a9ef23f1bb703540dfc79119e401520`, working tree clean; report writing did not modify source crates.
- **Independent agents:** seven DeepSeek V4.1 Flash finders and seven fresh verifiers; all confirmed entries above have verifier verdicts. Verifier reports and scratch copies were auditor working artifacts outside the repository and were removed after this report.
- **Runtime reproduction 1 (STO-02):**
  - Disposable copy: `/var/tmp/cairn-audit-repro-WAybma` (current `HEAD` exported via `git archive`; removed after validation).
  - Test: existing `rebuild_restores_a_multipart_row_part_layout_and_object_lock` duplicated with `cairn_meta::open_in_memory()` instead of `InMemoryMetadataStore`.
  - Command: `RUSTUP_HOME=/home/dev/.rustup CARGO_HOME=/home/dev/.cargo CARGO_TARGET_DIR=/var/tmp/cairn-audit-repro-WAybma/target-audit cargo test -p cairn-server --bin cairn rebuild_restores_a_multipart_row_part_layout_and_object_lock_sqlite -- --nocapture`
  - Result: `FAILED`; left `ObjectLockState { retention: None, legal_hold: false }`, right `Governance`/`Timestamp(100ms)` + `legal_hold: true`. This proves the in-memory double masks production behavior.
- **Runtime reproduction 2 (PR-04):**
  - Test added in the disposable copy: `audit_delete_key_preserves_significant_whitespace` in `crates/cairn-xml/src/tests.rs`, parsing `<Delete><Object><Key> x </Key></Object></Delete>` and asserting key `" x "`.
  - Command: `cargo test -p cairn-xml audit_delete_key_preserves_significant_whitespace -- --nocapture`
  - Result: `FAILED`; left `"x"`, right `" x "`.
- **Register update:** `AUDIT.md` Section 5 (ground truth) and Section 8 (audit history) gained one row each for this run, and the stale §4.7 installer-secret sentence was corrected. No source-code files were edited.
- **Scope limits:** no live server or browser was launched for this audit; no production credentials, network shares, external targets, or deployed services were touched. No full workspace gate was run; the earlier CI state is not re-asserted here.

## 11. Refuted, corrected, and excluded claims

- **Protocol STS oversize body drain/close gap — REFUTED as vulnerability.** Hyper 1.10.1 drains or closes the connection when the body receiver is dropped before EOF; no unread-framing/smuggling issue demonstrated. Optional consistency cleanup only.
- **Metadata "relaxed sync batches as new bug" — REFUTED as new bug.** Publication-only `synchronous=NORMAL` batches are documented accepted design (`docs/configuration.md:71`, `docs/storage-durability.md:146`); `relaxed` controls apply-time checks, not sync mode. The real Object Lock loss is STO-02; docs/comments should still be reconciled.
- **Storage path-based reads/probes vs descriptor wording — accepted/qualified.** `open_raw`/`probe`/sidecar rebuild use path-based opens; trusted-host filesystem model in `docs/security-errors.md:84` accepts host filesystem trust. No new host-trust finding; wording drift noted.
- **Storage sidecar owner mapping/journaled completion paths — no defect found** for current alias roles; future path roles need re-check.
- **Security S1 severity narrowed:** principals holding `PutBucketPolicy` are already broadly privileged; cleaner examples are sibling lifecycle/replication/BPA/ACL-read grants. `required:true` is preserved.
- **Console candidate sub-claim corrected:** upload progress callbacks do not repopulate the new bucket's upload list; the real race is the old `load()` overwriting the new listing and `uploading` staying true. `/system/endpoints` is hardened; only crypto-status success and STS bypass headers.
- **Protocol inline ACL candidate corrected:** normal multipart/copy paths do not consume client ACL; PutObject canned ACL, inline Object Lock headers, and inline tags remain the confirmed paths.
- **Known accepted limitations not re-reported as findings:** no in-process rate limiter (proxy/firewall accepted), single-node topology, SSE-KMS label-only (not per-tenant isolation), trusted-host Object Lock enforcement, OpenRC unsupported/systemd only, SSE `style-src 'unsafe-inline'` accepted for React inline styles, stateless console session cookie design (see NV-09), and intentional performance bounds noted in docs. Documentation drift is called out separately below.

## 12. Documentation drift found during verification

- `docs/deployment-kubernetes.md:116` uses nonexistent `CAIRN_PUBLIC_URL` (CON-06).
- `AUDIT.md` §4.7 previously said the installer printed the secret to stdout; current `install.sh:251-259` prints only the access key and restricted env-file path. The stale sentence was corrected in this run's register update.
- `docs/control-plane.md:106`/`124` overstate preview availability and same-origin/provenance behavior; endpoints require distinct origins and `CON-04` blocks media/PDF previews in normal deployment.
- `docs/security-pentest-2026-11.md:47` says all authenticated control responses carry full headers/no-store; crypto-status/STS exceptions (CON-07).
- Storage drift: `docs/storage-durability.md:330` says cleanup concurrency 8 while code uses 64; `sidecar_rebuild.rs:998-1000`/rebuild comments claim P2 sidecar refresh and UUIDv7 row ids; `docs/storage-durability.md:58-60` overstates validation of `.meta` files; `docs/storage-durability.md:182` missing-blob metric/repair wording not matched in inspected open path; `docs/scaling-limits.md:54-57,78-80` per-shard quota claims vs STO-15.
- Protocol drift: 16 MiB vs actual 8 MiB Complete XML cap; `s3-api.md` validation/streaming/KMS/versioning wording vs PR-05/06/07/PR-12; security-errors `Host` fail-closed wording vs SEC-09.
- Performance drift: blocking-pool separation and writer ceiling numbers (`docs/scaling-limits.md`, `docs/testing-performance.md`, `config.rs:228-230`) vs current code/evidence (PERF-18).

## 13. Coverage and no-finding areas

**Reviewed:** all seven domain areas above; the verifier reports include file-by-file coverage. No-finding or clean checks included:

- **Authentication/crypto/network:** SigV4 canonicalization/expiry/scope/session least-privilege (apart from SEC-09), streaming chunk signature chain, auth cache epoch invalidation, CRK1 envelope/AAD/nonces/zeroization, SSRF guard and all four outbound dialers, listener route matrix and console cookie/origin checks, management body/digest admission, STS policy composition, proxy provenance, TLS/config defaults.
- **Storage:** reflink ioctl wrapper, `namespace::open_beneath` flags/inode revalidation/symlink refusal, commit dir-sync coalescing, staging/owned_file/encode flush order, compression/gcm geometry/index bounds, reconcile flat/traversal/symlink rules, multipart claim recovery capacity/lock confirm, sidecar backfill identity, exact cleanup claims (apart from findings above).
- **Runtime:** replication claim fencing/ordering, remote multipart cleanup journal, webhook signing/SSRF/timeout wiring, TLS reload, readiness/concurrency budgets, proxy/endpoint parsing, lifecycle writer-side deletion guards, import permit/storage recovery shutdown ordering.
- **Performance:** writer group commit/WAL durability logic, object hot-path indexes/lookups, blob durability ordering/coalescing, range-read block selection, replication streaming budget/correctness, import paging/concurrency, lifecycle bounded paging, README benchmark table consistency.
- **Console/deployment:** release CI policy tests (`tests/release_policy.py`, `test_release_provenance.py`, `test_ci.py`) ran and passed; installer verification behavior and dedicated-header hardening on normal paths were checked; no new issue found in those areas beyond the listed low items.

## 14. Recommended remediation order

1. **Immediate security blockers:** SEC-02 import reserved-header spoofing, SEC-03 authorization/read TOCTOU, SEC-04 BPA write enforcement, SEC-01 dispatch/authorization ordering, STO-02 Object Lock rebuild (already reproduced), STO-05 sidecar incarnation, STO-01/F1 rebuild ordering, STO-03 rejected-write resurrection, STO-12/13/14 overlay races.
2. **Durability and state integrity:** STO-04, STO-06, STO-07, STO-08/09, STO-11, STO-17/18, RUN-01/02/03/04.
3. **User-facing correctness/security:** CON-01 PermissionBuilder, CON-02/03 bucket view races, SEC-05/06, protocol PR-01/02/04.
4. **Operational/performance:** PERF-01 delimiter listing, PERF-02 quota caching, PERF-03 blocking-pool separation, PERF-08 co-commit/batched webhooks, PERF-10/11 indexes, plus doc corrections.
5. **Design/measurement items:** NV-01 through NV-12 and PERF-18; obtain owner decisions on CONTRACT-adjacent items (overlay/control visibility, durable ordinary-write rejection journal, sidecar format version/incarnation, stateless console cookie) before changing architecture ceilings.

No source-code fixes were applied during the audit itself; remediation followed separately on 2026-12-17 (see §15). No releases, deployments, GitHub issues, or pushes were performed.

## 15. Post-audit remediation status — 2026-12-17

A four-lane parallel remediation pass fixed 77 of 81 confirmed findings. A follow-up independent panel (three reviewers, Q1–Q7) closed the remaining four owner/design-decision items and resolved the NV-02/NV-07 validation items. **All 81 confirmed findings (63 non-performance + 18 performance) are now fixed with regression tests**; NV-01, NV-02 and NV-07 are resolved by explicit panel decisions. No new Rust dependencies or configuration knobs were added, and no push, release, deployment or GitHub issue was performed. The integrated local `main` tree includes close-out commits `889a404`, `8fc4184`, `c3d5419`, `d7fa67a`, `38513b3`, `d10dfd6`, `e8664bc` and `0866df4`, plus this status/documentation update; SQLite schema is **v48** and libSQL/Turso schema is **v45**.

### Close-out decisions and implementation (Q1–Q7)

1. **STO-03 / Q1 — staged/committed metadata marker (unanimous A).** `ObjectMetadataRecord` carries an optional `staged` marker (`ObjectMetadataSeed::from_staged` marks staged; `from_existing`/legacy records default committed; committed serialization omits the marker so bytes remain v3-compatible, while old `deny_unknown_fields` readers reject staged records fail-closed). Rebuild skips staged records as expected skips and reclaims unreferenced staged files. Ordinary PUT/Copy/Complete finalize committed metadata only after the publication decision succeeds and before ACK (overlay-fast reserves its fold-queue acknowledgement slot before finalization, then disarms and acknowledges; synchronous paths submit the Writer publication first, disarm cleanup, then finalize). A finalize failure after a synchronous Writer row commit returns no ACK but preserves the live row/file; pre-publication finalize failures still abandon safely.
2. **STO-19 / Q2 — immutable bucket incarnation id (unanimous A).** `BucketIncarnationId` (unique 32-hex UUIDv7) lives on `Bucket` and the `buckets` rows. Append-only migrations add `buckets.incarnation_id`, uniquely backfill existing rows and add a unique index (SQLite v48; libSQL/Turso v45). All bucket creation paths mint a fresh id; overlay `Latest`, fold settlement, publication checks and sidecar rebuild bind the exact id. `StorageWritePlan.bucket_incarnation_id` is optional for legacy serialized plans with a conservative owner+created_at fallback; new plans require the exact id and never fall back. Sidecar record format is unchanged.
3. **STO-20 / NV-01 — protected rebuild paths (unanimous C).** `RebuildReport` returns `protected_paths` (normalized through `storage_alias_owner`); metadata read errors propagate and fail startup. `ProtectedReconcileOracle` prevents reconciliation from reclaiming failed rebuild data/metadata, preserving bytes while startup continues; staged records are excluded from protection. Protected paths are re-derived each startup; a metric `cairn_index_rebuild_protected_paths` and operator docs cover the behavior.
4. **PERF-16 / Q4 — shared-mutation submission (unanimous A).** `MetadataStore::submit_shared(Arc<Mutation>)` has a compatibility default that clones and delegates to `submit`, while every production/test backend and decorator (`SqliteMetadataStore`/sync Writer, `AsyncMetadataStore`/async Writer, `CachedMetadataStore`, `ShardedMetadataStore`, `InMemoryMetadataStore`) overrides it to apply the borrowed mutation directly. Apply paths (`cairn-meta/src/apply.rs`, `cairn-meta-async/src/apply.rs`, storage helpers, in-memory double) borrow `&Mutation`. Overlay fold items hold `Arc<Mutation>` and submit through `submit_shared` on success and retry, eliminating the publication deep clone; success/retry reuse the same Arc. The multi-shard activity-row split still reconstructs the per-bucket mutation without its activity row (documented narrow path); single-shard/per-bucket paths avoid cloning.
5. **NV-02 / Q5 — single-worker webhook invariant (majority B, 2–1).** The numbered webhook spec (`docs/replication.md` §20.6), `cairn-webhook/AGENTS.md`, trait/mutation/apply comments and the server's sole webhook spawn site/`webhook_loop` now state the single-node lock + one sequential delivery-loop prerequisite and that webhook claim leases carry no owner token/fencing generation. Concurrent webhook workers/processes are unsupported until claim-token fencing is implemented first. A structural test asserts the single spawn site; NV-04 at-least-once shutdown lease behavior remains documented.
6. **NV-07 / Q6 — concrete payload SHA-256 verification on bounded non-PUT bodies (unanimous A).** A single protocol helper (`drain_verified_body`) replaces every previous bounded-body `drain_body` call site across 12 handlers covering all 17 body-bearing S3 operations other than PutObject/UploadPart. When the effective `x-amz-content-sha256` is a concrete 64-ASCII-hex digest (trim/lowercase; duplicate headers follow SigV4 first-value selection), the body is hashed incrementally during collection and a mismatch returns `BadDigest` before parsing or any mutation. Absent headers, `UNSIGNED-PAYLOAD`, `STREAMING-*`, presigned and anonymous/unsigned requests are excluded; PutObject/UploadPart streaming, STS and management paths are untouched. Auth/authz ordering, `EntityTooLarge` precedence, memory bounds and stream-error handling are preserved, with table-driven tests across all 17 operations, header edge cases, malformed XML and auth-denied cases, plus docs in `s3-api.md`, `security-errors.md` and `auth.md`.
7. **Q7 — targeted measurements (unanimous A).** Release-mode local measurements on the integrated tree are recorded in `docs/benchmarks.md` §17 and raw summary `docs/performance-evidence/2026-12/q7-closeout-2026-12-17.txt`: STO-01 finalization cost, PERF-01 delimiter listing, PERF-02 quota caching, and explicit unmeasured status for M-1/M-3/M-4/M-5/M-6. No broad benchmark, throughput or soak rerun is claimed.

### Initial four-lane pass (provenance)

The initial pass merged `urgent → high → medium → low` onto local `main` (integration head `5ba38bc` plus schema/doc reconciliation): urgent fixed 11 of 12 (STO-03 deferred to the protocol-3 ordering decision); high fixed all 16 (including STO-06/07/15/17/18, PR-02, RUN-01/02, CON-01/02/03, PERF-01/02/03/08/10); medium fixed 26 with STO-20/NV-01 policy pending; low fixed all assigned findings except STO-19 and PERF-16, which were deferred to their schema/ownership API decisions. A delimiter-listing pagination regression in the PERF-01 optimization (duplicate `CommonPrefix` for keys `/` and `/a` at `max_keys=1`) was caught by `cairn-meta --test listing_oracle` and fixed during that integration.

### Validation performed on the final integrated tree

- `cargo fmt --all --check` — passed.
- `cargo clippy --workspace --all-targets -- -D warnings` and `--all-features` — both passed.
- `cargo test --workspace` (default features) — passed; `cargo test --workspace --all-features` — passed; `cargo test --workspace --doc` — passed.
- `python3 .github/scripts/docs_check.py` — passed.
- Web: `npm ci`, `npm run lint` (14 Node tests), `npm run build` — passed; `npm audit --omit=dev --audit-level=moderate` found 0 vulnerabilities; full `npm audit --audit-level=high` passed with one moderate dev-tooling `node-semver` advisory.
- `shellcheck -s sh install.sh tests/install.sh`, `sh tests/install.sh`, `tests/release_policy.py`, `tests/test_ci.py` — passed.
- `cargo audit` was not available in this environment (`cargo-audit` not installed); no dependencies or lockfile entries changed.

### Measured costs and accepted limits

- **STO-01 finalization is a material ordinary-PUT latency cost, reported plainly.** The STO-03 ordering adds a second durable metadata write/fsync before ACK: measured median +5,931 µs (+71% over the disabled control) for 4 KiB inline plaintext, +6,314 µs for 1 MiB inline plaintext, and +11,505 µs (+122%) for a 4 KiB encrypted sidecar object (`docs/benchmarks.md` §17.1). This is the correctness cost of durable committed metadata before acknowledgement; revisiting it requires an explicit durability-ordering decision, not a hidden cache/knob.
- **PERF-01 delimiter listing:** 1,000 distinct prefixes through the real handler took median 2,744.0 µs (100 prefixes 394.7 µs; 10× prefixes ≈6.95× wall), consistent with linear page work; the release unit test confirms one `fetch_rows` batch for 1,000 prefixes plus tail.
- **PERF-02 quota-presence caching:** metadata-only 2,000 bucket+user quota pairs fell from 23.91 µs/pair (4,000 misses) to 0.16 µs/pair (4,000 hits), ~150×; full 4 KiB PUT wall time was below host noise (median 15,423 vs 15,510 µs), with 900 cache hits vs 900 misses over 60 PUTs.
- **Unmeasured candidates:** M-1 (writer savepoint/PRAGMA/mutex), M-3 (DeleteObjects per-key amplification), M-4 (replication XML allocation), M-5 (CompleteMultipart duplicate work) and M-6 (linear compressed-index open) were not measured in this pass; M-6 remains the documented accepted linear open limitation. Limits: shared six-core host, no CPU pinning, single-node local release measurements, no network/concurrent-writer/throughput/soak coverage.
- **NV-02 boundary:** one sequential webhook loop under the node lock; no claim-token fencing exists yet, so a second concurrent worker/process is unsupported until that fencing is added. NV-04 lease/at-least-once shutdown behavior is unchanged and documented.
- **Schema reconciliation:** SQLite migrations end at v48 (v46 quota/import/multipart index; v47 outbox indexes; v48 bucket incarnation id) and libSQL/Turso at v45 (v43 quota/import/multipart index; v44 outbox indexes; v45 bucket incarnation id), with the semantic contract identical.
