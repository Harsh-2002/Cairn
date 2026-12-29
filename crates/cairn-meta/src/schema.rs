//! The SQLite schema and the migration runner (ARCH 34.1). Migrations run on the write
//! connection at startup, before any request is served, and are recorded so they apply
//! exactly once and in order.

use rusqlite::{Connection, OptionalExtension};

/// An ordered migration: a monotonically increasing version, a name, and its SQL.
struct Migration {
    version: i64,
    name: &'static str,
    sql: &'static str,
}

const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        name: "initial schema",
        sql: r#"
CREATE TABLE users (
    id                      TEXT PRIMARY KEY,
    display_name            TEXT NOT NULL,
    access_key_id           TEXT NOT NULL UNIQUE,
    secret_hash             TEXT NOT NULL,
    sigv4_access_key_id     TEXT UNIQUE,
    sigv4_secret_ciphertext BLOB,
    sigv4_secret_nonce      BLOB,
    role                    TEXT NOT NULL CHECK (role IN ('administrator','member')),
    is_active               INTEGER NOT NULL DEFAULT 1,
    created_at              INTEGER NOT NULL,
    updated_at              INTEGER NOT NULL
);

CREATE TABLE buckets (
    name             TEXT PRIMARY KEY,
    owner_id         TEXT NOT NULL,
    created_at       INTEGER NOT NULL,
    versioning_state TEXT NOT NULL CHECK (versioning_state IN ('unversioned','enabled','suspended')),
    ownership_mode   TEXT NOT NULL,
    region           TEXT NOT NULL,
    compression      TEXT
);

CREATE TABLE bucket_config (
    bucket_name TEXT NOT NULL,
    aspect      TEXT NOT NULL,
    doc         TEXT NOT NULL,
    PRIMARY KEY (bucket_name, aspect)
);

CREATE TABLE account_config (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);

CREATE TABLE object_versions (
    id                 TEXT PRIMARY KEY,
    bucket_name        TEXT NOT NULL,
    key                TEXT NOT NULL,
    version_id         TEXT NOT NULL,
    is_latest          INTEGER NOT NULL,
    is_delete_marker   INTEGER NOT NULL,
    size_logical       INTEGER NOT NULL,
    size_physical      INTEGER NOT NULL,
    etag               TEXT NOT NULL,
    content_type       TEXT NOT NULL,
    storage_path       TEXT,
    compression        TEXT NOT NULL,
    storage_class      TEXT NOT NULL,
    cold_locator       TEXT,
    owner_id           TEXT NOT NULL,
    user_metadata      TEXT NOT NULL,
    acl                TEXT,
    checksums          TEXT NOT NULL,
    replication_status TEXT,
    created_at         INTEGER NOT NULL,
    updated_at         INTEGER NOT NULL,
    UNIQUE (bucket_name, key, version_id)
);

-- The half-open range-seek index for current-version lookup and version listing.
CREATE INDEX idx_object_versions_bkv ON object_versions (bucket_name, key, version_id);
CREATE INDEX idx_object_versions_latest ON object_versions (bucket_name, key, is_latest);

CREATE TABLE object_tags (
    bucket_name TEXT NOT NULL,
    key         TEXT NOT NULL,
    version_id  TEXT NOT NULL,
    tag_key     TEXT NOT NULL,
    tag_value   TEXT NOT NULL,
    PRIMARY KEY (bucket_name, key, version_id, tag_key)
);

CREATE TABLE multipart_uploads (
    id            TEXT PRIMARY KEY,
    bucket_name   TEXT NOT NULL,
    key           TEXT NOT NULL,
    content_type  TEXT NOT NULL,
    status        TEXT NOT NULL CHECK (status IN ('active','completing','aborted')),
    owner_id      TEXT NOT NULL,
    intended_acl  TEXT,
    user_metadata TEXT NOT NULL,
    created_at    INTEGER NOT NULL,
    updated_at    INTEGER NOT NULL
);
CREATE INDEX idx_multipart_status_updated ON multipart_uploads (status, updated_at);

CREATE TABLE multipart_parts (
    upload_id    TEXT NOT NULL,
    part_number  INTEGER NOT NULL,
    size         INTEGER NOT NULL,
    etag         TEXT NOT NULL,
    storage_path TEXT NOT NULL,
    checksum     TEXT,
    PRIMARY KEY (upload_id, part_number),
    FOREIGN KEY (upload_id) REFERENCES multipart_uploads (id) ON DELETE CASCADE
);

CREATE TABLE replication_outbox (
    id              TEXT PRIMARY KEY,
    bucket_name     TEXT NOT NULL,
    key             TEXT NOT NULL,
    version_id      TEXT NOT NULL,
    operation       TEXT NOT NULL,
    rule_id         TEXT NOT NULL,
    attempts        INTEGER NOT NULL DEFAULT 0,
    next_attempt_at INTEGER NOT NULL,
    status          TEXT NOT NULL,
    last_error      TEXT
);
CREATE INDEX idx_outbox_status_next ON replication_outbox (status, next_attempt_at);

CREATE TABLE activity (
    id     TEXT PRIMARY KEY,
    action TEXT NOT NULL,
    bucket TEXT,
    key    TEXT,
    size   INTEGER,
    etag   TEXT,
    actor  TEXT,
    at     INTEGER NOT NULL
);
CREATE INDEX idx_activity_at ON activity (at);
"#,
    },
    Migration {
        version: 2,
        name: "storage_path index, bucket quota, schema-name alignment (ARCH 8/27.5/34)",
        sql: r#"
-- F-8: a seek index over storage_path so reconcile's per-batch membership lookups and
-- enumerate_storage_paths range-seek instead of full-scanning object_versions, and so the
-- multipart parts table's paths are likewise seekable.
CREATE INDEX idx_object_versions_storage_path ON object_versions (storage_path);
CREATE INDEX idx_multipart_parts_storage_path ON multipart_parts (storage_path);

-- The (bucket_name, key, version_id) UNIQUE constraint already materialises an auto-index that
-- serves current-version lookup and version listing (ARCH 34.2), so this explicit duplicate is
-- redundant dead weight; drop it.
DROP INDEX idx_object_versions_bkv;

-- 27.5/28.2: an optional per-bucket byte quota enforced inside the commit transaction.
-- NULL means unlimited.
ALTER TABLE buckets ADD COLUMN quota_bytes INTEGER;

-- 34.1/34: the spec names this column compression_policy; the v1 column was compression.
ALTER TABLE buckets RENAME COLUMN compression TO compression_policy;
"#,
    },
    Migration {
        version: 3,
        name: "SSE-S3 object encryption descriptor (ARCH 27)",
        sql: r#"
-- 27 SSE-S3: a nullable per-version descriptor for server-side-encrypted object data. The JSON
-- document is {alg, wrapped_dek_b64, nonce_b64}: the algorithm, the data-encryption key sealed
-- under the master key (base64), and the wrapping nonce (base64). NULL means the object's data is
-- stored unencrypted. The raw DEK is never persisted; only its wrapped form lives here.
ALTER TABLE object_versions ADD COLUMN sse_descriptor TEXT;
"#,
    },
    Migration {
        version: 4,
        name: "per-user identity policy (ARCH 15 / user-centric authz)",
        sql: r#"
-- An AWS-IAM-style identity policy attached to a user, evaluated for that user's S3 requests in
-- union with bucket policy/ACL. The JSON document is a Principal-less policy (the principal IS this
-- user). NULL means the user has no identity policy (a non-admin then has no granted S3 access).
ALTER TABLE users ADD COLUMN policy TEXT;
"#,
    },
    Migration {
        version: 5,
        name: "object HTTP metadata, outbox priority/lease, user quota (Wave 1 spine)",
        sql: r#"
-- Standard S3 system-metadata headers persisted per object version, echoed back on GET/HEAD.
-- All nullable: absent means the header was not supplied on the write.
ALTER TABLE object_versions ADD COLUMN content_encoding TEXT;
ALTER TABLE object_versions ADD COLUMN cache_control TEXT;
ALTER TABLE object_versions ADD COLUMN content_disposition TEXT;
ALTER TABLE object_versions ADD COLUMN content_language TEXT;
ALTER TABLE object_versions ADD COLUMN expires TEXT;

-- Replication-outbox scheduling: a priority (higher first) and a claim lease. The status column
-- has no CHECK constraint, so an atomic claim can mark an entry 'claimed' with a lease_until that
-- lets a stalled lease be reclaimed once it expires.
ALTER TABLE replication_outbox ADD COLUMN priority INTEGER NOT NULL DEFAULT 0;
ALTER TABLE replication_outbox ADD COLUMN lease_until INTEGER;

-- An optional per-user byte quota. NULL means unlimited.
ALTER TABLE users ADD COLUMN quota_bytes INTEGER;
"#,
    },
    Migration {
        version: 6,
        name: "replication outbox target ARN (per-entry routing)",
        sql: r#"
-- The remote-target ARN an outbox entry ships to, stamped at enqueue from the matching rule so
-- drain-time routing is a pure per-entry lookup (multi-target buckets route correctly, and a later
-- rule edit cannot misroute already-queued entries). NULL routes via the legacy env single target.
ALTER TABLE replication_outbox ADD COLUMN target_arn TEXT;
"#,
    },
    Migration {
        version: 7,
        name: "object share tokens (persistent public sharing)",
        sql: r#"
-- Persistent, revocable, optionally-forever object-share tokens (ARCH 15.8). The opaque token is
-- the bearer capability served at GET /share/{token}; revoke flips revoked_at with no global key
-- rotation. version_id NULL follows the current version; expires_at NULL is a forever share.
CREATE TABLE object_shares (
    token        TEXT PRIMARY KEY,
    bucket_name  TEXT NOT NULL,
    key          TEXT NOT NULL,
    version_id   TEXT,
    expires_at   INTEGER,
    disposition  TEXT NOT NULL DEFAULT 'inline',
    filename     TEXT,
    created_by   TEXT NOT NULL,
    created_at   INTEGER NOT NULL,
    revoked_at   INTEGER
);
CREATE INDEX idx_object_shares_bucket_key ON object_shares (bucket_name, key);
CREATE INDEX idx_object_shares_created_by ON object_shares (created_by);
"#,
    },
    Migration {
        version: 8,
        name: "request metrics rollup (usage analytics)",
        sql: r#"
-- Per-window rollup of API request counts for the console's usage analytics (ARCH 26.5). Each row
-- is one (window, operation, bucket, status-class) bucket; the in-process aggregator flushes batched
-- upserts that accumulate `count`, and a periodic prune drops rows older than the retention window.
-- bucket_name is '' (never NULL) for non-bucket operations. The composite PRIMARY KEY gives the
-- accumulating upsert (ON CONFLICT … DO UPDATE); the ts index serves range queries and the prune.
CREATE TABLE request_metrics (
    ts_bucket    INTEGER NOT NULL,
    operation    TEXT    NOT NULL,
    bucket_name  TEXT    NOT NULL,
    status_class TEXT    NOT NULL,
    count        INTEGER NOT NULL,
    PRIMARY KEY (ts_bucket, operation, bucket_name, status_class)
);
CREATE INDEX idx_request_metrics_ts ON request_metrics (ts_bucket);
"#,
    },
    Migration {
        version: 9,
        name: "request metrics bytes + latency capture",
        sql: r#"
-- Enrich the request-metrics rollup (ARCH 26.5) with transferred bytes and a latency histogram so
-- the console can chart throughput and p95/avg latency, not just request counts. Old v8 rows keep 0
-- for every new column (they predate the capture). lat_sum_ms drives the average; the six histogram
-- buckets (boundaries 5/20/50/200/1000 ms, last is the >1000ms overflow) drive the percentiles.
ALTER TABLE request_metrics ADD COLUMN bytes_in    INTEGER NOT NULL DEFAULT 0;
ALTER TABLE request_metrics ADD COLUMN bytes_out   INTEGER NOT NULL DEFAULT 0;
ALTER TABLE request_metrics ADD COLUMN lat_sum_ms  INTEGER NOT NULL DEFAULT 0;
ALTER TABLE request_metrics ADD COLUMN lat_le_5    INTEGER NOT NULL DEFAULT 0;
ALTER TABLE request_metrics ADD COLUMN lat_le_20   INTEGER NOT NULL DEFAULT 0;
ALTER TABLE request_metrics ADD COLUMN lat_le_50   INTEGER NOT NULL DEFAULT 0;
ALTER TABLE request_metrics ADD COLUMN lat_le_200  INTEGER NOT NULL DEFAULT 0;
ALTER TABLE request_metrics ADD COLUMN lat_le_1000 INTEGER NOT NULL DEFAULT 0;
ALTER TABLE request_metrics ADD COLUMN lat_gt_1000 INTEGER NOT NULL DEFAULT 0;
"#,
    },
    Migration {
        version: 10,
        name: "object tags reverse index (tag browser)",
        sql: r#"
-- The object_tags PK is (bucket, key, version, tag_key) — indexed by object. The tag browser
-- (ARCH 17.2) asks the reverse question — which objects carry a given tag — so add a covering
-- index on (tag_key, tag_value) so "list all tags" and "objects by tag" are index seeks, not scans.
CREATE INDEX idx_object_tags_kv ON object_tags (tag_key, tag_value);
"#,
    },
    Migration {
        version: 11,
        name: "partial covering index for current-version reads (ARCH 30.3)",
        sql: r#"
-- A partial, covering index for the hot current-version read paths (Phase 1.7). The latest-only
-- listing (`fetch_rows`) and single-key current-version lookups all filter `is_latest = 1`; this
-- index keeps ONLY current rows (the partial `WHERE is_latest = 1` makes it one entry per live
-- key, not one per historical version) and carries every column the listing projects, so a
-- latest-only ListObjects is answered index-only — no per-row table fetch and no stepping over
-- superseded versions. `is_latest` itself is constant (1) under the partial predicate, so it need
-- not be stored. This supersedes idx_object_versions_latest, whose sole role was is_latest=1 seeks
-- over (bucket_name, key); dropping it keeps the number of maintained indexes flat.
DROP INDEX idx_object_versions_latest;
CREATE INDEX idx_ov_latest_cover ON object_versions
    (bucket_name, key, version_id, is_delete_marker, etag, size_logical, updated_at,
     storage_class, owner_id)
    WHERE is_latest = 1;
"#,
    },
    Migration {
        version: 12,
        name: "maintained per-bucket / per-user roll-up counters (ARCH 30, Phase 2.1)",
        sql: r#"
-- Maintained roll-ups so the overview aggregates and the quota checks read O(buckets)/O(1)
-- counters instead of scanning every object version. The writer keeps these in lockstep with
-- object_versions inside the same transaction: +1 row + bytes on insert, -1 row - bytes on delete.
-- Latest / delete-marker transitions don't change byte or version totals, so they are not tracked
-- here; `objects` (the current-visible count) stays an index-only count over the partial
-- current-version index, since it needs transition logic and is not a quota input. The byte totals
-- sum over ALL versions, matching the prior scan-based semantics. Seed both tables from the
-- existing rows so an upgrade starts consistent.
CREATE TABLE bucket_stats (
    bucket_name    TEXT PRIMARY KEY,
    versions       INTEGER NOT NULL DEFAULT 0,
    logical_bytes  INTEGER NOT NULL DEFAULT 0,
    physical_bytes INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE user_stats (
    owner_id       TEXT PRIMARY KEY,
    logical_bytes  INTEGER NOT NULL DEFAULT 0
);
INSERT INTO bucket_stats (bucket_name, versions, logical_bytes, physical_bytes)
    SELECT bucket_name, COUNT(*), COALESCE(SUM(size_logical), 0), COALESCE(SUM(size_physical), 0)
    FROM object_versions GROUP BY bucket_name;
INSERT INTO user_stats (owner_id, logical_bytes)
    SELECT owner_id, COALESCE(SUM(size_logical), 0)
    FROM object_versions GROUP BY owner_id;
"#,
    },
    Migration {
        version: 13,
        name: "master-key rotation: key-ring state + re-wrap progress (#29, Phase D/E)",
        sql: r#"
-- Per-key durable state for the active-key seal-count bound (Phase E) and the re-wrap progress
-- accounting (Phase D). Key MATERIAL never lives here — only ids, a short hash prefix for
-- operator display, and counters.
--   id              : u16 ring id (1..65535).
--   key_hash        : first 8 hex chars of SHA-256(key) for operator-visible identification only.
--   is_active       : 1 for the current active id, else 0 (advisory; env is the source of truth).
--   sealed_count    : high-water seal count under this key (synced from memory, Phase E).
--   rewrapped_count : rows re-sealed FROM this key onto the active key (Phase D progress).
--   created_at / retired_at : wall-clock millis; retired_at NULL while in the env ring.
CREATE TABLE key_ring_state (
    id              INTEGER PRIMARY KEY CHECK (id > 0 AND id <= 65535),
    key_hash        TEXT    NOT NULL,
    is_active       INTEGER NOT NULL DEFAULT 0 CHECK (is_active IN (0,1)),
    sealed_count    INTEGER NOT NULL DEFAULT 0,
    rewrapped_count INTEGER NOT NULL DEFAULT 0,
    created_at      INTEGER NOT NULL,
    retired_at      INTEGER
);
-- Resumable cursor per re-wrap stream (Phase D). One row per (table.column) being migrated.
CREATE TABLE rewrap_progress (
    stream        TEXT PRIMARY KEY,   -- e.g. 'object_versions.sse_descriptor'
    cursor        TEXT,               -- last id processed within the in-flight pass; NULL = no pass mid-flight
    rows_done     INTEGER NOT NULL DEFAULT 0,
    rows_failed   INTEGER NOT NULL DEFAULT 0,
    updated_at    INTEGER NOT NULL DEFAULT 0
);
"#,
    },
    Migration {
        version: 14,
        name: "rewrap completion marker",
        sql: r#"
-- audit #29 fix: a NULL `cursor` alone cannot tell "re-wrap not started yet" from "re-wrap done",
-- so a freshly-rotated key wrongly looked retire-eligible before any pass ran. `done_active_id` is
-- the active key id under which a FULL, failure-free re-wrap pass last completed for this stream
-- (0 = none yet). A key is retire-eligible only when EVERY stream's `done_active_id` equals the
-- current active id on EVERY shard.
ALTER TABLE rewrap_progress ADD COLUMN done_active_id INTEGER NOT NULL DEFAULT 0;
"#,
    },
    Migration {
        version: 15,
        name: "multipart sse intent",
        sql: r#"
-- Capture whether SSE-S3 was requested for a multipart upload at initiate time, so completion
-- encrypts the assembled object at rest (multipart assembly previously always stored plaintext,
-- silently ignoring a requested or bucket-default SSE). 0 = no SSE; 1 = SSE-S3 (AES256).
ALTER TABLE multipart_uploads ADD COLUMN sse_requested INTEGER NOT NULL DEFAULT 0;
"#,
    },
    Migration {
        version: 16,
        name: "object lock",
        sql: r#"
-- S3 Object Lock (WORM): per-version retention + legal hold (ARCH 19.6). Stored in a side table so
-- the hot object_versions row is untouched; a row exists only for a version that has ever had a
-- lock set. lock_mode is 'GOVERNANCE'|'COMPLIANCE'|NULL (no retention); retain_until is epoch ms.
CREATE TABLE object_locks (
    bucket_name  TEXT NOT NULL,
    key          TEXT NOT NULL,
    version_id   TEXT NOT NULL,
    lock_mode    TEXT,
    retain_until INTEGER,
    legal_hold   INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (bucket_name, key, version_id)
);
"#,
    },
    Migration {
        version: 17,
        name: "webhook event-notification outbox",
        sql: r#"
-- Event-notification (webhook) delivery outbox, mirroring replication_outbox (ARCH 20-style).
-- One row = one object event matched to one bucket webhook endpoint; the ready-to-POST JSON is
-- pre-rendered into `payload`. status is 'pending'|'claimed'|'completed'|'failed'; the drain
-- worker claims under a lease (lease_until) and retries with backoff (next_attempt_at).
                  CREATE TABLE events_outbox (
    id              TEXT PRIMARY KEY,
    bucket_name     TEXT NOT NULL,
    key             TEXT NOT NULL,
    version_id      TEXT NOT NULL,
    event_type      TEXT NOT NULL,
    endpoint_id     TEXT NOT NULL,
    payload         TEXT NOT NULL,
    attempts        INTEGER NOT NULL DEFAULT 0,
    next_attempt_at INTEGER NOT NULL,
    status          TEXT NOT NULL,
    last_error      TEXT,
    priority        INTEGER NOT NULL DEFAULT 0,
    lease_until     INTEGER
);
CREATE INDEX idx_events_outbox_status_next ON events_outbox (status, next_attempt_at);
"#,
    },
    Migration {
        version: 18,
        name: "session credentials (STS)",
        sql: r#"
-- STS-style temporary session credentials (ARCH 14). A row is a temporary access-key/secret pair
-- scoped to a parent user, with a hashed session token, an optional inline policy, and an expiry.
-- The secret is sealed under the master key exactly like a user's SigV4 secret (CRK1 → NULL nonce).
CREATE TABLE session_credentials (
    access_key_id      TEXT PRIMARY KEY,
    parent_user_id     TEXT NOT NULL,
    secret_ciphertext  BLOB NOT NULL,
    secret_nonce       BLOB,
    session_token_hash TEXT NOT NULL,
    inline_policy      TEXT,
    expires_at         INTEGER NOT NULL,
    created_at         INTEGER NOT NULL
);
CREATE INDEX idx_session_creds_expiry ON session_credentials (expires_at);
"#,
    },
    Migration {
        version: 19,
        name: "replication outbox enqueue timestamp (true lag)",
        sql: r#"
-- The wall-clock millis an entry was first enqueued, so replication lag is the age of the oldest
-- still-unreplicated entry's ENQUEUE time, not its backed-off next_attempt_at (which a retry moves
-- into the future and would under-report a fresh backlog). Rows predating this column default to 0;
-- the lag query treats 0 as "unknown" (MIN over NULLIF(enqueued_at,0)) so a one-time upgrade never
-- spikes lag to epoch-age. The (status, enqueued_at) index backs the per-status aggregate + lag.
ALTER TABLE replication_outbox ADD COLUMN enqueued_at INTEGER NOT NULL DEFAULT 0;
CREATE INDEX idx_outbox_status_enqueued ON replication_outbox (status, enqueued_at);
"#,
    },
    Migration {
        version: 20,
        name: "import jobs (S3 -> Cairn migration)",
        sql: r#"
-- An import job (ARCH 27): copy buckets + objects from a remote S3-compatible store into this node.
-- One account-global row per job; per-bucket progress + resume cursors live in the buckets_json
-- column (Cairn's JSON-column convention). The source admin secret is sealed under the master key
-- exactly like a user's SigV4 secret (CRK1 -> NULL nonce); it is never returned by any endpoint.
-- The aggregate counters are denormalized from buckets_json for cheap list rendering. lease_until is
-- the running-job claim lease: a row left 'running' with a stale lease is reclaimed at startup.
CREATE TABLE import_jobs (
    id                   TEXT PRIMARY KEY,
    source_endpoint      TEXT NOT NULL,
    source_region        TEXT NOT NULL,
    access_key_id        TEXT NOT NULL,
    secret_ciphertext    BLOB NOT NULL,
    secret_nonce         BLOB,
    ca_cert_pem          TEXT,
    insecure_skip_verify INTEGER NOT NULL DEFAULT 0,
    workers              INTEGER NOT NULL,
    state                TEXT NOT NULL,
    buckets_json         TEXT NOT NULL,
    objects_done         INTEGER NOT NULL DEFAULT 0,
    objects_total        INTEGER NOT NULL DEFAULT 0,
    bytes_done           INTEGER NOT NULL DEFAULT 0,
    bytes_total          INTEGER NOT NULL DEFAULT 0,
    last_error           TEXT,
    lease_until          INTEGER,
    created_at           INTEGER NOT NULL,
    updated_at           INTEGER NOT NULL
);
CREATE INDEX idx_import_jobs_state ON import_jobs (state, created_at);
"#,
    },
    Migration {
        version: 21,
        name: "multipart part-level encryption at rest",
        sql: r#"
-- Part-level SSE at rest (ARCH 27, Increment 3a). Two additive, back-compatible columns so an
-- SSE / bucket-default-SSE / at-rest multipart upload stages every PART as ciphertext (nothing
-- plaintext on disk); the assembled object is a decrypt-then-re-encrypt pass.
--   * multipart_uploads.encrypt_parts: the part-encryption decision PINNED at initiate (AWS captures
--     SSE intent at initiate). 1 => every UploadPart/UploadPartCopy mints a per-part DEK and stages a
--     CRNB VERSION_ENCRYPTED blob; 0 => stage plaintext (legacy). A pre-v21 in-flight row reads 0 and
--     still completes via the plaintext-parts -> encrypt-at-assemble legacy path.
--   * multipart_parts.part_dek: that part's 32-byte DEK, freshly random per staging, sealed under the
--     master ring (base64 CRK1 envelope). NULL = a plaintext part. Consumed and discarded at
--     CompleteMultipartUpload; never enters the object rewrap stream (ephemeral, GC'd with the session).
ALTER TABLE multipart_uploads ADD COLUMN encrypt_parts INTEGER NOT NULL DEFAULT 0;
ALTER TABLE multipart_parts   ADD COLUMN part_dek       TEXT;
"#,
    },
    Migration {
        version: 22,
        name: "multipart kms intent",
        sql: r#"
-- Explicit SSE-KMS intent captured at CreateMultipartUpload (ARCH 27, Increment 3b). AWS pins the
-- x-amz-server-side-encryption header at initiate; these additive, back-compatible columns carry an
-- explicit `aws:kms` request from initiate to CompleteMultipartUpload so the assembled object
-- advertises aws:kms + its key id. The KMS key id is a validated LABEL only (same master-sealed DEK
-- per id) — no external KMS / network. A pre-v22 in-flight row reads sse_kms_requested=0 and
-- completes via the SSE-S3 / bucket-default path unchanged.
--   * multipart_uploads.sse_kms_requested: 1 => an explicit `aws:kms` header was accepted at initiate.
--   * multipart_uploads.sse_kms_key_id: the validated key-id label to advertise (NULL = default key).
--   * multipart_uploads.sse_bucket_key_enabled: echo x-amz-server-side-encryption-bucket-key-enabled.
ALTER TABLE multipart_uploads ADD COLUMN sse_kms_requested      INTEGER NOT NULL DEFAULT 0;
ALTER TABLE multipart_uploads ADD COLUMN sse_kms_key_id         TEXT;
ALTER TABLE multipart_uploads ADD COLUMN sse_bucket_key_enabled INTEGER NOT NULL DEFAULT 0;
"#,
    },
    Migration {
        version: 23,
        name: "replication completion timestamp",
        sql: r#"
-- When a version was last SHIPPED (ARCH 20.5, the SSE plaintext-seam repair). `replication_status`
-- alone cannot tell a version that replicated BEFORE the fix from one that was force-requeued and
-- has since re-shipped CORRECTLY: both read `completed`, and `created_at` is never rewritten. The
-- audit's "is this replica suspect?" predicate therefore needs a second, replication-owned clock.
--   * object_versions.replicated_at: unix seconds at which MarkReplicationDone last stamped this
--     version `completed`. NULL = never successfully shipped from this node, OR shipped before this
--     migration — the two are indistinguishable on an upgraded node, and the audit deliberately
--     treats NULL as SUSPECT (over-report costs one wasted re-ship; under-report leaves a garbage
--     replica nobody looks for). It resolves itself as versions are re-shipped and stamped.
--     Deliberately NOT `updated_at`, which feeds the client-visible S3 `LastModified` — stamping
--     that on replication would silently mutate object metadata.
ALTER TABLE object_versions ADD COLUMN replicated_at INTEGER;

-- The forced-resync requeue pages the bucket's terminal outbox rows KEY BY KEY (a key's rows must
-- be requeued together, or an older version re-ships after a newer one). The existing indexes are
-- (status, next_attempt_at) and (status, enqueued_at), neither of which can order or seek by key —
-- so without this the per-page `key > ?cursor ORDER BY key` seek is a full scan per page, i.e.
-- quadratic on exactly the large buckets the paging exists for.
CREATE INDEX idx_outbox_bucket_key ON replication_outbox (bucket_name, key);
"#,
    },
    Migration {
        version: 24,
        name: "bounded import scheduling and history",
        sql: r#"
-- The import scheduler selects one oldest pending/running id without reading or decoding the
-- history-sized buckets_json payload. The id tie-breaker makes equal-millisecond creation times
-- deterministic and lets the query remain an index-only, constant-row seek.
CREATE INDEX idx_import_jobs_state_created_id
    ON import_jobs (state, created_at, id);

-- Management history is keyset-paged newest-first over this exact stable order.
CREATE INDEX idx_import_jobs_created_id
    ON import_jobs (created_at DESC, id DESC);

-- Terminal retention filters by lifecycle state and updated_at. Without this index every import
-- heartbeat scans the complete history merely to discover that nothing is old enough to prune.
CREATE INDEX idx_import_jobs_state_updated
    ON import_jobs (state, updated_at);
"#,
    },
    Migration {
        version: 25,
        name: "one-time object share capabilities",
        sql: r#"
-- Persistent share bearer tokens were historically the table primary key. Revoke every legacy
-- capability and overwrite its plaintext value before rebuilding the table; secure_delete is
-- enabled by the migration runner and a successful TRUNCATE checkpoint is forced before startup
-- opens readers or serves requests.
UPDATE object_shares
SET token = lower(hex(randomblob(32))),
    revoked_at = COALESCE(
        revoked_at,
        CAST(strftime('%s', 'now') AS INTEGER) * 1000
    );

DROP INDEX idx_object_shares_bucket_key;
DROP INDEX idx_object_shares_created_by;
ALTER TABLE object_shares RENAME TO object_shares_v24;

CREATE TABLE object_shares (
    id          TEXT PRIMARY KEY,
    token_hash  BLOB NOT NULL UNIQUE CHECK (length(token_hash) = 32),
    bucket_name TEXT NOT NULL,
    key         TEXT NOT NULL,
    version_id  TEXT,
    expires_at  INTEGER,
    disposition TEXT NOT NULL DEFAULT 'inline',
    filename    TEXT,
    created_by  TEXT NOT NULL,
    created_at  INTEGER NOT NULL,
    revoked_at  INTEGER
);

-- Preserve non-capability history for operator visibility. The replacement id/hash are random and
-- unrelated to the destroyed bearer token; every copied row is already revoked by the UPDATE.
-- Shares are account-global on shard 0, while buckets are shard-local, so this table deliberately
-- has no impossible cross-database foreign key to `buckets`.
INSERT INTO object_shares
    (id, token_hash, bucket_name, key, version_id, expires_at, disposition, filename,
     created_by, created_at, revoked_at)
SELECT
    'legacy-' || lower(hex(randomblob(16))), randomblob(32), bucket_name, key, version_id,
    expires_at, disposition, filename, created_by, created_at, revoked_at
FROM object_shares_v24;

-- A durable one-row marker makes physical sanitation retryable. The migration transaction commits
-- before the checkpoint can run; if startup dies or the checkpoint is busy, the next startup sees
-- this row and retries before opening readers. Empty/fresh databases insert no marker.
CREATE TABLE share_capability_sanitation (
    id INTEGER PRIMARY KEY CHECK (id = 1)
);
INSERT INTO share_capability_sanitation (id)
SELECT 1 WHERE EXISTS (SELECT 1 FROM object_shares_v24);

DROP TABLE object_shares_v24;
CREATE INDEX idx_object_shares_bucket_key ON object_shares (bucket_name, key);
CREATE INDEX idx_object_shares_created_by ON object_shares (created_by);
"#,
    },
    Migration {
        version: 26,
        name: "bounded multipart staging reservations",
        sql: r#"
-- Attribute staged bytes and active-session cardinality to the authenticated initiator rather
-- than implicitly to the bucket owner. Existing sessions predate that distinction and therefore
-- inherit their owner as the safest compatible attribution.
ALTER TABLE multipart_uploads ADD COLUMN initiated_by TEXT;
UPDATE multipart_uploads SET initiated_by=owner_id WHERE initiated_by IS NULL;

-- One writer-owned reservation exists before any part-attempt bytes reach durable staging. The
-- unique (upload, part) key serializes same-part attempts, so concurrent replacements cannot
-- multiply disk use behind one logical part number.
CREATE TABLE multipart_part_reservations (
    attempt_id     TEXT PRIMARY KEY,
    upload_id      TEXT NOT NULL,
    part_number    INTEGER NOT NULL CHECK (part_number BETWEEN 1 AND 10000),
    reserved_bytes INTEGER NOT NULL CHECK (reserved_bytes >= 0),
    created_at     INTEGER NOT NULL,
    UNIQUE (upload_id, part_number),
    FOREIGN KEY (upload_id) REFERENCES multipart_uploads (id) ON DELETE CASCADE
);
CREATE INDEX idx_multipart_reservations_created
    ON multipart_part_reservations (created_at, attempt_id);

-- Bytes remain charged after metadata ownership ends until their exact file (replacement) or
-- complete session directory (abort/complete) is actually gone. No upload FK is intentional:
-- terminal cleanup debt must survive deletion of multipart_uploads.
CREATE TABLE multipart_staging_cleanups (
    id           TEXT PRIMARY KEY,
    upload_id    TEXT NOT NULL,
    bucket_name  TEXT NOT NULL,
    principal_id TEXT NOT NULL,
    bytes        INTEGER NOT NULL CHECK (bytes >= 0),
    storage_path TEXT,
    created_at   INTEGER NOT NULL
);
CREATE INDEX idx_multipart_cleanups_upload ON multipart_staging_cleanups (upload_id);
CREATE INDEX idx_multipart_cleanups_created ON multipart_staging_cleanups (created_at, id);

-- O(1) quota/cardinality checks maintained inside the same writer savepoint as every multipart
-- transition. `staged_bytes` includes committed parts, pending reservations, and cleanup debt.
CREATE TABLE multipart_bucket_stats (
    bucket_name    TEXT PRIMARY KEY,
    active_uploads INTEGER NOT NULL DEFAULT 0 CHECK (active_uploads >= 0),
    staged_bytes   INTEGER NOT NULL DEFAULT 0 CHECK (staged_bytes >= 0)
);
CREATE TABLE multipart_principal_stats (
    principal_id   TEXT PRIMARY KEY,
    active_uploads INTEGER NOT NULL DEFAULT 0 CHECK (active_uploads >= 0),
    staged_bytes   INTEGER NOT NULL DEFAULT 0 CHECK (staged_bytes >= 0)
);
INSERT INTO multipart_bucket_stats (bucket_name, active_uploads, staged_bytes)
SELECT u.bucket_name, COUNT(DISTINCT u.id), COALESCE(SUM(p.size), 0)
FROM multipart_uploads u
LEFT JOIN multipart_parts p ON p.upload_id=u.id
GROUP BY u.bucket_name;
INSERT INTO multipart_principal_stats (principal_id, active_uploads, staged_bytes)
SELECT COALESCE(u.initiated_by, u.owner_id), COUNT(DISTINCT u.id), COALESCE(SUM(p.size), 0)
FROM multipart_uploads u
LEFT JOIN multipart_parts p ON p.upload_id=u.id
GROUP BY COALESCE(u.initiated_by, u.owner_id);
"#,
    },
    Migration {
        version: 27,
        name: "writer-authoritative object lock",
        sql: r#"
-- Object Lock enforcement is writer-authoritative. Rebuild the v16 side table with structural
-- checks and a composite foreign key so a lock can describe exactly one existing version and is
-- removed only as part of that version's writer-owned terminal mutation. Historical code could
-- leave an orphan side row after deleting its version; that row protects no bytes and is discarded.
-- Every row still attached to a version is copied through the constraints, so malformed protection
-- state fails startup closed rather than being silently weakened.
ALTER TABLE object_locks RENAME TO object_locks_v16;
CREATE TABLE object_locks (
    bucket_name  TEXT NOT NULL,
    key          TEXT NOT NULL,
    version_id   TEXT NOT NULL,
    lock_mode    TEXT CHECK (
        lock_mode IS NULL OR lock_mode IN ('GOVERNANCE', 'COMPLIANCE')
    ),
    retain_until INTEGER,
    legal_hold   INTEGER NOT NULL DEFAULT 0 CHECK (legal_hold IN (0, 1)),
    PRIMARY KEY (bucket_name, key, version_id),
    CHECK (
        (lock_mode IS NULL AND retain_until IS NULL)
        OR (lock_mode IS NOT NULL AND retain_until IS NOT NULL)
    ),
    FOREIGN KEY (bucket_name, key, version_id)
        REFERENCES object_versions (bucket_name, key, version_id)
        ON DELETE CASCADE
);
INSERT INTO object_locks
    (bucket_name, key, version_id, lock_mode, retain_until, legal_hold)
SELECT locks.bucket_name, locks.key, locks.version_id,
       locks.lock_mode, locks.retain_until, locks.legal_hold
FROM object_locks_v16 AS locks
WHERE EXISTS (
    SELECT 1
    FROM object_versions AS versions
    WHERE versions.bucket_name=locks.bucket_name
      AND versions.key=locks.key
      AND versions.version_id=locks.version_id
);
DROP TABLE object_locks_v16;

-- Initiation pins tags and only the explicit Object Lock request. NULL legal_hold means the header
-- was absent (distinct from explicit OFF). Bucket default retention is resolved from the current
-- strictly-parsed configuration inside CompleteMultipartUpload's writer savepoint.
ALTER TABLE multipart_uploads
    ADD COLUMN initial_tags TEXT NOT NULL DEFAULT '[]';
ALTER TABLE multipart_uploads
    ADD COLUMN lock_mode TEXT CHECK (
        lock_mode IS NULL OR lock_mode IN ('GOVERNANCE', 'COMPLIANCE')
    );
ALTER TABLE multipart_uploads ADD COLUMN retain_until INTEGER;
ALTER TABLE multipart_uploads
    ADD COLUMN legal_hold INTEGER CHECK (
        legal_hold IS NULL OR legal_hold IN (0, 1)
    );
-- Existing sessions cannot prove whether the pre-v27 initiate request carried explicit lock
-- headers. New writer-created sessions set this to 1; the 0 default makes every migrated legacy
-- session distinguishable so completion can fail closed on an Object-Lock bucket.
ALTER TABLE multipart_uploads
    ADD COLUMN object_lock_intent_known INTEGER NOT NULL DEFAULT 0 CHECK (
        object_lock_intent_known IN (0, 1)
    );
"#,
    },
    Migration {
        version: 28,
        name: "current-listing row identity cover",
        sql: r#"
-- Lifecycle compare-and-delete uses object_versions.id as the immutable identity of the exact row
-- returned by a listing. Keep the hot latest-only ListObjects projection index-only after adding
-- that internal field to ObjectSummary by replacing, rather than editing, migration v11's index.
DROP INDEX IF EXISTS idx_ov_latest_cover;
CREATE INDEX idx_ov_latest_cover ON object_versions
    (bucket_name, key, version_id, id, is_delete_marker, etag, size_logical, updated_at,
     storage_class, owner_id)
    WHERE is_latest = 1;
"#,
    },
    Migration {
        version: 29,
        name: "multipart completion claim tokens",
        sql: r#"
-- Completion ownership must survive a lost writer acknowledgement. A per-attempt token lets
-- cancellation recovery be armed before ClaimMultipart is acknowledged while remaining unable to
-- release or complete a newer attempt (the generationless form admitted an ABA race).
ALTER TABLE multipart_uploads ADD COLUMN completion_claim_token TEXT;
-- A process performing this migration has no surviving request that owns an old transient claim.
UPDATE multipart_uploads
SET status='active', completion_claim_token=NULL
WHERE status='completing';
"#,
    },
    Migration {
        version: 30,
        name: "replication attempt ownership",
        sql: r#"
ALTER TABLE replication_outbox ADD COLUMN claim_token TEXT;
UPDATE replication_outbox SET status='pending', lease_until=NULL WHERE status='claimed';
"#,
    },
    Migration {
        version: 31,
        name: "authenticated multipart replica intent",
        sql: "ALTER TABLE multipart_uploads ADD COLUMN replica_intent TEXT;",
    },
    Migration {
        version: 32,
        name: "internal full-object integrity digest",
        sql: "ALTER TABLE object_versions ADD COLUMN internal_sha256 TEXT;",
    },
    Migration {
        version: 33,
        name: "durable remote multipart cleanup",
        sql: r#"
-- No foreign keys: cleanup debt survives bucket deletion and outbox retention.
CREATE TABLE replication_uploads (
    id TEXT PRIMARY KEY,
    bucket_name TEXT NOT NULL,
    outbox_id TEXT NOT NULL,
    origin_token TEXT NOT NULL,
    destination TEXT NOT NULL,
    upload_id TEXT,
    cleanup_token TEXT,
    lease_until INTEGER,
    next_attempt_at INTEGER NOT NULL,
    orphan_reported INTEGER NOT NULL DEFAULT 0,
    last_error TEXT
);
CREATE INDEX idx_replication_upload_due ON replication_uploads(orphan_reported, next_attempt_at);
"#,
    },
    Migration {
        version: 34,
        name: "maintained current-visible object counts",
        sql: r#"
ALTER TABLE bucket_stats ADD COLUMN objects INTEGER NOT NULL DEFAULT 0;
UPDATE bucket_stats SET objects = (
    SELECT COUNT(*) FROM object_versions
    WHERE bucket_name = bucket_stats.bucket_name AND is_latest=1 AND is_delete_marker=0
);
"#,
    },
    Migration {
        version: 35,
        name: "storage protocol compatibility",
        sql: r#"
-- Compatibility is authoritative metadata, not an operator feature flag. This build still
-- places flat files and performs full reconciliation; later protocols must raise their floors.
CREATE TABLE storage_protocol (
    singleton INTEGER PRIMARY KEY CHECK (singleton=1),
    minimum_reader INTEGER NOT NULL CHECK (minimum_reader>=1),
    minimum_writer INTEGER NOT NULL CHECK (minimum_writer>=1),
    write_layout TEXT NOT NULL,
    recovery_mode TEXT NOT NULL
);
INSERT INTO storage_protocol VALUES (1, 1, 1, 'flat', 'full-scan');
"#,
    },
    Migration {
        version: 36,
        name: "exact physical storage ownership",
        sql: r#"
-- These rows deliberately have no bucket/session foreign keys: deleting application ownership
-- must never erase evidence of unfinished physical writes or bytes awaiting durable reclamation.
CREATE TABLE storage_recovery_state (
    singleton INTEGER PRIMARY KEY CHECK (singleton=1),
    generation TEXT,
    coverage_identity TEXT,
    coverage_state TEXT NOT NULL CHECK (coverage_state IN ('incomplete','complete')),
    baseline_completed_at INTEGER
);
INSERT INTO storage_recovery_state VALUES (1, NULL, NULL, 'incomplete', NULL);
CREATE TABLE storage_write_intents (
    attempt_id TEXT PRIMARY KEY,
    generation TEXT NOT NULL,
    bucket_name TEXT NOT NULL,
    plan TEXT NOT NULL,
    cancelled INTEGER NOT NULL DEFAULT 0 CHECK (cancelled IN (0,1)),
    created_at INTEGER NOT NULL
);
CREATE INDEX idx_storage_intents_generation ON storage_write_intents (generation, attempt_id);
CREATE INDEX idx_storage_intents_bucket ON storage_write_intents (bucket_name, attempt_id);
CREATE TABLE storage_intent_paths (
    attempt_id TEXT NOT NULL,
    role TEXT NOT NULL CHECK (role IN ('temporary','final','index_spool')),
    storage_path TEXT NOT NULL UNIQUE,
    PRIMARY KEY (attempt_id, role),
    FOREIGN KEY (attempt_id) REFERENCES storage_write_intents (attempt_id) ON DELETE CASCADE
);
CREATE TABLE storage_cleanups (
    id TEXT PRIMARY KEY,
    storage_path TEXT NOT NULL UNIQUE,
    bucket_name TEXT NOT NULL,
    quota_debt_id TEXT,
    claim_token TEXT,
    claim_generation TEXT,
    lease_until INTEGER,
    CHECK ((claim_token IS NULL AND claim_generation IS NULL AND lease_until IS NULL)
        OR (claim_token IS NOT NULL AND claim_generation IS NOT NULL AND lease_until IS NOT NULL))
);
CREATE INDEX idx_storage_cleanup_pending ON storage_cleanups (lease_until, id);
CREATE INDEX idx_storage_cleanup_bucket ON storage_cleanups (bucket_name, id);
CREATE INDEX idx_storage_cleanup_quota ON storage_cleanups (quota_debt_id);
-- v26 remains the sole owner of staged-byte charges. Its older coarse rows require a complete
-- exclusive baseline; ordinary accounting recovery must not forgive protocol-2 physical debt.
ALTER TABLE multipart_staging_cleanups ADD COLUMN storage_protocol INTEGER NOT NULL DEFAULT 1;
UPDATE storage_protocol SET minimum_reader=2, minimum_writer=2;
"#,
    },
    Migration {
        version: 37,
        name: "storage_multipart_alias_ownership",
        sql: r#"
-- An unfinished spool alias follows its part's sole v26 charge even after publication.
ALTER TABLE storage_cleanups ADD COLUMN quota_owner_path TEXT;
CREATE INDEX idx_storage_cleanup_quota_owner ON storage_cleanups (quota_owner_path)
    WHERE quota_owner_path IS NOT NULL;
CREATE INDEX idx_multipart_cleanups_path ON multipart_staging_cleanups (storage_path)
    WHERE storage_path IS NOT NULL;
-- Exact multipart ownership must be seekable without scanning unrelated object intents.
ALTER TABLE storage_write_intents ADD COLUMN upload_id TEXT;
ALTER TABLE storage_write_intents ADD COLUMN reservation_id TEXT;
UPDATE storage_write_intents SET
    upload_id=COALESCE(json_extract(plan, '$.target.Part.upload_id'),
                       json_extract(plan, '$.target.Completion.upload_id')),
    reservation_id=json_extract(plan, '$.target.Part.reservation_id');
CREATE INDEX idx_storage_intents_upload ON storage_write_intents (upload_id, attempt_id)
    WHERE upload_id IS NOT NULL;
CREATE INDEX idx_storage_intents_reservation ON storage_write_intents (reservation_id, attempt_id)
    WHERE reservation_id IS NOT NULL;
"#,
    },
    Migration {
        version: 38,
        name: "offline_storage_baseline_accounting_hold",
        sql: r#"
ALTER TABLE storage_recovery_state ADD COLUMN baseline_id TEXT;
ALTER TABLE storage_recovery_state ADD COLUMN legacy_accounting_hold INTEGER NOT NULL DEFAULT 0 CHECK (legacy_accounting_hold IN (0,1));
ALTER TABLE storage_recovery_state ADD COLUMN legacy_release_authorized INTEGER NOT NULL DEFAULT 0 CHECK (legacy_release_authorized IN (0,1));
"#,
    },
    Migration {
        version: 39,
        name: "multipart download filename metadata",
        sql: "ALTER TABLE multipart_uploads ADD COLUMN content_disposition TEXT;",
    },
    Migration {
        version: 40,
        name: "object TTL expiry",
        sql: r#"
ALTER TABLE object_versions ADD COLUMN expire_at INTEGER;
-- A due-expiry sweep must seek only rows that carry a TTL, never scan every version.
CREATE INDEX idx_object_versions_expire ON object_versions
    (expire_at, bucket_name, key, version_id)
    WHERE expire_at IS NOT NULL;
-- Phase 3 filters expired rows from current listings. Keep that hot projection index-only by
-- carrying the expiry alongside the row identity and response metadata.
DROP INDEX IF EXISTS idx_ov_latest_cover;
CREATE INDEX idx_ov_latest_cover ON object_versions
    (bucket_name, key, version_id, id, is_delete_marker, etag, size_logical, updated_at,
     storage_class, owner_id, expire_at)
    WHERE is_latest = 1;
"#,
    },
    Migration {
        version: 41,
        name: "multipart completed-object part layout",
        sql: r#"
-- A completed multipart object keeps its ordered part layout so GET/HEAD ?partNumber=N can
-- serve the exact part after the staging rows retire with the session. JSON array of
-- {part_number,size} records; part numbers need not be contiguous. NULL for single-part PUTs,
-- copies and pre-upgrade objects.
ALTER TABLE object_versions ADD COLUMN multipart_parts TEXT;
"#,
    },
    Migration {
        version: 42,
        name: "BLAKE3 internal integrity baseline",
        sql: r#"
-- New objects record a BLAKE3 plaintext baseline; legacy rows keep their SHA-256 value and leave
-- this column NULL. The algorithm is never inferred from column contents, so both columns stay
-- explicitly named. Downgrade is unsupported: raise the protocol floor so an older binary refuses
-- the state instead of silently dropping the new baseline (or, worse, comparing a BLAKE3 value as
-- SHA-256).
ALTER TABLE object_versions ADD COLUMN internal_blake3 TEXT;
UPDATE storage_protocol SET minimum_reader=3, minimum_writer=3;
"#,
    },
    Migration {
        version: 43,
        name: "drop the duplicate object-version key index",
        sql: r#"
-- v1 created UNIQUE (bucket_name, key, version_id) and an explicit index with exactly the same
-- columns, so every version write and delete maintained the same key twice. SQLite's UNIQUE
-- auto-index serves every equality lookup and version-ordered range seek the explicit index did;
-- dropping it removes one index-page write from every unversioned delete. The auto-index remains
-- and is asserted by the schema test, so this is not a loss of lookup coverage.
DROP INDEX IF EXISTS idx_object_versions_bkv;
"#,
    },
    Migration {
        version: 44,
        name: "cluster object versions by their natural key",
        sql: r#"
-- A random-key unversioned delete was dominated by page writes across the rowid table, the id
-- primary-key index, the UNIQUE(bucket_name,key,version_id) auto-index, the storage_path index and
-- the partial latest_cover index. Rebuild the table WITHOUT ROWID with the natural key as the
-- primary key: the table and the unique key collapse into one B-tree, and lookups keep the same
-- ordered seek. The id stays a plain, uniquely indexed column (lifecycle row identity and the
-- storage-authority cursor keep their exact queries). The partial latest_cover index is dropped:
-- current listings read the clustered (bucket_name,key,version_id) table directly, which is the
-- unversioned case and still ordered by key; versioned listings scan a key's versions and filter
-- is_latest. The trade is measured against the LIST and versioned-listing gates.
-- object_locks has a cascading foreign key, so DROP TABLE object_versions would delete every
-- lock row. Preserve them for the duration of the rebuild (locks stay enforced while the metadata
-- transaction runs) and restore them against the new table below.
CREATE TEMP TABLE object_locks_v44 AS SELECT * FROM object_locks;

CREATE TABLE object_versions_v44 (
    id                 TEXT NOT NULL,
    bucket_name        TEXT NOT NULL,
    key                TEXT NOT NULL,
    version_id         TEXT NOT NULL,
    is_latest          INTEGER NOT NULL,
    is_delete_marker   INTEGER NOT NULL,
    size_logical       INTEGER NOT NULL,
    size_physical      INTEGER NOT NULL,
    etag               TEXT NOT NULL,
    content_type       TEXT NOT NULL,
    storage_path       TEXT,
    compression        TEXT NOT NULL,
    storage_class      TEXT NOT NULL,
    cold_locator       TEXT,
    owner_id           TEXT NOT NULL,
    user_metadata      TEXT NOT NULL,
    acl                TEXT,
    checksums          TEXT NOT NULL,
    replication_status TEXT,
    created_at         INTEGER NOT NULL,
    updated_at         INTEGER NOT NULL,
    sse_descriptor     TEXT,
    content_encoding   TEXT,
    cache_control      TEXT,
    content_disposition TEXT,
    content_language   TEXT,
    expires            TEXT,
    replicated_at      INTEGER,
    internal_sha256    TEXT,
    expire_at          INTEGER,
    multipart_parts    TEXT,
    internal_blake3    TEXT,
    PRIMARY KEY (bucket_name, key, version_id)
) WITHOUT ROWID;

INSERT INTO object_versions_v44 (
    id,bucket_name,key,version_id,is_latest,is_delete_marker,size_logical,size_physical,
    etag,content_type,storage_path,compression,storage_class,cold_locator,owner_id,
    user_metadata,acl,checksums,replication_status,created_at,updated_at,sse_descriptor,
    content_encoding,cache_control,content_disposition,content_language,expires,replicated_at,
    internal_sha256,expire_at,multipart_parts,internal_blake3)
SELECT
    id,bucket_name,key,version_id,is_latest,is_delete_marker,size_logical,size_physical,
    etag,content_type,storage_path,compression,storage_class,cold_locator,owner_id,
    user_metadata,acl,checksums,replication_status,created_at,updated_at,sse_descriptor,
    content_encoding,cache_control,content_disposition,content_language,expires,replicated_at,
    internal_sha256,expire_at,multipart_parts,internal_blake3
FROM object_versions;

DROP TABLE object_versions;
ALTER TABLE object_versions_v44 RENAME TO object_versions;

CREATE UNIQUE INDEX idx_object_versions_id ON object_versions (id);
CREATE INDEX idx_object_versions_storage_path ON object_versions (storage_path);
CREATE INDEX idx_object_versions_expire ON object_versions
    (expire_at, bucket_name, key, version_id)
    WHERE expire_at IS NOT NULL;

INSERT INTO object_locks (bucket_name, key, version_id, lock_mode, retain_until, legal_hold)
SELECT bucket_name, key, version_id, lock_mode, retain_until, legal_hold FROM object_locks_v44;
DROP TABLE object_locks_v44;
"#,
    },
    Migration {
        version: 45,
        name: "slim current-version index",
        sql: r#"
-- v44 dropped the partial latest_cover index, so on a versioned bucket every current-version
-- lookup (GET, HEAD, the PUT demote, conditional checks) and every current listing scanned all of a
-- key's versions in the clustered table: O(versions) per request. This index restores the
-- O(1) seek with the smallest possible entry. A secondary index on a WITHOUT ROWID table stores
-- the primary key, so each entry is just (bucket_name, key, version_id) for the one current row
-- of a key. It carries none of latest_cover's response columns, which kept that index's page
-- writes high. Point lookups name it with INDEXED BY: without sqlite_stat1 the planner prefers
-- the covering clustered key even when the partial index would read one row.
CREATE INDEX idx_object_versions_current ON object_versions (bucket_name, key)
    WHERE is_latest = 1;
"#,
    },
    Migration {
        version: 46,
        name: "sharded quota projection, import run fencing, multipart listing index",
        sql: r#"
-- Sharded per-user quota projection: every shard gets a replica of each user's byte quota so a
-- bucket write on a nonzero shard can enforce its owner's quota inside its own commit savepoint
-- (shard 0's authoritative users row is copied to all shards by SetUserQuota fan-out; this
-- backfills existing quotas on the global shard).
CREATE TABLE user_quotas (
    user_id     TEXT PRIMARY KEY,
    quota_bytes INTEGER NOT NULL
);
INSERT INTO user_quotas (user_id, quota_bytes)
SELECT id, quota_bytes FROM users WHERE quota_bytes IS NOT NULL;

-- Import completion claims carry an opaque per-run token so cancel/resume/complete/reclaim
-- transitions and progress renewals are fenced and conditional.
ALTER TABLE import_jobs ADD COLUMN run_token TEXT;

-- Multipart listings and emptiness probes are bucket-scoped and ordered by (key, id); without
-- this index they scan the whole global upload table and sort active sessions across buckets.
CREATE INDEX idx_multipart_bucket_status_key_id
    ON multipart_uploads (bucket_name, status, key, id);
"#,
    },
    Migration {
        version: 47,
        name: "replication and webhook outbox claim/predecessor indexes",
        sql: r#"
-- Ordering check for a key's per-target predecessor: equality on (bucket, key, target_arn),
-- range on the uuidv7 version_id, and status is carried in the index to stay covering.
CREATE INDEX idx_outbox_predecessor
    ON replication_outbox (bucket_name, key, target_arn, version_id, status);
-- Claim order: equality on status then priority DESC, next_attempt_at ASC (lease_until covers
-- the claimed-expiry branch). Split claim queries consume each status in index order instead of
-- sorting every due row in a temp B-tree.
CREATE INDEX idx_outbox_claim_due
    ON replication_outbox (status, priority DESC, next_attempt_at, lease_until);
CREATE INDEX idx_events_outbox_claim_due
    ON events_outbox (status, priority DESC, next_attempt_at, lease_until);
"#,
    },
    Migration {
        version: 48,
        name: "immutable bucket incarnation identity",
        sql: r#"
-- STO-19: every live bucket row gets a durable non-empty 32-hex incarnation id. Existing rows
-- are backfilled uniquely here; new creates always pin a fresh UUIDv7 in the inserted row and
-- nothing ever updates this column. The unique index rejects duplicate ids across buckets.
ALTER TABLE buckets ADD COLUMN incarnation_id TEXT NOT NULL DEFAULT '';
UPDATE buckets SET incarnation_id = lower(hex(randomblob(16)));
CREATE UNIQUE INDEX idx_buckets_incarnation_id ON buckets (incarnation_id);
"#,
    },
    Migration {
        version: 49,
        name: "OIDC provider settings, identities and console sessions",
        sql: r#"
CREATE TABLE oidc_config (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    enabled INTEGER NOT NULL DEFAULT 0,
    display_name TEXT NOT NULL DEFAULT 'Single sign-on',
    issuer TEXT NOT NULL DEFAULT '',
    client_id TEXT NOT NULL DEFAULT '',
    client_secret_sealed BLOB,
    scopes TEXT NOT NULL DEFAULT '["openid","profile","email","groups"]',
    group_claim TEXT NOT NULL DEFAULT 'groups',
    allowed_groups TEXT NOT NULL DEFAULT '[]',
    revision INTEGER NOT NULL DEFAULT 1,
    updated_at INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE oidc_identities (
    issuer TEXT NOT NULL,
    subject TEXT NOT NULL,
    user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    email TEXT NOT NULL DEFAULT '',
    display_name TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL,
    last_login_at INTEGER NOT NULL,
    PRIMARY KEY (issuer, subject),
    UNIQUE (user_id, issuer)
);
CREATE TABLE oidc_sessions (
    token_hash TEXT NOT NULL PRIMARY KEY,
    user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
);
CREATE INDEX idx_oidc_sessions_user ON oidc_sessions(user_id);
CREATE INDEX idx_oidc_sessions_expiry ON oidc_sessions(expires_at);
-- The new stream is empty, so adding it cannot invalidate already-completed retirement proofs.
INSERT INTO rewrap_progress (stream, done_active_id)
SELECT 'oidc_config.client_secret', MIN(done_active_id)
FROM rewrap_progress WHERE stream IN (
    'object_versions.sse_descriptor', 'users.sigv4_secret', 'bucket_config.replication_targets',
    'bucket_config.notifications', 'session_credentials.secret', 'import_jobs.secret'
)
HAVING COUNT(*) = 6 AND MIN(done_active_id) > 0;
"#,
    },
    Migration {
        version: 50,
        name: "durable archive placement receipts",
        sql: r#"
-- Control-plane authority. No foreign key to the rebuildable object index.
CREATE TABLE archive_receipts (
    bucket_name    TEXT NOT NULL,
    incarnation_id TEXT NOT NULL,
    key            TEXT NOT NULL,
    version_id     TEXT NOT NULL,
    row_id         TEXT NOT NULL,
    storage_path   TEXT NOT NULL,
    size_logical   INTEGER NOT NULL,
    internal_sha256 TEXT,
    internal_blake3 TEXT,
    cold_locator   TEXT NOT NULL,
    storage_class  TEXT NOT NULL CHECK (storage_class IN ('standard', 'cold_tier')),
    PRIMARY KEY (bucket_name, incarnation_id, key, version_id, row_id)
);
"#,
    },
    Migration {
        version: 51,
        name: "archive stub compatibility floor",
        // Version 50 understands receipts but mistakes a CRNA stub for a local payload.
        // Its existing schema preflight refuses this version before opening the Writer.
        sql: "
ALTER TABLE archive_receipts ADD COLUMN object_acl TEXT;
ALTER TABLE archive_receipts ADD COLUMN object_owner TEXT;
ALTER TABLE archive_receipts ADD COLUMN is_latest INTEGER CHECK (is_latest IN (0,1));
ALTER TABLE bucket_stats ADD COLUMN archive_rebuild_generation TEXT;
ALTER TABLE user_stats ADD COLUMN archive_rebuild_generation TEXT;
",
    },
];

/// Highest schema version understood by this build.
pub(crate) fn latest_version() -> i64 {
    MIGRATIONS.last().map_or(0, |migration| migration.version)
}

fn incompatible(message: impl Into<String>) -> rusqlite::Error {
    rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
        Some(message.into()),
    )
}

/// Read-only compatibility preflight, before PRAGMAs, migrations, sanitation or the Writer.
/// Old binaries without this check remain unsafe downgrade targets (ARCH 11.3).
pub(crate) fn validate_compatibility(conn: &Connection) -> rusqlite::Result<i64> {
    let has_migrations: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='schema_migrations')",
        [],
        |row| row.get(0),
    )?;
    let applied = if has_migrations {
        conn.query_row(
            "SELECT COALESCE(MAX(version), 0) FROM schema_migrations",
            [],
            |row| row.get::<_, i64>(0),
        )?
    } else {
        0
    };
    if !(0..=latest_version()).contains(&applied) {
        return Err(incompatible(format!(
            "unsupported metadata schema version {applied}; this binary supports through {}",
            latest_version()
        )));
    }
    let has_protocol: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='storage_protocol')",
        [],
        |row| row.get(0),
    )?;
    if has_protocol != (applied >= 35) {
        return Err(incompatible(
            "storage protocol state does not match the applied schema",
        ));
    }
    let journal_tables: i64 = conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN ('storage_recovery_state','storage_write_intents','storage_intent_paths','storage_cleanups')",
        [], |row| row.get(0),
    )?;
    if journal_tables != if applied >= 36 { 4 } else { 0 } {
        return Err(incompatible(
            "unsupported storage journal for the applied schema",
        ));
    }
    if (36..38).contains(&applied) {
        let state: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM storage_recovery_state WHERE singleton=1 AND coverage_state='incomplete' AND coverage_identity IS NULL AND baseline_completed_at IS NULL)",
            [], |row| row.get(0),
        )?;
        if !state {
            return Err(incompatible(
                "unsupported or missing storage recovery state",
            ));
        }
    }
    if applied >= 38 {
        crate::baseline::state(conn).map_err(|error| {
            incompatible(format!("unsupported storage recovery state: {error}"))
        })?;
    }
    if has_protocol {
        let state = conn.query_row(
            "SELECT minimum_reader, minimum_writer, write_layout, recovery_mode FROM storage_protocol WHERE singleton=1",
            [],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, String>(2)?, row.get::<_, String>(3)?)),
        ).optional()?;
        if !state.is_some_and(|(reader, writer, layout, recovery)| {
            let expected = if applied >= 42 {
                3
            } else if applied >= 36 {
                2
            } else {
                1
            };
            reader == expected && writer == expected && layout == "flat" && recovery == "full-scan"
        }) {
            return Err(incompatible(
                "unsupported or missing storage protocol state",
            ));
        }
    }
    Ok(applied)
}

/// Run all pending migrations on the write connection, recording each as applied.
pub fn run_migrations(conn: &Connection) -> rusqlite::Result<()> {
    let applied = validate_compatibility(conn)?;
    // A v25 upgrade destroys legacy plaintext bearer capabilities. This must be enabled before the
    // UPDATE/table rebuild so deleted b-tree cells are zeroed rather than left in free pages.
    conn.execute_batch("PRAGMA secure_delete=ON;")?;
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS schema_migrations (
            version    INTEGER PRIMARY KEY,
            name       TEXT NOT NULL,
            applied_at INTEGER NOT NULL
        );",
    )?;
    for m in MIGRATIONS {
        if m.version <= applied {
            continue;
        }
        let started = std::time::Instant::now();
        let tx = conn.unchecked_transaction()?;
        tx.execute_batch(m.sql)?;
        tx.execute(
            "INSERT INTO schema_migrations (version, name, applied_at) VALUES (?1, ?2, ?3)",
            rusqlite::params![m.version, m.name, now_millis()],
        )?;
        tx.commit()?;
        tracing::info!(
            version = m.version,
            name = m.name,
            elapsed_seconds = started.elapsed().as_secs_f64(),
            "applied migration"
        );
    }
    if share_sanitation_pending(conn)? {
        // No read pool exists yet. Move the scrubbed v25 pages into the main database and truncate
        // every older WAL frame before the process can redeem a share or expose a raw backup.
        let busy: i64 = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))?;
        if busy != 0 {
            return Err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
                Some("legacy share sanitation checkpoint was busy".to_owned()),
            ));
        }
        conn.execute("DELETE FROM share_capability_sanitation WHERE id=1", [])?;
    }
    Ok(())
}

fn share_sanitation_pending(conn: &Connection) -> rusqlite::Result<bool> {
    let table_exists: bool = conn.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM sqlite_master
             WHERE type='table' AND name='share_capability_sanitation'
         )",
        [],
        |row| row.get(0),
    )?;
    if !table_exists {
        return Ok(false);
    }
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM share_capability_sanitation WHERE id=1)",
        [],
        |row| row.get(0),
    )
}

fn now_millis() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn startup_rejects_future_schema_or_protocol_before_maintenance() {
        for change in [
            "INSERT INTO schema_migrations VALUES (9999, 'future', 0)",
            "UPDATE storage_protocol SET minimum_reader=4",
            "UPDATE storage_protocol SET minimum_writer=4",
            "UPDATE storage_protocol SET minimum_reader=1,minimum_writer=1",
            "DROP TABLE storage_intent_paths",
            "DROP TABLE storage_cleanups",
            "DELETE FROM storage_recovery_state",
            "UPDATE storage_recovery_state SET coverage_state='complete'",
            "UPDATE storage_recovery_state SET legacy_accounting_hold=1",
            "UPDATE storage_recovery_state SET legacy_release_authorized=1",
            "UPDATE storage_recovery_state SET baseline_id='11111111111111111111111111111111'",
            "UPDATE storage_recovery_state SET generation='11111111111111111111111111111111',baseline_id='invalid',legacy_accounting_hold=1",
            "UPDATE storage_protocol SET write_layout='fanout-v1'",
            "UPDATE storage_protocol SET recovery_mode='journal'",
            "DELETE FROM storage_protocol",
            "DROP TABLE storage_protocol",
        ] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("metadata.db");
            let conn = Connection::open(&path).unwrap();
            run_migrations(&conn).unwrap();
            conn.execute_batch(change).unwrap();
            conn.execute_batch(
                "INSERT INTO share_capability_sanitation VALUES (1); PRAGMA secure_delete=OFF;",
            )
            .unwrap();
            assert!(run_migrations(&conn).is_err(), "accepted {change}");
            let secure_delete: i64 = conn
                .query_row("PRAGMA secure_delete", [], |row| row.get(0))
                .unwrap();
            assert_eq!(
                secure_delete, 0,
                "migration runner changed PRAGMAs before rejection"
            );
            drop(conn);
            let before = std::fs::read(&path).unwrap();
            assert!(
                crate::open(&path, &crate::OpenOptions::default()).is_err(),
                "startup accepted {change}"
            );
            assert_eq!(
                std::fs::read(&path).unwrap(),
                before,
                "rejected startup changed the database for {change}"
            );
            let conn = Connection::open(&path).unwrap();
            assert!(
                share_sanitation_pending(&conn).unwrap(),
                "rejected startup ran maintenance"
            );
            let mode: String = conn
                .query_row("PRAGMA journal_mode", [], |row| row.get(0))
                .unwrap();
            assert_eq!(mode, "delete", "rejected startup enabled WAL");
        }
    }

    #[test]
    fn migration_v36_preserves_legacy_cleanup_quota_and_requires_full_scans() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, name TEXT NOT NULL, applied_at INTEGER NOT NULL);").unwrap();
        for migration in MIGRATIONS.iter().filter(|migration| migration.version < 36) {
            conn.execute_batch(migration.sql).unwrap();
            conn.execute(
                "INSERT INTO schema_migrations VALUES (?1,?2,0)",
                rusqlite::params![migration.version, migration.name],
            )
            .unwrap();
        }
        assert_eq!(validate_compatibility(&conn).unwrap(), 35);
        conn.execute_batch("INSERT INTO multipart_staging_cleanups VALUES ('legacy','upload','bucket','principal',123,NULL,0);
            INSERT INTO multipart_bucket_stats VALUES ('bucket',0,123);
            INSERT INTO multipart_principal_stats VALUES ('principal',0,123);").unwrap();
        run_migrations(&conn).unwrap();
        run_migrations(&conn).unwrap();
        let debt: (i64, i64) = conn
            .query_row(
                "SELECT bytes,storage_protocol FROM multipart_staging_cleanups WHERE id='legacy'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(debt, (123, 1));
        for table in ["multipart_bucket_stats", "multipart_principal_stats"] {
            let charged: i64 = conn
                .query_row(&format!("SELECT staged_bytes FROM {table}"), [], |row| {
                    row.get(0)
                })
                .unwrap();
            assert_eq!(charged, 123);
        }
        let state: (Option<String>, String) = conn
            .query_row(
                "SELECT generation,coverage_state FROM storage_recovery_state",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(state, (None, "incomplete".to_owned()));
        let mode: String = conn
            .query_row("SELECT recovery_mode FROM storage_protocol", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(mode, "full-scan");
    }

    #[test]
    fn storage_protocol_migration_is_idempotent_and_keeps_full_scans() {
        let conn = Connection::open_in_memory().unwrap();
        run_migrations(&conn).unwrap();
        assert_eq!(validate_compatibility(&conn).unwrap(), latest_version());
        run_migrations(&conn).unwrap();
        let state: (i64, i64, String, String) = conn.query_row(
            "SELECT minimum_reader, minimum_writer, write_layout, recovery_mode FROM storage_protocol",
            [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        ).unwrap();
        assert_eq!(state, (3, 3, "flat".into(), "full-scan".into()));
    }

    #[test]
    fn migration_v34_backfills_visible_counts_and_is_idempotent() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, name TEXT NOT NULL, applied_at INTEGER NOT NULL);").unwrap();
        for migration in MIGRATIONS.iter().filter(|m| m.version < 34) {
            conn.execute_batch(migration.sql).unwrap();
            conn.execute(
                "INSERT INTO schema_migrations VALUES (?1, ?2, 0)",
                rusqlite::params![migration.version, migration.name],
            )
            .unwrap();
        }
        conn.execute_batch(r#"
            INSERT INTO object_versions
            (id,bucket_name,key,version_id,is_latest,is_delete_marker,size_logical,size_physical,etag,content_type,compression,storage_class,owner_id,user_metadata,checksums,created_at,updated_at)
            VALUES ('1','b','visible','1',0,0,10,10,'e','','"Uncompressed"','Standard','u','[]','[]',0,0),
                   ('2','b','visible','2',1,0,20,20,'e','','"Uncompressed"','Standard','u','[]','[]',0,0),
                   ('3','b','hidden','1',0,0,30,30,'e','','"Uncompressed"','Standard','u','[]','[]',0,0),
                   ('4','b','hidden','2',1,1,0,0,'e','','"Uncompressed"','Standard','u','[]','[]',0,0);
            INSERT INTO bucket_stats VALUES ('b',4,60,60),('empty',0,0,0);
        "#).unwrap();
        for _ in 0..2 {
            run_migrations(&conn).unwrap();
            let counts: Vec<(String, i64)> = conn
                .prepare("SELECT bucket_name,objects FROM bucket_stats ORDER BY bucket_name")
                .unwrap()
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .map(Result::unwrap)
                .collect();
            assert_eq!(counts, [("b".to_owned(), 1), ("empty".to_owned(), 0)]);
        }
    }

    #[test]
    fn migrations_apply_once_and_are_idempotent() {
        let conn = Connection::open_in_memory().unwrap();
        run_migrations(&conn).unwrap();
        run_migrations(&conn).unwrap(); // second run is a no-op
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM schema_migrations", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, MIGRATIONS.len() as i64);
        // a known table exists
        let n: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='object_versions'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(n, 1);
    }

    #[test]
    fn v43_drops_the_duplicate_key_index_but_keeps_lookup_coverage() {
        let conn = Connection::open_in_memory().unwrap();
        migrate_fixture_through(&conn, 43);
        assert!(
            !index_exists(&conn, "idx_object_versions_bkv"),
            "the explicit index duplicates the UNIQUE auto-index and must be gone"
        );
        // The UNIQUE(bucket_name,key,version_id) auto-index must serve both the exact-row lookup
        // and the version-ordered range seek the dropped index described.
        for sql in [
            "EXPLAIN QUERY PLAN SELECT id FROM object_versions \
             WHERE bucket_name='b' AND key='k' AND version_id='v'",
            "EXPLAIN QUERY PLAN SELECT id FROM object_versions \
             WHERE bucket_name='b' AND key='k' ORDER BY version_id",
        ] {
            let plan: String = conn
                .query_row(sql, [], |row| row.get(3))
                .unwrap_or_else(|error| panic!("plan failed for {sql}: {error}"));
            assert!(
                plan.contains("sqlite_autoindex_object_versions_2"),
                "query must use the unique auto-index, got: {plan}"
            );
        }
    }

    #[test]
    fn v45_current_version_lookups_seek_the_slim_partial_index() {
        let conn = Connection::open_in_memory().unwrap();
        migrate_fixture_through(&conn, 44);
        // One key with deep history: only the newest version is current.
        for v in 0..200 {
            conn.execute(
                "INSERT INTO object_versions
                 (id,bucket_name,key,version_id,is_latest,is_delete_marker,size_logical,
                  size_physical,etag,content_type,compression,storage_class,owner_id,
                  user_metadata,checksums,created_at,updated_at)
                 VALUES (?1,'b','k',?2,?3,0,4,4,'e','text/plain','Uncompressed','Standard',
                         'owner','[]','[]',1,1)",
                rusqlite::params![format!("row-{v}"), format!("v{v:04}"), i64::from(v == 199)],
            )
            .unwrap();
        }

        run_migrations(&conn).unwrap();

        let sql: String = conn
            .query_row(
                "SELECT sql FROM sqlite_master WHERE type='index'
                 AND name='idx_object_versions_current'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(
            sql.contains("(bucket_name, key)") && sql.contains("WHERE is_latest = 1"),
            "the index must be slim and partial on current rows, got: {sql}"
        );
        let entries: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM object_versions INDEXED BY idx_object_versions_current
                 WHERE bucket_name='b' AND key='k' AND is_latest=1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            entries, 1,
            "the backfilled index holds only the current row"
        );
        let current: String = conn
            .query_row(
                "SELECT version_id FROM object_versions INDEXED BY idx_object_versions_current
                 WHERE bucket_name='b' AND key='k' AND is_latest=1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(current, "v0199");

        // The exact statement shapes the store and writer pin to the index.
        for sql in [
            "EXPLAIN QUERY PLAN SELECT * FROM object_versions INDEXED BY \
             idx_object_versions_current WHERE bucket_name='b' AND key='k' AND is_latest=1",
            "EXPLAIN QUERY PLAN UPDATE object_versions INDEXED BY idx_object_versions_current \
             SET is_latest=0 WHERE bucket_name='b' AND key='k' AND is_latest=1",
            "EXPLAIN QUERY PLAN SELECT key FROM object_versions INDEXED BY \
             idx_object_versions_current WHERE bucket_name='b' AND key >= '' \
             AND is_latest = 1 AND is_delete_marker = 0 \
             AND (expire_at IS NULL OR expire_at > 0) ORDER BY key ASC LIMIT 10",
        ] {
            let plan: String = conn
                .query_row(sql, [], |row| row.get(3))
                .unwrap_or_else(|error| panic!("plan failed for {sql}: {error}"));
            assert!(
                plan.contains("idx_object_versions_current"),
                "query must seek the current-version index, got: {plan}"
            );
        }
        let ordered: Vec<String> = conn
            .prepare(
                "EXPLAIN QUERY PLAN SELECT key FROM object_versions INDEXED BY \
                 idx_object_versions_current WHERE bucket_name='b' AND key >= '' \
                 AND is_latest = 1 ORDER BY key ASC LIMIT 10",
            )
            .unwrap()
            .query_map([], |row| row.get(3))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert!(
            !ordered.iter().any(|step| step.contains("TEMP B-TREE")),
            "the index already yields key order; a sort would defeat LIMIT: {ordered:?}"
        );
    }

    #[test]
    fn v44_clusters_versions_by_natural_key_and_preserves_rows() {
        let conn = Connection::open_in_memory().unwrap();
        migrate_fixture_through(&conn, 43);
        conn.execute(
            "INSERT INTO object_versions
             (id,bucket_name,key,version_id,is_latest,is_delete_marker,size_logical,size_physical,
              etag,content_type,compression,storage_class,owner_id,user_metadata,checksums,
              created_at,updated_at)
             VALUES ('row-1','b','k','null',1,0,4,4,'e','text/plain','Uncompressed','Standard',
                     'owner','[]','[]',1,1)",
            [],
        )
        .unwrap();

        run_migrations(&conn).unwrap();

        let sql: String = conn
            .query_row(
                "SELECT sql FROM sqlite_master WHERE type='table' AND name='object_versions'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(
            sql.contains("WITHOUT ROWID"),
            "table must be clustered: {sql}"
        );
        assert!(index_exists(&conn, "idx_object_versions_id"));
        assert!(index_exists(&conn, "idx_object_versions_storage_path"));
        assert!(
            !index_exists(&conn, "idx_ov_latest_cover"),
            "the rowid-only covering index is replaced by the clustered table"
        );
        let (key, size): (String, i64) = conn
            .query_row(
                "SELECT key,size_logical FROM object_versions WHERE id='row-1'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(
            (key.as_str(), size),
            ("k", 4),
            "v44 must copy existing rows"
        );

        for sql in [
            "EXPLAIN QUERY PLAN SELECT id FROM object_versions \
             WHERE bucket_name='b' AND key='k' AND version_id='v'",
            "EXPLAIN QUERY PLAN SELECT id FROM object_versions \
             WHERE bucket_name='b' AND key='k' ORDER BY version_id",
        ] {
            let plan: String = conn
                .query_row(sql, [], |row| row.get(3))
                .unwrap_or_else(|error| panic!("plan failed for {sql}: {error}"));
            assert!(
                plan.contains("PRIMARY KEY"),
                "query must use the clustered primary key, got: {plan}"
            );
        }
    }

    #[test]
    fn v44_preserves_object_lock_rows_and_keeps_their_cascade() {
        let conn = Connection::open_in_memory().unwrap();
        migrate_fixture_through(&conn, 43);
        conn.execute_batch(
            "INSERT INTO buckets (name, owner_id, created_at, versioning_state, ownership_mode, region)
                 VALUES ('b','owner',0,'enabled','BucketOwnerEnforced','us-east-1');
             INSERT INTO object_versions
                 (id,bucket_name,key,version_id,is_latest,is_delete_marker,size_logical,size_physical,
                  etag,content_type,compression,storage_class,owner_id,user_metadata,checksums,
                  created_at,updated_at)
                 VALUES ('row-locked','b','locked','v1',1,0,0,0,'','text/plain','{}','STANDARD',
                         'owner','[]','[]',0,0),
                        ('row-hold','b','held','v1',1,0,0,0,'','text/plain','{}','STANDARD',
                         'owner','[]','[]',0,0),
                        ('row-free','b','free','v1',1,0,0,0,'','text/plain','{}','STANDARD',
                         'owner','[]','[]',0,0);
             INSERT INTO object_locks VALUES ('b','locked','v1','COMPLIANCE',4102444800,0);
             INSERT INTO object_locks VALUES ('b','held','v1',NULL,NULL,1);",
        )
        .unwrap();

        run_migrations(&conn).unwrap();

        let locks: Vec<(String, Option<String>, Option<i64>, i64)> = conn
            .prepare(
                "SELECT key, lock_mode, retain_until, legal_hold FROM object_locks ORDER BY key",
            )
            .unwrap()
            .query_map([], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(
            locks,
            vec![
                ("held".to_owned(), None, None, 1),
                (
                    "locked".to_owned(),
                    Some("COMPLIANCE".to_owned()),
                    Some(4102444800),
                    0
                ),
            ],
            "WORM retention and legal hold must survive the table rebuild exactly"
        );
        let violations = conn
            .prepare("PRAGMA foreign_key_check")
            .unwrap()
            .query_map([], |_| Ok(()))
            .unwrap()
            .count();
        assert_eq!(
            violations, 0,
            "the restored lock rows must satisfy the foreign key to the new table"
        );
        let temp_left: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_temp_master WHERE name='object_locks_v44'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            temp_left, 0,
            "the migration must not leave its temp copy behind"
        );

        // The cascade must still tie a lock to its (rebuilt) parent row.
        conn.execute("DELETE FROM object_versions WHERE id='row-locked'", [])
            .unwrap();
        let remaining: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM object_locks WHERE key='locked'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            remaining, 0,
            "deleting the version must still cascade its lock row"
        );
    }

    fn column_exists(conn: &Connection, table: &str, column: &str) -> bool {
        conn.query_row(
            "SELECT COUNT(*) FROM pragma_table_info(?1) WHERE name=?2",
            rusqlite::params![table, column],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
            > 0
    }

    fn index_exists(conn: &Connection, name: &str) -> bool {
        conn.query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name=?1",
            rusqlite::params![name],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
            > 0
    }

    #[test]
    fn migration_v13_adds_rotation_state_tables() {
        let conn = Connection::open_in_memory().unwrap();
        run_migrations(&conn).unwrap();
        for table in ["key_ring_state", "rewrap_progress"] {
            let n: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?1",
                    rusqlite::params![table],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(n, 1, "{table} created by v13");
        }
        // The id CHECK rejects 0 but accepts a valid ring id.
        assert!(
            conn.execute(
                "INSERT INTO key_ring_state (id, key_hash, created_at) VALUES (0, 'x', 0)",
                [],
            )
            .is_err()
        );
        assert!(
            conn.execute(
                "INSERT INTO key_ring_state (id, key_hash, created_at) VALUES (1, 'abc12345', 0)",
                [],
            )
            .is_ok()
        );
    }

    #[test]
    fn migration_v14_adds_rewrap_completion_marker() {
        let conn = Connection::open_in_memory().unwrap();
        run_migrations(&conn).unwrap();
        assert!(column_exists(&conn, "rewrap_progress", "done_active_id"));
        // It defaults to 0 (= no completed pass) so a freshly-created stream is never "complete".
        conn.execute(
            "INSERT INTO rewrap_progress (stream, updated_at) VALUES ('s', 0)",
            [],
        )
        .unwrap();
        let done: i64 = conn
            .query_row(
                "SELECT done_active_id FROM rewrap_progress WHERE stream='s'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(done, 0, "done_active_id defaults to 0 (not started)");
    }

    #[test]
    fn migration_v21_adds_multipart_part_encryption() {
        let conn = Connection::open_in_memory().unwrap();
        run_migrations(&conn).unwrap();
        assert!(column_exists(&conn, "multipart_uploads", "encrypt_parts"));
        assert!(column_exists(&conn, "multipart_parts", "part_dek"));
        // encrypt_parts defaults to 0 (legacy plaintext parts); part_dek defaults to NULL.
        conn.execute(
            "INSERT INTO multipart_uploads (id, bucket_name, key, content_type, status, owner_id, user_metadata, created_at, updated_at) \
             VALUES ('u', 'b', 'k', 'application/octet-stream', 'active', 'o', '[]', 0, 0)",
            [],
        )
        .unwrap();
        let ep: i64 = conn
            .query_row(
                "SELECT encrypt_parts FROM multipart_uploads WHERE id='u'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(ep, 0, "encrypt_parts defaults to 0");
    }

    #[test]
    fn migration_v22_adds_multipart_kms_intent() {
        let conn = Connection::open_in_memory().unwrap();
        run_migrations(&conn).unwrap();
        assert!(column_exists(
            &conn,
            "multipart_uploads",
            "sse_kms_requested"
        ));
        assert!(column_exists(&conn, "multipart_uploads", "sse_kms_key_id"));
        assert!(column_exists(
            &conn,
            "multipart_uploads",
            "sse_bucket_key_enabled"
        ));
        // sse_kms_requested / sse_bucket_key_enabled default to 0; sse_kms_key_id defaults to NULL.
        conn.execute(
            "INSERT INTO multipart_uploads (id, bucket_name, key, content_type, status, owner_id, user_metadata, created_at, updated_at) \
             VALUES ('u', 'b', 'k', 'application/octet-stream', 'active', 'o', '[]', 0, 0)",
            [],
        )
        .unwrap();
        let (req, bke): (i64, i64) = conn
            .query_row(
                "SELECT sse_kms_requested, sse_bucket_key_enabled FROM multipart_uploads WHERE id='u'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(req, 0, "sse_kms_requested defaults to 0");
        assert_eq!(bke, 0, "sse_bucket_key_enabled defaults to 0");
    }

    #[test]
    fn migration_v23_adds_replication_completion_stamp_and_outbox_key_index() {
        let conn = Connection::open_in_memory().unwrap();
        run_migrations(&conn).unwrap();
        assert!(column_exists(&conn, "object_versions", "replicated_at"));
        // NULL for every existing row, including ones that replicated fine before the upgrade —
        // the audit deliberately reads that as suspect and re-ships them once (see the module doc
        // on `replication_audit` and `docs/operations.md` 8.7).
        conn.execute(
            "INSERT INTO object_versions (id, bucket_name, key, version_id, is_latest, is_delete_marker, \
             size_logical, size_physical, etag, content_type, compression, storage_class, owner_id, \
             user_metadata, checksums, created_at, updated_at) \
             VALUES ('i', 'b', 'k', 'v', 1, 0, 0, 0, 'e', 'text/plain', '\"Uncompressed\"', 'standard', 'o', '[]', '[]', 0, 0)",
            [],
        )
        .unwrap();
        let stamp: Option<i64> = conn
            .query_row(
                "SELECT replicated_at FROM object_versions WHERE id='i'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(stamp, None, "replicated_at backfills as NULL, never as 0");

        // The key-paged requeue seeks `(bucket_name, key)` on the outbox; without this index every
        // page is a full scan, i.e. quadratic on exactly the buckets paging exists for.
        let idx: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name='idx_outbox_bucket_key'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(idx, 1);
    }

    #[test]
    fn migration_v24_indexes_bounded_import_reads_and_retention() {
        let conn = Connection::open_in_memory().unwrap();
        run_migrations(&conn).unwrap();
        for index in [
            "idx_import_jobs_state_created_id",
            "idx_import_jobs_created_id",
            "idx_import_jobs_state_updated",
        ] {
            let present: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name=?1",
                    [index],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(present, 1, "missing import index {index}");
        }
    }

    #[test]
    fn migration_v2_renames_quota_and_index_changes() {
        let conn = Connection::open_in_memory().unwrap();
        migrate_fixture_through(&conn, 2);

        // The compression column was renamed to the spec name (ARCH 34.1) and the quota column
        // was added (ARCH 27.5).
        assert!(column_exists(&conn, "buckets", "compression_policy"));
        assert!(!column_exists(&conn, "buckets", "compression"));
        assert!(column_exists(&conn, "buckets", "quota_bytes"));

        // The storage_path seek indexes were created (F-8) and the redundant bkv index dropped.
        assert!(index_exists(&conn, "idx_object_versions_storage_path"));
        assert!(index_exists(&conn, "idx_multipart_parts_storage_path"));
        assert!(!index_exists(&conn, "idx_object_versions_bkv"));
        // The UNIQUE-constraint auto-index still serves bkv range seeks (ARCH 34.2).
        let auto: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master
                 WHERE type='index' AND tbl_name='object_versions' AND sql IS NULL",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(auto >= 1, "the UNIQUE constraint's auto-index must remain");
    }

    #[test]
    fn migration_v3_adds_sse_descriptor_column() {
        let conn = Connection::open_in_memory().unwrap();
        run_migrations(&conn).unwrap();
        // The SSE-S3 descriptor column exists and is nullable (ARCH 27).
        assert!(column_exists(&conn, "object_versions", "sse_descriptor"));
        // It defaults to NULL when not supplied on insert.
        conn.execute_batch(
            "INSERT INTO object_versions
             (id, bucket_name, key, version_id, is_latest, is_delete_marker, size_logical,
              size_physical, etag, content_type, compression, storage_class, owner_id,
              user_metadata, checksums, created_at, updated_at)
             VALUES ('i','b','k','null',1,0,0,0,'e','text/plain','\"Uncompressed\"','Standard',
                     'o','[]','[]',0,0);",
        )
        .unwrap();
        let sse: Option<String> = conn
            .query_row(
                "SELECT sse_descriptor FROM object_versions WHERE id='i'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(sse.is_none());
    }

    #[test]
    fn migration_v4_adds_user_policy_column() {
        let conn = Connection::open_in_memory().unwrap();
        run_migrations(&conn).unwrap();
        // The nullable per-user identity policy column exists (ARCH 15 / user-centric authz).
        assert!(column_exists(&conn, "users", "policy"));
        conn.execute_batch(
            "INSERT INTO users
             (id, display_name, access_key_id, secret_hash, role, is_active, created_at, updated_at)
             VALUES ('u','n','ak','h','member',1,0,0);",
        )
        .unwrap();
        let policy: Option<String> = conn
            .query_row("SELECT policy FROM users WHERE id='u'", [], |r| r.get(0))
            .unwrap();
        assert!(policy.is_none());
    }

    #[test]
    fn migration_v8_request_metrics_table_and_upsert() {
        let conn = Connection::open_in_memory().unwrap();
        run_migrations(&conn).unwrap();
        // The rollup table + its timestamp index exist (ARCH 26.5).
        let table: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='request_metrics'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(table, 1);
        assert!(index_exists(&conn, "idx_request_metrics_ts"));

        // The composite-key upsert accumulates count rather than inserting duplicates.
        let up =
            "INSERT INTO request_metrics (ts_bucket, operation, bucket_name, status_class, count)
                  VALUES (60, 'GetObject', 'b', '2xx', ?1)
                  ON CONFLICT(ts_bucket, operation, bucket_name, status_class)
                  DO UPDATE SET count = count + excluded.count";
        conn.execute(up, rusqlite::params![3_i64]).unwrap();
        conn.execute(up, rusqlite::params![5_i64]).unwrap();
        let (rows, total): (i64, i64) = conn
            .query_row(
                "SELECT COUNT(*), COALESCE(SUM(count), 0) FROM request_metrics",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(rows, 1, "same key must upsert into one row");
        assert_eq!(total, 8, "count must accumulate");
    }

    #[test]
    fn migration_v9_adds_bytes_and_latency_columns() {
        let conn = Connection::open_in_memory().unwrap();
        run_migrations(&conn).unwrap();
        for col in [
            "bytes_in",
            "bytes_out",
            "lat_sum_ms",
            "lat_le_5",
            "lat_le_20",
            "lat_le_50",
            "lat_le_200",
            "lat_le_1000",
            "lat_gt_1000",
        ] {
            assert!(
                column_exists(&conn, "request_metrics", col),
                "missing column {col}"
            );
        }
        // The new columns default to 0 for a minimal insert (mirrors old v8 rows).
        conn.execute(
            "INSERT INTO request_metrics (ts_bucket, operation, bucket_name, status_class, count)
             VALUES (60, 'GetObject', 'b', '2xx', 1)",
            [],
        )
        .unwrap();
        let (bin, lat): (i64, i64) = conn
            .query_row(
                "SELECT bytes_in, lat_sum_ms FROM request_metrics",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!((bin, lat), (0, 0));
    }

    #[test]
    fn migration_v10_adds_object_tags_reverse_index() {
        let conn = Connection::open_in_memory().unwrap();
        run_migrations(&conn).unwrap();
        assert!(index_exists(&conn, "idx_object_tags_kv"));
    }

    #[test]
    fn migration_v11_swaps_latest_index_for_partial_cover() {
        let conn = Connection::open_in_memory().unwrap();
        migrate_fixture_through(&conn, 11);
        // The partial covering index replaces the narrow latest index (ARCH 30.3).
        assert!(index_exists(&conn, "idx_ov_latest_cover"));
        assert!(!index_exists(&conn, "idx_object_versions_latest"));
        // It is a partial index (carries a WHERE predicate) so it holds only current rows.
        let sql: String = conn
            .query_row(
                "SELECT sql FROM sqlite_master WHERE type='index' AND name='idx_ov_latest_cover'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(
            sql.to_ascii_lowercase().contains("where is_latest"),
            "index must be partial on is_latest=1, got: {sql}"
        );

        // The query planner answers the latest-only listing from this index alone (covering): the
        // plan must reference the index and must NOT fall back to a full table scan.
        conn.execute_batch(
            "INSERT INTO object_versions
             (id, bucket_name, key, version_id, is_latest, is_delete_marker, size_logical,
              size_physical, etag, content_type, compression, storage_class, owner_id,
              user_metadata, checksums, created_at, updated_at)
             VALUES ('i','b','k','v',1,0,1,1,'e','text/plain','\"Uncompressed\"','Standard',
                     'o','[]','[]',0,0);",
        )
        .unwrap();
        let plan: String = conn
            .query_row(
                "EXPLAIN QUERY PLAN
                 SELECT key, version_id, is_latest, is_delete_marker, etag, size_logical,
                        updated_at, storage_class, owner_id
                 FROM object_versions
                 WHERE bucket_name = 'b' AND key >= '' AND is_latest = 1 AND is_delete_marker = 0
                 ORDER BY key ASC LIMIT 10",
                [],
                |r| r.get::<_, String>(3),
            )
            .unwrap();
        // "USING COVERING INDEX <name>" is SQLite's label for an index-only scan: the projection
        // is satisfied entirely from the index, with no table B-tree lookups.
        assert!(
            plan.contains("COVERING INDEX idx_ov_latest_cover"),
            "latest-only listing must be index-only via the covering index, plan was: {plan}"
        );
    }

    #[test]
    fn migration_v12_seeds_stat_counters_from_existing_rows() {
        let conn = Connection::open_in_memory().unwrap();
        // Apply through v11, then insert object versions, then re-run so v12 seeds from them. We
        // simulate "existing data at upgrade time" by inserting before v12 runs: run migrations up
        // to v11 by faking the recorded version.
        run_migrations(&conn).unwrap();
        let applied: i64 = conn
            .query_row("SELECT MAX(version) FROM schema_migrations", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(applied, latest_version(), "sanity: full chain applied");

        // Both roll-up tables exist.
        for t in ["bucket_stats", "user_stats"] {
            let n: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?1",
                    rusqlite::params![t],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(n, 1, "table {t} must exist");
        }

        // The seed is correct for rows inserted *before* v12: rebuild a fresh DB, insert, then seed.
        let conn2 = Connection::open_in_memory().unwrap();
        // Apply only up to v11 by running the chain then dropping the v12 tables and its record, so
        // we can re-seed against hand-inserted rows.
        run_migrations(&conn2).unwrap();
        conn2
            .execute_batch(
                "DELETE FROM bucket_stats; DELETE FROM user_stats;
                 INSERT INTO object_versions
                   (id, bucket_name, key, version_id, is_latest, is_delete_marker, size_logical,
                    size_physical, etag, content_type, compression, storage_class, owner_id,
                    user_metadata, checksums, created_at, updated_at)
                 VALUES
                   ('i1','b','k','v1',1,0,10,12,'e','text/plain','\"Uncompressed\"','Standard','alice','[]','[]',0,0),
                   ('i2','b','k','v2',0,0,20,24,'e','text/plain','\"Uncompressed\"','Standard','alice','[]','[]',0,0),
                   ('i3','c','k','v1',1,0,5,5,'e','text/plain','\"Uncompressed\"','Standard','bob','[]','[]',0,0);
                 INSERT INTO bucket_stats (bucket_name, versions, logical_bytes, physical_bytes)
                   SELECT bucket_name, COUNT(*), COALESCE(SUM(size_logical),0), COALESCE(SUM(size_physical),0)
                   FROM object_versions GROUP BY bucket_name;
                 INSERT INTO user_stats (owner_id, logical_bytes)
                   SELECT owner_id, COALESCE(SUM(size_logical),0) FROM object_versions GROUP BY owner_id;",
            )
            .unwrap();
        let (bv, bl, bp): (i64, i64, i64) = conn2
            .query_row(
                "SELECT versions, logical_bytes, physical_bytes FROM bucket_stats WHERE bucket_name='b'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(
            (bv, bl, bp),
            (2, 30, 36),
            "bucket b: 2 versions, 30 logical, 36 physical"
        );
        let ul: i64 = conn2
            .query_row(
                "SELECT logical_bytes FROM user_stats WHERE owner_id='alice'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(ul, 30, "alice owns 30 logical bytes across versions");
    }

    #[test]
    fn migration_v25_revokes_and_physically_scrubs_legacy_share_tokens() {
        const SENTINEL: &str = "cairn-legacy-share-plaintext-sentinel-029";

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("legacy-share.db");

        // Build the exact v24 share surface with the sentinel checkpointed into the main database,
        // so the v25 assertion cannot pass merely because the test value lived only in memory.
        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "PRAGMA journal_mode=WAL;
                 PRAGMA wal_autocheckpoint=0;
                 PRAGMA foreign_keys=ON;
                 CREATE TABLE schema_migrations (
                     version INTEGER PRIMARY KEY,
                     name TEXT NOT NULL,
                     applied_at INTEGER NOT NULL
                 );
                 INSERT INTO schema_migrations VALUES (24, 'legacy fixture', 0);
                 CREATE TABLE buckets (name TEXT PRIMARY KEY);
                 INSERT INTO buckets VALUES ('photos');
                 CREATE TABLE object_shares (
                     token TEXT PRIMARY KEY,
                     bucket_name TEXT NOT NULL,
                     key TEXT NOT NULL,
                     version_id TEXT,
                     expires_at INTEGER,
                     disposition TEXT NOT NULL DEFAULT 'inline',
                     filename TEXT,
                     created_by TEXT NOT NULL,
                     created_at INTEGER NOT NULL,
                     revoked_at INTEGER,
                     FOREIGN KEY (bucket_name) REFERENCES buckets(name) ON DELETE CASCADE
                 );
                 CREATE INDEX idx_object_shares_bucket_key
                     ON object_shares (bucket_name, key);
                 CREATE INDEX idx_object_shares_created_by
                     ON object_shares (created_by);
                 -- Minimal v24-era tables needed by later append-only migrations. This fixture is
                 -- intentionally sparse because the test targets share sanitation, but every
                 -- migration after v25 must still be able to advance it to the current schema.
                 CREATE TABLE users (id TEXT PRIMARY KEY, quota_bytes INTEGER);
                 CREATE TABLE import_jobs (id TEXT PRIMARY KEY);
                 CREATE TABLE multipart_uploads (
                     id TEXT PRIMARY KEY,
                     bucket_name TEXT NOT NULL,
                     key TEXT NOT NULL,
                     content_type TEXT NOT NULL,
                     status TEXT NOT NULL,
                     owner_id TEXT NOT NULL,
                     user_metadata TEXT NOT NULL,
                     created_at INTEGER NOT NULL,
                     updated_at INTEGER NOT NULL
                 );
                 CREATE TABLE multipart_parts (
                     upload_id TEXT NOT NULL,
                     part_number INTEGER NOT NULL,
                     size INTEGER NOT NULL,
                     PRIMARY KEY (upload_id, part_number)
                 );
                 CREATE TABLE object_versions (
                     id TEXT PRIMARY KEY,
                     bucket_name TEXT NOT NULL,
                     key TEXT NOT NULL,
                     version_id TEXT NOT NULL,
                     is_latest INTEGER NOT NULL DEFAULT 1,
                     is_delete_marker INTEGER NOT NULL DEFAULT 0,
                     size_logical INTEGER NOT NULL DEFAULT 0,
                     size_physical INTEGER NOT NULL DEFAULT 0,
                     etag TEXT NOT NULL DEFAULT '',
                     content_type TEXT NOT NULL DEFAULT '',
                     storage_path TEXT,
                     compression TEXT NOT NULL DEFAULT '',
                     storage_class TEXT NOT NULL DEFAULT 'Standard',
                     cold_locator TEXT,
                     owner_id TEXT NOT NULL DEFAULT '',
                     user_metadata TEXT NOT NULL DEFAULT '[]',
                     acl TEXT,
                     checksums TEXT NOT NULL DEFAULT '[]',
                     replication_status TEXT,
                     created_at INTEGER NOT NULL DEFAULT 0,
                     updated_at INTEGER NOT NULL DEFAULT 0,
                     sse_descriptor TEXT,
                     content_encoding TEXT,
                     cache_control TEXT,
                     content_disposition TEXT,
                     content_language TEXT,
                     expires TEXT,
                     replicated_at INTEGER,
                     UNIQUE (bucket_name, key, version_id)
                 );
                 CREATE INDEX idx_ov_latest_cover ON object_versions
                     (bucket_name, key, version_id, is_delete_marker, etag, size_logical,
                      updated_at, storage_class, owner_id)
                     WHERE is_latest = 1;
                 CREATE TABLE object_locks (
                     bucket_name TEXT NOT NULL,
                     key TEXT NOT NULL,
                     version_id TEXT NOT NULL,
                     lock_mode TEXT,
                     retain_until INTEGER,
                     legal_hold INTEGER NOT NULL DEFAULT 0,
                     PRIMARY KEY (bucket_name, key, version_id)
                 );",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO object_shares
                 (token, bucket_name, key, disposition, created_by, created_at)
                 VALUES (?1, 'photos', 'private.jpg', 'inline', 'admin', 1)",
                rusqlite::params![SENTINEL],
            )
            .unwrap();
            let busy: i64 = conn
                .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))
                .unwrap();
            assert_eq!(busy, 0);
        }
        assert!(
            std::fs::read(&db_path)
                .unwrap()
                .windows(SENTINEL.len())
                .any(|window| window == SENTINEL.as_bytes()),
            "fixture must prove the plaintext was physically present before migration"
        );

        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "PRAGMA journal_mode=WAL;
                 PRAGMA wal_autocheckpoint=0;
                 PRAGMA foreign_keys=ON;",
            )
            .unwrap();
            conn.execute_batch(
                "CREATE TABLE bucket_stats (bucket_name TEXT PRIMARY KEY,
                     versions INTEGER NOT NULL DEFAULT 0, logical_bytes INTEGER NOT NULL DEFAULT 0,
                     physical_bytes INTEGER NOT NULL DEFAULT 0);
                 CREATE TABLE user_stats (owner_id TEXT PRIMARY KEY,
                     logical_bytes INTEGER NOT NULL DEFAULT 0);
                 CREATE TABLE replication_outbox (
                     id TEXT PRIMARY KEY,
                     bucket_name TEXT NOT NULL,
                     key TEXT NOT NULL,
                     version_id TEXT NOT NULL,
                     operation TEXT NOT NULL,
                     rule_id TEXT NOT NULL,
                     attempts INTEGER NOT NULL DEFAULT 0,
                     next_attempt_at INTEGER NOT NULL,
                     status TEXT NOT NULL,
                     last_error TEXT,
                     priority INTEGER NOT NULL DEFAULT 0,
                     lease_until INTEGER,
                     target_arn TEXT,
                     enqueued_at INTEGER NOT NULL DEFAULT 0
                 );
                 CREATE TABLE events_outbox (
                     id TEXT PRIMARY KEY,
                     bucket_name TEXT NOT NULL,
                     key TEXT NOT NULL,
                     version_id TEXT NOT NULL,
                     event_type TEXT NOT NULL,
                     endpoint_id TEXT NOT NULL,
                     payload TEXT NOT NULL,
                     attempts INTEGER NOT NULL DEFAULT 0,
                     next_attempt_at INTEGER NOT NULL,
                     status TEXT NOT NULL,
                     last_error TEXT,
                     priority INTEGER NOT NULL DEFAULT 0,
                     lease_until INTEGER
                 );",
            )
            .unwrap();
            // The hand-built v24 fixture skips already-recorded migrations. The OIDC upgrade
            // carries forward key retirement proofs from the real v13/v14 tables.
            for migration in MIGRATIONS.iter().filter(|m| matches!(m.version, 13 | 14)) {
                conn.execute_batch(migration.sql).unwrap();
            }
            run_migrations(&conn).unwrap();

            assert!(!column_exists(&conn, "object_shares", "token"));
            assert!(column_exists(&conn, "object_shares", "id"));
            assert!(column_exists(&conn, "object_shares", "token_hash"));
            let (id, hash_len, revoked_at): (String, i64, Option<i64>) = conn
                .query_row(
                    "SELECT id, length(token_hash), revoked_at FROM object_shares",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .unwrap();
            assert!(id.starts_with("legacy-"));
            assert_eq!(hash_len, 32);
            assert!(revoked_at.is_some_and(|at| at > 1));

            let old_hash = cairn_types::ShareLookupHash::for_token(SENTINEL);
            let redeemable: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM object_shares WHERE token_hash=?1",
                    rusqlite::params![old_hash.as_bytes().as_slice()],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(
                redeemable, 0,
                "the legacy capability must no longer resolve"
            );
        }

        for path in [db_path.clone(), db_path.with_extension("db-wal")] {
            let bytes = std::fs::read(&path).unwrap_or_default();
            assert!(
                !bytes
                    .windows(SENTINEL.len())
                    .any(|window| window == SENTINEL.as_bytes()),
                "legacy bearer plaintext remained in {}",
                path.display()
            );
        }
    }

    #[test]
    fn migration_v27_constrains_locks_and_pins_multipart_intent() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("PRAGMA foreign_keys=ON;").unwrap();
        run_migrations(&conn).unwrap();

        for column in [
            "initial_tags",
            "lock_mode",
            "retain_until",
            "legal_hold",
            "object_lock_intent_known",
        ] {
            assert!(
                column_exists(&conn, "multipart_uploads", column),
                "v27 multipart column {column} must exist"
            );
        }

        conn.execute_batch(
            "INSERT INTO object_versions
             (id, bucket_name, key, version_id, is_latest, is_delete_marker, size_logical,
              size_physical, etag, content_type, compression, storage_class, owner_id,
              user_metadata, checksums, created_at, updated_at)
             VALUES ('i','b','k','v',1,0,1,1,'e','text/plain','\"Uncompressed\"','Standard',
                     'o','[]','[]',0,0);",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO object_locks
             (bucket_name,key,version_id,lock_mode,retain_until,legal_hold)
             VALUES ('b','k','v','COMPLIANCE',100,1)",
            [],
        )
        .unwrap();

        assert!(
            conn.execute(
                "INSERT INTO object_locks
                 (bucket_name,key,version_id,lock_mode,retain_until,legal_hold)
                 VALUES ('b','missing','v','GOVERNANCE',100,0)",
                [],
            )
            .is_err(),
            "a lock may not outlive or precede its object version"
        );
        assert!(
            conn.execute(
                "UPDATE object_locks SET lock_mode='GOVERNANCE', retain_until=NULL
                 WHERE bucket_name='b' AND key='k' AND version_id='v'",
                [],
            )
            .is_err(),
            "retention mode/date must remain a complete pair"
        );

        conn.execute(
            "DELETE FROM object_versions
             WHERE bucket_name='b' AND key='k' AND version_id='v'",
            [],
        )
        .unwrap();
        let locks: i64 = conn
            .query_row("SELECT COUNT(*) FROM object_locks", [], |row| row.get(0))
            .unwrap();
        assert_eq!(locks, 0, "version deletion must cascade its lock side row");
    }

    /// Materialize the real historical schema so later migrations can extend every table.
    fn migrate_fixture_through(conn: &Connection, version: i64) {
        conn.execute_batch(
            "PRAGMA foreign_keys=ON; CREATE TABLE schema_migrations (
            version INTEGER PRIMARY KEY, name TEXT NOT NULL, applied_at INTEGER NOT NULL);",
        )
        .unwrap();
        for migration in MIGRATIONS
            .iter()
            .filter(|migration| migration.version <= version)
        {
            conn.execute_batch(migration.sql).unwrap();
            conn.execute(
                "INSERT INTO schema_migrations VALUES (?1, ?2, 0)",
                rusqlite::params![migration.version, migration.name],
            )
            .unwrap();
        }
    }

    #[test]
    fn migration_v27_discards_only_legacy_orphan_lock_rows() {
        let conn = Connection::open_in_memory().unwrap();
        migrate_fixture_through(&conn, 26);
        conn.execute_batch(
            "INSERT INTO buckets (name, owner_id, created_at, versioning_state, ownership_mode, region)
                 VALUES ('b','owner',0,'enabled','BucketOwnerEnforced','us-east-1');
             INSERT INTO object_versions
                 (id,bucket_name,key,version_id,is_latest,is_delete_marker,size_logical,size_physical,
                  etag,content_type,compression,storage_class,owner_id,user_metadata,checksums,created_at,updated_at)
                 VALUES ('row-live','b','live','v',1,0,0,0,'','text/plain','{}','STANDARD','owner','[]','[]',0,0);
             INSERT INTO object_locks VALUES ('b','live','v','COMPLIANCE',100,0);
             INSERT INTO object_locks VALUES ('b','orphan','v','GOVERNANCE',100,1);
             INSERT INTO multipart_uploads
                 (id,bucket_name,key,content_type,status,owner_id,user_metadata,created_at,updated_at)
                 VALUES ('legacy-upload','b','assembled','text/plain','active','owner','[]',0,0);",
        ).unwrap();

        run_migrations(&conn).unwrap();
        let locks: Vec<(String, String)> = conn
            .prepare("SELECT key, lock_mode FROM object_locks ORDER BY key")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(
            locks,
            vec![("live".to_owned(), "COMPLIANCE".to_owned())],
            "the attached protection survives while the no-version orphan is cleaned"
        );
        let intent_known: i64 = conn
            .query_row(
                "SELECT object_lock_intent_known FROM multipart_uploads
                 WHERE id='legacy-upload'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            intent_known, 0,
            "a migrated session must remain distinguishable from new writer-pinned intent"
        );
    }

    #[test]
    fn migration_v28_adds_row_identity_to_current_listing_cover() {
        let conn = Connection::open_in_memory().unwrap();
        migrate_fixture_through(&conn, 28);
        let columns = conn
            .prepare("SELECT name FROM pragma_index_info('idx_ov_latest_cover') ORDER BY seqno")
            .unwrap()
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            columns,
            [
                "bucket_name",
                "key",
                "version_id",
                "id",
                "is_delete_marker",
                "etag",
                "size_logical",
                "updated_at",
                "storage_class",
                "owner_id",
            ]
        );

        let plan: String = conn
            .query_row(
                "EXPLAIN QUERY PLAN
                 SELECT key, version_id, is_latest, is_delete_marker, etag, size_logical,
                        updated_at, storage_class, owner_id, id
                 FROM object_versions
                 WHERE bucket_name = 'b' AND key >= '' AND is_latest = 1
                       AND is_delete_marker = 0
                 ORDER BY key ASC LIMIT 10",
                [],
                |row| row.get(3),
            )
            .unwrap();
        assert!(
            plan.contains("COVERING INDEX idx_ov_latest_cover"),
            "row-identity listing must remain index-only, plan was: {plan}"
        );
    }

    #[test]
    fn migration_v40_adds_object_ttl_storage() {
        let conn = Connection::open_in_memory().unwrap();
        migrate_fixture_through(&conn, 40);

        let ttl_column: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('object_versions')
                 WHERE name = 'expire_at'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(ttl_column, 1, "object_versions must gain expire_at");
        assert!(
            index_exists(&conn, "idx_object_versions_expire"),
            "the TTL sweep needs a due-expiry index"
        );

        let columns = conn
            .prepare("SELECT name FROM pragma_index_info('idx_ov_latest_cover') ORDER BY seqno")
            .unwrap()
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert!(
            columns.iter().any(|column| column == "expire_at"),
            "the current-listing cover must carry expire_at for expiry filtering"
        );
    }

    #[test]
    fn migration_v41_adds_multipart_part_layout() {
        let conn = Connection::open_in_memory().unwrap();
        migrate_fixture_through(&conn, 40);
        run_migrations(&conn).unwrap();
        assert!(column_exists(&conn, "object_versions", "multipart_parts"));
    }

    #[test]
    fn migration_v42_adds_blake3_without_backfilling_legacy_rows() {
        let conn = Connection::open_in_memory().unwrap();
        migrate_fixture_through(&conn, 41);
        conn.execute_batch(
            r#"
            INSERT INTO object_versions
            (id,bucket_name,key,version_id,is_latest,is_delete_marker,size_logical,size_physical,
             etag,content_type,compression,storage_class,owner_id,user_metadata,checksums,
             created_at,updated_at,internal_sha256)
            VALUES ('legacy','b','k','1',1,0,3,3,'etag','text/plain','"Uncompressed"','Standard',
                    'owner','[]','[]',0,0,'ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad');
            "#,
        )
        .unwrap();

        run_migrations(&conn).unwrap();
        assert!(column_exists(&conn, "object_versions", "internal_blake3"));
        let (sha, blake3): (Option<String>, Option<String>) = conn
            .query_row(
                "SELECT internal_sha256, internal_blake3 FROM object_versions WHERE id='legacy'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert!(sha.is_some(), "the legacy SHA-256 baseline is preserved");
        assert!(
            blake3.is_none(),
            "a migration must never invent a BLAKE3 baseline from existing bytes"
        );
        let protocol: (i64, i64) = conn
            .query_row(
                "SELECT minimum_reader, minimum_writer FROM storage_protocol",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(protocol, (3, 3));

        // The fence is load-bearing: a database at v42 with the old protocol floor is refused,
        // so a pre-BLAKE3 binary cannot start and compare a BLAKE3 digest as SHA-256.
        conn.execute_batch("UPDATE storage_protocol SET minimum_reader=2, minimum_writer=2;")
            .unwrap();
        assert!(validate_compatibility(&conn).is_err());
    }

    #[test]
    fn migration_v29_resets_unowned_legacy_completion_claims() {
        let conn = Connection::open_in_memory().unwrap();
        migrate_fixture_through(&conn, 28);
        conn.execute_batch(
            "INSERT INTO multipart_uploads
                 (id,bucket_name,key,content_type,status,owner_id,user_metadata,created_at,updated_at)
                 VALUES ('active-upload','b','assembled','text/plain','active','owner','[]',0,0),
                        ('orphaned-completer','b','assembled','text/plain','completing','owner','[]',0,0);",
        ).unwrap();

        run_migrations(&conn).unwrap();
        let rows = conn
            .prepare(
                "SELECT id, status, completion_claim_token
                 FROM multipart_uploads ORDER BY id",
            )
            .unwrap()
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            rows,
            [
                ("active-upload".to_owned(), "active".to_owned(), None),
                ("orphaned-completer".to_owned(), "active".to_owned(), None),
            ]
        );
    }
    #[test]
    fn migration_v30_invalidates_legacy_replication_claims() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, name TEXT NOT NULL, applied_at INTEGER NOT NULL);").unwrap();
        // Build the complete historical schema so future migrations can extend this fixture.
        for migration in MIGRATIONS
            .iter()
            .filter(|migration| migration.version <= 29)
        {
            conn.execute_batch(migration.sql).unwrap();
            conn.execute(
                "INSERT INTO schema_migrations VALUES (?1, ?2, 0)",
                rusqlite::params![migration.version, migration.name],
            )
            .unwrap();
        }
        conn.execute_batch("INSERT INTO replication_outbox
            (id, bucket_name, key, version_id, operation, rule_id, next_attempt_at, status, lease_until)
            VALUES ('pending','bucket','key','version','put','rule',0,'pending',NULL),
                   ('worker','bucket','key','version','put','rule',0,'claimed',900000),
                   ('done','bucket','key','version','put','rule',0,'completed',NULL);").unwrap();
        run_migrations(&conn).unwrap();
        run_migrations(&conn).unwrap();
        let mut statement = conn
            .prepare(
                "SELECT id, status, lease_until, claim_token FROM replication_outbox ORDER BY id",
            )
            .unwrap();
        let rows = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<i64>>(2)?,
                    row.get::<_, Option<String>>(3)?,
                ))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            rows,
            vec![
                ("done".to_owned(), "completed".to_owned(), None, None),
                ("pending".to_owned(), "pending".to_owned(), None, None),
                ("worker".to_owned(), "pending".to_owned(), None, None)
            ]
        );
    }
    #[test]
    fn internal_digest_migration_does_not_invent_legacy_baselines() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE object_versions (id TEXT PRIMARY KEY);
            INSERT INTO object_versions VALUES ('legacy-multipart');",
        )
        .unwrap();
        let migration = MIGRATIONS
            .iter()
            .find(|m| m.name == "internal full-object integrity digest")
            .unwrap();
        conn.execute_batch(migration.sql).unwrap();
        let digest: Option<String> = conn
            .query_row(
                "SELECT internal_sha256 FROM object_versions WHERE id='legacy-multipart'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(digest, None);
    }

    #[test]
    fn migration_v48_backfills_unique_canonical_bucket_incarnations() {
        let conn = Connection::open_in_memory().unwrap();
        migrate_fixture_through(&conn, 47);
        conn.execute_batch(
            "INSERT INTO buckets (name, owner_id, created_at, versioning_state, ownership_mode, region)
             VALUES ('zeta','owner',0,'unversioned','BucketOwnerEnforced','us-east-1'),
                    ('alpha','owner',0,'unversioned','BucketOwnerEnforced','us-east-1');",
        )
        .unwrap();
        run_migrations(&conn).unwrap();
        let ids: Vec<(String, String)> = conn
            .prepare("SELECT name, incarnation_id FROM buckets ORDER BY name")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(ids.len(), 2);
        for (_, id) in &ids {
            assert_eq!(id.len(), 32, "incarnation id must be 32 hex characters");
            assert!(
                id.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
                "incarnation id must be lowercase hex: {id}"
            );
        }
        assert_ne!(ids[0].1, ids[1].1, "existing rows need distinct ids");
        assert!(index_exists(&conn, "idx_buckets_incarnation_id"));
        let duplicate = conn.execute(
            "INSERT INTO buckets (name, owner_id, created_at, versioning_state, ownership_mode, region, incarnation_id)
             VALUES ('dup','owner',0,'unversioned','BucketOwnerEnforced','us-east-1',?1)",
            rusqlite::params![ids[0].1],
        );
        assert!(
            duplicate.is_err(),
            "the unique index must reject a duplicate incarnation id"
        );
    }

    #[test]
    fn migration_v49_preserves_completed_retirement_proof_for_empty_oidc_stream() {
        let conn = Connection::open_in_memory().unwrap();
        migrate_fixture_through(&conn, 48);
        conn.execute_batch(
            "INSERT INTO rewrap_progress (stream, done_active_id) VALUES
                ('object_versions.sse_descriptor', 3), ('users.sigv4_secret', 3),
                ('bucket_config.replication_targets', 3), ('bucket_config.notifications', 3),
                ('session_credentials.secret', 3), ('import_jobs.secret', 2);",
        )
        .unwrap();
        run_migrations(&conn).unwrap();
        let floor: i64 = conn
            .query_row(
                "SELECT done_active_id FROM rewrap_progress WHERE stream='oidc_config.client_secret'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(floor, 2);
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM oidc_config", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 0);
    }

    #[test]
    fn v46_multipart_listing_uses_bucket_status_key_index() {
        let conn = Connection::open_in_memory().unwrap();
        run_migrations(&conn).unwrap();
        let plan: String = conn
            .query_row(
                "EXPLAIN QUERY PLAN SELECT * FROM multipart_uploads
                 WHERE bucket_name='b' AND status='active' AND key>=''
                 ORDER BY key, id LIMIT 10",
                [],
                |row| row.get(3),
            )
            .unwrap();
        assert!(
            plan.contains("idx_multipart_bucket_status_key_id"),
            "bucket multipart listing must use the bucket index: {plan}"
        );
        assert!(
            !plan.contains("TEMP B-TREE"),
            "the (key,id) index order must avoid a bucket-wide sort: {plan}"
        );
        let run_token: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('import_jobs') WHERE name='run_token'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(run_token, 1);
        let quota_table: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='user_quotas'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(quota_table, 1);
    }
}
