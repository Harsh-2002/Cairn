//! Conversions between SQL rows and domain types, and the enum<->text mappings. Complex
//! fields (compression descriptor, user metadata, ACL, checksums) are stored as JSON.

use cairn_types::auth::Role;
use cairn_types::authz::{Acl, OwnershipMode};
use cairn_types::bucket::{Bucket, CompressionPolicy, VersioningState};
use cairn_types::id::{
    BucketIncarnationId, BucketName, ObjectKey, StoragePath, UploadId, UserId, VersionId,
};
use cairn_types::meta::{
    ActivityEntry, ImportJob, ImportJobRecord, ImportJobSummary, ImportState, MultipartCleanup,
    MultipartReservation, MultipartSession, MultipartStatus, ObjectSummary, OutboxEntry,
    PartRecord, ReplicationOp, ReplicationStatus, ShareDisposition, ShareLookupHash, ShareRow,
    User, UserRecord, UserSigV4Credentials, UserWithBearerHash, WebhookEntry, WebhookStatus,
};
use cairn_types::notification::EventKind;
use cairn_types::object::{
    ChecksumValue, CompressionDescriptor, ETag, ExplicitObjectLockIntent, ObjectLockMode,
    ObjectLockState, ObjectRetention, ObjectVersionRow, StorageClass, UserMetadata,
};
use cairn_types::time::Timestamp;
use rusqlite::Row;
use rusqlite::types::Type;

/// Map a rusqlite error to a domain metadata error.
pub fn engine_err(e: rusqlite::Error) -> cairn_types::MetaError {
    // Surface uniqueness/constraint violations as the typed conflict so callers can map them.
    if let rusqlite::Error::SqliteFailure(f, _) = &e {
        if f.code == rusqlite::ErrorCode::ConstraintViolation {
            return cairn_types::MetaError::Conflict;
        }
        if f.code == rusqlite::ErrorCode::DiskFull {
            return cairn_types::MetaError::OutOfSpace;
        }
    }
    cairn_types::MetaError::Engine(e.to_string())
}

fn json_col<T: serde::de::DeserializeOwned>(s: &str) -> rusqlite::Result<T> {
    serde_json::from_str(s)
        .map_err(|e| rusqlite::Error::FromSqlConversionFailure(0, Type::Text, Box::new(e)))
}

/// Serialize a value to a JSON column string.
pub fn to_json<T: serde::Serialize>(v: &T) -> String {
    serde_json::to_string(v).expect("domain types serialize cleanly")
}

// --- enum <-> text ---

pub fn role_str(r: Role) -> &'static str {
    match r {
        Role::Administrator => "administrator",
        Role::Member => "member",
    }
}
pub fn role_from(s: &str) -> Role {
    match s {
        "administrator" => Role::Administrator,
        _ => Role::Member,
    }
}

pub fn versioning_str(v: VersioningState) -> &'static str {
    match v {
        VersioningState::Unversioned => "unversioned",
        VersioningState::Enabled => "enabled",
        VersioningState::Suspended => "suspended",
    }
}
pub fn versioning_from(s: &str) -> VersioningState {
    match s {
        "enabled" => VersioningState::Enabled,
        "suspended" => VersioningState::Suspended,
        _ => VersioningState::Unversioned,
    }
}

pub fn ownership_str(o: OwnershipMode) -> &'static str {
    match o {
        OwnershipMode::BucketOwnerEnforced => "BucketOwnerEnforced",
        OwnershipMode::BucketOwnerPreferred => "BucketOwnerPreferred",
        OwnershipMode::ObjectWriter => "ObjectWriter",
    }
}
pub fn ownership_from(s: &str) -> OwnershipMode {
    match s {
        "BucketOwnerPreferred" => OwnershipMode::BucketOwnerPreferred,
        "ObjectWriter" => OwnershipMode::ObjectWriter,
        _ => OwnershipMode::BucketOwnerEnforced,
    }
}

pub fn mp_status_str(s: MultipartStatus) -> &'static str {
    match s {
        MultipartStatus::Active => "active",
        MultipartStatus::Completing => "completing",
        MultipartStatus::Aborted => "aborted",
    }
}
pub fn mp_status_from(s: &str) -> MultipartStatus {
    match s {
        "completing" => MultipartStatus::Completing,
        "aborted" => MultipartStatus::Aborted,
        _ => MultipartStatus::Active,
    }
}

pub fn lock_mode_str(m: cairn_types::object::ObjectLockMode) -> &'static str {
    match m {
        cairn_types::object::ObjectLockMode::Governance => "GOVERNANCE",
        cairn_types::object::ObjectLockMode::Compliance => "COMPLIANCE",
    }
}
/// Strictly parse a stored lock-mode string.
///
/// Unknown durable values are corruption. They must fail the request closed because deletion and
/// retention-weakening rules depend on the exact stored mode.
pub fn lock_mode_from(s: &str) -> Result<ObjectLockMode, cairn_types::MetaError> {
    match s {
        "GOVERNANCE" => Ok(ObjectLockMode::Governance),
        "COMPLIANCE" => Ok(ObjectLockMode::Compliance),
        _ => Err(cairn_types::MetaError::InvalidObjectLockState),
    }
}

/// Decode and structurally validate the three durable Object Lock columns.
pub fn object_lock_state_from_columns(
    mode: Option<String>,
    until: Option<i64>,
    legal_hold: i64,
) -> Result<ObjectLockState, cairn_types::MetaError> {
    let retention = match (mode, until) {
        (None, None) => None,
        (Some(mode), Some(until)) => Some(ObjectRetention {
            mode: lock_mode_from(&mode)?,
            retain_until: Timestamp(until),
        }),
        _ => return Err(cairn_types::MetaError::InvalidObjectLockState),
    };
    let legal_hold = match legal_hold {
        0 => false,
        1 => true,
        _ => return Err(cairn_types::MetaError::InvalidObjectLockState),
    };
    Ok(ObjectLockState {
        retention,
        legal_hold,
    })
}

fn meta_conversion_error(
    column: usize,
    value: &'static str,
    error: cairn_types::MetaError,
) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(
        column,
        Type::Text,
        Box::new(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("{value}: {error}"),
        )),
    )
}

pub fn disposition_str(d: ShareDisposition) -> &'static str {
    match d {
        ShareDisposition::Inline => "inline",
        ShareDisposition::Attachment => "attachment",
    }
}
pub fn disposition_from(s: &str) -> ShareDisposition {
    match s {
        "attachment" => ShareDisposition::Attachment,
        _ => ShareDisposition::Inline,
    }
}

pub fn share_from_row(row: &Row) -> rusqlite::Result<ShareRow> {
    let token_hash_bytes: Vec<u8> = row.get("token_hash")?;
    let token_hash = ShareLookupHash::from_slice(&token_hash_bytes).ok_or_else(|| {
        rusqlite::Error::InvalidColumnType(
            1,
            "token_hash must be exactly 32 bytes".to_owned(),
            rusqlite::types::Type::Blob,
        )
    })?;
    Ok(ShareRow {
        id: row.get("id")?,
        token_hash,
        bucket: BucketName::parse(&row.get::<_, String>("bucket_name")?)
            .unwrap_or_else(|_| unreachable_bucket()),
        key: ObjectKey::parse(&row.get::<_, String>("key")?).unwrap_or_else(|_| unreachable_key()),
        version_id: row
            .get::<_, Option<String>>("version_id")?
            .map(VersionId::from_string),
        expires_at: row.get::<_, Option<i64>>("expires_at")?.map(Timestamp),
        disposition: disposition_from(&row.get::<_, String>("disposition")?),
        filename: row.get("filename")?,
        created_by: UserId(row.get("created_by")?),
        created_at: Timestamp(row.get("created_at")?),
        revoked_at: row.get::<_, Option<i64>>("revoked_at")?.map(Timestamp),
    })
}

pub fn repl_status_str(s: ReplicationStatus) -> &'static str {
    match s {
        ReplicationStatus::Pending => "pending",
        ReplicationStatus::Claimed => "claimed",
        ReplicationStatus::Completed => "completed",
        ReplicationStatus::Failed => "failed",
        ReplicationStatus::Replica => "replica",
    }
}
pub fn repl_status_from(s: &str) -> ReplicationStatus {
    match s {
        "claimed" => ReplicationStatus::Claimed,
        "completed" => ReplicationStatus::Completed,
        "failed" => ReplicationStatus::Failed,
        "replica" => ReplicationStatus::Replica,
        _ => ReplicationStatus::Pending,
    }
}

pub fn repl_op_str(o: ReplicationOp) -> &'static str {
    match o {
        ReplicationOp::ObjectCreate => "object_create",
        ReplicationOp::DeleteMarker => "delete_marker",
    }
}
pub fn repl_op_from(s: &str) -> ReplicationOp {
    match s {
        "delete_marker" => ReplicationOp::DeleteMarker,
        _ => ReplicationOp::ObjectCreate,
    }
}

pub fn storage_class_str(c: StorageClass) -> &'static str {
    match c {
        StorageClass::Standard => "standard",
        StorageClass::ColdTier => "cold_tier",
    }
}
pub fn storage_class_from(s: &str) -> StorageClass {
    match s {
        "cold_tier" => StorageClass::ColdTier,
        _ => StorageClass::Standard,
    }
}

// --- row -> domain ---

pub fn object_version_from_row(row: &Row) -> rusqlite::Result<ObjectVersionRow> {
    let compression: CompressionDescriptor = json_col(&row.get::<_, String>("compression")?)?;
    let user_metadata: UserMetadata = json_col(&row.get::<_, String>("user_metadata")?)?;
    let acl: Option<Acl> = match row.get::<_, Option<String>>("acl")? {
        Some(s) => Some(json_col(&s)?),
        None => None,
    };
    let checksums: Vec<ChecksumValue> = json_col(&row.get::<_, String>("checksums")?)?;
    Ok(ObjectVersionRow {
        id: row.get("id")?,
        bucket: BucketName::parse(&row.get::<_, String>("bucket_name")?)
            .unwrap_or_else(|_| unreachable_bucket()),
        key: ObjectKey::parse(&row.get::<_, String>("key")?).unwrap_or_else(|_| unreachable_key()),
        version_id: VersionId::from_string(row.get("version_id")?),
        is_latest: row.get::<_, i64>("is_latest")? != 0,
        is_delete_marker: row.get::<_, i64>("is_delete_marker")? != 0,
        size_logical: row.get::<_, i64>("size_logical")? as u64,
        size_physical: row.get::<_, i64>("size_physical")? as u64,
        etag: ETag::from_string(row.get("etag")?),
        content_type: row.get("content_type")?,
        content_encoding: row.get::<_, Option<String>>("content_encoding")?,
        cache_control: row.get::<_, Option<String>>("cache_control")?,
        content_disposition: row.get::<_, Option<String>>("content_disposition")?,
        content_language: row.get::<_, Option<String>>("content_language")?,
        expires: row.get::<_, Option<String>>("expires")?,
        expire_at: row.get::<_, Option<i64>>("expire_at")?.map(Timestamp),
        storage_path: row
            .get::<_, Option<String>>("storage_path")?
            .map(StoragePath::from_string),
        compression,
        storage_class: storage_class_from(&row.get::<_, String>("storage_class")?),
        cold_locator: row.get("cold_locator")?,
        owner_id: UserId(row.get("owner_id")?),
        user_metadata,
        acl,
        checksums,
        sse_descriptor: row.get::<_, Option<String>>("sse_descriptor")?,
        replication_status: row
            .get::<_, Option<String>>("replication_status")?
            .map(|s| repl_status_from(&s)),
        internal_blake3: row.get("internal_blake3")?,
        internal_sha256: row.get("internal_sha256")?,
        replicated_at: row.get::<_, Option<i64>>("replicated_at")?.map(Timestamp),
        multipart_parts: match row.get::<_, Option<String>>("multipart_parts")? {
            Some(s) => Some(json_col(&s)?),
            None => None,
        },
        created_at: Timestamp(row.get("created_at")?),
        updated_at: Timestamp(row.get("updated_at")?),
    })
}

pub fn object_summary_from_row(row: &Row) -> rusqlite::Result<ObjectSummary> {
    Ok(ObjectSummary {
        row_id: row.get("id")?,
        key: ObjectKey::parse(&row.get::<_, String>("key")?).unwrap_or_else(|_| unreachable_key()),
        version_id: VersionId::from_string(row.get("version_id")?),
        is_latest: row.get::<_, i64>("is_latest")? != 0,
        is_delete_marker: row.get::<_, i64>("is_delete_marker")? != 0,
        etag: ETag::from_string(row.get("etag")?),
        size: row.get::<_, i64>("size_logical")? as u64,
        last_modified: Timestamp(row.get("updated_at")?),
        expire_at: row.get::<_, Option<i64>>("expire_at")?.map(Timestamp),
        storage_class: storage_class_from(&row.get::<_, String>("storage_class")?),
        owner_id: UserId(row.get("owner_id")?),
    })
}

pub fn bucket_from_row(row: &Row) -> rusqlite::Result<Bucket> {
    // The column is `compression_policy` per ARCH 34.1; the domain field stays `compression`.
    let compression: Option<CompressionPolicy> =
        match row.get::<_, Option<String>>("compression_policy")? {
            Some(s) => Some(json_col(&s)?),
            None => None,
        };
    let incarnation_id = BucketIncarnationId::from_string(row.get("incarnation_id")?);
    if !incarnation_id.is_well_formed() {
        return Err(rusqlite::Error::InvalidColumnType(
            0,
            "incarnation_id".to_owned(),
            Type::Text,
        ));
    }
    Ok(Bucket {
        name: BucketName::parse(&row.get::<_, String>("name")?)
            .unwrap_or_else(|_| unreachable_bucket()),
        owner_id: UserId(row.get("owner_id")?),
        created_at: Timestamp(row.get("created_at")?),
        incarnation_id,
        versioning: versioning_from(&row.get::<_, String>("versioning_state")?),
        ownership_mode: ownership_from(&row.get::<_, String>("ownership_mode")?),
        region: row.get("region")?,
        compression,
    })
}

pub fn multipart_from_row(row: &Row) -> rusqlite::Result<MultipartSession> {
    let intended_acl: Option<Acl> = match row.get::<_, Option<String>>("intended_acl")? {
        Some(s) => Some(json_col(&s)?),
        None => None,
    };
    let user_metadata: UserMetadata = json_col(&row.get::<_, String>("user_metadata")?)?;
    let owner_id = UserId(row.get("owner_id")?);
    let initiated_by = row
        .get::<_, Option<String>>("initiated_by")?
        .map(UserId)
        .unwrap_or_else(|| owner_id.clone());
    let initial_tags: Vec<(String, String)> = json_col(&row.get::<_, String>("initial_tags")?)?;
    let retention = match (
        row.get::<_, Option<String>>("lock_mode")?,
        row.get::<_, Option<i64>>("retain_until")?,
    ) {
        (None, None) => None,
        (Some(mode), Some(until)) => Some(ObjectRetention {
            mode: lock_mode_from(&mode)
                .map_err(|error| meta_conversion_error(17, "multipart lock mode", error))?,
            retain_until: Timestamp(until),
        }),
        _ => {
            return Err(meta_conversion_error(
                18,
                "incomplete multipart retention",
                cairn_types::MetaError::InvalidObjectLockState,
            ));
        }
    };
    let legal_hold = match row.get::<_, Option<i64>>("legal_hold")? {
        None => None,
        Some(0) => Some(false),
        Some(1) => Some(true),
        Some(_) => {
            return Err(meta_conversion_error(
                19,
                "multipart legal hold",
                cairn_types::MetaError::InvalidObjectLockState,
            ));
        }
    };
    Ok(MultipartSession {
        upload_id: UploadId::from_string(row.get("id")?),
        bucket: BucketName::parse(&row.get::<_, String>("bucket_name")?)
            .unwrap_or_else(|_| unreachable_bucket()),
        key: ObjectKey::parse(&row.get::<_, String>("key")?).unwrap_or_else(|_| unreachable_key()),
        content_type: row.get("content_type")?,
        content_disposition: row.get("content_disposition")?,
        status: mp_status_from(&row.get::<_, String>("status")?),
        owner_id,
        initiated_by,
        intended_acl,
        replica_intent: row
            .get::<_, Option<String>>("replica_intent")?
            .map(|value| json_col(&value))
            .transpose()?,
        user_metadata,
        initial_tags,
        lock_intent: ExplicitObjectLockIntent {
            retention,
            legal_hold,
        },
        sse_requested: row.get::<_, i64>("sse_requested")? != 0,
        encrypt_parts: row.get::<_, i64>("encrypt_parts")? != 0,
        sse_kms_requested: row.get::<_, i64>("sse_kms_requested")? != 0,
        sse_kms_key_id: row.get::<_, Option<String>>("sse_kms_key_id")?,
        sse_bucket_key_enabled: row.get::<_, i64>("sse_bucket_key_enabled")? != 0,
        created_at: Timestamp(row.get("created_at")?),
        updated_at: Timestamp(row.get("updated_at")?),
    })
}

pub fn multipart_reservation_from_row(row: &Row) -> rusqlite::Result<MultipartReservation> {
    Ok(MultipartReservation {
        attempt_id: row.get("attempt_id")?,
        upload_id: UploadId::from_string(row.get("upload_id")?),
        part_number: row.get::<_, i64>("part_number")? as u16,
        reserved_bytes: row.get::<_, i64>("reserved_bytes")? as u64,
        created_at: Timestamp(row.get("created_at")?),
    })
}

pub fn multipart_cleanup_from_row(row: &Row) -> rusqlite::Result<MultipartCleanup> {
    Ok(MultipartCleanup {
        id: row.get("id")?,
        upload_id: UploadId::from_string(row.get("upload_id")?),
        bucket: BucketName::parse(&row.get::<_, String>("bucket_name")?)
            .unwrap_or_else(|_| unreachable_bucket()),
        principal_id: UserId(row.get("principal_id")?),
        bytes: row.get::<_, i64>("bytes")? as u64,
        storage_path: row
            .get::<_, Option<String>>("storage_path")?
            .map(StoragePath::from_string),
        created_at: Timestamp(row.get("created_at")?),
    })
}

pub fn part_from_row(row: &Row) -> rusqlite::Result<PartRecord> {
    let checksum: Option<ChecksumValue> = match row.get::<_, Option<String>>("checksum")? {
        Some(s) => Some(json_col(&s)?),
        None => None,
    };
    Ok(PartRecord {
        part_number: row.get::<_, i64>("part_number")? as u16,
        size: row.get::<_, i64>("size")? as u64,
        etag: row.get("etag")?,
        storage_path: StoragePath::from_string(row.get("storage_path")?),
        checksum,
        part_dek: row.get::<_, Option<String>>("part_dek")?,
    })
}

pub fn user_from_row(row: &Row) -> rusqlite::Result<User> {
    Ok(User {
        id: UserId(row.get("id")?),
        display_name: row.get("display_name")?,
        access_key_id: row.get("access_key_id")?,
        sigv4_access_key_id: row.get("sigv4_access_key_id")?,
        role: role_from(&row.get::<_, String>("role")?),
        is_active: row.get::<_, i64>("is_active")? != 0,
        quota_bytes: row.get::<_, Option<i64>>("quota_bytes")?.map(|q| q as u64),
        created_at: Timestamp(row.get("created_at")?),
        updated_at: Timestamp(row.get("updated_at")?),
    })
}

pub fn user_with_bearer_from_row(row: &Row) -> rusqlite::Result<UserWithBearerHash> {
    Ok(UserWithBearerHash {
        user: user_from_row(row)?,
        secret_hash: row.get("secret_hash")?,
    })
}

pub fn user_sigv4_from_row(row: &Row) -> rusqlite::Result<Option<UserSigV4Credentials>> {
    let ct: Option<Vec<u8>> = row.get("sigv4_secret_ciphertext")?;
    let nonce: Option<Vec<u8>> = row.get("sigv4_secret_nonce")?;
    // A CRK1-sealed secret (audit #29) stores the envelope in `sigv4_secret_ciphertext` with a
    // NULL `sigv4_secret_nonce` (the nonce is inside the envelope). A legacy secret has both
    // populated. Having the ciphertext is enough; `open` routes on the envelope magic and ignores
    // an empty nonce.
    match ct {
        Some(secret_ciphertext) => Ok(Some(UserSigV4Credentials {
            user: user_from_row(row)?,
            secret_ciphertext,
            secret_nonce: nonce.unwrap_or_default(),
        })),
        None => Ok(None),
    }
}

// --- import jobs (ARCH 27) ---

pub fn import_state_str(s: ImportState) -> &'static str {
    match s {
        ImportState::Pending => "pending",
        ImportState::Running => "running",
        ImportState::Completed => "completed",
        ImportState::Failed => "failed",
        ImportState::Cancelled => "cancelled",
    }
}

pub fn import_state_from(s: &str) -> ImportState {
    match s {
        "running" => ImportState::Running,
        "completed" => ImportState::Completed,
        "failed" => ImportState::Failed,
        "cancelled" => ImportState::Cancelled,
        _ => ImportState::Pending,
    }
}

/// Map a full `import_jobs` row (`SELECT *`) to the [`ImportJobRecord`], **including** the sealed
/// secret and per-bucket cursors. For the server-internal import worker only.
pub fn import_job_record_from_row(row: &Row) -> rusqlite::Result<ImportJobRecord> {
    Ok(ImportJobRecord {
        id: row.get("id")?,
        source_endpoint: row.get("source_endpoint")?,
        source_region: row.get("source_region")?,
        access_key_id: row.get("access_key_id")?,
        secret_ciphertext: row.get("secret_ciphertext")?,
        secret_nonce: row.get("secret_nonce")?,
        ca_cert_pem: row.get("ca_cert_pem")?,
        insecure_skip_verify: row.get::<_, i64>("insecure_skip_verify")? != 0,
        workers: row.get::<_, i64>("workers")? as u32,
        state: import_state_from(&row.get::<_, String>("state")?),
        buckets: json_col(&row.get::<_, String>("buckets_json")?)?,
        objects_done: row.get::<_, i64>("objects_done")? as u64,
        objects_total: row.get::<_, i64>("objects_total")? as u64,
        bytes_done: row.get::<_, i64>("bytes_done")? as u64,
        bytes_total: row.get::<_, i64>("bytes_total")? as u64,
        last_error: row.get("last_error")?,
        lease_until: row.get::<_, Option<i64>>("lease_until")?.map(Timestamp),
        created_at: Timestamp(row.get("created_at")?),
        updated_at: Timestamp(row.get("updated_at")?),
    })
}

/// Map an `import_jobs` row to the secret-free [`ImportJob`]. The read path selects every column
/// **except** the sealed secret, so the secret can never reach the API.
pub fn import_job_from_row(row: &Row) -> rusqlite::Result<ImportJob> {
    Ok(ImportJob {
        id: row.get("id")?,
        source_endpoint: row.get("source_endpoint")?,
        source_region: row.get("source_region")?,
        access_key_id: row.get("access_key_id")?,
        has_ca_cert: row.get::<_, Option<String>>("ca_cert_pem")?.is_some(),
        insecure_skip_verify: row.get::<_, i64>("insecure_skip_verify")? != 0,
        workers: row.get::<_, i64>("workers")? as u32,
        state: import_state_from(&row.get::<_, String>("state")?),
        buckets: json_col(&row.get::<_, String>("buckets_json")?)?,
        objects_done: row.get::<_, i64>("objects_done")? as u64,
        objects_total: row.get::<_, i64>("objects_total")? as u64,
        bytes_done: row.get::<_, i64>("bytes_done")? as u64,
        bytes_total: row.get::<_, i64>("bytes_total")? as u64,
        last_error: row.get("last_error")?,
        created_at: Timestamp(row.get("created_at")?),
        updated_at: Timestamp(row.get("updated_at")?),
    })
}

/// Map an import-history projection that excludes both secrets and `buckets_json`.
pub fn import_job_summary_from_row(row: &Row) -> rusqlite::Result<ImportJobSummary> {
    Ok(ImportJobSummary {
        id: row.get("id")?,
        source_endpoint: row.get("source_endpoint")?,
        source_region: row.get("source_region")?,
        access_key_id: row.get("access_key_id")?,
        has_ca_cert: row.get::<_, Option<String>>("ca_cert_pem")?.is_some(),
        insecure_skip_verify: row.get::<_, i64>("insecure_skip_verify")? != 0,
        workers: row.get::<_, i64>("workers")? as u32,
        state: import_state_from(&row.get::<_, String>("state")?),
        objects_done: row.get::<_, i64>("objects_done")? as u64,
        objects_total: row.get::<_, i64>("objects_total")? as u64,
        bytes_done: row.get::<_, i64>("bytes_done")? as u64,
        bytes_total: row.get::<_, i64>("bytes_total")? as u64,
        last_error: row.get("last_error")?,
        created_at: Timestamp(row.get("created_at")?),
        updated_at: Timestamp(row.get("updated_at")?),
    })
}

pub fn outbox_from_row(row: &Row) -> rusqlite::Result<OutboxEntry> {
    Ok(OutboxEntry {
        claim_token: row
            .get::<_, Option<String>>("claim_token")?
            .map(cairn_types::id::ReplicationClaimToken::from_string),
        id: row.get("id")?,
        bucket: BucketName::parse(&row.get::<_, String>("bucket_name")?)
            .unwrap_or_else(|_| unreachable_bucket()),
        key: ObjectKey::parse(&row.get::<_, String>("key")?).unwrap_or_else(|_| unreachable_key()),
        version_id: VersionId::from_string(row.get("version_id")?),
        operation: repl_op_from(&row.get::<_, String>("operation")?),
        rule_id: row.get("rule_id")?,
        target_arn: row.get("target_arn")?,
        attempts: row.get::<_, i64>("attempts")? as u32,
        next_attempt_at: Timestamp(row.get("next_attempt_at")?),
        status: repl_status_from(&row.get::<_, String>("status")?),
        last_error: row.get("last_error")?,
        priority: row.get::<_, i64>("priority")?,
        lease_until: row.get::<_, Option<i64>>("lease_until")?.map(Timestamp),
        enqueued_at: Timestamp(row.get("enqueued_at")?),
    })
}

// --- webhook event-notification outbox (mirrors the replication helpers) ---

pub fn webhook_status_str(s: WebhookStatus) -> &'static str {
    match s {
        WebhookStatus::Pending => "pending",
        WebhookStatus::Claimed => "claimed",
        WebhookStatus::Completed => "completed",
        WebhookStatus::Failed => "failed",
    }
}
pub fn webhook_status_from(s: &str) -> WebhookStatus {
    match s {
        "claimed" => WebhookStatus::Claimed,
        "completed" => WebhookStatus::Completed,
        "failed" => WebhookStatus::Failed,
        _ => WebhookStatus::Pending,
    }
}
/// The stored event token is the canonical S3 event name (`s3:ObjectCreated:Put`, …).
pub fn event_kind_str(e: EventKind) -> &'static str {
    e.s3_name()
}
pub fn event_kind_from(s: &str) -> EventKind {
    match s {
        "s3:ObjectCreated:Copy" => EventKind::ObjectCreatedCopy,
        "s3:ObjectCreated:CompleteMultipartUpload" => {
            EventKind::ObjectCreatedCompleteMultipartUpload
        }
        "s3:ObjectRemoved:Delete" => EventKind::ObjectRemovedDelete,
        "s3:ObjectRemoved:DeleteMarkerCreated" => EventKind::ObjectRemovedDeleteMarkerCreated,
        _ => EventKind::ObjectCreatedPut,
    }
}
pub fn webhook_from_row(row: &Row) -> rusqlite::Result<WebhookEntry> {
    Ok(WebhookEntry {
        id: row.get("id")?,
        bucket: BucketName::parse(&row.get::<_, String>("bucket_name")?)
            .unwrap_or_else(|_| unreachable_bucket()),
        key: ObjectKey::parse(&row.get::<_, String>("key")?).unwrap_or_else(|_| unreachable_key()),
        version_id: VersionId::from_string(row.get("version_id")?),
        event: event_kind_from(&row.get::<_, String>("event_type")?),
        endpoint_id: row.get("endpoint_id")?,
        payload: row.get("payload")?,
        attempts: row.get::<_, i64>("attempts")? as u32,
        next_attempt_at: Timestamp(row.get("next_attempt_at")?),
        status: webhook_status_from(&row.get::<_, String>("status")?),
        last_error: row.get("last_error")?,
        priority: row.get::<_, i64>("priority")?,
        lease_until: row.get::<_, Option<i64>>("lease_until")?.map(Timestamp),
    })
}

pub fn activity_from_row(row: &Row) -> rusqlite::Result<ActivityEntry> {
    Ok(ActivityEntry {
        id: row.get("id")?,
        action: row.get("action")?,
        bucket: row.get("bucket")?,
        key: row.get("key")?,
        size: row.get::<_, Option<i64>>("size")?.map(|s| s as u64),
        etag: row.get("etag")?,
        actor: row.get("actor")?,
        at: Timestamp(row.get("at")?),
    })
}

/// Build the full credential record for inserts/updates.
pub fn user_record_columns(rec: &UserRecord) -> UserColumns<'_> {
    UserColumns {
        id: rec.user.id.0.as_str(),
        display_name: rec.user.display_name.as_str(),
        access_key_id: rec.user.access_key_id.as_str(),
        secret_hash: rec.bearer_secret_hash.as_str(),
        sigv4_access_key_id: rec.user.sigv4_access_key_id.as_deref(),
        sigv4_secret_ciphertext: rec.sigv4_secret_ciphertext.as_deref(),
        sigv4_secret_nonce: rec.sigv4_secret_nonce.as_deref(),
        role: role_str(rec.user.role),
        is_active: i64::from(rec.user.is_active),
        created_at: rec.user.created_at.0,
        updated_at: rec.user.updated_at.0,
    }
}

/// Borrowed column values for a user upsert.
pub struct UserColumns<'a> {
    pub id: &'a str,
    pub display_name: &'a str,
    pub access_key_id: &'a str,
    pub secret_hash: &'a str,
    pub sigv4_access_key_id: Option<&'a str>,
    pub sigv4_secret_ciphertext: Option<&'a [u8]>,
    pub sigv4_secret_nonce: Option<&'a [u8]>,
    pub role: &'a str,
    pub is_active: i64,
    pub created_at: i64,
    pub updated_at: i64,
}

// These two are only reached if the database somehow holds an invalid name/key, which our
// own writes never produce; we keep listing/reads infallible rather than poisoning a page.
fn unreachable_bucket() -> BucketName {
    BucketName::parse("invalid-bucket").expect("placeholder is valid")
}
fn unreachable_key() -> ObjectKey {
    ObjectKey::parse("invalid-key").expect("placeholder is valid")
}

#[cfg(test)]
mod capacity_tests {
    use super::engine_err;
    use cairn_types::MetaError;

    #[test]
    fn capacity_classification_uses_sqlite_code() {
        assert!(matches!(
            engine_err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_FULL),
                Some("opaque diagnostic".into())
            )),
            MetaError::OutOfSpace
        ));
        assert!(matches!(
            engine_err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR),
                Some("database or disk is full".into())
            )),
            MetaError::Engine(_)
        ));
    }
}
