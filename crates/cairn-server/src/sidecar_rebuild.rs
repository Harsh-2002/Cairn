//! Rebuild the object index from durable protocol-3 metadata files after an unclean shutdown.
//!
//! Ordinary object publications acknowledge after the data file and its metadata sidecar are
//! durable, before the SQLite index commit is guaranteed. A power loss can therefore drop the tail
//! of acknowledged index rows while the sidecars remain. Startup walks every bucket directory,
//! verifies each sidecar against its data file, and inserts the missing rows before the node
//! serves traffic. A staged/uncommitted record is an expected skip (STO-03). A corrupt or
//! mismatched record is reported failed and its exact data ownership path is protected from
//! reconciliation so its bytes are preserved for operator recovery (STO-20/NV-01); this pass never
//! invents an object, and it never deletes anything.

use crate::background::metadata_error_code;
use cairn_types::archive::{ArchiveState, ArchiveStub, MAX_STUB_BYTES, RestoreState};
use cairn_types::blob::IndexSpoolState;
use cairn_types::error::MetaError;
use cairn_types::id::{StoragePath, UploadId};
use cairn_types::meta::{Mutation, MutationOutcome};
use cairn_types::object::{CompressionDescriptor, ObjectVersionRow};
use cairn_types::storage::{
    ObjectMetadataRecord, StorageIntentPath, StoragePathRole, StorageToken, StorageWritePlan,
    StorageWriteTarget, storage_alias_owner,
};
use cairn_types::storage_baseline::{STORAGE_BASELINE_PAGE_LIMIT, StorageAuthority};
use cairn_types::traits::{MetadataStore, ReconcileOracle};
use cairn_types::{Bucket, InitialObjectState, Precondition, StorageClass};
use std::collections::{BTreeSet, HashMap};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

/// What one rebuild pass did.
#[derive(Debug, Default)]
pub(crate) struct RebuildReport {
    pub scanned: u64,
    pub inserted: u64,
    pub already_indexed: u64,
    pub skipped: u64,
    pub failed: u64,
    /// Exact data ownership paths whose on-disk metadata failed validation and must be preserved
    /// by reconciliation until an operator repairs or removes them (STO-20/NV-01). `.meta`
    /// aliases are normalized to their data ownership path exactly as reconciliation queries the
    /// oracle. Staged records skipped by the Q1 marker are not failed and never appear here.
    pub protected_paths: BTreeSet<StoragePath>,
}

enum DurableRecord {
    Hot(ObjectMetadataRecord),
    Cold(ArchiveStub),
}

#[expect(
    clippy::large_enum_variant,
    reason = "the startup scan avoids allocating a box for every ordinary inline record"
)]
enum InlineRecord {
    Hot(ObjectMetadataRecord),
    ArchiveCandidate { len: u64 },
}

// Either marker can survive damage to the other. Neither establishes archive ownership.
pub(crate) const ARCHIVE_HEADER_MAGIC: &[u8; 13] = b"CairnArchive\x01";
pub(crate) const ARCHIVE_TRAILER_MAGIC: &[u8; 4] = b"CRNA";

impl DurableRecord {
    fn metadata(&self) -> &ObjectMetadataRecord {
        match self {
            Self::Hot(record) => record,
            Self::Cold(stub) => &stub.record,
        }
    }
}

/// Normalize the ownership path of one bucket-directory entry exactly like reconciliation does.
fn entry_ownership_path(bucket: &str, name: &str) -> StoragePath {
    storage_alias_owner(&StoragePath::from_string(format!("{bucket}/{name}")))
}

/// Record one failed metadata path and protect its exact data ownership path from reconciliation.
fn fail_protected_path(report: &mut RebuildReport, path: StoragePath) {
    report.failed += 1;
    report.protected_paths.insert(storage_alias_owner(&path));
}

/// Insert index rows for durable sidecars whose row is missing. Runs before the node serves and
/// before any background reconciliation, so a sidecar is never mistaken for an orphan. Metadata
/// backend errors propagate and fail startup instead of becoming silent skip-and-preserve.
pub(crate) async fn rebuild_missing_object_rows(
    meta: &dyn MetadataStore,
    data_dir: &Path,
    generation: &StorageToken,
    archive_target: Option<&str>,
) -> Result<RebuildReport, MetaError> {
    let mut report = RebuildReport::default();
    let mut records = Vec::new();
    let mut archive_candidates = HashMap::new();
    let Ok(buckets) = std::fs::read_dir(data_dir) else {
        return Ok(report);
    };
    for bucket_entry in buckets.flatten() {
        let path = bucket_entry.path();
        if !bucket_entry.file_type().is_ok_and(|kind| kind.is_dir()) {
            continue;
        }
        let Some(bucket_name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if bucket_name.starts_with('.') {
            continue;
        }
        let Ok(entries) = std::fs::read_dir(&path) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) == Some("meta") {
                report.scanned += 1;
                let entry_name = path.file_name().and_then(|name| name.to_str());
                let Some(stem) = entry_name.and_then(|name| name.strip_suffix(".meta")) else {
                    if let Some(name) = entry_name {
                        fail_protected_path(&mut report, entry_ownership_path(bucket_name, name));
                    } else {
                        report.failed += 1;
                    }
                    continue;
                };
                if !special_object_name(stem) {
                    fail_protected_path(
                        &mut report,
                        entry_ownership_path(bucket_name, &format!("{stem}.meta")),
                    );
                    tracing::warn!("Object metadata sidecar has an invalid name");
                    continue;
                }
                let sidecar_ownership = entry_ownership_path(bucket_name, &format!("{stem}.meta"));
                match read_sidecar(&path) {
                    Ok(record) => {
                        // A staged/uncommitted record is an expected skip, never failure/protection
                        // (STO-03). Its live row (if any) stays untouched; unreferenced staged files
                        // remain reclaimable by normal reconciliation.
                        if record.is_staged() {
                            report.skipped += 1;
                            continue;
                        }
                        let expected_path = format!("{bucket_name}/{stem}");
                        if record.bucket.as_str() != bucket_name
                            || record.storage_path.as_str() != expected_path
                            || record.is_delete_marker
                        {
                            fail_protected_path(&mut report, sidecar_ownership);
                            tracing::warn!(
                                blob_id = stem,
                                "object metadata sidecar disagrees with its bucket or data path"
                            );
                            continue;
                        }
                        let data_path = path.with_file_name(stem);
                        match std::fs::symlink_metadata(&data_path) {
                            Ok(metadata)
                                if metadata.file_type().is_file()
                                    && metadata.len() == record.size_physical => {}
                            Ok(_) => {
                                fail_protected_path(&mut report, sidecar_ownership);
                                tracing::warn!(
                                    blob_id = stem,
                                    "object data file length disagrees with its metadata sidecar"
                                );
                                continue;
                            }
                            Err(error) => {
                                fail_protected_path(&mut report, sidecar_ownership);
                                tracing::warn!(
                                    blob_id = stem,
                                    error = ?error.kind(),
                                    "metadata sidecar has no readable data file"
                                );
                                continue;
                            }
                        }
                        records.push(DurableRecord::Hot(record));
                    }
                    Err(error) => {
                        fail_protected_path(&mut report, sidecar_ownership);
                        tracing::warn!(
                            blob_id = stem,
                            error = metadata_error_code(&error),
                            "Could not read the object metadata sidecar"
                        );
                    }
                }
                continue;
            }
            // A plaintext object carries its record as a trailer in the data file and has no
            // `.meta` companion, whatever its size. Compressed/encrypted objects always have one,
            // so absence plus the magic is the discriminator.
            let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            if !special_object_name(name) {
                continue;
            }
            let mut companion = path.clone().into_os_string();
            companion.push(".meta");
            if std::path::Path::new(&companion).exists() {
                continue;
            }
            report.scanned += 1;
            let expected_path = entry_ownership_path(bucket_name, name);
            match read_inline_record(&path, bucket_name, &expected_path) {
                Ok(Some(InlineRecord::Hot(record))) => {
                    if record.is_staged() {
                        report.skipped += 1;
                        continue;
                    }
                    records.push(DurableRecord::Hot(record));
                }
                Ok(Some(InlineRecord::ArchiveCandidate { len })) => {
                    archive_candidates.insert(expected_path, len);
                }
                Ok(None) => report.skipped += 1,
                Err(error) => {
                    fail_protected_path(&mut report, expected_path);
                    tracing::warn!(
                        blob_id = name,
                        error = metadata_error_code(&error),
                        "Could not read the inline metadata trailer"
                    );
                }
            }
        }
    }

    let legacy_payloads = skip_indexed_legacy_payloads(meta, &mut archive_candidates).await?;
    report.skipped += legacy_payloads;
    let mut archive_candidates = archive_candidates.into_iter();
    loop {
        let batch: Vec<_> = archive_candidates
            .by_ref()
            .take(STORAGE_BASELINE_PAGE_LIMIT)
            .collect();
        if batch.is_empty() {
            break;
        }
        let paths: Vec<_> = batch.iter().map(|(path, _)| path.clone()).collect();
        let owners = meta.storage_path_owners(&paths).await?;
        if owners.len() != batch.len() {
            return Err(MetaError::Integrity);
        }
        for ((path, len), owner) in batch.into_iter().zip(owners) {
            if owner.path != path {
                return Err(MetaError::Integrity);
            }
            let bucket = path.as_str().split_once('/').map(|(bucket, _)| bucket);
            // The Writer already committed this exact removal. Leave it for journal cleanup,
            // even if the bytes no longer decode as a stub or the bucket no longer exists.
            if owner.cleanup
                && !owner.authoritative
                && !owner.intent
                && !owner.legacy_debt
                && owner.bucket.as_ref().map(|name| name.as_str()) == bucket
            {
                report.skipped += 1;
                continue;
            }
            let stub = read_archive_candidate(&data_dir.join(path.as_str()), len)?;
            if stub.record.storage_path != path {
                return Err(MetaError::Integrity);
            }
            records.push(DurableRecord::Cold(stub));
        }
    }

    // Version ids are uuidv7 (time-ordered), so replaying ascending preserves which version the
    // index reports as current. Unversioned objects have at most one surviving sidecar per key.
    records.sort_by(|a, b| {
        let (a, b) = (a.metadata(), b.metadata());
        (a.bucket.as_str(), a.key.as_str(), a.version_id.as_str()).cmp(&(
            b.bucket.as_str(),
            b.key.as_str(),
            b.version_id.as_str(),
        ))
    });

    let mut buckets: std::collections::HashMap<String, Option<Bucket>> =
        std::collections::HashMap::new();
    for durable in records {
        let record = durable.metadata();
        let bucket_key = record.bucket.as_str().to_owned();
        let bucket = match buckets.entry(bucket_key) {
            std::collections::hash_map::Entry::Occupied(slot) => slot.get().clone(),
            std::collections::hash_map::Entry::Vacant(slot) => {
                let loaded = meta.get_bucket(&record.bucket).await?;
                slot.insert(loaded.clone());
                loaded
            }
        };
        let Some(bucket) = bucket else {
            report.skipped += 1;
            continue;
        };
        if let DurableRecord::Cold(stub) = &durable {
            match rebuild_archive_stub(meta, generation, &bucket, stub, archive_target).await? {
                RebuildPublish::Inserted => report.inserted += 1,
                RebuildPublish::AlreadyIndexed => report.already_indexed += 1,
                RebuildPublish::Skipped => report.skipped += 1,
                RebuildPublish::Failed { detail, .. } => return Err(MetaError::Engine(detail)),
            }
            continue;
        }
        // Conservative bucket-incarnation binding without changing the sidecar format: the record
        // must belong to the current bucket owner and cannot predate the current bucket
        // incarnation. An old orphan from a deleted/recreated same-name bucket is skipped rather
        // than published into the new bucket (STO-05).
        let row_id = special_object_name(&record.row_id).then_some(record.row_id.as_str());
        if record.owner_id != bucket.owner_id
            || record.created_at < bucket.created_at
            || record.updated_at < bucket.created_at
        {
            report.skipped += 1;
            tracing::warn!(
                ?row_id,
                "metadata record predates or belongs to another bucket incarnation"
            );
            continue;
        }
        match meta
            .get_version(&record.bucket, &record.key, &record.version_id)
            .await
        {
            Ok(Some(existing)) => {
                if existing.id == record.row_id {
                    report.already_indexed += 1;
                    continue;
                }
                if !record_supersedes(record, &existing) {
                    // A newer row owns this version: the file is a superseded generation.
                    report.skipped += 1;
                    continue;
                }
                // The index holds an older generation whose replacement commit was lost with the
                // relaxed WAL tail. Republish the durable newer file: on an unversioned bucket every
                // write shares the `null` version id, and skipping here would silently revert an
                // acknowledged overwrite to the previous object's bytes.
            }
            Ok(None) => {}
            Err(error) => return Err(error),
        }
        if !data_file_exists(data_dir, &record.storage_path) {
            fail_protected_path(&mut report, record.storage_path.clone());
            tracing::warn!(
                ?row_id,
                "metadata sidecar has no data file; preserving it for operator recovery"
            );
            continue;
        }
        match publish_rebuilt(meta, generation, &bucket, record, None).await? {
            RebuildPublish::Inserted => report.inserted += 1,
            RebuildPublish::AlreadyIndexed => report.already_indexed += 1,
            RebuildPublish::Skipped => report.skipped += 1,
            RebuildPublish::Failed { code, .. } => {
                fail_protected_path(&mut report, record.storage_path.clone());
                tracing::warn!(
                    ?row_id,
                    error = code,
                    "could not rebuild object index row; preserving its durable metadata"
                );
            }
        }
    }
    Ok(report)
}

/// Pre-sidecar multipart assemblies store raw bytes. Resolve marker collisions in one
/// paged authority pass, before interpreting any candidate as an archive record.
async fn skip_indexed_legacy_payloads(
    meta: &dyn MetadataStore,
    candidates: &mut HashMap<StoragePath, u64>,
) -> Result<u64, MetaError> {
    let mut cursor = None;
    let mut skipped = 0;
    while !candidates.is_empty() {
        let page = meta
            .enumerate_storage_authority(cursor.as_ref(), 128)
            .await?;
        for item in page.items {
            let StorageAuthority::Object(row) = item else {
                continue;
            };
            let Some(path) = &row.storage_path else {
                continue;
            };
            if candidates.get(path) == Some(&row.size_physical)
                && row.size_physical == row.size_logical
                && path.as_str().split_once('/').map(|(bucket, _)| bucket)
                    == Some(row.bucket.as_str())
                && !row.is_delete_marker
                && row.storage_class == StorageClass::Standard
                && row.cold_locator.is_none()
                && row.compression == CompressionDescriptor::Uncompressed
                && row.sse_descriptor.is_none()
                && row.etag.is_multipart()
            {
                candidates.remove(path);
                skipped += 1;
            }
        }
        let Some(next) = page.next else { break };
        cursor = Some(next);
    }
    Ok(skipped)
}

async fn rebuild_archive_stub(
    meta: &dyn MetadataStore,
    generation: &StorageToken,
    bucket: &Bucket,
    stub: &ArchiveStub,
    archive_target: Option<&str>,
) -> Result<RebuildPublish, MetaError> {
    if stub.incarnation != bucket.incarnation_id {
        return Ok(RebuildPublish::Skipped);
    }
    let record = &stub.record;
    if archive_target != Some(stub.placement.target.as_str()) {
        return Err(MetaError::Engine(
            "archive stub has no matching configured archive target".into(),
        ));
    }
    if let Some(row) = meta
        .get_version(&record.bucket, &record.key, &record.version_id)
        .await?
    {
        if !stub.matches(bucket, &row) || row.internal_sha256 != record.internal_sha256 {
            return Err(MetaError::Integrity);
        }
        let mut state = ArchiveState::from_row(&row)?.ok_or(MetaError::Integrity)?;
        // A temporary copy is disposable; a restart does not prove its bytes exist or are valid.
        if matches!(
            state.restore,
            RestoreState::Ready { .. } | RestoreState::Temporary { .. }
        ) {
            state.restore = RestoreState::None;
        }
        if !matches!(
            meta.submit(state.update(bucket, &row, None)?).await?,
            MutationOutcome::StorageUpdated { applied: true }
        ) {
            return Err(MetaError::Integrity);
        }
        return Ok(RebuildPublish::AlreadyIndexed);
    }
    // The relaxed publication requires the exact durable receipt and projects only that
    // receipt's trusted restore state. It does not replay a restore lease from the file.
    let outcome = publish_rebuilt(meta, generation, bucket, record, Some(&stub.placement)).await?;
    if matches!(outcome, RebuildPublish::Skipped) {
        return Err(MetaError::Integrity);
    }
    Ok(outcome)
}

/// The exact five-name path set of an ordinary object write (ARCH 8/9).
fn sidecar_rebuild_paths(
    storage_path: &StoragePath,
    attempt: &StorageToken,
) -> Vec<StorageIntentPath> {
    let id = attempt.as_str();
    vec![
        StorageIntentPath {
            role: StoragePathRole::Temporary,
            path: StoragePath::from_string(format!(".staging/{id}.tmp")),
        },
        StorageIntentPath {
            role: StoragePathRole::Temporary,
            path: StoragePath::from_string(format!(".staging/{id}.meta.tmp")),
        },
        StorageIntentPath {
            role: StoragePathRole::Final,
            path: storage_path.clone(),
        },
        StorageIntentPath {
            role: StoragePathRole::ObjectMetadata,
            path: StoragePath::from_string(format!("{}.meta", storage_path.as_str())),
        },
        StorageIntentPath {
            role: StoragePathRole::IndexSpool,
            path: StoragePath::from_string(format!(".staging/{id}.index.tmp")),
        },
    ]
}

/// Whether a durable record is a newer generation than the index row that owns the same version.
/// Row ids are UUIDv7 (time-ordered), so the pair orders writes even when the commit clock is
/// coarse; the `null` version id of an unversioned bucket is exactly where this matters.
fn record_supersedes(record: &ObjectMetadataRecord, existing: &ObjectVersionRow) -> bool {
    supersedes(
        record.updated_at,
        &record.row_id,
        existing.updated_at,
        &existing.id,
    )
}

fn supersedes(
    record_updated: cairn_types::Timestamp,
    record_id: &str,
    existing_updated: cairn_types::Timestamp,
    existing_id: &str,
) -> bool {
    (record_updated, record_id) > (existing_updated, existing_id)
}

/// A flat protocol-3 object/sidecar basename: exactly 32 hex characters.
fn special_object_name(name: &str) -> bool {
    name.len() == 32 && name.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Prefer an enclosing inline trailer over an archive marker inside its payload.
fn read_inline_record(
    path: &Path,
    bucket: &str,
    expected_path: &StoragePath,
) -> Result<Option<InlineRecord>, MetaError> {
    let metadata =
        std::fs::symlink_metadata(path).map_err(|error| MetaError::Engine(error.to_string()))?;
    if !metadata.file_type().is_file() {
        return Err(MetaError::Engine(
            "inline metadata path is not a regular file".into(),
        ));
    }
    let mut file = cairn_blob::open_readonly_nofollow(path)
        .map_err(|error| MetaError::Engine(error.to_string()))?;
    let len = file
        .metadata()
        .map_err(|error| MetaError::Engine(error.to_string()))?
        .len();
    if len < ARCHIVE_TRAILER_MAGIC.len() as u64 {
        return Ok(None);
    }
    let mut fixed = [0u8; cairn_types::storage::INLINE_TRAILER_FIXED];
    let fixed_len = fixed.len() as u64;
    let prefix = fixed_len.saturating_sub(len) as usize;
    file.seek(SeekFrom::Start(len.saturating_sub(fixed_len)))
        .and_then(|_| file.read_exact(&mut fixed[prefix..]))
        .map_err(|error| MetaError::Engine(error.to_string()))?;
    if fixed.ends_with(ARCHIVE_TRAILER_MAGIC) {
        return Ok(Some(InlineRecord::ArchiveCandidate { len }));
    }
    let inline = if len >= fixed_len && fixed.ends_with(&cairn_types::storage::INLINE_TRAILER_MAGIC)
    {
        read_inline_trailer(&mut file, len, &fixed).and_then(|record| match record {
            Some(record)
                if !record.is_staged()
                    && (record.bucket.as_str() != bucket
                        || record.storage_path != *expected_path
                        || record.is_delete_marker) =>
            {
                Err(MetaError::Engine(
                    "inline metadata trailer disagrees with its bucket or data path".into(),
                ))
            }
            record => Ok(record.map(InlineRecord::Hot)),
        })
    } else {
        Ok(None)
    };
    if matches!(inline, Ok(Some(_))) {
        return inline;
    }
    if len >= ARCHIVE_HEADER_MAGIC.len() as u64 {
        let mut header = [0; ARCHIVE_HEADER_MAGIC.len()];
        file.rewind()
            .and_then(|_| file.read_exact(&mut header))
            .map_err(|error| MetaError::Engine(error.to_string()))?;
        if &header == ARCHIVE_HEADER_MAGIC {
            return Ok(Some(InlineRecord::ArchiveCandidate { len }));
        }
    }
    inline
}

fn read_inline_trailer(
    file: &mut File,
    len: u64,
    fixed: &[u8; cairn_types::storage::INLINE_TRAILER_FIXED],
) -> Result<Option<ObjectMetadataRecord>, MetaError> {
    let meta_len = u32::from_le_bytes(fixed[0..4].try_into().expect("four bytes")) as u64;
    // The trailer lives in bytes an unauthenticated writer can choose, so an implausible declared
    // length is not our metadata: skip it instead of allocating up to the object size on every
    // restart.
    if meta_len > cairn_types::storage::OBJECT_METADATA_MAX_BYTES as u64 {
        return Ok(None);
    }
    let suffix_len = meta_len
        .checked_add(fixed.len() as u64)
        .filter(|total| *total <= len)
        .ok_or_else(|| MetaError::Engine("inline trailer length exceeds its file".into()))?;
    let mut suffix = vec![0u8; suffix_len as usize];
    file.seek(SeekFrom::Start(len - suffix_len))
        .and_then(|_| file.read_exact(&mut suffix))
        .map_err(|error| MetaError::Engine(error.to_string()))?;
    let Some((record, trailer_payload)) = ObjectMetadataRecord::decode_inline_suffix(&suffix)
        .map_err(|error| MetaError::Engine(format!("inline metadata trailer: {error}")))?
    else {
        return Ok(None);
    };
    if trailer_payload != record.size_physical {
        return Err(MetaError::Engine(
            "inline trailer payload length disagrees with its record".into(),
        ));
    }
    if len != trailer_payload.saturating_add(suffix_len) {
        return Err(MetaError::Engine(
            "inline trailer does not span the exact data file length".into(),
        ));
    }
    Ok(Some(record))
}

fn read_archive_candidate(path: &Path, len: u64) -> Result<ArchiveStub, MetaError> {
    if len > MAX_STUB_BYTES as u64 {
        return Err(MetaError::Integrity);
    }
    let file = crate::open_regular_file_nofollow(path, "archive candidate")
        .map_err(|_| MetaError::Integrity)?;
    let mut bytes = Vec::with_capacity(len as usize);
    file.take(len + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| MetaError::Integrity)?;
    if bytes.len() as u64 != len {
        return Err(MetaError::Integrity);
    }
    ArchiveStub::decode(&bytes)?.ok_or(MetaError::Integrity)
}

pub(crate) fn read_sidecar(path: &Path) -> Result<ObjectMetadataRecord, MetaError> {
    // Check the bound and file type before reading: a corrupt or hostile sidecar must not make
    // startup allocate an arbitrarily large buffer or follow a symlink just to reject it.
    let metadata =
        std::fs::symlink_metadata(path).map_err(|error| MetaError::Engine(error.to_string()))?;
    if !metadata.file_type().is_file() {
        return Err(MetaError::Engine(
            "object metadata sidecar is not a regular file".into(),
        ));
    }
    let len = metadata.len();
    if len > cairn_types::storage::OBJECT_METADATA_MAX_BYTES as u64 {
        return Err(MetaError::Engine(
            "object metadata sidecar exceeds its 1 MiB bound".into(),
        ));
    }
    let bytes = std::fs::read(path).map_err(|error| MetaError::Engine(error.to_string()))?;
    ObjectMetadataRecord::decode(&bytes)
}

fn data_file_exists(data_dir: &Path, storage_path: &StoragePath) -> bool {
    let mut full = PathBuf::from(data_dir);
    for component in storage_path.as_str().split('/') {
        full.push(component);
    }
    full.is_file()
}

/// Reconciliation oracle wrapper that reports every failed rebuild path as live/undeletable before
/// forwarding all other ownership checks. Reconciliation still uses its normal ownership query
/// for every unrelated path, in the caller's exact batch order and count.
pub(crate) struct ProtectedReconcileOracle {
    inner: Box<dyn ReconcileOracle + Send + Sync>,
    protected: BTreeSet<StoragePath>,
}

impl ProtectedReconcileOracle {
    pub(crate) fn new(
        inner: Box<dyn ReconcileOracle + Send + Sync>,
        protected: BTreeSet<StoragePath>,
    ) -> Self {
        Self {
            inner,
            protected: protected
                .into_iter()
                .map(|path| storage_alias_owner(&path))
                .collect(),
        }
    }
}

#[async_trait::async_trait]
impl ReconcileOracle for ProtectedReconcileOracle {
    async fn live_blobs(&self, candidates: &[StoragePath]) -> Result<Vec<bool>, MetaError> {
        let mut result = vec![false; candidates.len()];
        let mut pending_indices = Vec::new();
        let mut pending = Vec::new();
        for (index, candidate) in candidates.iter().enumerate() {
            let owner = storage_alias_owner(candidate);
            if self.protected.contains(&owner) || self.protected.contains(candidate) {
                result[index] = true;
            } else {
                pending_indices.push(index);
                pending.push(candidate.clone());
            }
        }
        if !pending.is_empty() {
            let live = self.inner.live_blobs(&pending).await?;
            if live.len() != pending.len() {
                return Err(MetaError::Engine(
                    "reconcile oracle returned incorrect membership count".into(),
                ));
            }
            for (index, live) in pending_indices.into_iter().zip(live) {
                result[index] = live;
            }
        }
        Ok(result)
    }

    async fn live_session(&self, upload: &UploadId) -> Result<bool, MetaError> {
        self.inner.live_session(upload).await
    }

    async fn live_multipart_parts(
        &self,
        candidates: &[StoragePath],
    ) -> Result<Vec<bool>, MetaError> {
        let mut result = vec![false; candidates.len()];
        let mut pending_indices = Vec::new();
        let mut pending = Vec::new();
        for (index, candidate) in candidates.iter().enumerate() {
            let owner = storage_alias_owner(candidate);
            if self.protected.contains(&owner) || self.protected.contains(candidate) {
                result[index] = true;
            } else {
                pending_indices.push(index);
                pending.push(candidate.clone());
            }
        }
        if !pending.is_empty() {
            let live = self.inner.live_multipart_parts(&pending).await?;
            if live.len() != pending.len() {
                return Err(MetaError::Engine(
                    "reconcile oracle returned incorrect membership count".into(),
                ));
            }
            for (index, live) in pending_indices.into_iter().zip(live) {
                result[index] = live;
            }
        }
        Ok(result)
    }
}

enum RebuildPublish {
    Inserted,
    AlreadyIndexed,
    Skipped,
    Failed { code: &'static str, detail: String },
}

/// Build the exact five-name plan the ordinary planner would have produced and publish the row
/// through the same savepoint, so counters, visibility, tags and Object Lock state are identical
/// to a live write. The publication re-verifies that every planned name is unreferenced. Only
/// metadata backend failures return `Err` and abort startup; record/plan-level publish failures
/// are classified so their durable paths stay protected from reconciliation.
async fn publish_rebuilt(
    meta: &dyn MetadataStore,
    generation: &StorageToken,
    bucket: &Bucket,
    record: &ObjectMetadataRecord,
    placement: Option<&ArchiveState>,
) -> Result<RebuildPublish, MetaError> {
    let name = record
        .storage_path
        .as_str()
        .rsplit('/')
        .next()
        .unwrap_or_default()
        .to_owned();
    let attempt = match StorageToken::try_from(name) {
        Ok(attempt) => attempt,
        Err(error) => {
            return Ok(RebuildPublish::Failed {
                code: "invalid_storage_name",
                detail: error.to_string(),
            });
        }
    };
    let paths = sidecar_rebuild_paths(&record.storage_path, &attempt);
    let plan = StorageWritePlan {
        attempt,
        generation: generation.clone(),
        bucket: bucket.name.clone(),
        bucket_owner: Some(bucket.owner_id.clone()),
        bucket_created_at: Some(bucket.created_at),
        bucket_incarnation_id: Some(bucket.incarnation_id.clone()),
        target: StorageWriteTarget::Object {
            key: record.key.clone(),
            version_id: record.version_id.clone(),
            row_id: record.row_id.clone(),
        },
        paths,
    };
    // Rebuilding a missing historical version must not promote it over the current one: derive
    // current visibility from version-id ordering against whatever row the index already reports.
    let is_latest = match meta.current_version(&record.bucket, &record.key).await? {
        Some(current) => record.version_id.as_str() >= current.version_id.as_str(),
        None => true,
    };
    let mut row = rebuilt_row(record, is_latest);
    if let Some(placement) = placement {
        row.storage_class = StorageClass::ColdTier;
        row.cold_locator = Some(placement.encode()?);
    }
    let operation = Mutation::PutObjectVersion {
        row: Box::new(row),
        precondition: Precondition::default(),
        initial_state: InitialObjectState {
            tags: record.tags.clone(),
            lock_intent: record.lock_intent,
        },
        replication: Vec::new(),
    };
    if let Err(error) = plan.validate_object_publication(&operation) {
        return Ok(RebuildPublish::Failed {
            code: "invalid_storage_publication",
            detail: error.to_string(),
        });
    }
    match meta
        .submit(Mutation::PublishObjectWrite {
            plan: Box::new(plan),
            operation: Box::new(operation),
            index_spool: IndexSpoolState::NeverCreated,
            activity: None,
            // A rebuild must restore an acknowledged row; full checks could reject it if a quota
            // was configured after the acknowledgement.
            relaxed: true,
            webhooks: Vec::new(),
        })
        .await?
    {
        MutationOutcome::Put { .. } => Ok(RebuildPublish::Inserted),
        // The plan's names are owned by an intent, a cleanup claim, or another row. The live
        // recovery/reconcile path owns that state; leave it untouched.
        MutationOutcome::StoragePublicationNotApplied => Ok(RebuildPublish::Skipped),
        other => Ok(RebuildPublish::Failed {
            code: "unexpected_publication_outcome",
            detail: format!("unexpected rebuild publication outcome: {other:?}"),
        }),
    }
}

fn rebuilt_row(record: &ObjectMetadataRecord, is_latest: bool) -> ObjectVersionRow {
    ObjectVersionRow {
        id: record.row_id.clone(),
        bucket: record.bucket.clone(),
        key: record.key.clone(),
        version_id: record.version_id.clone(),
        // Explicit current visibility from version ordering; `put_version` honors a historical
        // (`false`) insertion without demoting the existing current version.
        is_latest,
        is_delete_marker: false,
        size_logical: record.size_logical,
        size_physical: record.size_physical,
        etag: record.etag.clone(),
        content_type: record.content_type.clone(),
        content_encoding: record.content_encoding.clone(),
        cache_control: record.cache_control.clone(),
        content_disposition: record.content_disposition.clone(),
        content_language: record.content_language.clone(),
        expires: record.expires.clone(),
        expire_at: record.expire_at,
        storage_path: Some(record.storage_path.clone()),
        compression: record.compression.clone(),
        storage_class: record.storage_class,
        cold_locator: None,
        owner_id: record.owner_id.clone(),
        user_metadata: record.user_metadata.clone(),
        acl: record.acl.clone(),
        checksums: record.checksums.clone(),
        sse_descriptor: record.sse_descriptor.clone(),
        // Replication intent is not part of the sidecar; a rebuilt row is not a replica, and the
        // pre-crash tail may need a replication rescan. Tracked as a known limitation.
        replication_status: None,
        internal_blake3: record.internal_blake3.clone(),
        internal_sha256: record.internal_sha256.clone(),
        replicated_at: None,
        created_at: record.created_at,
        updated_at: record.updated_at,
        // A completed multipart object's v3 record carries its BLAKE3 baseline and part layout, so
        // `?partNumber`
        // survives a rebuild. Older v1 assembled-object sidecars restore the row without it.
        multipart_parts: record.multipart_parts.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn a_newer_generation_supersedes_an_older_row_with_the_same_version() {
        use cairn_types::Timestamp;
        // Later commit time wins.
        assert!(supersedes(Timestamp(2), "b", Timestamp(1), "a"));
        assert!(!supersedes(Timestamp(1), "a", Timestamp(2), "b"));
        // Row ids are UUIDv7, so an equal timestamp falls back to their order.
        assert!(supersedes(Timestamp(5), "b", Timestamp(5), "a"));
        assert!(!supersedes(Timestamp(5), "a", Timestamp(5), "b"));
        // The same row never supersedes itself.
        assert!(!supersedes(Timestamp(5), "a", Timestamp(5), "a"));
    }

    #[test]
    fn a_rebuilt_multipart_row_keeps_the_part_layout() {
        use cairn_types::object::{
            ChecksumSet, CompressionDescriptor, ETag, ExplicitObjectLockIntent,
            MultipartPartRecord, StorageClass,
        };
        use cairn_types::storage::{
            OBJECT_METADATA_V3_FORMAT_VERSION, ObjectMetadataRecord, ObjectMetadataSeed,
        };
        use cairn_types::{BucketName, ObjectKey, StoragePath, UserId, VersionId};

        let bucket = BucketName::parse("bucket").unwrap();
        let parts = vec![
            MultipartPartRecord {
                part_number: 1,
                size: 5,
            },
            MultipartPartRecord {
                part_number: 3,
                size: 6,
            },
        ];
        let seed = ObjectMetadataSeed {
            bucket: bucket.clone(),
            key: ObjectKey::parse("assembled.bin").unwrap(),
            version_id: VersionId::null(),
            etag: Some(ETag::from_md5_hex("0".repeat(32))),
            row_id: "row-1".to_owned(),
            is_delete_marker: false,
            multipart_parts: Some(parts.clone()),
            content_type: "application/octet-stream".to_owned(),
            content_encoding: None,
            cache_control: None,
            content_disposition: None,
            content_language: None,
            expires: None,
            expire_at: None,
            storage_class: StorageClass::Standard,
            owner_id: UserId("owner".to_owned()),
            user_metadata: Vec::new(),
            acl: None,
            stored_checksums: ChecksumSet::none(),
            checksums: None,
            sse_descriptor: None,
            created_at: cairn_types::Timestamp(1),
            updated_at: cairn_types::Timestamp(2),
            tags: Vec::new(),
            lock_intent: ExplicitObjectLockIntent::default(),
        };
        let staged = cairn_types::StagedBlob {
            storage_path: StoragePath::generate(&bucket),
            size_logical: 11,
            size_physical: 11,
            etag: ETag::from_md5_hex("0".repeat(32)),
            md5_hex: Some("0".repeat(32)),
            internal_blake3: "0".repeat(64),
            internal_sha256: None,
            checksums: Vec::new(),
            compression: CompressionDescriptor::Uncompressed,
            index_spool: IndexSpoolState::NeverCreated,
        };
        let record = ObjectMetadataRecord::from_staged(&seed, &staged);
        assert_eq!(record.format_version, OBJECT_METADATA_V3_FORMAT_VERSION);

        let row = rebuilt_row(&record, true);
        assert_eq!(row.multipart_parts.as_deref(), Some(parts.as_slice()));
        assert_eq!(
            row.internal_blake3.as_deref(),
            Some("0".repeat(64).as_str())
        );
        assert_eq!(row.internal_sha256, None);

        // A v1 record has no layout; it restores the row without inventing parts.
        let mut legacy = record.clone();
        legacy.format_version = cairn_types::storage::OBJECT_METADATA_V1_FORMAT_VERSION;
        legacy.multipart_parts = None;
        legacy.internal_blake3 = None;
        legacy.internal_sha256 = Some("0".repeat(64));
        assert!(rebuilt_row(&legacy, true).multipart_parts.is_none());
    }

    async fn rebuild_restores_lock_with(meta: Arc<dyn MetadataStore>) {
        use cairn_types::object::{
            ChecksumAlgorithm, ChecksumSet, ChecksumValue, CompressionDescriptor, ETag,
            ExplicitObjectLockIntent, MultipartPartRecord, ObjectLockMode, ObjectLockState,
            ObjectRetention, StorageClass,
        };
        use cairn_types::storage::{ObjectMetadataRecord, ObjectMetadataSeed};
        use cairn_types::{
            BucketName, Mutation, MutationOutcome, ObjectKey, OwnershipMode, StoragePath,
            Timestamp, UserId, VersionId, VersioningState,
        };

        let bucket = cairn_types::Bucket {
            name: BucketName::parse("rebuilt-bucket").unwrap(),
            owner_id: UserId("owner".to_owned()),
            created_at: Timestamp(0),
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
            versioning: VersioningState::Enabled,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            region: "us-east-1".to_owned(),
            compression: None,
        };
        meta.submit(Mutation::CreateObjectLockBucket(Box::new(bucket.clone())))
            .await
            .unwrap();
        let generation = StorageToken::generate();
        assert_eq!(
            meta.submit(Mutation::BeginStorageGeneration {
                generation: generation.clone(),
            })
            .await
            .unwrap(),
            MutationOutcome::Ack
        );

        let key = ObjectKey::parse("assembled.bin").unwrap();
        let version_id = VersionId::null();
        let parts = vec![
            MultipartPartRecord {
                part_number: 1,
                size: 5,
            },
            MultipartPartRecord {
                part_number: 3,
                size: 6,
            },
        ];
        let storage_path = StoragePath::from_string(format!(
            "{}/{}",
            bucket.name.as_str(),
            StorageToken::generate().as_str()
        ));
        let checksums = vec![ChecksumValue {
            algorithm: ChecksumAlgorithm::Crc32,
            value: "AAAAAA==-2".to_owned(),
        }];
        let seed = ObjectMetadataSeed {
            bucket: bucket.name.clone(),
            key: key.clone(),
            version_id: version_id.clone(),
            etag: Some(ETag::from_md5_hex("0".repeat(32))),
            row_id: StorageToken::generate().as_str().to_owned(),
            is_delete_marker: false,
            multipart_parts: Some(parts.clone()),
            content_type: "application/octet-stream".to_owned(),
            content_encoding: None,
            cache_control: None,
            content_disposition: None,
            content_language: None,
            expires: None,
            expire_at: None,
            storage_class: StorageClass::Standard,
            owner_id: UserId("owner".to_owned()),
            user_metadata: Vec::new(),
            acl: None,
            stored_checksums: ChecksumSet::none(),
            checksums: Some(checksums.clone()),
            sse_descriptor: None,
            created_at: Timestamp(1),
            updated_at: Timestamp(2),
            tags: Vec::new(),
            lock_intent: ExplicitObjectLockIntent {
                retention: Some(ObjectRetention {
                    mode: ObjectLockMode::Governance,
                    retain_until: Timestamp(100),
                }),
                legal_hold: Some(true),
            },
        };
        let staged = cairn_types::StagedBlob {
            storage_path: storage_path.clone(),
            size_logical: 11,
            size_physical: 11,
            etag: ETag::from_md5_hex("0".repeat(32)),
            md5_hex: Some("0".repeat(32)),
            internal_blake3: "0".repeat(64),
            internal_sha256: None,
            checksums: Vec::new(),
            compression: CompressionDescriptor::Uncompressed,
            index_spool: IndexSpoolState::NeverCreated,
        };
        let mut record = ObjectMetadataRecord::from_staged(&seed, &staged);
        record.staged = false;
        let dir = tempfile::tempdir().unwrap();
        let data_file = dir.path().join(storage_path.as_str());
        std::fs::create_dir_all(data_file.parent().unwrap()).unwrap();
        std::fs::write(&data_file, b"hello world").unwrap();
        std::fs::write(
            dir.path().join(format!("{}.meta", storage_path.as_str())),
            record.encode().unwrap(),
        )
        .unwrap();

        let report = rebuild_missing_object_rows(meta.as_ref(), dir.path(), &generation, None)
            .await
            .unwrap();
        assert_eq!(report.inserted, 1, "{report:?}");
        let row = meta
            .get_version(&bucket.name, &key, &version_id)
            .await
            .unwrap()
            .expect("rebuilt row");
        assert_eq!(row.id, record.row_id);
        assert_eq!(row.etag, record.etag);
        assert_eq!(row.multipart_parts.as_deref(), Some(parts.as_slice()));
        assert_eq!(row.checksums, checksums);
        let lock = meta
            .get_object_lock(&bucket.name, &key, &version_id)
            .await
            .unwrap();
        assert_eq!(
            lock,
            ObjectLockState {
                retention: Some(ObjectRetention {
                    mode: ObjectLockMode::Governance,
                    retain_until: Timestamp(100),
                }),
                legal_hold: true,
            },
            "a file-loss rebuild must restore the sidecar's exact lock intent"
        );
    }

    #[tokio::test]
    async fn rebuild_restores_a_multipart_row_part_layout_and_object_lock() {
        use cairn_types::testing::InMemoryMetadataStore;
        rebuild_restores_lock_with(Arc::new(InMemoryMetadataStore::new())).await;
    }

    #[tokio::test]
    async fn rebuild_restores_object_lock_on_sqlite_backend() {
        rebuild_restores_lock_with(Arc::new(cairn_meta::open_in_memory().unwrap())).await;
    }

    /// Rebuilding a missing OLDER version must not promote it over the newer current version in
    /// the index (audit STO-11). Uses production SQLite, not only the in-memory double.
    #[tokio::test]
    async fn rebuilding_a_missing_historical_version_does_not_make_it_current() {
        use cairn_types::object::{
            ChecksumSet, CompressionDescriptor, ETag, ExplicitObjectLockIntent, StorageClass,
        };
        use cairn_types::storage::{ObjectMetadataRecord, ObjectMetadataSeed};
        use cairn_types::{
            BucketName, Mutation, MutationOutcome, ObjectKey, OwnershipMode, StoragePath,
            Timestamp, UserId, VersionId, VersioningState,
        };

        let bucket = cairn_types::Bucket {
            name: BucketName::parse("rebuild-versioned").unwrap(),
            owner_id: UserId("owner".to_owned()),
            created_at: Timestamp(0),
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
            versioning: VersioningState::Enabled,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            region: "us-east-1".to_owned(),
            compression: None,
        };
        let meta = cairn_meta::open_in_memory().unwrap();
        meta.submit(Mutation::CreateBucket(Box::new(bucket.clone())))
            .await
            .unwrap();
        let generation = StorageToken::generate();
        assert_eq!(
            meta.submit(Mutation::BeginStorageGeneration {
                generation: generation.clone(),
            })
            .await
            .unwrap(),
            MutationOutcome::Ack
        );
        let key = ObjectKey::parse("history.bin").unwrap();
        let dir = tempfile::tempdir().unwrap();

        let build_record = |version: &str| {
            let id = VersionId::from_string(version.to_owned());
            let storage_path = StoragePath::from_string(format!(
                "{}/{}",
                bucket.name.as_str(),
                StorageToken::generate().as_str()
            ));
            let seed = ObjectMetadataSeed {
                bucket: bucket.name.clone(),
                key: key.clone(),
                version_id: id.clone(),
                etag: Some(ETag::from_md5_hex("0".repeat(32))),
                row_id: StorageToken::generate().as_str().to_owned(),
                is_delete_marker: false,
                multipart_parts: None,
                content_type: "application/octet-stream".to_owned(),
                content_encoding: None,
                cache_control: None,
                content_disposition: None,
                content_language: None,
                expires: None,
                expire_at: None,
                storage_class: StorageClass::Standard,
                owner_id: UserId("owner".to_owned()),
                user_metadata: Vec::new(),
                acl: None,
                stored_checksums: ChecksumSet::none(),
                checksums: None,
                sse_descriptor: None,
                created_at: Timestamp(1),
                updated_at: Timestamp(2),
                tags: Vec::new(),
                lock_intent: ExplicitObjectLockIntent::default(),
            };
            let staged = cairn_types::StagedBlob {
                storage_path: storage_path.clone(),
                size_logical: 11,
                size_physical: 11,
                etag: ETag::from_md5_hex("0".repeat(32)),
                md5_hex: Some("0".repeat(32)),
                internal_blake3: "0".repeat(64),
                internal_sha256: None,
                checksums: Vec::new(),
                compression: CompressionDescriptor::Uncompressed,
                index_spool: IndexSpoolState::NeverCreated,
            };
            let mut record = ObjectMetadataRecord::from_staged(&seed, &staged);
            record.staged = false;
            (id, storage_path, record)
        };

        // Publish the newer version first so it is the current row in the index.
        let (newer_id, newer_path, newer_record) = build_record("v2");
        let newer_data = dir.path().join(newer_path.as_str());
        std::fs::create_dir_all(newer_data.parent().unwrap()).unwrap();
        std::fs::write(&newer_data, b"hello world").unwrap();
        std::fs::write(
            dir.path().join(format!("{}.meta", newer_path.as_str())),
            newer_record.encode().unwrap(),
        )
        .unwrap();
        let report = rebuild_missing_object_rows(&meta, dir.path(), &generation, None)
            .await
            .unwrap();
        assert_eq!(report.inserted, 1, "{report:?}");

        // Now add the sidecar for an older version whose index row is missing.
        let (older_id, older_path, older_record) = build_record("v1");
        let older_data = dir.path().join(older_path.as_str());
        std::fs::write(&older_data, b"hello world").unwrap();
        std::fs::write(
            dir.path().join(format!("{}.meta", older_path.as_str())),
            older_record.encode().unwrap(),
        )
        .unwrap();
        let report = rebuild_missing_object_rows(&meta, dir.path(), &generation, None)
            .await
            .unwrap();
        assert_eq!(report.inserted, 1, "{report:?}");

        let older = meta
            .get_version(&bucket.name, &key, &older_id)
            .await
            .unwrap()
            .expect("older version restored");
        let newer = meta
            .get_version(&bucket.name, &key, &newer_id)
            .await
            .unwrap()
            .expect("newer version remains");
        assert!(
            !older.is_latest,
            "historical version must not become current"
        );
        assert!(newer.is_latest, "newer version must remain current");
        assert_eq!(
            meta.current_version(&bucket.name, &key)
                .await
                .unwrap()
                .expect("current row")
                .id,
            newer_record.row_id
        );
    }

    /// STO-20/NV-01: an unreadable sidecar/trailer is reported failed and its exact data
    /// ownership path is added to `protected_paths`, so startup reconciliation preserves the
    /// bytes instead of reclaiming them (never inventing a row).
    #[tokio::test]
    async fn unreadable_sidecar_is_reported_failed_protected_and_never_invented() {
        use cairn_types::{
            BucketName, Mutation, MutationOutcome, ObjectKey, OwnershipMode, Timestamp, UserId,
            VersioningState,
        };
        let bucket = cairn_types::Bucket {
            name: BucketName::parse("rebuild-corrupt").unwrap(),
            owner_id: UserId("owner".to_owned()),
            created_at: Timestamp(0),
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
            versioning: VersioningState::Enabled,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            region: "us-east-1".to_owned(),
            compression: None,
        };
        let meta = cairn_meta::open_in_memory().unwrap();
        meta.submit(Mutation::CreateBucket(Box::new(bucket.clone())))
            .await
            .unwrap();
        let generation = StorageToken::generate();
        assert_eq!(
            meta.submit(Mutation::BeginStorageGeneration {
                generation: generation.clone(),
            })
            .await
            .unwrap(),
            MutationOutcome::Ack
        );
        let dir = tempfile::tempdir().unwrap();
        let name = StorageToken::generate();
        let bucket_dir = dir.path().join(bucket.name.as_str());
        std::fs::create_dir_all(&bucket_dir).unwrap();
        let data_path = bucket_dir.join(name.as_str());
        std::fs::write(&data_path, b"payload bytes").unwrap();
        std::fs::write(
            bucket_dir.join(format!("{}.meta", name.as_str())),
            b"{not valid metadata json",
        )
        .unwrap();
        let report = rebuild_missing_object_rows(&meta, dir.path(), &generation, None)
            .await
            .unwrap();
        assert_eq!(
            report.failed, 1,
            "unreadable sidecar must be reported: {report:?}"
        );
        assert_eq!(report.inserted, 0, "rebuild must never invent a row");
        assert_eq!(
            report.protected_paths,
            std::collections::BTreeSet::from([StoragePath::from_string(format!(
                "{}/{}",
                bucket.name.as_str(),
                name.as_str()
            ))]),
            "the .meta alias must protect its data ownership path"
        );
        assert!(data_path.exists(), "rebuild itself deletes nothing");
        assert!(
            meta.current_version(&bucket.name, &ObjectKey::parse(name.as_str()).unwrap())
                .await
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn an_implausible_trailer_length_is_skipped_without_allocating() {
        use std::io::Write;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("object");
        let mut file = std::fs::File::create(&path).unwrap();
        file.write_all(b"payload").unwrap();
        // meta_len = 1 GiB, payload_len = 7, magic = CRNI.
        file.write_all(&(1024u32 * 1024 * 1024).to_le_bytes())
            .unwrap();
        file.write_all(&7u64.to_le_bytes()).unwrap();
        file.write_all(&cairn_types::storage::INLINE_TRAILER_MAGIC)
            .unwrap();
        file.flush().unwrap();
        let storage_path = StoragePath::from_string("bucket/object".into());
        assert!(
            read_inline_record(&path, "bucket", &storage_path)
                .unwrap()
                .is_none()
        );
    }

    fn simple_record(
        bucket: &cairn_types::Bucket,
        key: &str,
        storage_path: &cairn_types::id::StoragePath,
        created_at: cairn_types::Timestamp,
    ) -> ObjectMetadataRecord {
        use cairn_types::object::{
            ChecksumSet, CompressionDescriptor, ETag, ExplicitObjectLockIntent,
            MultipartPartRecord, StorageClass,
        };
        use cairn_types::storage::{ObjectMetadataRecord, ObjectMetadataSeed};
        let seed = ObjectMetadataSeed {
            bucket: bucket.name.clone(),
            key: cairn_types::ObjectKey::parse(key).unwrap(),
            version_id: cairn_types::VersionId::null(),
            etag: Some(ETag::from_md5_hex("0".repeat(32))),
            row_id: StorageToken::generate().as_str().to_owned(),
            is_delete_marker: false,
            multipart_parts: None::<Vec<MultipartPartRecord>>,
            content_type: "application/octet-stream".to_owned(),
            content_encoding: None,
            cache_control: None,
            content_disposition: None,
            content_language: None,
            expires: None,
            expire_at: None,
            storage_class: StorageClass::Standard,
            owner_id: bucket.owner_id.clone(),
            user_metadata: Vec::new(),
            acl: None,
            stored_checksums: ChecksumSet::none(),
            checksums: None,
            sse_descriptor: None,
            created_at,
            updated_at: created_at,
            tags: Vec::new(),
            lock_intent: ExplicitObjectLockIntent::default(),
        };
        let staged = cairn_types::StagedBlob {
            storage_path: storage_path.clone(),
            size_logical: 11,
            size_physical: 11,
            etag: ETag::from_md5_hex("0".repeat(32)),
            md5_hex: Some("0".repeat(32)),
            internal_blake3: "0".repeat(64),
            internal_sha256: None,
            checksums: Vec::new(),
            compression: CompressionDescriptor::Uncompressed,
            index_spool: IndexSpoolState::NeverCreated,
        };
        let mut record = ObjectMetadataRecord::from_staged(&seed, &staged);
        record.staged = false;
        record
    }

    #[tokio::test]
    async fn indexed_legacy_multipart_bytes_can_match_either_archive_marker_or_a_complete_stub() {
        use cairn_types::{
            BucketName, ETag, OwnershipMode, Timestamp, UserId, VersionId, VersioningState,
        };

        let dir = tempfile::tempdir().unwrap();
        let meta = cairn_meta::open_in_memory().unwrap();
        let bucket = Bucket {
            name: BucketName::parse("legacy-multipart").unwrap(),
            owner_id: UserId("owner".into()),
            created_at: Timestamp(0),
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
            versioning: VersioningState::Enabled,
            ownership_mode: OwnershipMode::ObjectWriter,
            region: "us-east-1".into(),
            compression: None,
        };
        meta.submit(Mutation::CreateBucket(Box::new(bucket.clone())))
            .await
            .unwrap();
        let generation = StorageToken::generate();
        meta.submit(Mutation::BeginStorageGeneration {
            generation: generation.clone(),
        })
        .await
        .unwrap();
        std::fs::create_dir(dir.path().join(bucket.name.as_str())).unwrap();

        let stub_path = StoragePath::generate(&bucket.name);
        let mut record = simple_record(&bucket, "archived", &stub_path, Timestamp(1));
        record.version_id = VersionId::generate();
        record.size_logical = 4096;
        record.size_physical = 4096;
        let stub = ArchiveStub {
            incarnation: bucket.incarnation_id.clone(),
            placement: ArchiveState {
                target: "remote".into(),
                remote_key: format!("cairn-archive/v1/{}", "a".repeat(32)),
                remote_version: Some("pinned".into()),
                restore: RestoreState::None,
            },
            record,
        };
        let encoded = stub.encode().unwrap();
        let candidates = [
            (StoragePath::generate(&bucket.name), b"CRNA".to_vec()),
            (
                StoragePath::generate(&bucket.name),
                [ARCHIVE_HEADER_MAGIC.as_slice(), b"raw client bytes"].concat(),
            ),
            (stub_path.clone(), encoded.clone()),
        ];
        for (index, (path, payload)) in candidates.iter().enumerate() {
            let mut legacy = simple_record(&bucket, &format!("legacy-{index}"), path, Timestamp(1));
            legacy.version_id = VersionId::generate();
            legacy.format_version = cairn_types::storage::OBJECT_METADATA_V1_FORMAT_VERSION;
            legacy.etag = ETag::multipart("0".repeat(32), 1);
            legacy.internal_blake3 = None;
            legacy.size_logical = payload.len() as u64;
            legacy.size_physical = legacy.size_logical;
            assert!(matches!(
                publish_rebuilt(&meta, &generation, &bucket, &legacy, None)
                    .await
                    .unwrap(),
                RebuildPublish::Inserted
            ));
            std::fs::write(dir.path().join(path.as_str()), payload).unwrap();
        }
        let report = rebuild_missing_object_rows(&meta, dir.path(), &generation, None)
            .await
            .unwrap();
        assert_eq!(report.skipped, 3);
        assert_eq!(report.failed, 0);
        assert_eq!(report.inserted, 0);
        for (path, payload) in candidates {
            assert_eq!(
                std::fs::read(dir.path().join(path.as_str())).unwrap(),
                payload
            );
        }

        // Same indexed path, but a truncated stub-shaped file is not the matched raw payload.
        std::fs::write(
            dir.path().join(stub_path.as_str()),
            &encoded[..encoded.len() - ARCHIVE_TRAILER_MAGIC.len()],
        )
        .unwrap();
        assert!(matches!(
            rebuild_missing_object_rows(&meta, dir.path(), &generation, None).await,
            Err(MetaError::Integrity)
        ));
    }

    #[tokio::test]
    async fn archive_stub_rebuild_needs_the_exact_live_receipt_and_clears_ready() {
        use cairn_types::authz::{Acl, Grant, Grantee, Permission};
        use cairn_types::{
            BucketIncarnationId, BucketName, ConfigAspect, ConfigDoc, GovernanceBypass,
            OwnershipMode, Timestamp, UserId, VersionId, VersioningState,
        };

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("metadata.db");
        let root = dir.path().join("objects");
        let open = || cairn_meta::open(&db, &cairn_meta::OpenOptions::default()).unwrap();
        let meta = open();
        let bucket = Bucket {
            name: BucketName::parse("cold-rebuild").unwrap(),
            owner_id: UserId("owner".to_owned()),
            created_at: Timestamp(0),
            incarnation_id: BucketIncarnationId::generate(),
            versioning: VersioningState::Enabled,
            ownership_mode: OwnershipMode::ObjectWriter,
            region: "us-east-1".to_owned(),
            compression: None,
        };
        meta.submit(Mutation::CreateBucket(Box::new(bucket.clone())))
            .await
            .unwrap();
        let generation = StorageToken::generate();
        meta.submit(Mutation::BeginStorageGeneration {
            generation: generation.clone(),
        })
        .await
        .unwrap();
        let path = StoragePath::from_string(format!(
            "{}/{}",
            bucket.name.as_str(),
            StorageToken::generate().as_str()
        ));
        let mut record = simple_record(&bucket, "archived", &path, Timestamp(1));
        record.version_id = VersionId::from_string("v1".into());
        record.size_logical = 128 * 1024;
        record.size_physical = record.size_logical;
        record.tags = vec![("access".into(), "shared".into())];
        record.acl = Some(Acl {
            owner: bucket.owner_id.clone(),
            grants: vec![Grant {
                grantee: Grantee::AllUsers,
                permission: Permission::Read,
            }],
        });
        assert!(matches!(
            publish_rebuilt(&meta, &generation, &bucket, &record, None)
                .await
                .unwrap(),
            RebuildPublish::Inserted
        ));

        let lifecycle = "<LifecycleConfiguration/>".to_owned();
        meta.submit(Mutation::SetBucketConfig {
            bucket: bucket.name.clone(),
            aspect: ConfigAspect::Lifecycle,
            doc: Some(ConfigDoc(lifecycle.clone())),
        })
        .await
        .unwrap();
        let mut state = ArchiveState {
            target: "remote".to_owned(),
            remote_key: format!("cairn-archive/v1/{}", "a".repeat(32)),
            remote_version: None,
            restore: RestoreState::None,
        };
        let row = |state: Option<&ArchiveState>| {
            let mut row = rebuilt_row(&record, true);
            if let Some(state) = state {
                row.storage_class = if state.remote_version.is_some() {
                    StorageClass::ColdTier
                } else {
                    StorageClass::Standard
                };
                row.cold_locator = Some(state.encode().unwrap());
            }
            row
        };
        for next in [
            state.clone(),
            ArchiveState {
                remote_version: Some("version-on-target".into()),
                ..state.clone()
            },
            ArchiveState {
                remote_version: Some("version-on-target".into()),
                restore: RestoreState::Pending { days: 2 },
                ..state.clone()
            },
            ArchiveState {
                remote_version: Some("version-on-target".into()),
                restore: RestoreState::Ready {
                    until: Timestamp(172_800_000),
                },
                ..state.clone()
            },
        ] {
            let previous = (next != state).then_some(&state);
            let configured = state.remote_version.is_none().then(|| lifecycle.clone());
            let mutation = next.update(&bucket, &row(previous), configured).unwrap();
            assert!(matches!(
                meta.submit(mutation).await.unwrap(),
                MutationOutcome::StorageUpdated { applied: true }
            ));
            state = next;
            if state.remote_version.is_some() && state.restore == RestoreState::None {
                let fence = state
                    .update(&bucket, &row(Some(&state)), Some(lifecycle.clone()))
                    .unwrap();
                assert!(matches!(
                    meta.submit(fence).await.unwrap(),
                    MutationOutcome::StorageUpdated { applied: true }
                ));
            }
        }
        let stub = ArchiveStub::new(&bucket, &row(Some(&state)), record.clone()).unwrap();
        let mutation = Mutation::SetObjectAcl {
            bucket: bucket.name.clone(),
            key: record.key.clone(),
            version_id: record.version_id.clone(),
            acl: None,
        };
        meta.submit(mutation).await.unwrap();
        meta.submit(Mutation::DeleteObjectTags {
            bucket: bucket.name.clone(),
            key: record.key.clone(),
            version_id: record.version_id.clone(),
        })
        .await
        .unwrap();
        assert!(matches!(
            meta.submit(Mutation::CreateDeleteMarker {
                bucket: bucket.name.clone(),
                key: record.key.clone(),
                version_id: VersionId::from_string("v2".into()),
                owner_id: bucket.owner_id.clone(),
                now: Timestamp(2),
                bypass: GovernanceBypass::Denied,
                expected_current: None,
                replication: Vec::new(),
            })
            .await
            .unwrap(),
            MutationOutcome::DeleteMarker { .. }
        ));
        let file = root.join(path.as_str());
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        let bytes = stub.encode().unwrap();
        std::fs::write(&file, &bytes).unwrap();
        meta.checkpoint_and_close().await.unwrap();

        rusqlite::Connection::open(&db)
            .unwrap()
            .execute(
                "UPDATE object_versions SET storage_class='standard', cold_locator=NULL",
                [],
            )
            .unwrap();
        let meta = open();
        assert!(matches!(
            rebuild_missing_object_rows(&meta, &root, &generation, Some("remote")).await,
            Err(MetaError::Integrity)
        ));
        meta.checkpoint_and_close().await.unwrap();

        // Lose both index rows (including the marker) while retaining control-plane state and
        // already-charged roll-ups, as can happen when recovering a damaged index.
        rusqlite::Connection::open(&db)
            .unwrap()
            .execute("DELETE FROM object_versions", [])
            .unwrap();
        let meta = open();
        let mut corrupt = bytes.clone();
        corrupt[0] ^= 1;
        std::fs::write(&file, corrupt).unwrap();
        assert!(matches!(
            rebuild_missing_object_rows(&meta, &root, &generation, Some("remote")).await,
            Err(MetaError::Integrity)
        ));
        let corrupt = &bytes[..bytes.len() - ARCHIVE_TRAILER_MAGIC.len()];
        std::fs::write(&file, corrupt).unwrap();
        assert!(matches!(
            rebuild_missing_object_rows(&meta, &root, &generation, Some("remote")).await,
            Err(MetaError::Integrity)
        ));
        let mut wrong_version = stub.clone();
        wrong_version.placement.remote_version = Some("another-version".into());
        std::fs::write(&file, wrong_version.encode().unwrap()).unwrap();
        assert!(matches!(
            rebuild_missing_object_rows(&meta, &root, &generation, Some("remote")).await,
            Err(MetaError::Integrity)
        ));
        std::fs::write(&file, &bytes).unwrap();
        assert!(
            rebuild_missing_object_rows(&meta, &root, &generation, None)
                .await
                .is_err()
        );
        assert_eq!(
            rebuild_missing_object_rows(&meta, &root, &generation, Some("remote"))
                .await
                .unwrap()
                .inserted,
            1
        );
        let rebuilt = meta
            .get_version(&bucket.name, &record.key, &record.version_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            ArchiveState::from_row(&rebuilt).unwrap(),
            Some(stub.placement.clone())
        );
        assert!(stub.matches(&bucket, &rebuilt));
        assert!(
            !rebuilt.is_latest,
            "a missing delete marker must not promote the archive"
        );
        assert!(
            meta.current_version(&bucket.name, &record.key)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            rebuilt.acl.is_none(),
            "the old public ACL must not be replayed"
        );
        assert!(
            meta.get_object_tags(&bucket.name, &record.key, &record.version_id)
                .await
                .unwrap()
                .is_empty()
        );
        let counts = meta.bucket_counts().await.unwrap();
        assert_eq!(counts[0].objects, 0);
        assert_eq!(counts[0].logical_bytes, record.size_logical);
        assert_eq!(counts[0].physical_bytes, record.size_physical);
        let owner_bytes: u64 = rusqlite::Connection::open(&db)
            .unwrap()
            .query_row(
                "SELECT logical_bytes FROM user_stats WHERE owner_id='owner'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(owner_bytes, record.size_logical);
        assert_eq!(
            rebuild_missing_object_rows(&meta, &root, &generation, Some("remote"))
                .await
                .unwrap()
                .already_indexed,
            1
        );
        let mut current = rebuilt;
        for (restore, recovered) in [
            (
                RestoreState::Pending { days: 2 },
                RestoreState::Pending { days: 2 },
            ),
            (
                RestoreState::Restoring { days: 2 },
                RestoreState::Restoring { days: 2 },
            ),
            (
                RestoreState::Temporary {
                    until: Timestamp(172_800_000),
                },
                RestoreState::None,
            ),
        ] {
            let next = ArchiveState {
                restore,
                ..stub.placement.clone()
            };
            assert!(matches!(
                meta.submit(next.update(&bucket, &current, None).unwrap())
                    .await
                    .unwrap(),
                MutationOutcome::StorageUpdated { applied: true }
            ));
            rebuild_missing_object_rows(&meta, &root, &generation, Some("remote"))
                .await
                .unwrap();
            current = meta
                .get_version(&bucket.name, &record.key, &record.version_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                ArchiveState::from_row(&current).unwrap().unwrap().restore,
                recovered
            );
        }
        assert!(matches!(
            meta.submit(Mutation::DeleteVersion {
                bucket: bucket.name.clone(),
                key: record.key.clone(),
                version_id: record.version_id.clone(),
                expected_row_id: Some(record.row_id.clone()),
                expected_updated_at: None,
                require_sole_key_version: false,
                now: Timestamp(2),
                bypass: GovernanceBypass::Denied,
            })
            .await
            .unwrap(),
            MutationOutcome::Deleted { .. }
        ));
        meta.checkpoint_and_close().await.unwrap();
        let meta = open();
        assert_eq!(
            rebuild_missing_object_rows(&meta, &root, &generation, None)
                .await
                .unwrap()
                .skipped,
            1
        );
        let damaged = &bytes[..bytes.len() - ARCHIVE_TRAILER_MAGIC.len()];
        std::fs::write(&file, damaged).unwrap();
        let report = rebuild_missing_object_rows(&meta, &root, &generation, None)
            .await
            .unwrap();
        assert_eq!(report.skipped, 1);
        assert_eq!(report.inserted, 0);
        assert!(report.protected_paths.is_empty());
        assert_eq!(std::fs::read(&file).unwrap(), damaged);
        meta.checkpoint_and_close().await.unwrap();
        // A sibling sidecar debt cannot authorize ignoring the damaged data file.
        rusqlite::Connection::open(&db)
            .unwrap()
            .execute(
                "DELETE FROM storage_cleanups WHERE storage_path=?1",
                [path.as_str()],
            )
            .unwrap();
        let meta = open();
        assert!(matches!(
            rebuild_missing_object_rows(&meta, &root, &generation, None).await,
            Err(MetaError::Integrity)
        ));
        std::fs::write(&file, &bytes).unwrap();
        assert!(matches!(
            rebuild_missing_object_rows(&meta, &root, &generation, Some("remote")).await,
            Err(MetaError::Integrity)
        ));
        assert!(
            meta.get_version(&bucket.name, &record.key, &record.version_id)
                .await
                .unwrap()
                .is_none()
        );
        meta.submit(Mutation::DeleteBucket(bucket.name.clone()))
            .await
            .unwrap();
        meta.submit(Mutation::CreateBucket(Box::new(Bucket {
            incarnation_id: BucketIncarnationId::generate(),
            ..bucket
        })))
        .await
        .unwrap();
        assert_eq!(
            rebuild_missing_object_rows(&meta, &root, &generation, Some("remote"))
                .await
                .unwrap()
                .skipped,
            1
        );
    }

    #[tokio::test]
    async fn rebuild_rejects_sidecar_from_previous_bucket_incarnation() {
        use cairn_types::{
            Bucket, BucketName, Mutation, ObjectKey, OwnershipMode, StoragePath, Timestamp, UserId,
            VersioningState,
        };
        let dir = tempfile::tempdir().unwrap();
        let old_bucket = Bucket {
            name: BucketName::parse("reincarnated").unwrap(),
            owner_id: UserId("old-owner".to_owned()),
            created_at: Timestamp(0),
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
            versioning: VersioningState::Unversioned,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            region: "us-east-1".to_owned(),
            compression: None,
        };
        let storage_path = StoragePath::from_string(format!(
            "{}/{}",
            old_bucket.name.as_str(),
            StorageToken::generate().as_str()
        ));
        let record = simple_record(&old_bucket, "old-key", &storage_path, Timestamp(1));
        let data_file = dir.path().join(storage_path.as_str());
        std::fs::create_dir_all(data_file.parent().unwrap()).unwrap();
        std::fs::write(&data_file, b"hello world").unwrap();
        std::fs::write(
            dir.path().join(format!("{}.meta", storage_path.as_str())),
            record.encode().unwrap(),
        )
        .unwrap();

        let meta: Arc<dyn MetadataStore> = Arc::new(cairn_meta::open_in_memory().unwrap());
        let new_bucket = Bucket {
            owner_id: UserId("new-owner".to_owned()),
            created_at: Timestamp(10),
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
            ..old_bucket
        };
        meta.submit(Mutation::CreateBucket(Box::new(new_bucket.clone())))
            .await
            .unwrap();
        let generation = StorageToken::generate();
        meta.submit(Mutation::BeginStorageGeneration {
            generation: generation.clone(),
        })
        .await
        .unwrap();
        let report = rebuild_missing_object_rows(meta.as_ref(), dir.path(), &generation, None)
            .await
            .unwrap();
        assert_eq!(report.inserted, 0, "{report:?}");
        assert_eq!(report.failed, 0, "{report:?}");
        assert!(report.protected_paths.is_empty(), "{report:?}");
        assert!(
            meta.get_version(
                &new_bucket.name,
                &ObjectKey::parse("old-key").unwrap(),
                &cairn_types::VersionId::null()
            )
            .await
            .unwrap()
            .is_none(),
            "an old sidecar must not be published into a recreated bucket"
        );
    }

    #[tokio::test]
    async fn rebuild_chooses_the_later_committed_generation() {
        use cairn_types::{
            Bucket, BucketName, Mutation, ObjectKey, OwnershipMode, StoragePath, Timestamp, UserId,
            VersioningState,
        };
        let bucket = Bucket {
            name: BucketName::parse("generations").unwrap(),
            owner_id: UserId("owner".to_owned()),
            created_at: Timestamp(0),
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
            versioning: VersioningState::Unversioned,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            region: "us-east-1".to_owned(),
            compression: None,
        };
        let meta: Arc<dyn MetadataStore> = Arc::new(cairn_meta::open_in_memory().unwrap());
        meta.submit(Mutation::CreateBucket(Box::new(bucket.clone())))
            .await
            .unwrap();
        let generation = StorageToken::generate();
        meta.submit(Mutation::BeginStorageGeneration {
            generation: generation.clone(),
        })
        .await
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let older_path = StoragePath::from_string(format!(
            "{}/{}",
            bucket.name.as_str(),
            StorageToken::generate().as_str()
        ));
        let newer_path = StoragePath::from_string(format!(
            "{}/{}",
            bucket.name.as_str(),
            StorageToken::generate().as_str()
        ));
        let mut older = simple_record(&bucket, "same-key", &older_path, Timestamp(10));
        let mut newer = simple_record(&bucket, "same-key", &newer_path, Timestamp(20));
        older.updated_at = Timestamp(10);
        newer.updated_at = Timestamp(20);
        newer.row_id = format!("{}f", "1".repeat(31));
        for (path, record) in [(&older_path, &older), (&newer_path, &newer)] {
            let data_file = dir.path().join(path.as_str());
            std::fs::create_dir_all(data_file.parent().unwrap()).unwrap();
            std::fs::write(&data_file, b"hello world").unwrap();
            std::fs::write(
                dir.path().join(format!("{}.meta", path.as_str())),
                record.encode().unwrap(),
            )
            .unwrap();
        }
        let report = rebuild_missing_object_rows(meta.as_ref(), dir.path(), &generation, None)
            .await
            .unwrap();
        assert!(report.inserted >= 1, "{report:?}");
        let row = meta
            .current_version(&bucket.name, &ObjectKey::parse("same-key").unwrap())
            .await
            .unwrap()
            .expect("rebuilt row");
        assert_eq!(row.id, newer.row_id, "the newer commit must win");
        assert_eq!(row.updated_at, Timestamp(20));
    }

    #[tokio::test]
    async fn rebuild_rejects_misplaced_or_short_sidecar() {
        use cairn_types::{
            Bucket, BucketName, Mutation, ObjectKey, OwnershipMode, StoragePath, Timestamp, UserId,
            VersioningState,
        };
        let bucket = Bucket {
            name: BucketName::parse("validated-bucket").unwrap(),
            owner_id: UserId("owner".to_owned()),
            created_at: Timestamp(0),
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
            versioning: VersioningState::Unversioned,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            region: "us-east-1".to_owned(),
            compression: None,
        };
        let meta: Arc<dyn MetadataStore> = Arc::new(cairn_meta::open_in_memory().unwrap());
        meta.submit(Mutation::CreateBucket(Box::new(bucket.clone())))
            .await
            .unwrap();
        let generation = StorageToken::generate();
        meta.submit(Mutation::BeginStorageGeneration {
            generation: generation.clone(),
        })
        .await
        .unwrap();

        // Misplaced: sidecar named for one file but naming another storage path.
        let dir = tempfile::tempdir().unwrap();
        let record_path = StoragePath::from_string(format!(
            "{}/{}",
            bucket.name.as_str(),
            StorageToken::generate().as_str()
        ));
        let named_path = StoragePath::from_string(format!(
            "{}/{}",
            bucket.name.as_str(),
            StorageToken::generate().as_str()
        ));
        let record = simple_record(&bucket, "misplaced", &record_path, Timestamp(1));
        let data_file = dir.path().join(named_path.as_str());
        std::fs::create_dir_all(data_file.parent().unwrap()).unwrap();
        std::fs::write(&data_file, b"hello world").unwrap();
        std::fs::write(
            dir.path().join(format!("{}.meta", named_path.as_str())),
            record.encode().unwrap(),
        )
        .unwrap();
        let report = rebuild_missing_object_rows(meta.as_ref(), dir.path(), &generation, None)
            .await
            .unwrap();
        assert_eq!(report.inserted, 0, "{report:?}");
        assert_eq!(report.failed, 1, "{report:?}");
        assert!(report.protected_paths.contains(&named_path), "{report:?}");

        // Short data file: a sidecar whose declared physical length disagrees with the file.
        let short_dir = tempfile::tempdir().unwrap();
        let short_path = StoragePath::from_string(format!(
            "{}/{}",
            bucket.name.as_str(),
            StorageToken::generate().as_str()
        ));
        let short_record = simple_record(&bucket, "short", &short_path, Timestamp(1));
        let short_file = short_dir.path().join(short_path.as_str());
        std::fs::create_dir_all(short_file.parent().unwrap()).unwrap();
        std::fs::write(&short_file, b"short").unwrap();
        std::fs::write(
            short_dir
                .path()
                .join(format!("{}.meta", short_path.as_str())),
            short_record.encode().unwrap(),
        )
        .unwrap();
        let report =
            rebuild_missing_object_rows(meta.as_ref(), short_dir.path(), &generation, None)
                .await
                .unwrap();
        assert_eq!(report.inserted, 0, "{report:?}");
        assert_eq!(report.failed, 1, "{report:?}");
        assert!(report.protected_paths.contains(&short_path), "{report:?}");
        assert!(
            meta.get_version(
                &bucket.name,
                &ObjectKey::parse("short").unwrap(),
                &cairn_types::VersionId::null()
            )
            .await
            .unwrap()
            .is_none()
        );
    }

    #[tokio::test]
    async fn staged_records_are_expected_skips_not_failures_or_protected() {
        use cairn_types::{
            Bucket, BucketName, Mutation, ObjectKey, OwnershipMode, StoragePath, Timestamp, UserId,
            VersioningState,
        };
        let bucket = Bucket {
            name: BucketName::parse("staged-skip").unwrap(),
            owner_id: UserId("owner".to_owned()),
            created_at: Timestamp(0),
            versioning: VersioningState::Unversioned,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            region: "us-east-1".to_owned(),
            compression: None,
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
        };
        let meta: Arc<dyn MetadataStore> = Arc::new(cairn_meta::open_in_memory().unwrap());
        meta.submit(Mutation::CreateBucket(Box::new(bucket.clone())))
            .await
            .unwrap();
        let generation = StorageToken::generate();
        meta.submit(Mutation::BeginStorageGeneration {
            generation: generation.clone(),
        })
        .await
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let bucket_dir = dir.path().join(bucket.name.as_str());
        std::fs::create_dir_all(&bucket_dir).unwrap();

        // One `.meta` sidecar staged record and one inline trailer staged record.
        let sidecar_stem = StorageToken::generate();
        let sidecar_path = StoragePath::from_string(format!(
            "{}/{}",
            bucket.name.as_str(),
            sidecar_stem.as_str()
        ));
        let mut sidecar_record = simple_record(&bucket, "sidecar", &sidecar_path, Timestamp(1));
        sidecar_record.staged = true;
        std::fs::write(dir.path().join(sidecar_path.as_str()), b"hello world").unwrap();
        std::fs::write(
            dir.path().join(format!("{}.meta", sidecar_path.as_str())),
            sidecar_record.encode().unwrap(),
        )
        .unwrap();

        let inline_stem = StorageToken::generate();
        let inline_path =
            StoragePath::from_string(format!("{}/{}", bucket.name.as_str(), inline_stem.as_str()));
        let mut inline_record = simple_record(&bucket, "inline", &inline_path, Timestamp(1));
        inline_record.staged = true;
        let mut inline_bytes = b"hello world".to_vec();
        inline_bytes.extend_from_slice(&inline_record.encode_inline_trailer(11).unwrap());
        std::fs::write(dir.path().join(inline_path.as_str()), inline_bytes).unwrap();

        let report = rebuild_missing_object_rows(meta.as_ref(), dir.path(), &generation, None)
            .await
            .unwrap();
        assert_eq!(report.scanned, 2, "{report:?}");
        assert_eq!(report.skipped, 2, "{report:?}");
        assert_eq!(report.failed, 0, "{report:?}");
        assert_eq!(report.inserted, 0, "{report:?}");
        assert!(
            report.protected_paths.is_empty(),
            "staged records must never be protected: {report:?}"
        );
        for key in ["sidecar", "inline"] {
            assert!(
                meta.get_version(
                    &bucket.name,
                    &ObjectKey::parse(key).unwrap(),
                    &cairn_types::VersionId::null()
                )
                .await
                .unwrap()
                .is_none(),
                "a staged record must never create a row"
            );
        }
    }

    #[tokio::test]
    async fn live_row_referencing_a_staged_sidecar_is_left_intact() {
        use cairn_types::{
            Bucket, BucketName, Mutation, ObjectKey, OwnershipMode, StoragePath, Timestamp, UserId,
            VersioningState,
        };
        let bucket = Bucket {
            name: BucketName::parse("staged-live").unwrap(),
            owner_id: UserId("owner".to_owned()),
            created_at: Timestamp(0),
            versioning: VersioningState::Unversioned,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            region: "us-east-1".to_owned(),
            compression: None,
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
        };
        let meta: Arc<dyn MetadataStore> = Arc::new(cairn_meta::open_in_memory().unwrap());
        meta.submit(Mutation::CreateBucket(Box::new(bucket.clone())))
            .await
            .unwrap();
        let generation = StorageToken::generate();
        meta.submit(Mutation::BeginStorageGeneration {
            generation: generation.clone(),
        })
        .await
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let stem = StorageToken::generate();
        let storage_path =
            StoragePath::from_string(format!("{}/{}", bucket.name.as_str(), stem.as_str()));
        let record = simple_record(&bucket, "live-staged", &storage_path, Timestamp(1));
        std::fs::create_dir_all(dir.path().join(storage_path.as_str()).parent().unwrap()).unwrap();
        std::fs::write(dir.path().join(storage_path.as_str()), b"hello world").unwrap();
        std::fs::write(
            dir.path().join(format!("{}.meta", storage_path.as_str())),
            record.encode().unwrap(),
        )
        .unwrap();
        let first = rebuild_missing_object_rows(meta.as_ref(), dir.path(), &generation, None)
            .await
            .unwrap();
        assert_eq!(first.inserted, 1, "{first:?}");

        // Simulate a crash between a synchronous Writer publication and metadata finalization:
        // the live row exists, and the still-durable sidecar is staged/uncommitted.
        let mut staged = record.clone();
        staged.staged = true;
        std::fs::write(
            dir.path().join(format!("{}.meta", storage_path.as_str())),
            staged.encode().unwrap(),
        )
        .unwrap();
        let second = rebuild_missing_object_rows(meta.as_ref(), dir.path(), &generation, None)
            .await
            .unwrap();
        assert_eq!(second.inserted, 0, "{second:?}");
        assert_eq!(second.skipped, 1, "{second:?}");
        assert_eq!(second.failed, 0, "{second:?}");
        assert!(second.protected_paths.is_empty(), "{second:?}");
        let row = meta
            .current_version(&bucket.name, &ObjectKey::parse("live-staged").unwrap())
            .await
            .unwrap()
            .expect("live row stays intact");
        assert_eq!(row.id, record.row_id);
        assert!(dir.path().join(storage_path.as_str()).exists());
        assert!(
            dir.path()
                .join(format!("{}.meta", storage_path.as_str()))
                .exists()
        );
    }

    #[tokio::test]
    async fn protected_oracle_reports_failed_paths_live_and_forwards_the_rest_in_order() {
        use cairn_types::testing::SetReconcileOracle;
        let data =
            StoragePath::from_string(format!("bucket/{}", StorageToken::generate().as_str()));
        let sidecar = StoragePath::from_string(format!("{}.meta", data.as_str()));
        let live =
            StoragePath::from_string(format!("bucket/{}", StorageToken::generate().as_str()));
        let orphan =
            StoragePath::from_string(format!("bucket/{}", StorageToken::generate().as_str()));
        let mut inner = SetReconcileOracle::default();
        inner.live_paths.insert(live.as_str().to_owned());
        let protected =
            ProtectedReconcileOracle::new(Box::new(inner), BTreeSet::from([data.clone()]));
        let candidates = vec![
            data.clone(),
            sidecar,
            live.clone(),
            orphan.clone(),
            data.clone(),
        ];
        assert_eq!(
            protected.live_blobs(&candidates).await.unwrap(),
            vec![true, true, true, false, true],
            "protected paths stay live, unrelated ownership queries keep order and count"
        );
    }

    #[tokio::test]
    async fn protected_failed_metadata_survives_reconciliation_while_orphans_and_staged_files_are_reclaimed()
     {
        use cairn_types::blob::ReconcileOpts;
        use cairn_types::testing::{SetReconcileOracle, fixture_storage_io};
        use cairn_types::traits::BlobStore;
        use cairn_types::{
            Bucket, BucketName, OwnershipMode, StoragePath, Timestamp, UserId, VersioningState,
        };

        let dir = tempfile::tempdir().unwrap();
        let bucket = Bucket {
            name: BucketName::parse("protect-reconcile").unwrap(),
            owner_id: UserId("owner".to_owned()),
            created_at: Timestamp(0),
            versioning: VersioningState::Unversioned,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            region: "us-east-1".to_owned(),
            compression: None,
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
        };
        let bucket_dir = dir.path().join(bucket.name.as_str());
        std::fs::create_dir_all(&bucket_dir).unwrap();

        // Corrupt sidecar pair: must survive with exact bytes.
        let corrupt_stem = StorageToken::generate().as_str().to_owned();
        let corrupt_data = bucket_dir.join(&corrupt_stem);
        let corrupt_meta = bucket_dir.join(format!("{corrupt_stem}.meta"));
        std::fs::write(&corrupt_data, b"precious corrupted object bytes").unwrap();
        std::fs::write(&corrupt_meta, b"{not valid metadata json").unwrap();

        // Unrelated orphan data with no metadata trailer: reclaimable.
        let orphan_data = bucket_dir.join(StorageToken::generate().as_str());
        std::fs::write(&orphan_data, b"orphan data").unwrap();

        // Unreferenced staged record pair: expected Q1 skip, reclaimed by normal reconciliation.
        let staged_stem = StorageToken::generate();
        let staged_path =
            StoragePath::from_string(format!("{}/{}", bucket.name.as_str(), staged_stem.as_str()));
        let mut staged_record = simple_record(&bucket, "staged", &staged_path, Timestamp(1));
        staged_record.staged = true;
        let staged_data = dir.path().join(staged_path.as_str());
        let staged_meta = test_sidecar_path(&staged_path);
        std::fs::write(&staged_data, b"hello world").unwrap();
        std::fs::write(
            dir.path().join(&staged_meta),
            staged_record.encode().unwrap(),
        )
        .unwrap();

        let meta: Arc<dyn MetadataStore> = Arc::new(cairn_meta::open_in_memory().unwrap());
        let generation = StorageToken::generate();
        meta.submit(Mutation::BeginStorageGeneration {
            generation: generation.clone(),
        })
        .await
        .unwrap();
        let report = rebuild_missing_object_rows(meta.as_ref(), dir.path(), &generation, None)
            .await
            .unwrap();
        assert_eq!(report.failed, 1, "{report:?}");
        assert_eq!(report.inserted, 0, "{report:?}");
        assert_eq!(report.protected_paths.len(), 1, "{report:?}");
        assert!(
            report
                .protected_paths
                .contains(&StoragePath::from_string(format!(
                    "{}/{}",
                    bucket.name.as_str(),
                    corrupt_stem
                )))
        );

        let blob = cairn_blob::LocalBlobStore::open(dir.path(), fixture_storage_io())
            .await
            .unwrap();
        let oracle = ProtectedReconcileOracle::new(
            Box::new(SetReconcileOracle::default()),
            report.protected_paths,
        );
        let reconciled = blob
            .reconcile(
                &oracle,
                ReconcileOpts {
                    staging_safety_margin_secs: 0,
                    ..ReconcileOpts::default()
                },
                fixture_storage_io(),
            )
            .await
            .unwrap();
        assert_eq!(reconciled.errors, 0, "{reconciled:?}");
        assert_eq!(
            std::fs::read(&corrupt_data).unwrap(),
            b"precious corrupted object bytes",
            "protected data bytes must be preserved exactly"
        );
        assert_eq!(
            std::fs::read(&corrupt_meta).unwrap(),
            b"{not valid metadata json",
            "protected sidecar bytes must be preserved exactly"
        );
        assert!(!orphan_data.exists(), "unrelated orphan data is reclaimed");
        assert!(
            !staged_data.exists() && !dir.path().join(&staged_meta).exists(),
            "unreferenced staged files remain reclaimable by reconciliation"
        );
    }

    fn test_sidecar_path(path: &StoragePath) -> String {
        format!("{}.meta", path.as_str())
    }
}
