//! Materialize verified archive stubs in the freshly copied offline snapshot.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

use cairn_blob::ArchiveMaterialize;
use cairn_types::BucketName;
use cairn_types::archive::{ArchiveState, ArchiveStub, MAX_ARCHIVE_BYTES, MAX_STUB_BYTES};
use cairn_types::storage::{
    INLINE_TRAILER_FIXED, INLINE_TRAILER_MAGIC, OBJECT_METADATA_MAX_BYTES, ObjectMetadataRecord,
};
use rusqlite::{Connection, Statement};

use super::Archive;
use crate::config::Config;
use crate::sidecar_rebuild::{ARCHIVE_HEADER_MAGIC, ARCHIVE_TRAILER_MAGIC};

struct SnapshotRow {
    bucket: String,
    key: String,
    version: String,
    id: String,
    path: String,
    size: u64,
    digest: Option<String>,
    etag: String,
    owner: String,
    incarnation: Option<String>,
    receipt: Option<String>,
}

fn invalid_stub() -> String {
    "snapshot archive stub does not match a live, pinned receipt".into()
}

/// Refuse any remaining stub, including when the index or receipt that names it is missing.
pub(crate) fn ensure_no_stubs(db: &Connection, blobs: &Path) -> Result<(), String> {
    crate::ensure_directory_no_symlink(blobs, "snapshot blob root")?;
    // Seek by the indexed storage path, and only execute this lookup for marker collisions.
    // The multipart ETag is also how backfill recognizes assemblies predating the sidecar.
    let mut legacy_payload = db
        .prepare(
            r#"SELECT EXISTS(
                   SELECT 1 FROM object_versions
                   WHERE storage_path = ?1 AND bucket_name = ?2
                     AND size_physical = ?3 AND size_logical = ?3
                     AND is_delete_marker = 0 AND storage_class = 'standard'
                     AND cold_locator IS NULL AND compression = '"Uncompressed"'
                     AND sse_descriptor IS NULL AND instr(etag, '-') > 0
               )"#,
        )
        .map_err(|error| format!("cannot prepare snapshot legacy payload lookup: {error}"))?;
    let inspect = |error| format!("cannot inspect snapshot archive paths: {error}");
    for bucket in fs::read_dir(blobs).map_err(inspect)? {
        let bucket = bucket.map_err(inspect)?;
        let name = bucket.file_name();
        let Some(name) = name.to_str().filter(|name| BucketName::parse(name).is_ok()) else {
            continue;
        };
        // Stubs can only occupy flat object UUIDs. Staging parts and legacy nested paths
        // cannot contain published stubs; their bytes must not be interpreted as a stub.
        let bucket_path = bucket.path();
        crate::ensure_directory_no_symlink(&bucket_path, "snapshot archive bucket")?;
        for entry in fs::read_dir(bucket_path).map_err(inspect)? {
            let entry = entry.map_err(inspect)?;
            let leaf = entry.file_name();
            let Some(leaf) = leaf.to_str().filter(|leaf| is_object_uuid(leaf)) else {
                continue;
            };
            let relative = format!("{name}/{leaf}");
            check_snapshot_blob(&entry.path(), &relative, name, &mut legacy_payload)
                .map_err(|error| format!("snapshot blob {relative}: {error}"))?;
        }
    }
    Ok(())
}

fn is_object_uuid(leaf: &str) -> bool {
    leaf.len() == 32 && leaf.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn check_snapshot_blob(
    path: &Path,
    relative: &str,
    bucket: &str,
    legacy_payload: &mut Statement<'_>,
) -> io::Result<()> {
    let mut file = crate::open_regular_file_nofollow(path, "snapshot archive file")?;
    let len = file.metadata()?.len();
    let Some(trailer) = archive_marker(&mut file, len)? else {
        return Ok(());
    };

    // A valid enclosing format establishes these are user bytes. A leftover, mismatched
    // sidecar cannot excuse the shorter stub from the original archived version.
    if has_matching_sidecar(path, relative, bucket, len)?
        || has_matching_inline_record(&mut file, relative, bucket, len, &trailer)?
        || legacy_payload
            .query_row(rusqlite::params![relative, bucket, len], |row| row.get(0))
            .map_err(io::Error::other)?
    {
        return Ok(());
    }
    Err(io::Error::other("unresolved or damaged archive stub"))
}

fn archive_marker(file: &mut File, len: u64) -> io::Result<Option<[u8; INLINE_TRAILER_FIXED]>> {
    let mut header = [0; ARCHIVE_HEADER_MAGIC.len()];
    let header_len = len.min(header.len() as u64) as usize;
    file.read_exact(&mut header[..header_len])?;

    let mut trailer = [0; INLINE_TRAILER_FIXED];
    let trailer_len = len.min(trailer.len() as u64) as usize;
    let trailer_start = trailer.len() - trailer_len;
    file.seek(SeekFrom::Start(len - trailer_len as u64))?;
    file.read_exact(&mut trailer[trailer_start..])?;
    Ok(
        (&header == ARCHIVE_HEADER_MAGIC || trailer.ends_with(ARCHIVE_TRAILER_MAGIC))
            .then_some(trailer),
    )
}

fn has_matching_sidecar(path: &Path, relative: &str, bucket: &str, len: u64) -> io::Result<bool> {
    let sidecar = path.with_extension("meta");
    let file = match crate::open_regular_file_nofollow(&sidecar, "snapshot object metadata") {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    let mut bytes = Vec::new();
    file.take(OBJECT_METADATA_MAX_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > OBJECT_METADATA_MAX_BYTES {
        return Ok(false);
    }
    Ok(ObjectMetadataRecord::decode(&bytes)
        .is_ok_and(|record| record_names_payload(&record, relative, bucket, len)))
}

fn has_matching_inline_record(
    file: &mut File,
    relative: &str,
    bucket: &str,
    len: u64,
    trailer: &[u8; INLINE_TRAILER_FIXED],
) -> io::Result<bool> {
    if len < INLINE_TRAILER_FIXED as u64 || !trailer.ends_with(&INLINE_TRAILER_MAGIC) {
        return Ok(false);
    }
    let meta_len = u32::from_le_bytes(trailer[..4].try_into().expect("four bytes")) as usize;
    let suffix_len = (meta_len <= OBJECT_METADATA_MAX_BYTES)
        .then(|| meta_len + INLINE_TRAILER_FIXED)
        .filter(|&suffix_len| suffix_len as u64 <= len);
    let Some(suffix_len) = suffix_len else {
        return Ok(false);
    };
    let payload_len = len - suffix_len as u64;
    let mut suffix = vec![0; suffix_len];
    file.seek(SeekFrom::Start(payload_len))?;
    file.read_exact(&mut suffix)?;
    Ok(
        ObjectMetadataRecord::decode_inline_suffix(&suffix).is_ok_and(|decoded| {
            decoded.is_some_and(|(record, size)| {
                size == payload_len && record_names_payload(&record, relative, bucket, payload_len)
            })
        }),
    )
}

fn record_names_payload(
    record: &ObjectMetadataRecord,
    relative: &str,
    bucket: &str,
    len: u64,
) -> bool {
    !record.is_staged()
        && !record.is_delete_marker
        && record.bucket.as_str() == bucket
        && record.storage_path.as_str() == relative
        && record.size_physical == len
}

/// Omit crash leftovers only from the private snapshot copy. Keep the Writer's journal
/// unchanged; each retained cleanup entry still requires its normal absence barrier on restore.
fn discard_deleted_stubs(db: &Connection, blobs: &Path) -> io::Result<()> {
    let mut exact_cleanup = db
        .prepare(
            r#"SELECT c.bucket_name, c.storage_path
               FROM storage_cleanups c
               WHERE c.quota_debt_id IS NULL AND c.quota_owner_path IS NULL
                 AND NOT EXISTS (SELECT 1 FROM object_versions WHERE storage_path = c.storage_path)
                 AND NOT EXISTS (SELECT 1 FROM multipart_parts WHERE storage_path = c.storage_path)
                 AND NOT EXISTS (SELECT 1 FROM storage_intent_paths WHERE storage_path = c.storage_path)
                 AND NOT EXISTS (SELECT 1 FROM multipart_staging_cleanups WHERE storage_path = c.storage_path)
                 AND NOT EXISTS (SELECT 1 FROM storage_cleanups WHERE quota_owner_path = c.storage_path)"#,
        )
        .map_err(io::Error::other)?;
    let rows = exact_cleanup
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(io::Error::other)?;
    for row in rows {
        let (bucket, relative) = row.map_err(io::Error::other)?;
        let Some((parent, leaf)) = relative.split_once('/') else {
            continue;
        };
        if parent != bucket || BucketName::parse(parent).is_err() || !is_object_uuid(leaf) {
            continue;
        }
        let parent = blobs.join(parent);
        let directory = match cairn_blob::open_readonly_nofollow(&parent) {
            Ok(directory) if directory.metadata()?.is_dir() => directory,
            Ok(_) => {
                return Err(io::Error::other(
                    "snapshot archive bucket is not a directory",
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        let path = parent.join(leaf);
        let mut file = match crate::open_regular_file_nofollow(&path, "snapshot archive file") {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        let len = file.metadata()?.len();
        if archive_marker(&mut file, len)?.is_some() {
            fs::remove_file(&path)?;
            directory.sync_all()?;
        }
    }
    Ok(())
}

/// Make the copied tree self-contained before the backup verifier and manifest publication.
/// The closed SQLite image and the source blob tree are untouched.
pub(crate) async fn materialize_snapshot(
    cfg: &Config,
    database: &Path,
    blobs: &Path,
) -> Result<(), String> {
    let db = crate::open_prepared_database(database)?;
    let has_archive_schema: bool = db
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version >= 50)",
            [],
            |row| row.get(0),
        )
        .map_err(|_| "cannot read snapshot archive schema version".to_owned())?;
    if !has_archive_schema {
        return Ok(());
    }
    crate::ensure_directory_no_symlink(blobs, "snapshot blob root")?;
    discard_deleted_stubs(&db, blobs)
        .map_err(|error| format!("cannot omit deleted archive stubs from snapshot: {error}"))?;

    let mut statement = db
        .prepare(
            r#"SELECT o.bucket_name, o.key, o.version_id, o.id, o.storage_path, o.size_logical,
                      o.internal_blake3, o.etag, o.owner_id, b.incarnation_id, r.cold_locator
               FROM object_versions o
               LEFT JOIN buckets b ON b.name = o.bucket_name
               LEFT JOIN archive_receipts r ON r.bucket_name = o.bucket_name
                 AND r.incarnation_id = b.incarnation_id AND r.key = o.key
                 AND r.version_id = o.version_id AND r.row_id = o.id
                 AND r.storage_path = o.storage_path AND r.size_logical = o.size_logical
                 AND r.internal_sha256 IS o.internal_sha256 AND r.internal_blake3 = o.internal_blake3
                 AND r.cold_locator = o.cold_locator AND r.storage_class = o.storage_class
                 AND o.storage_class = 'cold_tier' AND o.is_delete_marker = 0
                 AND o.internal_sha256 IS NULL
                 AND o.sse_descriptor IS NULL AND o.multipart_parts IS NULL AND o.expire_at IS NULL
                 AND o.size_physical = o.size_logical AND o.compression = '"Uncompressed"'
               WHERE o.cold_locator IS NOT NULL OR o.storage_class = 'cold_tier'"#,
        )
        .map_err(|_| "cannot read snapshot archive receipts".to_owned())?;
    let rows = statement
        .query_map([], |row| {
            Ok(SnapshotRow {
                bucket: row.get(0)?,
                key: row.get(1)?,
                version: row.get(2)?,
                id: row.get(3)?,
                path: row.get(4)?,
                size: row.get(5)?,
                digest: row.get(6)?,
                etag: row.get(7)?,
                owner: row.get(8)?,
                incarnation: row.get(9)?,
                receipt: row.get(10)?,
            })
        })
        .map_err(|_| "cannot enumerate snapshot archive versions".to_owned())?;

    // Hold one SQLite row and at most one bounded archive object at a time. Fully local
    // versions need no target, and the existing snapshot verifier still checks their payloads.
    let mut archive = None;
    for row in rows {
        let row = row.map_err(|_| invalid_stub())?;
        let Some(stub) = row.read_stub(blobs)? else {
            continue;
        };
        let version = row.pinned_version(&stub)?;
        let archive =
            match archive {
                Some(ref archive) => archive,
                None => archive.insert(Archive::open(cfg)?.ok_or_else(|| {
                    "snapshot archive stub requires CAIRN_ARCHIVE_TARGET".to_owned()
                })?),
            };
        if archive.target != stub.placement.target {
            return Err("snapshot archive stub belongs to a different CAIRN_ARCHIVE_TARGET".into());
        }
        let payload = archive
            .sink
            .archive_get(&stub.placement.remote_key, version, row.size)
            .await
            .map_err(|_| "snapshot could not fetch the pinned archive version".to_owned())?;
        row.materialize_stub(blobs, &stub, &payload)?;
    }
    Ok(())
}

impl SnapshotRow {
    fn read_stub(&self, blobs: &Path) -> Result<Option<ArchiveStub>, String> {
        let (bucket, leaf) = self.path.split_once('/').ok_or_else(invalid_stub)?;
        if bucket != self.bucket
            || BucketName::parse(bucket).is_err()
            || !is_object_uuid(leaf)
            || self.size > MAX_ARCHIVE_BYTES
        {
            return Err(invalid_stub());
        }
        crate::ensure_directory_no_symlink(blobs, "snapshot blob root")?;
        crate::ensure_directory_no_symlink(&blobs.join(bucket), "snapshot archive bucket")?;
        let file =
            crate::open_regular_file_nofollow(&blobs.join(&self.path), "snapshot archive file")
                .map_err(|_| invalid_stub())?;
        let length = file.metadata().map_err(|_| invalid_stub())?.len();
        if length >= self.size {
            return Ok(None);
        }
        if length > MAX_STUB_BYTES as u64 {
            return Err(invalid_stub());
        }

        let mut bytes = Vec::with_capacity(length as usize);
        file.take(length + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| invalid_stub())?;
        if bytes.len() as u64 != length {
            return Err(invalid_stub());
        }
        let stub = ArchiveStub::decode(&bytes)
            .map_err(|_| invalid_stub())?
            .ok_or_else(invalid_stub)?;
        Ok(Some(stub))
    }

    fn pinned_version<'a>(&self, stub: &'a ArchiveStub) -> Result<&'a str, String> {
        let receipt = ArchiveState::decode(self.receipt.as_deref().ok_or_else(invalid_stub)?)
            .map_err(|_| invalid_stub())?;
        let record = &stub.record;
        if self.incarnation.as_deref() != Some(stub.incarnation.as_str())
            || record.bucket.as_str() != self.bucket
            || record.key.as_str() != self.key
            || record.version_id.as_str() != self.version
            || record.row_id != self.id
            || record.storage_path.as_str() != self.path
            || record.size_logical != self.size
            || record.internal_blake3 != self.digest
            || record.etag.as_str() != self.etag
            || record.owner_id.0 != self.owner
            || stub.placement.target != receipt.target
            || stub.placement.remote_key != receipt.remote_key
            || stub.placement.remote_version != receipt.remote_version
        {
            return Err(invalid_stub());
        }
        stub.placement
            .remote_version
            .as_deref()
            .ok_or_else(invalid_stub)
    }

    fn materialize_stub(
        &self,
        blobs: &Path,
        expected: &ArchiveStub,
        payload: &[u8],
    ) -> Result<(), String> {
        let bytes = expected
            .materialize(payload)
            .map_err(|_| "snapshot archive payload failed verification".to_owned())?;
        let path = blobs.join(&self.path);
        let parent = blobs.join(&self.bucket);
        // Recheck after the network await, before touching the private snapshot directory.
        self.require_same_stub(blobs, expected)?;
        let staged = parent.join(format!(
            ".cairn-archive-{}.tmp",
            uuid::Uuid::new_v4().simple()
        ));
        let output = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&staged)
            .map_err(|error| format!("cannot stage snapshot archive payload: {error}"))?;
        let result = (|| {
            let mut output = output;
            output.write_all(&bytes)?;
            output.sync_all()?;
            drop(output);

            // Never overwrite a full file or a different stub, and never write through a link.
            self.require_same_stub(blobs, expected)
                .map_err(std::io::Error::other)?;
            let directory = cairn_blob::open_readonly_nofollow(&parent)?;
            fs::rename(&staged, &path)?;
            directory.sync_all()?;
            Ok::<_, std::io::Error>(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(&staged);
        }
        result.map_err(|error| format!("cannot publish snapshot archive payload: {error}"))
    }

    fn require_same_stub(&self, blobs: &Path, expected: &ArchiveStub) -> Result<(), String> {
        if self.read_stub(blobs)?.as_ref() != Some(expected) {
            return Err("snapshot archive stub changed during materialization".into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_blob::hash::Hashers;
    use cairn_types::archive::RestoreState;
    use cairn_types::storage::OBJECT_METADATA_FORMAT_VERSION;
    use cairn_types::{
        BucketIncarnationId, ChecksumSet, CompressionDescriptor, ETag, ObjectKey, StorageClass,
        StoragePath, Timestamp, UserId, VersionId,
    };

    fn fixture(payload: &[u8]) -> (SnapshotRow, ArchiveStub) {
        let bucket = BucketName::parse("archive-source").unwrap();
        let mut hash = Hashers::new_for_assembly(&ChecksumSet::default(), false);
        hash.update(payload);
        let hashes = hash.finalize();
        let stub = ArchiveStub {
            incarnation: BucketIncarnationId::generate(),
            placement: ArchiveState {
                target: "archive-test".into(),
                remote_key: format!("cairn-archive/v1/{}", "a".repeat(32)),
                remote_version: Some("pinned/v+1".into()),
                restore: RestoreState::None,
            },
            record: ObjectMetadataRecord {
                format_version: OBJECT_METADATA_FORMAT_VERSION,
                staged: false,
                bucket: bucket.clone(),
                key: ObjectKey::parse("some/object").unwrap(),
                version_id: VersionId::generate(),
                row_id: "archive-row".into(),
                is_delete_marker: false,
                size_logical: payload.len() as u64,
                multipart_parts: None,
                size_physical: payload.len() as u64,
                etag: ETag::from_md5_hex("a".repeat(32)),
                content_type: "application/octet-stream".into(),
                content_encoding: None,
                cache_control: None,
                content_disposition: None,
                content_language: None,
                expires: None,
                expire_at: None,
                storage_path: StoragePath::generate(&bucket),
                compression: CompressionDescriptor::Uncompressed,
                storage_class: StorageClass::Standard,
                owner_id: UserId("archive-owner".into()),
                user_metadata: Vec::new(),
                acl: None,
                checksums: Vec::new(),
                sse_descriptor: None,
                internal_blake3: hashes.internal_blake3,
                internal_sha256: None,
                created_at: Timestamp(1),
                updated_at: Timestamp(1),
                tags: Vec::new(),
                lock_intent: Default::default(),
            },
        };
        let mut receipt = stub.placement.clone();
        receipt.restore = RestoreState::Pending { days: 1 };
        let row = SnapshotRow {
            bucket: bucket.as_str().to_owned(),
            key: stub.record.key.as_str().to_owned(),
            version: stub.record.version_id.as_str().to_owned(),
            id: stub.record.row_id.clone(),
            path: stub.record.storage_path.as_str().to_owned(),
            size: stub.record.size_logical,
            digest: stub.record.internal_blake3.clone(),
            etag: stub.record.etag.as_str().to_owned(),
            owner: stub.record.owner_id.0.clone(),
            incarnation: Some(stub.incarnation.as_str().to_owned()),
            receipt: Some(serde_json::to_string(&receipt).unwrap()),
        };
        (row, stub)
    }

    fn snapshot_index() -> Connection {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE object_versions (
                storage_path TEXT, bucket_name TEXT, size_logical INTEGER, size_physical INTEGER,
                is_delete_marker INTEGER, storage_class TEXT, cold_locator TEXT, compression TEXT,
                sse_descriptor TEXT, etag TEXT
            );
            CREATE INDEX idx_object_versions_storage_path ON object_versions (storage_path);
            CREATE TABLE storage_cleanups (
                storage_path TEXT PRIMARY KEY, bucket_name TEXT, quota_debt_id TEXT,
                quota_owner_path TEXT
            );
            CREATE TABLE multipart_parts (storage_path TEXT);
            CREATE TABLE storage_intent_paths (storage_path TEXT);
            CREATE TABLE multipart_staging_cleanups (storage_path TEXT);",
        )
        .unwrap();
        db
    }

    #[test]
    fn requires_live_identity_but_ignores_restore_progress() {
        let (mut row, mut stub) = fixture(&[2; 4096]);
        assert_eq!(row.pinned_version(&stub).unwrap(), "pinned/v+1");
        let receipt = row.receipt.take();
        assert!(row.pinned_version(&stub).is_err());
        row.receipt = receipt;
        stub.placement.remote_version = Some("other".into());
        assert!(row.pinned_version(&stub).is_err());
        stub.placement.remote_version = Some("pinned/v+1".into());
        stub.incarnation = BucketIncarnationId::generate();
        assert!(row.pinned_version(&stub).is_err());
    }

    #[test]
    fn replaces_only_the_snapshot_stub_and_preserves_the_inline_record() {
        let payload = [7; 4096];
        let (row, stub) = fixture(&payload);
        let dir = tempfile::tempdir().unwrap();
        let blobs = dir.path().join("blobs");
        let bucket = blobs.join(&row.bucket);
        fs::create_dir_all(&bucket).unwrap();
        let source = dir.path().join("source-stub");
        let copied = blobs.join(&row.path);
        let encoded = stub.encode().unwrap();
        fs::write(&source, &encoded).unwrap();
        fs::hard_link(&source, &copied).unwrap();
        assert_eq!(row.read_stub(&blobs).unwrap().as_ref(), Some(&stub));

        assert!(row.materialize_stub(&blobs, &stub, &[1; 4096]).is_err());
        assert!(row.materialize_stub(&blobs, &stub, &payload[..1]).is_err());
        assert_eq!(fs::read(&copied).unwrap(), encoded);
        assert_eq!(fs::read_dir(&bucket).unwrap().count(), 1);

        row.materialize_stub(&blobs, &stub, &payload).unwrap();

        assert_eq!(fs::read(&source).unwrap(), encoded);
        let snapshot = fs::read(&copied).unwrap();
        let (record, size) = ObjectMetadataRecord::decode_inline_file(&snapshot)
            .unwrap()
            .unwrap();
        assert_eq!(record, stub.record);
        assert_eq!(size, payload.len() as u64);
        assert_eq!(snapshot[..payload.len()], payload);
        assert!(row.read_stub(&blobs).unwrap().is_none());
        assert!(row.materialize_stub(&blobs, &stub, &payload).is_err());
        assert_eq!(fs::read(&copied).unwrap(), snapshot);
        assert_eq!(fs::read_dir(&bucket).unwrap().count(), 1);
    }

    #[test]
    fn rejects_orphan_stubs_and_damaged_markers_without_an_index() {
        let (row, stub) = fixture(&[2; 4096]);
        let db = snapshot_index();
        let dir = tempfile::tempdir().unwrap();
        let blobs = dir.path();
        fs::create_dir(blobs.join(&row.bucket)).unwrap();
        let path = blobs.join(&row.path);
        let encoded = stub.encode().unwrap();

        fs::write(&path, &encoded).unwrap();
        assert!(ensure_no_stubs(&db, blobs).unwrap_err().contains(&row.path));

        let mut broken_header = encoded.clone();
        broken_header[0] ^= 1;
        fs::write(&path, broken_header).unwrap();
        assert!(ensure_no_stubs(&db, blobs).is_err());

        fs::write(
            &path,
            &encoded[..encoded.len() - ARCHIVE_TRAILER_MAGIC.len()],
        )
        .unwrap();
        assert!(ensure_no_stubs(&db, blobs).is_err());

        fs::write(&path, &encoded).unwrap();
        // The original full object's old sidecar cannot hide the stub's shortened file.
        fs::write(path.with_extension("meta"), stub.record.encode().unwrap()).unwrap();
        assert!(ensure_no_stubs(&db, blobs).is_err());
    }

    #[test]
    fn snapshot_omits_intact_and_damaged_stubs_with_exact_deletion_debt() {
        let (row, stub) = fixture(&[2; 4096]);
        let db = snapshot_index();
        let dir = tempfile::tempdir().unwrap();
        let blobs = dir.path().join("blobs");
        fs::create_dir_all(blobs.join(&row.bucket)).unwrap();
        let source = dir.path().join("source-stub");
        let copied = blobs.join(&row.path);
        let encoded = stub.encode().unwrap();
        db.execute(
            "INSERT INTO storage_cleanups (storage_path, bucket_name) VALUES (?1, ?2)",
            rusqlite::params![row.path, row.bucket],
        )
        .unwrap();

        let header_only = &encoded[..encoded.len() - ARCHIVE_TRAILER_MAGIC.len()];
        let mut trailer_only = encoded.clone();
        trailer_only[0] ^= 1;
        for bytes in [encoded.as_slice(), header_only, trailer_only.as_slice()] {
            fs::write(&source, bytes).unwrap();
            fs::hard_link(&source, &copied).unwrap();
            assert!(ensure_no_stubs(&db, &blobs).is_err());
            discard_deleted_stubs(&db, &blobs).unwrap();
            assert!(!copied.exists());
            assert_eq!(fs::read(&source).unwrap(), bytes);
            ensure_no_stubs(&db, &blobs).unwrap();
        }
        let debts: u64 = db
            .query_row("SELECT COUNT(*) FROM storage_cleanups", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(debts, 1);
    }

    #[test]
    fn snapshot_cleanup_does_not_excuse_unrelated_debt_or_live_ownership() {
        let (row, stub) = fixture(&[2; 4096]);
        let db = snapshot_index();
        let dir = tempfile::tempdir().unwrap();
        let blobs = dir.path();
        fs::create_dir(blobs.join(&row.bucket)).unwrap();
        let path = blobs.join(&row.path);
        let encoded = stub.encode().unwrap();
        fs::write(&path, &encoded).unwrap();
        db.execute(
            "INSERT INTO storage_cleanups (storage_path, bucket_name)
             VALUES (?1 || '.meta', ?2), (?1, 'other-bucket')",
            rusqlite::params![row.path, row.bucket],
        )
        .unwrap();
        discard_deleted_stubs(&db, blobs).unwrap();
        assert_eq!(fs::read(&path).unwrap(), encoded);
        assert!(ensure_no_stubs(&db, blobs).is_err());

        db.execute(
            "UPDATE storage_cleanups SET bucket_name=?2 WHERE storage_path=?1",
            rusqlite::params![row.path, row.bucket],
        )
        .unwrap();
        db.execute(
            "INSERT INTO object_versions (storage_path, bucket_name) VALUES (?1, ?2)",
            rusqlite::params![row.path, row.bucket],
        )
        .unwrap();
        discard_deleted_stubs(&db, blobs).unwrap();
        assert_eq!(fs::read(&path).unwrap(), encoded);

        db.execute("DELETE FROM object_versions", []).unwrap();
        db.execute(
            "INSERT INTO storage_intent_paths (storage_path) VALUES (?1)",
            [&row.path],
        )
        .unwrap();
        discard_deleted_stubs(&db, blobs).unwrap();
        assert_eq!(fs::read(&path).unwrap(), encoded);
        assert!(ensure_no_stubs(&db, blobs).is_err());
    }

    #[test]
    fn archive_marker_collisions_require_an_exact_live_raw_multipart_row() {
        let (row, stub) = fixture(&[2; 4096]);
        let db = snapshot_index();
        let dir = tempfile::tempdir().unwrap();
        let blobs = dir.path();
        fs::create_dir(blobs.join(&row.bucket)).unwrap();
        let path = blobs.join(&row.path);

        for payload in [
            b"CRNA".to_vec(),
            [ARCHIVE_HEADER_MAGIC.as_slice(), b"raw client bytes"].concat(),
            stub.encode().unwrap(),
        ] {
            fs::write(&path, &payload).unwrap();
            assert!(ensure_no_stubs(&db, blobs).is_err());

            db.execute(
                r#"INSERT INTO object_versions VALUES
                   (?1, ?2, ?3 + 1, ?3 + 1, 0, 'standard', NULL, '"Uncompressed"', NULL, ?4)"#,
                rusqlite::params![
                    row.path,
                    row.bucket,
                    payload.len(),
                    ETag::multipart("0".repeat(32), 1).as_str()
                ],
            )
            .unwrap();
            assert!(ensure_no_stubs(&db, blobs).is_err(), "wrong file length");

            db.execute(
                "UPDATE object_versions SET size_logical = ?1, size_physical = ?1",
                [payload.len()],
            )
            .unwrap();
            ensure_no_stubs(&db, blobs).unwrap();

            db.execute("UPDATE object_versions SET storage_class = 'cold_tier'", [])
                .unwrap();
            assert!(ensure_no_stubs(&db, blobs).is_err(), "cold version");
            db.execute("DELETE FROM object_versions", []).unwrap();
        }
    }

    #[test]
    fn archive_markers_inside_local_payload_formats_are_not_stubs() {
        let (_, stub) = fixture(&[3; 4096]);
        let db = snapshot_index();
        let payload = stub.encode().unwrap();
        let (row, client_object) = fixture(&payload);
        let dir = tempfile::tempdir().unwrap();
        let blobs = dir.path();
        fs::create_dir(blobs.join(&row.bucket)).unwrap();
        let path = blobs.join(&row.path);

        let mut inline = payload.clone();
        inline.extend(
            client_object
                .record
                .encode_inline_trailer(row.size)
                .unwrap(),
        );
        fs::write(&path, inline).unwrap();
        ensure_no_stubs(&db, blobs).unwrap();

        let mut multipart = client_object.record;
        multipart.multipart_parts = Some(vec![cairn_types::object::MultipartPartRecord {
            part_number: 1,
            size: row.size,
        }]);
        fs::write(path.with_extension("meta"), multipart.encode().unwrap()).unwrap();
        fs::write(&path, &payload).unwrap();
        ensure_no_stubs(&db, blobs).unwrap();

        let staging = blobs.join(".staging/multipart");
        fs::create_dir_all(&staging).unwrap();
        fs::write(staging.join("00001"), ARCHIVE_TRAILER_MAGIC).unwrap();
        ensure_no_stubs(&db, blobs).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn rejects_symlinked_stubs_and_bucket_paths() {
        use std::os::unix::fs::symlink;

        let (mut row, stub) = fixture(&[9; 4096]);
        let db = snapshot_index();
        let dir = tempfile::tempdir().unwrap();
        let blobs = dir.path().join("blobs");
        fs::create_dir(&blobs).unwrap();
        let external = dir.path().join("external");
        fs::create_dir(&external).unwrap();
        let target = external.join(Path::new(&row.path).file_name().unwrap());
        fs::write(&target, stub.encode().unwrap()).unwrap();

        let bucket = blobs.join(&row.bucket);
        symlink(&external, &bucket).unwrap();
        assert!(row.read_stub(&blobs).is_err());
        assert!(ensure_no_stubs(&db, &blobs).is_err());
        fs::remove_file(&bucket).unwrap();
        fs::create_dir(&bucket).unwrap();
        symlink(&target, blobs.join(&row.path)).unwrap();
        assert!(row.read_stub(&blobs).is_err());
        assert!(ensure_no_stubs(&db, &blobs).is_err());
        row.path = format!("{}/../external/{}", row.bucket, "a".repeat(32));
        assert!(row.read_stub(&blobs).is_err());
    }
}
