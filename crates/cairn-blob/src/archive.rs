//! Atomic exchanges between a verified archive stub and its local plaintext payload.

use crate::{LocalBlobStore, io_err, namespace};
use bytes::Bytes;
use cairn_types::archive::{ArchiveState, ArchiveStub, MAX_ARCHIVE_BYTES, MAX_STUB_BYTES};
use cairn_types::storage::{
    INLINE_TRAILER_FIXED, OBJECT_METADATA_MAX_BYTES, ObjectMetadataRecord, io::StorageIoLease,
    validate_storage_path,
};
use cairn_types::{
    BlobError, Bucket, CompressionDescriptor, MetaError, ObjectVersionRow, StoragePath,
};
use std::fs::File;
use std::io::{Read, Write};
use std::path::Path;

const MAX_INLINE_SUFFIX: u64 = (OBJECT_METADATA_MAX_BYTES + INLINE_TRAILER_FIXED) as u64;

/// Rebuild the original CRNI file from a validated archive record and its verified payload.
pub trait ArchiveMaterialize {
    /// Reject a payload unless its complete contents match the exact archived version.
    ///
    /// # Errors
    /// Returns an integrity error for an invalid stub, length or digest.
    fn materialize(&self, payload: &[u8]) -> Result<Vec<u8>, MetaError>;
}

impl ArchiveMaterialize for ArchiveStub {
    fn materialize(&self, payload: &[u8]) -> Result<Vec<u8>, MetaError> {
        self.validate()?;
        verify_payload(self, payload)?;
        let trailer = self
            .record
            .encode_inline_trailer(self.record.size_logical)?;
        let mut full = Vec::with_capacity(payload.len() + trailer.len());
        full.extend_from_slice(payload);
        full.extend(trailer);
        Ok(full)
    }
}

fn verify_payload(stub: &ArchiveStub, payload: &[u8]) -> Result<(), MetaError> {
    if payload.len() as u64 != stub.record.size_logical
        || stub.record.internal_blake3.as_deref() != Some(blake3::hash(payload).to_hex().as_str())
    {
        return Err(MetaError::Integrity);
    }
    Ok(())
}

fn corrupt(message: &str) -> BlobError {
    BlobError::Corruption(message.into())
}

fn archive_path<'a>(
    bucket: &Bucket,
    row: &'a ObjectVersionRow,
) -> Result<(&'a StoragePath, &'a str), BlobError> {
    if row.bucket != bucket.name
        || !bucket.incarnation_id.is_well_formed()
        || row.version_id.is_null()
        || row.is_delete_marker
        || row.expire_at.is_some()
        || row.size_logical == 0
        || row.size_logical > MAX_ARCHIVE_BYTES
        || row.size_logical != row.size_physical
        || row.compression != CompressionDescriptor::Uncompressed
        || row.sse_descriptor.is_some()
        || row.multipart_parts.is_some()
        || row.internal_blake3.is_none()
        || row.internal_sha256.is_some()
        || !ArchiveState::from_row(row)
            .map_err(|_| corrupt("invalid archive receipt"))?
            .is_some_and(|placement| placement.remote_version.is_some())
    {
        return Err(corrupt("row is not an eligible, verified archive version"));
    }
    let path = row
        .storage_path
        .as_ref()
        .ok_or_else(|| corrupt("archive version has no storage path"))?;
    validate_storage_path(&bucket.name, path)
        .map_err(|_| corrupt("invalid archive storage path"))?;
    let Some((parent, name)) = path.as_str().split_once('/') else {
        return Err(corrupt("archive storage path is not an opaque object path"));
    };
    if parent != bucket.name.as_str() || name.len() != 32 || name.contains('/') {
        return Err(corrupt("archive storage path is not an opaque object path"));
    }
    Ok((path, name))
}

/// Called only when the observed file is shorter than the logical payload. Such a file must be
/// the exact version's compact stub; an ordinary object cannot be accepted as a short read.
pub(super) fn read_stub(
    file: &mut File,
    len: u64,
    bucket: &Bucket,
    row: &ObjectVersionRow,
) -> Result<ArchiveStub, BlobError> {
    archive_path(bucket, row)?;
    if len >= row.size_logical || len > MAX_STUB_BYTES as u64 {
        return Err(corrupt("invalid archive stub size"));
    }
    let bytes = read_exact_file(file, len)?;
    let stub = ArchiveStub::decode(&bytes)
        .map_err(|_| corrupt("invalid archive stub"))?
        .filter(|stub| stub.matches(bucket, row))
        .ok_or_else(|| corrupt("archive stub does not match the exact version"))?;
    Ok(stub)
}

fn read_exact_file(file: &mut File, len: u64) -> Result<Vec<u8>, BlobError> {
    // Callers validate length against the archive limit before allocating.
    let mut bytes =
        vec![0; usize::try_from(len).map_err(|_| corrupt("archive file is too large"))?];
    file.read_exact(&mut bytes).map_err(io_err)?;
    if file.read(&mut [0]).map_err(io_err)? != 0 {
        return Err(corrupt("archive file length changed during read"));
    }
    Ok(bytes)
}

fn validate_inline_size(len: u64, row: &ObjectVersionRow) -> Result<(), BlobError> {
    if len <= row.size_logical + INLINE_TRAILER_FIXED as u64
        || len > row.size_logical + MAX_INLINE_SUFFIX
    {
        return Err(corrupt("invalid archived inline object size"));
    }
    Ok(())
}

impl LocalBlobStore {
    /// Replace an exact archived version's local payload with its stub, or materialize that stub.
    ///
    /// The caller supplies the verified receipt and coordinates restore/expiry state changes for
    /// this version. The original inode remains immutable, including for readers that opened it
    /// before the exchange. A matching existing state returns `false` after validation and sync.
    ///
    /// # Errors
    /// Returns an error if validation, exclusive ownership, replacement or a barrier fails.
    pub async fn exchange_archive(
        &self,
        bucket: &Bucket,
        row: &ObjectVersionRow,
        payload: Option<Bytes>,
        lease: StorageIoLease,
    ) -> Result<bool, BlobError> {
        let operation = lease.try_child()?;
        let permit = self
            .write_permits
            .clone()
            .acquire_owned()
            .await
            .map_err(|error| BlobError::Io(error.to_string()))?;
        let (root, bucket, row) = (self.data_root.clone(), bucket.clone(), row.clone());
        tokio::task::spawn_blocking(move || {
            let (_operation, _permit) = (operation, permit);
            exchange(&root, &bucket, &row, payload.as_deref(), |_| Ok(()))
        })
        .await
        .map_err(|error| BlobError::Io(error.to_string()))?
    }

    /// Determine whether a verified version's data file is an archive stub.
    ///
    /// An inline payload takes only an anchored open and size check. A shorter file is read and
    /// validated as the exact version's stub.
    ///
    /// # Errors
    /// Returns an error for invalid metadata, missing files or an invalid short file.
    pub async fn archive_is_stub(
        &self,
        bucket: &Bucket,
        row: &ObjectVersionRow,
        lease: StorageIoLease,
    ) -> Result<bool, BlobError> {
        let operation = lease.try_child()?;
        let (root, bucket, row) = (self.data_root.clone(), bucket.clone(), row.clone());
        tokio::task::spawn_blocking(move || {
            let _operation = operation;
            let (path, _) = archive_path(&bucket, &row)?;
            let mut file = namespace::read_file(&root, path).map_err(io_err)?;
            let stat = rustix::fs::fstat(&file).map_err(|error| io_err(error.into()))?;
            if stat.st_nlink != 1 {
                return Err(corrupt("archive file has multiple links"));
            }
            let len =
                u64::try_from(stat.st_size).map_err(|_| corrupt("invalid archive file size"))?;
            if len >= row.size_logical {
                validate_inline_size(len, &row)?;
                return Ok(false);
            }
            read_stub(&mut file, len, &bucket, &row)?;
            Ok(true)
        })
        .await
        .map_err(|error| BlobError::Io(error.to_string()))?
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Barrier {
    FileSynced,
    Renamed,
    DestinationSynced,
    StagingSynced,
}

fn exchange(
    root: &Path,
    bucket: &Bucket,
    row: &ObjectVersionRow,
    payload: Option<&[u8]>,
    mut checkpoint: impl FnMut(Barrier) -> Result<(), BlobError>,
) -> Result<bool, BlobError> {
    let (path, name) = archive_path(bucket, row)?;
    let (object, staging) =
        namespace::archive_paths(root, path, &format!("{name}.archive.tmp")).map_err(io_err)?;
    let mut old = object.open_regular().map_err(io_err)?;
    crate::try_lock_exclusive(&old).map_err(io_err)?;
    object.require_link(&old).map_err(io_err)?;
    let len = old.metadata().map_err(io_err)?.len();
    let replacement = if len < row.size_logical {
        let stub = read_stub(&mut old, len, bucket, row)?;
        payload
            .map(|payload| {
                stub.materialize(payload)
                    .map_err(|_| corrupt("restored payload does not match the archive stub"))
            })
            .transpose()?
    } else {
        validate_inline_size(len, row)?;
        let full = read_exact_file(&mut old, len)?;
        let (current_payload, suffix) = full.split_at(row.size_logical as usize);
        let (record, _) = ObjectMetadataRecord::decode_inline_suffix(suffix)
            .map_err(|_| corrupt("invalid archived inline metadata"))?
            .filter(|(_, payload_len)| *payload_len == row.size_logical)
            .ok_or_else(|| corrupt("missing exact archived inline metadata"))?;
        let stub = ArchiveStub::new(bucket, row, record)
            .map_err(|_| corrupt("inline metadata does not match the exact archive version"))?;
        verify_payload(&stub, current_payload)
            .map_err(|_| corrupt("local payload does not match the archive digest"))?;
        match payload {
            None => Some(stub.encode().map_err(|_| corrupt("invalid archive stub"))?),
            Some(payload) if payload == current_payload => None,
            Some(_) => return Err(corrupt("restored payload does not match the local version")),
        }
    };

    // Only one bounded alias per object. A failed or interrupted attempt can leave it here,
    // where retry and the full orphan scan can both reclaim it under its inode lock.
    staging.clear_archive_scratch().map_err(io_err)?;
    let new = if let Some(bytes) = replacement {
        let mut new = staging.create_new().map_err(io_err)?;
        new.write_all(&bytes).map_err(io_err)?;
        new.sync_data().map_err(io_err)?;
        checkpoint(Barrier::FileSynced)?;
        fail::fail_point!("archive_before_replace");
        staging.require_link(&new).map_err(io_err)?;
        object.require_link(&old).map_err(io_err)?;
        staging.replace_to(&object).map_err(io_err)?;
        checkpoint(Barrier::Renamed)?;
        fail::fail_point!("archive_after_replace");
        Some(new)
    } else {
        None
    };
    // Always finish the directory barriers, also for an identical-state retry after an
    // ambiguous rename or sync. Both inodes remain locked until these barriers finish.
    object.parent.sync_all().map_err(io_err)?;
    checkpoint(Barrier::DestinationSynced)?;
    staging.parent.sync_all().map_err(io_err)?;
    checkpoint(Barrier::StagingSynced)?;
    Ok(new.is_some())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_types::archive::RestoreState;
    use cairn_types::authz::OwnershipMode;
    use cairn_types::blob::ReconcileOpts;
    use cairn_types::bucket::VersioningState;
    use cairn_types::storage::{StorageToken, io::StorageIoWatch};
    use cairn_types::testing::{SetReconcileOracle, fixture_storage_io};
    use cairn_types::{
        BlobStore, BucketIncarnationId, BucketName, ETag, ObjectKey, StorageClass, Timestamp,
        UserId, VersionId,
    };
    use futures_util::FutureExt;
    use std::fs;
    use std::sync::Arc;

    struct Fixture {
        root: tempfile::TempDir,
        blob: LocalBlobStore,
        bucket: Bucket,
        row: ObjectVersionRow,
        payload: Bytes,
        full: Vec<u8>,
    }

    impl Fixture {
        async fn new() -> Self {
            let root = tempfile::tempdir().unwrap();
            let blob = LocalBlobStore::open(root.path(), fixture_storage_io())
                .await
                .unwrap();
            let now = Timestamp(1);
            let bucket = Bucket::new(
                BucketName::parse("archive-bucket").unwrap(),
                UserId("owner".into()),
                now,
                VersioningState::Enabled,
                OwnershipMode::BucketOwnerEnforced,
                "us-east-1",
                None,
            );
            let id = StorageToken::generate().as_str().to_owned();
            let path = StoragePath::from_string(format!("{}/{id}", bucket.name));
            let payload = Bytes::from(vec![b'x'; 128 * 1024]);
            let mut row = ObjectVersionRow {
                id,
                bucket: bucket.name.clone(),
                key: ObjectKey::parse("archive-me").unwrap(),
                version_id: VersionId::generate(),
                is_latest: true,
                is_delete_marker: false,
                size_logical: payload.len() as u64,
                size_physical: payload.len() as u64,
                etag: ETag::from_string("etag".into()),
                content_type: "application/octet-stream".into(),
                content_encoding: None,
                cache_control: None,
                content_disposition: None,
                content_language: None,
                expires: None,
                expire_at: None,
                storage_path: Some(path.clone()),
                compression: CompressionDescriptor::Uncompressed,
                storage_class: StorageClass::Standard,
                cold_locator: None,
                owner_id: bucket.owner_id.clone(),
                user_metadata: vec![],
                acl: None,
                checksums: vec![],
                sse_descriptor: None,
                internal_blake3: Some(blake3::hash(&payload).to_hex().to_string()),
                internal_sha256: None,
                replication_status: None,
                replicated_at: None,
                multipart_parts: None,
                created_at: now,
                updated_at: now,
            };
            let record =
                ObjectMetadataRecord::from_existing(&row, vec![], Default::default()).unwrap();
            let mut full = payload.to_vec();
            full.extend(record.encode_inline_trailer(row.size_logical).unwrap());
            let path = root.path().join(path.as_str());
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(&path, &full).unwrap();
            row.storage_class = StorageClass::ColdTier;
            row.cold_locator = Some(
                ArchiveState {
                    target: "target".into(),
                    remote_key: format!("cairn-archive/v1/{}", row.id),
                    remote_version: Some("exact-version".into()),
                    restore: RestoreState::None,
                }
                .encode()
                .unwrap(),
            );
            Self {
                root,
                blob,
                bucket,
                row,
                payload,
                full,
            }
        }

        fn path(&self) -> std::path::PathBuf {
            self.root
                .path()
                .join(self.row.storage_path.as_ref().unwrap().as_str())
        }

        fn scratch(&self) -> std::path::PathBuf {
            self.root
                .path()
                .join(format!(".staging/{}.archive.tmp", self.row.id))
        }

        async fn exchange(&self, payload: Option<Bytes>) -> Result<bool, BlobError> {
            self.blob
                .exchange_archive(&self.bucket, &self.row, payload, fixture_storage_io())
                .await
        }

        async fn is_stub(&self) -> Result<bool, BlobError> {
            self.blob
                .archive_is_stub(&self.bucket, &self.row, fixture_storage_io())
                .await
        }
    }

    #[tokio::test]
    async fn archive_round_trips_and_old_readers_keep_their_immutable_inode() {
        let fixture = Fixture::new().await;
        let mut old = File::open(fixture.path()).unwrap();
        assert!(!fixture.is_stub().await.unwrap());
        assert!(fixture.exchange(None).await.unwrap());
        assert!(fixture.is_stub().await.unwrap());
        assert!(!fixture.exchange(None).await.unwrap());

        let stub_bytes = fs::read(fixture.path()).unwrap();
        let mut stub_file = File::open(fixture.path()).unwrap();
        let mut from_old = Vec::new();
        old.read_to_end(&mut from_old).unwrap();
        assert_eq!(from_old, fixture.full);
        assert!(stub_bytes.len() < fixture.payload.len());
        assert!(
            fixture
                .exchange(Some(fixture.payload.clone()))
                .await
                .unwrap()
        );
        assert!(!fixture.is_stub().await.unwrap());
        assert!(
            !fixture
                .exchange(Some(fixture.payload.clone()))
                .await
                .unwrap()
        );
        assert_eq!(fs::read(fixture.path()).unwrap(), fixture.full);
        let mut from_old_stub = Vec::new();
        stub_file.read_to_end(&mut from_old_stub).unwrap();
        assert_eq!(from_old_stub, stub_bytes);
        assert!(!fixture.scratch().exists());
    }

    #[tokio::test]
    async fn archive_rejects_bad_payloads_and_wrong_identity_without_replacing_the_file() {
        let fixture = Fixture::new().await;
        let mut broken = fixture.full.clone();
        broken[0] ^= 1;
        fs::write(fixture.path(), &broken).unwrap();
        assert!(matches!(
            fixture.exchange(None).await,
            Err(BlobError::Corruption(_))
        ));
        assert_eq!(fs::read(fixture.path()).unwrap(), broken);
        fs::write(fixture.path(), &fixture.full).unwrap();

        let mut changed = fixture.row.clone();
        changed.id = StorageToken::generate().as_str().to_owned();
        assert!(
            fixture
                .blob
                .exchange_archive(&fixture.bucket, &changed, None, fixture_storage_io())
                .await
                .is_err()
        );
        assert_eq!(fs::read(fixture.path()).unwrap(), fixture.full);

        assert!(fixture.exchange(None).await.unwrap());
        let stub = fs::read(fixture.path()).unwrap();
        let mut other_bucket = fixture.bucket.clone();
        other_bucket.incarnation_id = BucketIncarnationId::generate();
        assert!(
            fixture
                .blob
                .archive_is_stub(&other_bucket, &fixture.row, fixture_storage_io())
                .await
                .is_err()
        );
        for payload in [
            Bytes::from_static(b"short"),
            Bytes::from(vec![b'z'; fixture.payload.len()]),
        ] {
            assert!(matches!(
                fixture.exchange(Some(payload)).await,
                Err(BlobError::Corruption(_))
            ));
            assert_eq!(fs::read(fixture.path()).unwrap(), stub);
        }
        let mut broken_stub = stub;
        broken_stub[0] ^= 1;
        fs::write(fixture.path(), &broken_stub).unwrap();
        assert!(matches!(
            fixture.is_stub().await,
            Err(BlobError::Corruption(_))
        ));
        assert!(
            fixture
                .exchange(Some(fixture.payload.clone()))
                .await
                .is_err()
        );
        assert_eq!(fs::read(fixture.path()).unwrap(), broken_stub);
        assert!(!fixture.scratch().exists());
    }

    #[tokio::test]
    async fn archive_checks_the_exclusive_lock_and_rechecks_the_name_before_exchange() {
        let fixture = Fixture::new().await;
        let old = File::open(fixture.path()).unwrap();
        crate::try_lock_exclusive(&old).unwrap();
        assert!(fixture.exchange(None).await.is_err());
        assert_eq!(fs::read(fixture.path()).unwrap(), fixture.full);
        drop(old);

        let other = fixture.root.path().join("other-inode");
        fs::write(&other, b"unexpected generation").unwrap();
        let result = exchange(
            fixture.root.path(),
            &fixture.bucket,
            &fixture.row,
            None,
            |step| {
                assert_eq!(step, Barrier::FileSynced);
                fs::rename(&other, fixture.path()).unwrap();
                Ok(())
            },
        );
        assert!(result.is_err());
        assert_eq!(fs::read(fixture.path()).unwrap(), b"unexpected generation");
        assert!(fixture.scratch().exists());
    }

    #[tokio::test]
    async fn archive_retries_interrupted_barriers_without_replacing_twice() {
        for restore in [false, true] {
            retry_interrupted_exchange(restore).await;
        }
    }

    async fn retry_interrupted_exchange(restore: bool) {
        use std::os::unix::fs::MetadataExt;

        let order = [
            Barrier::FileSynced,
            Barrier::Renamed,
            Barrier::DestinationSynced,
            Barrier::StagingSynced,
        ];
        for (index, interrupted) in order.into_iter().enumerate() {
            let fixture = Fixture::new().await;
            if restore {
                assert!(fixture.exchange(None).await.unwrap());
            }
            let original = fs::read(fixture.path()).unwrap();
            let payload = restore.then_some(fixture.payload.as_ref());
            let mut observed = Vec::new();
            let result = exchange(
                fixture.root.path(),
                &fixture.bucket,
                &fixture.row,
                payload,
                |step| {
                    observed.push(step);
                    if step == Barrier::FileSynced {
                        assert_eq!(fs::read(fixture.path()).unwrap(), original);
                        let staged = fs::read(fixture.scratch()).unwrap();
                        if restore {
                            assert_eq!(staged, fixture.full);
                        } else {
                            assert!(ArchiveStub::decode(&staged).unwrap().is_some());
                        }
                        if index == 0 {
                            eprintln!(
                                "restore={restore} before rename: source={} staged={} allocated bytes",
                                fs::metadata(fixture.path()).unwrap().blocks() * 512,
                                fs::metadata(fixture.scratch()).unwrap().blocks() * 512,
                            );
                        }
                    } else {
                        assert!(!fixture.scratch().exists());
                    }
                    if step == interrupted {
                        return Err(BlobError::Io("interrupted barrier".into()));
                    }
                    Ok(())
                },
            );
            assert!(result.is_err());
            assert_eq!(observed, order[..=index]);
            assert_eq!(fixture.is_stub().await.unwrap(), restore != (index > 0));
            let mut retry = Vec::new();
            let replaced = exchange(
                fixture.root.path(),
                &fixture.bucket,
                &fixture.row,
                payload,
                |step| {
                    retry.push(step);
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(replaced, index == 0);
            assert_eq!(retry, if index == 0 { &order[..] } else { &order[2..] });
            assert_eq!(fixture.is_stub().await.unwrap(), !restore);
            if restore {
                assert_eq!(fs::read(fixture.path()).unwrap(), fixture.full);
            }
            assert!(!fixture.scratch().exists());
        }
    }

    #[tokio::test]
    async fn archive_full_scan_reclaims_only_the_interrupted_staging_name() {
        let fixture = Fixture::new().await;
        let result = exchange(
            fixture.root.path(),
            &fixture.bucket,
            &fixture.row,
            None,
            |step| {
                assert_eq!(step, Barrier::FileSynced);
                Err(BlobError::Io("interrupted before rename".into()))
            },
        );
        assert!(result.is_err());
        let oracle = SetReconcileOracle {
            live_paths: [fixture
                .row
                .storage_path
                .as_ref()
                .unwrap()
                .as_str()
                .to_owned()]
            .into(),
            ..Default::default()
        };
        let opts = ReconcileOpts {
            staging_safety_margin_secs: 0,
            ..Default::default()
        };
        let report = fixture
            .blob
            .reconcile(&oracle, opts, fixture_storage_io())
            .await
            .unwrap();
        assert_eq!(report.errors, 0);
        assert_eq!(report.staging_cleaned, 1);
        assert!(!fixture.scratch().exists());
        assert_eq!(fs::read(fixture.path()).unwrap(), fixture.full);
    }

    #[test]
    fn archive_cancelled_await_retains_the_queued_exchange_lease() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let fixture = Fixture::new().await;
            let (started, ready) = tokio::sync::oneshot::channel();
            let (release, wait) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                wait.recv().unwrap();
            });
            ready.await.unwrap();
            let (mut watch, lease) = StorageIoWatch::new(
                StorageToken::generate(),
                StorageToken::generate(),
                Arc::new(()),
            );
            assert!(
                fixture
                    .blob
                    .exchange_archive(&fixture.bucket, &fixture.row, None, lease)
                    .now_or_never()
                    .is_none()
            );
            watch.cancel();
            assert!(watch.quiescent().now_or_never().is_none());
            release.send(()).unwrap();
            blocker.await.unwrap();
            watch.quiescent().await;
            assert!(fixture.is_stub().await.unwrap());
        });
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn archive_baseline_accepts_only_the_exact_stub() {
        use cairn_types::storage_baseline::StorageAuthority;
        use std::collections::BTreeMap;

        let fixture = Fixture::new().await;
        assert!(fixture.exchange(None).await.unwrap());
        let root = File::open(fixture.root.path()).unwrap();
        let buckets = BTreeMap::from([(fixture.bucket.name.clone(), fixture.bucket.clone())]);
        let mut row = fixture.row.clone();
        let verify = |row: &ObjectVersionRow| {
            crate::baseline::verify_authority(
                &root,
                &StorageAuthority::Object(Box::new(row.clone())),
                &buckets,
            )
        };
        assert!(verify(&row).unwrap());
        row.storage_class = StorageClass::Standard;
        row.cold_locator = None;
        assert!(verify(&row).is_err());
        row = fixture.row.clone();
        row.version_id = VersionId::generate();
        assert!(verify(&row).is_err());
    }
}
