//! Gate tests for the lifecycle scanner and the configuration parser. Every test is
//! deterministic: it drives the in-memory [`InMemoryMetadataStore`] / [`InMemoryBlobStore`]
//! doubles with a [`TestClock`] so all age and date math is reproducible.

use crate::{
    Action, BucketLifecycle, Expiration, Filter, LifecycleRule, LifecycleScanner, Transition,
    earliest_expiration, parse_lifecycle, transition_due,
};
use cairn_types::storage::{
    StorageToken, StorageWriteTarget, object_data_path_for_metadata, object_metadata_path,
};
use cairn_types::testing::{FixtureMetadataStore, PublicationFixture};
use cairn_types::testing::{InMemoryBlobStore, InMemoryMetadataStore, TestClock};
use cairn_types::{
    BlobStore, Bucket, BucketName, CompressionDescriptor, GovernanceBypass, ListQuery,
    MetadataStore, MultipartSession, MultipartStatus, Mutation, ObjectKey, ObjectVersionRow,
    OwnershipMode, PartRecord, ReplicationStatus, StorageClass, StoragePath, Timestamp, UploadId,
    UserId, VersionId, VersioningState,
};

// --------------------------------------------------------------------------------------------
// Fixtures
// --------------------------------------------------------------------------------------------

const DAY: i64 = 86_400;

async fn drain_cleanup(
    fixture: &PublicationFixture,
    meta: &dyn MetadataStore,
    blob: &dyn BlobStore,
) -> Vec<cairn_types::StoragePath> {
    use cairn_types::storage::{StorageMutation, io::StorageIoWatch};
    use cairn_types::{MutationOutcome, Timestamp};
    let mut removed = Vec::new();
    loop {
        let MutationOutcome::StorageCleanupBatch(batch) = meta
            .submit(Mutation::ClaimStorageCleanup {
                generation: fixture.generation().clone(),
                limit: 256,
                now: Timestamp(1),
                lease_secs: 60,
            })
            .await
            .unwrap()
        else {
            panic!("exact cleanup batch expected")
        };
        if batch.is_empty() {
            return removed;
        }
        for cleanup in batch {
            let (_, lease) = StorageIoWatch::new(
                cleanup.id.clone(),
                cleanup.generation.clone(),
                std::sync::Arc::new(()),
            );
            blob.cleanup_storage(&cleanup, lease).await.unwrap();
            removed.push(cleanup.path.clone());
            assert!(matches!(
                meta.submit(Mutation::Storage {
                    bucket: cleanup.bucket.clone(),
                    operation: StorageMutation::FinishCleanup {
                        cleanup,
                        now: Timestamp(1)
                    },
                })
                .await
                .unwrap(),
                MutationOutcome::StorageUpdated { applied: true }
            ));
        }
    }
}

/// Count exact object *data* cleanup debt under `prefix`, proving each retired data path carries
/// its protocol-3 metadata sidecar in the same batch. A "two blobs reclaimed" assertion must not
/// silently count a sidecar as a second object (or accept a half-retired pair).
fn object_data_paths<'a>(removed: &'a [StoragePath], prefix: &str) -> Vec<&'a StoragePath> {
    let mut data = Vec::new();
    let mut metadata = Vec::new();
    for path in removed
        .iter()
        .filter(|path| path.as_str().starts_with(prefix))
    {
        if object_data_path_for_metadata(path).is_some() {
            metadata.push(path);
        } else {
            data.push(path);
        }
    }
    for path in &data {
        let sidecar = object_metadata_path(path).expect("object data path");
        assert!(
            metadata.contains(&&sidecar),
            "sidecar cleanup debt missing for {}",
            path.as_str()
        );
    }
    for sidecar in &metadata {
        let data_path = object_data_path_for_metadata(sidecar).expect("sidecar path");
        assert!(
            data.contains(&&data_path),
            "sidecar cleanup debt lacks its data path: {}",
            sidecar.as_str()
        );
    }
    data
}

fn owner() -> UserId {
    UserId("owner-1".to_owned())
}

fn bucket_name() -> BucketName {
    BucketName::parse("test-bucket").unwrap()
}

async fn make_bucket(meta: &InMemoryMetadataStore, versioning: VersioningState) {
    let bucket = Bucket {
        name: bucket_name(),
        owner_id: owner(),
        created_at: Timestamp::from_secs(0),
        incarnation_id: cairn_types::BucketIncarnationId::generate(),
        versioning,
        ownership_mode: OwnershipMode::BucketOwnerEnforced,
        region: "us-east-1".to_owned(),
        compression: None,
    };
    meta.submit(Mutation::CreateBucket(Box::new(bucket)))
        .await
        .unwrap();
}

async fn make_object_lock_bucket(meta: &InMemoryMetadataStore) {
    let bucket = Bucket {
        name: bucket_name(),
        owner_id: owner(),
        created_at: Timestamp::from_secs(0),
        incarnation_id: cairn_types::BucketIncarnationId::generate(),
        versioning: VersioningState::Enabled,
        ownership_mode: OwnershipMode::BucketOwnerEnforced,
        region: "us-east-1".to_owned(),
        compression: None,
    };
    meta.submit(Mutation::CreateObjectLockBucket(Box::new(bucket)))
        .await
        .unwrap();
}

/// Stage a blob through the blob store and upsert a version row referencing it, so the object
/// is fully realized (metadata + bytes) exactly as the put path would leave it.
async fn put_object(
    fixture: &PublicationFixture,
    meta: &InMemoryMetadataStore,
    blob: &InMemoryBlobStore,
    key: &str,
    body: &[u8],
    created_secs: i64,
    version_id: VersionId,
) -> StoragePath {
    put_object_with_ttl(
        fixture,
        meta,
        blob,
        key,
        body,
        created_secs,
        version_id,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn put_object_with_ttl(
    fixture: &PublicationFixture,
    meta: &InMemoryMetadataStore,
    blob: &InMemoryBlobStore,
    key: &str,
    body: &[u8],
    created_secs: i64,
    version_id: VersionId,
    expire_at: Option<Timestamp>,
) -> StoragePath {
    let ts = Timestamp::from_secs(created_secs);
    let row_id = StorageToken::generate().as_str().to_owned();
    let planned = blob
        .plan_write(
            bucket_name(),
            fixture.generation().clone(),
            StorageWriteTarget::Object {
                key: ObjectKey::parse(key).unwrap(),
                version_id: version_id.clone(),
                row_id: row_id.clone(),
            },
        )
        .unwrap();
    let (plan, permit) = fixture.admit_object(meta, planned, ts).await.unwrap();
    let stream = once_body(body.to_vec());
    let staged = blob
        .stage(
            permit.into(),
            stream,
            cairn_types::StageOptions {
                compression: None,
                extra_checksums: cairn_types::ChecksumSet::none(),
                size_ceiling: 1 << 30,
                content_type: "application/octet-stream".to_owned(),
                encryption: None,
                content_length: None,
                metadata_seed: None,
            },
        )
        .await
        .unwrap();
    let row = ObjectVersionRow {
        // A sentinel version id can be reused by an unversioned overwrite; the metadata-row id
        // remains replacement-specific, as it is in the production PUT path.
        id: row_id,
        bucket: bucket_name(),
        key: ObjectKey::parse(key).unwrap(),
        version_id,
        is_latest: true,
        is_delete_marker: false,
        size_logical: staged.size_logical,
        size_physical: staged.size_physical,
        etag: staged.etag.clone(),
        content_type: "application/octet-stream".to_owned(),
        content_encoding: None,
        cache_control: None,
        content_disposition: None,
        content_language: None,
        expires: None,
        expire_at,
        storage_path: Some(staged.storage_path.clone()),
        compression: CompressionDescriptor::Uncompressed,
        storage_class: StorageClass::Standard,
        cold_locator: None,
        owner_id: owner(),
        user_metadata: Vec::new(),
        acl: None,
        checksums: Vec::new(),
        sse_descriptor: None,
        replication_status: None,
        internal_blake3: None,
        internal_sha256: None,
        replicated_at: None,
        created_at: ts,
        updated_at: ts,
        multipart_parts: None,
    };
    meta.submit(
        PublicationFixture::publication(
            plan,
            Mutation::PutObjectVersion {
                row: Box::new(row),
                precondition: cairn_types::Precondition::default(),
                initial_state: cairn_types::InitialObjectState::default(),
                replication: Vec::new(),
            },
        )
        .unwrap(),
    )
    .await
    .unwrap();
    staged.storage_path
}

fn once_body(bytes: Vec<u8>) -> cairn_types::BodyStream {
    Box::pin(futures_util::stream::once(async move {
        Ok(bytes::Bytes::from(bytes))
    }))
}

/// Create a multipart session whose `created_at`/`updated_at` are the given time, and stage one
/// part for it so a successful abort must reclaim staged bytes.
async fn make_session(
    fixture: &PublicationFixture,
    meta: &InMemoryMetadataStore,
    blob: &InMemoryBlobStore,
    key: &str,
    created_secs: i64,
) -> UploadId {
    let upload = UploadId::generate();
    let ts = Timestamp::from_secs(created_secs);
    let session = MultipartSession {
        upload_id: upload.clone(),
        bucket: bucket_name(),
        key: ObjectKey::parse(key).unwrap(),
        content_type: "application/octet-stream".to_owned(),
        content_disposition: None,
        status: MultipartStatus::Active,
        owner_id: owner(),
        initiated_by: owner(),
        intended_acl: None,
        replica_intent: None,
        user_metadata: Vec::new(),
        initial_tags: Vec::new(),
        lock_intent: cairn_types::ExplicitObjectLockIntent::default(),
        sse_requested: false,
        encrypt_parts: false,
        sse_kms_requested: false,
        sse_kms_key_id: None,
        sse_bucket_key_enabled: false,
        created_at: ts,
        updated_at: ts,
    };
    meta.submit(Mutation::CreateMultipart {
        session: Box::new(session),
        limits: cairn_types::meta::MultipartLimits::default(),
    })
    .await
    .unwrap();
    // Reserve exact quota and physical ownership before any part bytes can be created.
    let attempt_id = StorageToken::generate().as_str().to_owned();
    let planned = blob
        .plan_write(
            bucket_name(),
            fixture.generation().clone(),
            StorageWriteTarget::Part {
                upload_id: upload.clone(),
                part_number: 1,
                reservation_id: attempt_id.clone(),
            },
        )
        .unwrap();
    let plan = planned.plan().clone();
    let outcome = meta
        .submit(
            PublicationFixture::admission(
                plan.clone(),
                Mutation::ReserveMultipartPart {
                    upload_id: upload.clone(),
                    part_number: 1,
                    attempt_id: attempt_id.clone(),
                    reserved_bytes: 16,
                    max_parts_per_upload: 10_000,
                    now: ts,
                },
                ts,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let cairn_types::MutationOutcome::StorageAdmission(receipt) = outcome else {
        panic!("part admission expected")
    };
    let (_, lease) = cairn_types::storage::io::StorageIoWatch::new(
        plan.attempt.clone(),
        plan.generation.clone(),
        std::sync::Arc::new(()),
    );
    let permit = planned.admit(receipt, lease).unwrap();
    let staged = blob
        .stage_part(
            permit,
            once_body(vec![1u8; 16]),
            cairn_types::ChecksumSet::none(),
            1 << 30,
            None,
        )
        .await
        .unwrap();
    meta.submit(
        PublicationFixture::publication(
            plan,
            Mutation::RecordPart {
                upload_id: upload.clone(),
                attempt_id,
                part: PartRecord {
                    part_number: 1,
                    size: staged.size,
                    etag: staged.md5_hex,
                    storage_path: staged.storage_path,
                    checksum: None,
                    part_dek: None,
                },
            },
        )
        .unwrap(),
    )
    .await
    .unwrap();
    upload
}

async fn make_empty_session(
    meta: &InMemoryMetadataStore,
    bucket: &BucketName,
    principal: &UserId,
    key: &str,
    upload_id: String,
    created_secs: i64,
    limits: cairn_types::meta::MultipartLimits,
) -> UploadId {
    let upload = UploadId::from_string(upload_id);
    let ts = Timestamp::from_secs(created_secs);
    meta.submit(Mutation::CreateMultipart {
        session: Box::new(MultipartSession {
            upload_id: upload.clone(),
            bucket: bucket.clone(),
            key: ObjectKey::parse(key).unwrap(),
            content_type: "application/octet-stream".to_owned(),
            content_disposition: None,
            status: MultipartStatus::Active,
            owner_id: principal.clone(),
            initiated_by: principal.clone(),
            intended_acl: None,
            replica_intent: None,
            user_metadata: Vec::new(),
            initial_tags: Vec::new(),
            lock_intent: cairn_types::ExplicitObjectLockIntent::default(),
            sse_requested: false,
            encrypt_parts: false,
            sse_kms_requested: false,
            sse_kms_key_id: None,
            sse_bucket_key_enabled: false,
            created_at: ts,
            updated_at: ts,
        }),
        limits,
    })
    .await
    .unwrap();
    upload
}

fn cfg(rules: Vec<LifecycleRule>) -> Vec<BucketLifecycle> {
    vec![BucketLifecycle::new(bucket_name(), rules)]
}

fn expiration_rule(days: u32) -> LifecycleRule {
    LifecycleRule {
        id: "expire".to_owned(),
        enabled: true,
        filter: Filter::default(),
        actions: vec![Action::Expiration(Expiration::Days(days))],
    }
}

async fn count_versions(meta: &InMemoryMetadataStore) -> usize {
    meta.list_versions(
        &bucket_name(),
        &ListQuery {
            limit: 10_000,
            ..Default::default()
        },
    )
    .await
    .unwrap()
    .items
    .len()
}

async fn count_current(meta: &InMemoryMetadataStore) -> usize {
    meta.list_current(
        &bucket_name(),
        &ListQuery {
            limit: 10_000,
            ..Default::default()
        },
    )
    .await
    .unwrap()
    .items
    .len()
}

// --------------------------------------------------------------------------------------------
// Scanner gate tests
// --------------------------------------------------------------------------------------------

#[tokio::test]
async fn current_expiration_unversioned_deletes_and_reclaims_blob() {
    let meta = InMemoryMetadataStore::new();
    let fixture = meta.begin_fixture().await.unwrap();
    let blob = InMemoryBlobStore::new();
    let clock = TestClock::at_secs(0);
    make_bucket(&meta, VersioningState::Unversioned).await;

    let path = put_object(
        &fixture,
        &meta,
        &blob,
        "doc.txt",
        b"hello",
        0,
        VersionId::null(),
    )
    .await;
    assert_eq!(blob.blob_count(), 1);

    // 31 days later, a 30-day expiration is due.
    clock.set(Timestamp::from_secs(31 * DAY));
    let scanner = LifecycleScanner::new();
    let report = scanner
        .run_once(&meta, &blob, &clock, &cfg(vec![expiration_rule(30)]))
        .await
        .unwrap();

    assert_eq!(report.objects_expired, 1, "one object expired");
    assert_eq!(report.errors, 0);
    assert_eq!(count_current(&meta).await, 0, "object permanently gone");
    assert_eq!(count_versions(&meta).await, 0, "no versions remain");
    assert!(
        blob.get_bytes(&path).is_some(),
        "deletion retains bytes as exact debt"
    );
    let removed = drain_cleanup(&fixture, &meta, &blob).await;
    assert!(
        removed.contains(&path),
        "the deleted row's exact path was journaled"
    );
    assert_eq!(blob.blob_count(), 0, "blob reclaimed");
    assert!(blob.get_bytes(&path).is_none());
}

#[tokio::test]
async fn current_expiration_not_due_before_threshold() {
    let meta = InMemoryMetadataStore::new();
    let fixture = meta.begin_fixture().await.unwrap();
    let blob = InMemoryBlobStore::new();
    let clock = TestClock::at_secs(0);
    make_bucket(&meta, VersioningState::Unversioned).await;
    put_object(
        &fixture,
        &meta,
        &blob,
        "doc.txt",
        b"hello",
        0,
        VersionId::null(),
    )
    .await;

    // Only 29 days have passed; a 30-day rule is not yet due.
    clock.set(Timestamp::from_secs(29 * DAY));
    let scanner = LifecycleScanner::new();
    let report = scanner
        .run_once(&meta, &blob, &clock, &cfg(vec![expiration_rule(30)]))
        .await
        .unwrap();

    assert_eq!(report.objects_expired, 0);
    assert_eq!(count_current(&meta).await, 1);
    assert_eq!(blob.blob_count(), 1);
}

#[tokio::test]
async fn current_expiration_versioned_inserts_delete_marker() {
    let meta = InMemoryMetadataStore::new();
    let fixture = meta.begin_fixture().await.unwrap();
    let blob = InMemoryBlobStore::new();
    let clock = TestClock::at_secs(0);
    make_bucket(&meta, VersioningState::Enabled).await;

    let path = put_object(
        &fixture,
        &meta,
        &blob,
        "doc.txt",
        b"hello",
        0,
        VersionId::generate(),
    )
    .await;

    clock.set(Timestamp::from_secs(31 * DAY));
    let scanner = LifecycleScanner::new();
    let report = scanner
        .run_once(&meta, &blob, &clock, &cfg(vec![expiration_rule(30)]))
        .await
        .unwrap();

    assert_eq!(report.objects_expired, 1);
    // The object vanishes from a plain (current) listing...
    assert_eq!(count_current(&meta).await, 0, "hidden by delete marker");
    // ...but the original version and a new delete marker both remain as versions.
    assert_eq!(count_versions(&meta).await, 2, "original + delete marker");
    // The data is NOT destroyed: the original blob is still present.
    assert_eq!(blob.blob_count(), 1, "data retained under versioning");
    assert!(blob.get_bytes(&path).is_some());
}

#[tokio::test]
async fn current_expiration_skips_marker_after_concurrent_new_version() {
    let meta = InMemoryMetadataStore::new();
    let fixture = meta.begin_fixture().await.unwrap();
    let blob = InMemoryBlobStore::new();
    make_bucket(&meta, VersioningState::Enabled).await;

    let v1 = VersionId::from_string("00000001".to_owned());
    put_object(&fixture, &meta, &blob, "doc.txt", b"old", 0, v1).await;
    let enumerated = meta
        .list_current(
            &bucket_name(),
            &ListQuery {
                limit: 10,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .items
        .into_iter()
        .next()
        .unwrap();

    let v2 = VersionId::from_string("00000002".to_owned());
    put_object(&fixture, &meta, &blob, "doc.txt", b"fresh", DAY, v2.clone()).await;
    let bucket = meta.get_bucket(&bucket_name()).await.unwrap().unwrap();
    let applied = LifecycleScanner::new()
        .insert_delete_marker(&meta, &bucket, &enumerated, Timestamp::from_secs(31 * DAY))
        .await
        .unwrap();

    assert!(!applied, "a stale expiration must not insert a marker");
    let current = meta
        .current_version(&bucket_name(), &ObjectKey::parse("doc.txt").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current.version_id, v2);
    assert!(!current.is_delete_marker);
    assert_eq!(count_versions(&meta).await, 2, "no marker was inserted");
    assert!(
        meta.list_due_replication(10, Timestamp(i64::MAX))
            .await
            .unwrap()
            .is_empty(),
        "the rejected marker must not enqueue replication"
    );
}

#[tokio::test]
async fn current_expiration_skips_same_timestamp_unversioned_overwrite() {
    let meta = InMemoryMetadataStore::new();
    let fixture = meta.begin_fixture().await.unwrap();
    let blob = InMemoryBlobStore::new();
    make_bucket(&meta, VersioningState::Unversioned).await;

    put_object(
        &fixture,
        &meta,
        &blob,
        "doc.txt",
        b"old",
        0,
        VersionId::null(),
    )
    .await;
    let enumerated = meta
        .list_current(
            &bucket_name(),
            &ListQuery {
                limit: 10,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .items
        .into_iter()
        .next()
        .unwrap();

    // The replacement deliberately reuses both the unversioned sentinel and the exact same
    // timestamp. Only the immutable object_versions.id can distinguish it from the stale listing.
    put_object(
        &fixture,
        &meta,
        &blob,
        "doc.txt",
        b"fresh",
        0,
        VersionId::null(),
    )
    .await;
    let replacement = meta
        .list_current(
            &bucket_name(),
            &ListQuery {
                limit: 10,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .items
        .into_iter()
        .next()
        .unwrap();
    assert_eq!(replacement.version_id, enumerated.version_id);
    assert_eq!(replacement.last_modified, enumerated.last_modified);
    assert_ne!(replacement.row_id, enumerated.row_id);

    let applied = LifecycleScanner::new()
        .delete_version(
            &meta,
            &blob,
            &bucket_name(),
            &enumerated,
            Timestamp::from_secs(31 * DAY),
        )
        .await
        .unwrap();

    assert!(!applied, "a stale lifecycle delete must be a writer no-op");
    let current = meta
        .list_current(
            &bucket_name(),
            &ListQuery {
                limit: 10,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .items
        .into_iter()
        .next()
        .unwrap();
    assert_eq!(current.row_id, replacement.row_id);
}

#[tokio::test]
async fn lifecycle_expiration_replicates_delete_marker() {
    let meta = InMemoryMetadataStore::new();
    let fixture = meta.begin_fixture().await.unwrap();
    let blob = InMemoryBlobStore::new();
    let clock = TestClock::at_secs(0);
    make_bucket(&meta, VersioningState::Enabled).await;

    // A replication rule that replicates delete markers to a stored target.
    let repl = r#"<ReplicationConfiguration><Role>arn:aws:iam::cairn:role/r</Role><Rule><ID>r1</ID><Status>Enabled</Status><DeleteMarkerReplication><Status>Enabled</Status></DeleteMarkerReplication><Filter><Prefix></Prefix></Filter><Destination><Bucket>arn:cairn:replication:us-east-1:t1:dest</Bucket></Destination></Rule></ReplicationConfiguration>"#;
    meta.submit(Mutation::SetBucketConfig {
        bucket: bucket_name(),
        aspect: cairn_types::bucket::ConfigAspect::Replication,
        doc: Some(cairn_types::bucket::ConfigDoc(repl.to_owned())),
    })
    .await
    .unwrap();

    put_object(
        &fixture,
        &meta,
        &blob,
        "doc.txt",
        b"hello",
        0,
        VersionId::generate(),
    )
    .await;

    clock.set(Timestamp::from_secs(31 * DAY));
    let scanner = LifecycleScanner::new();
    let report = scanner
        .run_once(&meta, &blob, &clock, &cfg(vec![expiration_rule(30)]))
        .await
        .unwrap();
    assert_eq!(report.objects_expired, 1);

    // The lifecycle-created delete marker was enqueued for replication to the rule's target —
    // expirations propagate to the replica exactly like a client delete (ARCH 19.3/20.3).
    let due = meta
        .list_due_replication(100, Timestamp::from_secs(31 * DAY))
        .await
        .unwrap();
    assert_eq!(due.len(), 1, "delete-marker replication enqueued");
    assert_eq!(
        due[0].operation,
        cairn_types::meta::ReplicationOp::DeleteMarker
    );
    assert_eq!(
        due[0].target_arn.as_deref(),
        Some("arn:cairn:replication:us-east-1:t1:dest")
    );
}

#[tokio::test]
async fn lifecycle_delete_marker_fails_closed_when_replication_config_is_unreadable() {
    let meta = InMemoryMetadataStore::new();
    let fixture = meta.begin_fixture().await.unwrap();
    let blob = InMemoryBlobStore::new();
    let clock = TestClock::at_secs(0);
    make_bucket(&meta, VersioningState::Enabled).await;
    let repl = r#"<ReplicationConfiguration><Role>arn:aws:iam::cairn:role/r</Role><Rule><ID>r1</ID><Status>Enabled</Status><DeleteMarkerReplication><Status>Enabled</Status></DeleteMarkerReplication><Filter><Prefix></Prefix></Filter><Destination><Bucket>arn:cairn:replication:us-east-1:t1:dest</Bucket></Destination></Rule></ReplicationConfiguration>"#;
    meta.submit(Mutation::SetBucketConfig {
        bucket: bucket_name(),
        aspect: cairn_types::bucket::ConfigAspect::Replication,
        doc: Some(cairn_types::bucket::ConfigDoc(repl.to_owned())),
    })
    .await
    .unwrap();
    let version = VersionId::generate();
    put_object(
        &fixture,
        &meta,
        &blob,
        "doc.txt",
        b"hello",
        0,
        version.clone(),
    )
    .await;

    // A transient replication-config read error must fail the mutation rather than commit a
    // local delete marker with no outbox entry (which would leave the replica with a live object).
    meta.set_replication_config_reads_failing(true);
    clock.set(Timestamp::from_secs(31 * DAY));
    let scanner = LifecycleScanner::new();
    let report = scanner
        .run_once(&meta, &blob, &clock, &cfg(vec![expiration_rule(30)]))
        .await
        .unwrap();
    assert_eq!(report.objects_expired, 0);
    assert!(report.errors >= 1, "config error must be reported");
    let row = meta
        .get_version(
            &bucket_name(),
            &ObjectKey::parse("doc.txt").unwrap(),
            &version,
        )
        .await
        .unwrap()
        .expect("original version remains");
    assert!(row.is_latest && !row.is_delete_marker);
    assert!(
        meta.list_due_replication(10, Timestamp(i64::MAX))
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn noncurrent_expiration_keeps_newest_and_deletes_old() {
    let meta = InMemoryMetadataStore::new();
    let fixture = meta.begin_fixture().await.unwrap();
    let blob = InMemoryBlobStore::new();
    let clock = TestClock::at_secs(0);
    make_bucket(&meta, VersioningState::Enabled).await;

    // Four versions of the same key, created on days 0,1,2,3. After each put the previous
    // becomes noncurrent. Versions are time-sortable (uuid v7).
    let mut paths = Vec::new();
    for day in 0..4 {
        let v = VersionId::generate();
        // Slight sleep keeps v7 ids monotonic across the loop.
        std::thread::sleep(std::time::Duration::from_millis(2));
        let p = put_object(
            &fixture,
            &meta,
            &blob,
            "doc.txt",
            format!("body-{day}").as_bytes(),
            day,
            v,
        )
        .await;
        paths.push(p);
    }
    assert_eq!(count_versions(&meta).await, 4);
    assert_eq!(blob.blob_count(), 4);

    // Rule: noncurrent versions older than 1 day, keep the newest 1 noncurrent version.
    let rule = LifecycleRule {
        id: "ncv".to_owned(),
        enabled: true,
        filter: Filter::default(),
        actions: vec![Action::NoncurrentVersionExpiration {
            days: 1,
            newer_noncurrent_versions: Some(1),
        }],
    };

    // Day 10: all noncurrent versions are far older than 1 day.
    clock.set(Timestamp::from_secs(10 * DAY));
    let scanner = LifecycleScanner::new();
    let report = scanner
        .run_once(&meta, &blob, &clock, &cfg(vec![rule]))
        .await
        .unwrap();

    // 3 noncurrent versions exist (days 0,1,2); keep newest 1 (day 2) -> delete days 0 and 1.
    assert_eq!(report.versions_expired, 2, "two oldest noncurrent deleted");
    assert_eq!(report.errors, 0);
    // Remaining: latest (day 3) + kept newest noncurrent (day 2) = 2 versions.
    assert_eq!(count_versions(&meta).await, 2);
    assert_eq!(count_current(&meta).await, 1, "latest still current");
    assert_eq!(blob.blob_count(), 4, "expiration queues physical debt");
    let removed = drain_cleanup(&fixture, &meta, &blob).await;
    assert_eq!(
        object_data_paths(&removed, "test-bucket/").len(),
        2,
        "two expired versions' data files and their sidecars were retired"
    );
    assert_eq!(blob.blob_count(), 2, "two blobs reclaimed");
}

/// Audit 2026-07: NoncurrentVersionExpiration must age from when a version BECAME noncurrent, not
/// from when it was created. A long-lived version superseded only recently must survive until
/// NoncurrentDays after its supersession.
#[tokio::test]
async fn noncurrent_expiration_ages_from_becoming_noncurrent_not_creation() {
    let meta = InMemoryMetadataStore::new();
    let fixture = meta.begin_fixture().await.unwrap();
    let blob = InMemoryBlobStore::new();
    let clock = TestClock::at_secs(0);
    make_bucket(&meta, VersioningState::Enabled).await;

    // V1 created on day 0, stays current until day 100 when V2 supersedes it.
    let v1 = VersionId::generate();
    std::thread::sleep(std::time::Duration::from_millis(2));
    put_object(&fixture, &meta, &blob, "k", b"one", 0, v1).await;
    let v2 = VersionId::generate();
    std::thread::sleep(std::time::Duration::from_millis(2));
    put_object(&fixture, &meta, &blob, "k", b"two", 100 * DAY, v2).await;

    let rule = LifecycleRule {
        id: "ncv".to_owned(),
        enabled: true,
        filter: Filter::default(),
        actions: vec![Action::NoncurrentVersionExpiration {
            days: 30,
            newer_noncurrent_versions: None,
        }],
    };
    let scanner = LifecycleScanner::new();

    // Day 110: V1 has been noncurrent only 10 days (< 30). Pre-fix it aged from creation
    // (now - day0 = 110 days) and would be wrongly deleted; it must survive.
    clock.set(Timestamp::from_secs(110 * DAY));
    let report = scanner
        .run_once(&meta, &blob, &clock, &cfg(vec![rule.clone()]))
        .await
        .unwrap();
    assert_eq!(
        report.versions_expired, 0,
        "a version noncurrent for less than NoncurrentDays must survive"
    );
    assert_eq!(count_versions(&meta).await, 2);

    // Day 140: V1 has been noncurrent 40 days (> 30) -> now it expires.
    clock.set(Timestamp::from_secs(140 * DAY));
    let report = scanner
        .run_once(&meta, &blob, &clock, &cfg(vec![rule]))
        .await
        .unwrap();
    assert_eq!(
        report.versions_expired, 1,
        "a version noncurrent longer than NoncurrentDays expires"
    );
}

/// A single key can cross a metadata page boundary. Its newest-noncurrent rank and supersession
/// timestamps must carry into the continuation rather than resetting per page.
#[tokio::test]
async fn noncurrent_expiration_carries_one_key_across_multiple_pages() {
    let meta = InMemoryMetadataStore::new();
    let fixture = meta.begin_fixture().await.unwrap();
    let blob = InMemoryBlobStore::new();
    let clock = TestClock::at_secs(0);
    make_bucket(&meta, VersioningState::Enabled).await;

    let total = crate::scanner::PAGE_LIMIT as usize * 2 + 49;
    for ordinal in 0..total {
        put_object(
            &fixture,
            &meta,
            &blob,
            "deep-history",
            b"x",
            ordinal as i64 * DAY,
            VersionId::from_string(format!("version-{ordinal:08}")),
        )
        .await;
    }

    let keep = crate::scanner::PAGE_LIMIT + 1;
    let rule = LifecycleRule {
        id: "paged-ncv".to_owned(),
        enabled: true,
        filter: Filter::default(),
        actions: vec![Action::NoncurrentVersionExpiration {
            days: 1,
            newer_noncurrent_versions: Some(keep),
        }],
    };
    clock.set(Timestamp::from_secs((total as i64 + 10) * DAY));

    let report = LifecycleScanner::new()
        .run_once(&meta, &blob, &clock, &cfg(vec![rule]))
        .await
        .unwrap();

    let noncurrent = total - 1;
    let expected_expired = noncurrent - keep as usize;
    assert_eq!(
        report.versions_expired, expected_expired as u64,
        "rank must continue across the page boundary"
    );
    assert_eq!(report.errors, 0);
    assert_eq!(
        count_versions(&meta).await,
        keep as usize + 1,
        "current plus exactly the configured newest noncurrent versions remain"
    );
    assert_eq!(
        blob.blob_count(),
        total,
        "physical debt remains until exact cleanup"
    );
    let removed = drain_cleanup(&fixture, &meta, &blob).await;
    assert_eq!(
        object_data_paths(&removed, "test-bucket/").len(),
        expected_expired,
        "every expired version's data file and sidecar debt was retired"
    );
    assert_eq!(
        blob.blob_count(),
        keep as usize + 1,
        "every expired version's blob was reclaimed"
    );
}

#[tokio::test]
async fn abort_incomplete_multipart_removes_session_and_parts() {
    let meta = InMemoryMetadataStore::new();
    let fixture = meta.begin_fixture().await.unwrap();
    let blob = InMemoryBlobStore::new();
    let clock = TestClock::at_secs(0);
    make_bucket(&meta, VersioningState::Unversioned).await;

    let upload = make_session(&fixture, &meta, &blob, "big.bin", 0).await;
    assert!(meta.get_multipart(&upload).await.unwrap().is_some());
    assert_eq!(
        meta.list_parts(&upload, 0, 100).await.unwrap().items.len(),
        1
    );

    let rule = LifecycleRule {
        id: "abort".to_owned(),
        enabled: true,
        filter: Filter::default(),
        actions: vec![Action::AbortIncompleteMultipartUpload {
            days_after_initiation: 7,
        }],
    };

    // 8 days later, the session is stale under a 7-day threshold.
    clock.set(Timestamp::from_secs(8 * DAY));
    let scanner = LifecycleScanner::new();
    let report = scanner
        .run_once(&meta, &blob, &clock, &cfg(vec![rule]))
        .await
        .unwrap();

    assert_eq!(report.uploads_aborted, 1);
    assert_eq!(report.errors, 0);
    assert!(
        meta.get_multipart(&upload).await.unwrap().is_none(),
        "session gone"
    );
    assert_eq!(
        meta.list_parts(&upload, 0, 100).await.unwrap().items.len(),
        0,
        "parts gone"
    );
    assert_eq!(
        blob.multipart_part_count(),
        1,
        "abort leaves exact physical quota debt"
    );
    let removed = drain_cleanup(&fixture, &meta, &blob).await;
    assert_eq!(
        removed
            .iter()
            .filter(|path| path.as_str().contains(upload.as_str()))
            .count(),
        1
    );
    assert_eq!(
        blob.multipart_part_count(),
        0,
        "part debt retires after physical cleanup"
    );
}

#[tokio::test]
async fn abort_incomplete_multipart_respects_threshold() {
    let meta = InMemoryMetadataStore::new();
    let fixture = meta.begin_fixture().await.unwrap();
    let blob = InMemoryBlobStore::new();
    let clock = TestClock::at_secs(0);
    make_bucket(&meta, VersioningState::Unversioned).await;
    let upload = make_session(&fixture, &meta, &blob, "big.bin", 0).await;

    let rule = LifecycleRule {
        id: "abort".to_owned(),
        enabled: true,
        filter: Filter::default(),
        actions: vec![Action::AbortIncompleteMultipartUpload {
            days_after_initiation: 7,
        }],
    };

    // Only 5 days have passed; not yet due.
    clock.set(Timestamp::from_secs(5 * DAY));
    let scanner = LifecycleScanner::new();
    let report = scanner
        .run_once(&meta, &blob, &clock, &cfg(vec![rule]))
        .await
        .unwrap();

    assert_eq!(report.uploads_aborted, 0);
    assert!(meta.get_multipart(&upload).await.unwrap().is_some());
}

/// Lifecycle MPU cleanup must not share one global first-1,000 window across buckets, and its
/// per-bucket tuple cursor must advance through more than one page of a single hot key.
#[tokio::test]
async fn abort_incomplete_multipart_pages_per_bucket_past_a_hot_prefix() {
    let meta = InMemoryMetadataStore::new();
    let _fixture = meta.begin_fixture().await.unwrap();
    let blob = InMemoryBlobStore::new();
    let clock = TestClock::at_secs(8 * DAY);
    make_bucket(&meta, VersioningState::Unversioned).await;

    let noise_bucket = BucketName::parse("noise-bucket").unwrap();
    meta.submit(Mutation::CreateBucket(Box::new(Bucket {
        name: noise_bucket.clone(),
        owner_id: UserId("noise-owner".to_owned()),
        created_at: Timestamp::from_secs(0),
        incarnation_id: cairn_types::BucketIncarnationId::generate(),
        versioning: VersioningState::Unversioned,
        ownership_mode: OwnershipMode::BucketOwnerEnforced,
        region: "us-east-1".to_owned(),
        compression: None,
    })))
    .await
    .unwrap();

    let noise_principal = UserId("noise-principal".to_owned());
    let noise_limits = cairn_types::meta::MultipartLimits {
        max_active_uploads_per_bucket: 1_000,
        max_active_uploads_per_principal: 1_000,
        max_parts_per_upload: 10_000,
    };
    for i in 0..1_000 {
        make_empty_session(
            &meta,
            &noise_bucket,
            &noise_principal,
            "a-hot-prefix/object",
            format!("noise-{i:04}"),
            0,
            noise_limits,
        )
        .await;
    }

    let target_total = 1_001u32;
    let target_limits = cairn_types::meta::MultipartLimits {
        max_active_uploads_per_bucket: target_total,
        max_active_uploads_per_principal: target_total,
        max_parts_per_upload: 10_000,
    };
    for i in 0..target_total {
        make_empty_session(
            &meta,
            &bucket_name(),
            &owner(),
            "hot-prefix/object",
            format!("target-{i:04}"),
            1,
            target_limits,
        )
        .await;
    }

    let rule = LifecycleRule {
        id: "abort-hot".to_owned(),
        enabled: true,
        filter: Filter {
            prefix: Some("hot-prefix/".to_owned()),
            ..Default::default()
        },
        actions: vec![Action::AbortIncompleteMultipartUpload {
            days_after_initiation: 7,
        }],
    };
    let report = LifecycleScanner::new()
        .run_once(&meta, &blob, &clock, &cfg(vec![rule]))
        .await
        .unwrap();

    assert_eq!(report.uploads_aborted, u64::from(target_total));
    assert_eq!(report.errors, 0);
    assert!(
        meta.list_multipart_uploads(
            &bucket_name(),
            &ListQuery {
                limit: 1_000,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .items
        .is_empty(),
        "the tuple cursor must drain the second page of the hot key"
    );
    assert_eq!(
        meta.list_multipart_uploads(
            &noise_bucket,
            &ListQuery {
                limit: 1_000,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .items
        .len(),
        1_000,
        "an unrelated bucket is not part of this lifecycle configuration"
    );
}

#[tokio::test]
async fn expired_object_delete_marker_removed_when_sole_version() {
    let meta = InMemoryMetadataStore::new();
    let fixture = meta.begin_fixture().await.unwrap();
    let blob = InMemoryBlobStore::new();
    let clock = TestClock::at_secs(0);
    make_bucket(&meta, VersioningState::Enabled).await;

    // Put an object, then permanently delete its only version, then drop a delete marker so the
    // marker becomes the sole remaining version of the key.
    let v = VersionId::generate();
    put_object(&fixture, &meta, &blob, "ghost.txt", b"x", 0, v.clone()).await;
    meta.submit(Mutation::DeleteVersion {
        bucket: bucket_name(),
        key: ObjectKey::parse("ghost.txt").unwrap(),
        version_id: v,
        expected_row_id: None,
        expected_updated_at: None,
        require_sole_key_version: false,
        now: Timestamp::from_secs(0),
        bypass: GovernanceBypass::Denied,
    })
    .await
    .unwrap();
    meta.submit(Mutation::CreateDeleteMarker {
        bucket: bucket_name(),
        key: ObjectKey::parse("ghost.txt").unwrap(),
        version_id: VersionId::generate(),
        owner_id: owner(),
        now: Timestamp::from_secs(0),
        bypass: GovernanceBypass::Denied,
        expected_current: None,
        replication: Vec::new(),
    })
    .await
    .unwrap();
    assert_eq!(count_versions(&meta).await, 1, "only the delete marker");

    let rule = LifecycleRule {
        id: "dm".to_owned(),
        enabled: true,
        filter: Filter::default(),
        actions: vec![Action::ExpiredObjectDeleteMarker],
    };

    clock.set(Timestamp::from_secs(DAY));
    let scanner = LifecycleScanner::new();
    let report = scanner
        .run_once(&meta, &blob, &clock, &cfg(vec![rule]))
        .await
        .unwrap();

    assert_eq!(report.delete_markers_removed, 1);
    assert_eq!(count_versions(&meta).await, 0, "marker swept away");
}

#[tokio::test]
async fn expired_object_delete_marker_kept_when_other_versions_exist() {
    let meta = InMemoryMetadataStore::new();
    let fixture = meta.begin_fixture().await.unwrap();
    let blob = InMemoryBlobStore::new();
    let clock = TestClock::at_secs(0);
    make_bucket(&meta, VersioningState::Enabled).await;

    // A live version plus a delete marker: the marker is NOT the sole version, so it stays.
    put_object(
        &fixture,
        &meta,
        &blob,
        "doc.txt",
        b"x",
        0,
        VersionId::generate(),
    )
    .await;
    meta.submit(Mutation::CreateDeleteMarker {
        bucket: bucket_name(),
        key: ObjectKey::parse("doc.txt").unwrap(),
        version_id: VersionId::generate(),
        owner_id: owner(),
        now: Timestamp::from_secs(0),
        bypass: GovernanceBypass::Denied,
        expected_current: None,
        replication: Vec::new(),
    })
    .await
    .unwrap();
    assert_eq!(count_versions(&meta).await, 2);

    let rule = LifecycleRule {
        id: "dm".to_owned(),
        enabled: true,
        filter: Filter::default(),
        actions: vec![Action::ExpiredObjectDeleteMarker],
    };
    clock.set(Timestamp::from_secs(DAY));
    let report = LifecycleScanner::new()
        .run_once(&meta, &blob, &clock, &cfg(vec![rule]))
        .await
        .unwrap();

    assert_eq!(report.delete_markers_removed, 0);
    assert_eq!(count_versions(&meta).await, 2, "nothing removed");
}

#[tokio::test]
async fn expired_delete_marker_cleanup_skips_concurrently_arrived_version() {
    let meta = InMemoryMetadataStore::new();
    let _fixture = meta.begin_fixture().await.unwrap();
    make_bucket(&meta, VersioningState::Enabled).await;
    let bucket = meta.get_bucket(&bucket_name()).await.unwrap().unwrap();
    let key = ObjectKey::parse("ghost.txt").unwrap();
    let marker_id = VersionId::from_string("00000002".to_owned());

    meta.submit(Mutation::CreateDeleteMarker {
        bucket: bucket_name(),
        key: key.clone(),
        version_id: marker_id.clone(),
        owner_id: owner(),
        now: Timestamp::from_secs(200),
        bypass: GovernanceBypass::Denied,
        expected_current: None,
        replication: Vec::new(),
    })
    .await
    .unwrap();
    let enumerated = meta
        .list_versions(
            &bucket_name(),
            &ListQuery {
                limit: 10,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .items
        .into_iter()
        .next()
        .unwrap();

    // The marker was sole at enumeration. An older replica then arrives without replacing it as
    // current, so an unconditional cleanup would expose data that the marker still hides.
    let mut replica = meta
        .current_version(&bucket_name(), &key)
        .await
        .unwrap()
        .unwrap();
    replica.id = "replica-row".to_owned();
    replica.version_id = VersionId::from_string("00000001".to_owned());
    replica.is_delete_marker = false;
    replica.replication_status = Some(ReplicationStatus::Replica);
    replica.updated_at = Timestamp::from_secs(150);
    meta.submit(Mutation::PutObjectVersion {
        row: Box::new(replica),
        precondition: cairn_types::Precondition::default(),
        initial_state: cairn_types::InitialObjectState::default(),
        replication: Vec::new(),
    })
    .await
    .unwrap();

    let applied = LifecycleScanner::new()
        .delete_expired_marker(&meta, &bucket, &enumerated, Timestamp::from_secs(300))
        .await
        .unwrap();

    assert!(!applied, "a stale sole-marker cleanup must be a no-op");
    let current = meta
        .current_version(&bucket_name(), &key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current.version_id, marker_id);
    assert!(current.is_delete_marker);
    assert_eq!(count_versions(&meta).await, 2);
}

/// Sole-marker cleanup must stream beyond multiple listing pages without retaining a bucket-wide
/// count map or skipping keys when earlier-page markers are deleted during the scan.
#[tokio::test]
async fn delete_marker_cleanup_streams_many_listing_pages() {
    let meta = InMemoryMetadataStore::new();
    let _fixture = meta.begin_fixture().await.unwrap();
    let blob = InMemoryBlobStore::new();
    let clock = TestClock::at_secs(0);
    make_bucket(&meta, VersioningState::Enabled).await;

    let total = crate::scanner::PAGE_LIMIT as usize * 2 + 5;
    for ordinal in 0..total {
        meta.submit(Mutation::CreateDeleteMarker {
            bucket: bucket_name(),
            key: ObjectKey::parse(&format!("ghost-{ordinal:08}")).unwrap(),
            version_id: VersionId::from_string(format!("marker-{ordinal:08}")),
            owner_id: owner(),
            now: Timestamp::from_secs(ordinal as i64),
            bypass: GovernanceBypass::Denied,
            expected_current: None,
            replication: Vec::new(),
        })
        .await
        .unwrap();
    }
    assert_eq!(count_versions(&meta).await, total);

    let rule = LifecycleRule {
        id: "paged-markers".to_owned(),
        enabled: true,
        filter: Filter::default(),
        actions: vec![Action::ExpiredObjectDeleteMarker],
    };
    let report = LifecycleScanner::new()
        .run_once(&meta, &blob, &clock, &cfg(vec![rule]))
        .await
        .unwrap();

    assert_eq!(report.delete_markers_removed, total as u64);
    assert_eq!(report.errors, 0);
    assert_eq!(
        count_versions(&meta).await,
        0,
        "every page was drained without a cursor gap"
    );
}

#[tokio::test]
async fn scanner_is_idempotent_running_twice_equals_once() {
    // Run a mixed workload, scan once, snapshot; scan again and confirm identical end state and
    // a zero second-pass tally for the now-no-op actions.
    let build = || async {
        let meta = InMemoryMetadataStore::new();
        let fixture = meta.begin_fixture().await.unwrap();
        let blob = InMemoryBlobStore::new();
        make_bucket(&meta, VersioningState::Enabled).await;

        // Two versions of a key (one becomes noncurrent), plus a stale upload.
        let v1 = VersionId::generate();
        std::thread::sleep(std::time::Duration::from_millis(2));
        let v2 = VersionId::generate();
        put_object(&fixture, &meta, &blob, "doc.txt", b"v1", 0, v1).await;
        put_object(&fixture, &meta, &blob, "doc.txt", b"v2", 1, v2).await;
        make_session(&fixture, &meta, &blob, "big.bin", 0).await;
        (meta, blob, fixture)
    };

    let rules = vec![
        expiration_rule(30),
        LifecycleRule {
            id: "ncv".to_owned(),
            enabled: true,
            filter: Filter::default(),
            actions: vec![Action::NoncurrentVersionExpiration {
                days: 1,
                newer_noncurrent_versions: None,
            }],
        },
        LifecycleRule {
            id: "abort".to_owned(),
            enabled: true,
            filter: Filter::default(),
            actions: vec![Action::AbortIncompleteMultipartUpload {
                days_after_initiation: 7,
            }],
        },
    ];

    let clock = TestClock::at_secs(40 * DAY);
    let scanner = LifecycleScanner::new();

    // --- Path A: scan once ---
    let (meta_a, blob_a, fixture_a) = build().await;
    scanner
        .run_once(&meta_a, &blob_a, &clock, &cfg(rules.clone()))
        .await
        .unwrap();
    let versions_a = count_versions(&meta_a).await;
    let current_a = count_current(&meta_a).await;
    drain_cleanup(&fixture_a, &meta_a, &blob_a).await;
    let blobs_a = blob_a.blob_count();

    // --- Path B: scan twice ---
    let (meta_b, blob_b, fixture_b) = build().await;
    let first = scanner
        .run_once(&meta_b, &blob_b, &clock, &cfg(rules.clone()))
        .await
        .unwrap();
    let second = scanner
        .run_once(&meta_b, &blob_b, &clock, &cfg(rules.clone()))
        .await
        .unwrap();

    drain_cleanup(&fixture_b, &meta_b, &blob_b).await;
    // End state identical regardless of run count.
    assert_eq!(
        count_versions(&meta_b).await,
        versions_a,
        "versions converge"
    );
    assert_eq!(count_current(&meta_b).await, current_a, "current converge");
    assert_eq!(blob_b.blob_count(), blobs_a, "blobs converge");

    // The second pass is a no-op: nothing more to expire/abort.
    assert_eq!(second.objects_expired, 0);
    assert_eq!(second.versions_expired, 0);
    assert_eq!(second.uploads_aborted, 0);
    assert_eq!(second.delete_markers_removed, 0);
    assert_eq!(second.errors, 0);
    // And the first pass actually did work, so the test is meaningful.
    assert!(
        first.objects_expired + first.versions_expired + first.uploads_aborted > 0,
        "first pass performed real work"
    );
}

#[tokio::test]
async fn disabled_rule_does_nothing() {
    let meta = InMemoryMetadataStore::new();
    let fixture = meta.begin_fixture().await.unwrap();
    let blob = InMemoryBlobStore::new();
    let clock = TestClock::at_secs(100 * DAY);
    make_bucket(&meta, VersioningState::Unversioned).await;
    put_object(
        &fixture,
        &meta,
        &blob,
        "doc.txt",
        b"hello",
        0,
        VersionId::null(),
    )
    .await;

    let mut rule = expiration_rule(1);
    rule.enabled = false;

    let report = LifecycleScanner::new()
        .run_once(&meta, &blob, &clock, &cfg(vec![rule]))
        .await
        .unwrap();

    assert_eq!(report.objects_expired, 0, "disabled rule applies nothing");
    assert_eq!(count_current(&meta).await, 1);
    assert_eq!(blob.blob_count(), 1);
}

#[tokio::test]
async fn prefix_filter_scopes_the_rule() {
    let meta = InMemoryMetadataStore::new();
    let fixture = meta.begin_fixture().await.unwrap();
    let blob = InMemoryBlobStore::new();
    let clock = TestClock::at_secs(100 * DAY);
    make_bucket(&meta, VersioningState::Unversioned).await;

    put_object(
        &fixture,
        &meta,
        &blob,
        "logs/a.txt",
        b"a",
        0,
        VersionId::null(),
    )
    .await;
    put_object(
        &fixture,
        &meta,
        &blob,
        "data/b.txt",
        b"b",
        0,
        VersionId::null(),
    )
    .await;

    let rule = LifecycleRule {
        id: "logs-only".to_owned(),
        enabled: true,
        filter: Filter {
            prefix: Some("logs/".to_owned()),
            ..Default::default()
        },
        actions: vec![Action::Expiration(Expiration::Days(1))],
    };

    let report = LifecycleScanner::new()
        .run_once(&meta, &blob, &clock, &cfg(vec![rule]))
        .await
        .unwrap();

    assert_eq!(report.objects_expired, 1, "only the logs/ object expired");
    let remaining = meta
        .list_current(
            &bucket_name(),
            &ListQuery {
                limit: 100,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(remaining.items.len(), 1);
    assert_eq!(
        remaining.items[0].key.as_str(),
        "data/b.txt",
        "data/ survives"
    );
}

#[tokio::test]
async fn expiration_by_absolute_date() {
    let meta = InMemoryMetadataStore::new();
    let fixture = meta.begin_fixture().await.unwrap();
    let blob = InMemoryBlobStore::new();
    let clock = TestClock::at_secs(0);
    make_bucket(&meta, VersioningState::Unversioned).await;
    put_object(
        &fixture,
        &meta,
        &blob,
        "doc.txt",
        b"hello",
        0,
        VersionId::null(),
    )
    .await;

    // Expire on or after day 10.
    let rule = LifecycleRule {
        id: "date".to_owned(),
        enabled: true,
        filter: Filter::default(),
        actions: vec![Action::Expiration(Expiration::Date(10 * DAY))],
    };
    let scanner = LifecycleScanner::new();

    // Before the date: nothing.
    clock.set(Timestamp::from_secs(9 * DAY));
    let r = scanner
        .run_once(&meta, &blob, &clock, &cfg(vec![rule.clone()]))
        .await
        .unwrap();
    assert_eq!(r.objects_expired, 0);

    // On/after the date: expired.
    clock.set(Timestamp::from_secs(10 * DAY));
    let r = scanner
        .run_once(&meta, &blob, &clock, &cfg(vec![rule]))
        .await
        .unwrap();
    assert_eq!(r.objects_expired, 1);
    drain_cleanup(&fixture, &meta, &blob).await;
    assert_eq!(blob.blob_count(), 0);
}

#[tokio::test]
async fn transition_action_is_a_documented_noop() {
    let meta = InMemoryMetadataStore::new();
    let fixture = meta.begin_fixture().await.unwrap();
    let blob = InMemoryBlobStore::new();
    let clock = TestClock::at_secs(100 * DAY);
    make_bucket(&meta, VersioningState::Unversioned).await;
    put_object(
        &fixture,
        &meta,
        &blob,
        "cold.txt",
        b"data",
        0,
        VersionId::null(),
    )
    .await;

    let rule = LifecycleRule {
        id: "tier".to_owned(),
        enabled: true,
        filter: Filter::default(),
        actions: vec![Action::Transition(crate::Transition::Days(1))],
    };
    let report = LifecycleScanner::new()
        .run_once(&meta, &blob, &clock, &cfg(vec![rule]))
        .await
        .unwrap();

    // v1 transition is a no-op: nothing expired, object and blob untouched.
    assert_eq!(report.objects_expired, 0);
    assert_eq!(report.errors, 0);
    assert_eq!(count_current(&meta).await, 1);
    assert_eq!(blob.blob_count(), 1);
}

#[tokio::test]
async fn missing_bucket_is_skipped() {
    let meta = InMemoryMetadataStore::new();
    let _fixture = meta.begin_fixture().await.unwrap();
    let blob = InMemoryBlobStore::new();
    let clock = TestClock::default();
    // No bucket created.
    let report = LifecycleScanner::new()
        .run_once(&meta, &blob, &clock, &cfg(vec![expiration_rule(1)]))
        .await
        .unwrap();
    assert_eq!(report, crate::LifecycleReport::default());
}

// --------------------------------------------------------------------------------------------
// Parser gate tests
// --------------------------------------------------------------------------------------------

#[test]
fn parse_lifecycle_round_trips_representative_config() {
    let xml = br#"
        <LifecycleConfiguration>
          <Rule>
            <ID>expire-logs</ID>
            <Status>Enabled</Status>
            <Filter>
              <And>
                <Prefix>logs/</Prefix>
                <Tag><Key>archive</Key><Value>yes</Value></Tag>
                <ObjectSizeGreaterThan>1024</ObjectSizeGreaterThan>
                <ObjectSizeLessThan>1048576</ObjectSizeLessThan>
              </And>
            </Filter>
            <Expiration><Days>30</Days></Expiration>
            <NoncurrentVersionExpiration>
              <NoncurrentDays>10</NoncurrentDays>
              <NewerNoncurrentVersions>3</NewerNoncurrentVersions>
            </NoncurrentVersionExpiration>
            <AbortIncompleteMultipartUpload>
              <DaysAfterInitiation>7</DaysAfterInitiation>
            </AbortIncompleteMultipartUpload>
          </Rule>
          <Rule>
            <ID>kill-markers</ID>
            <Status>Disabled</Status>
            <Filter><Prefix>tmp/</Prefix></Filter>
            <Expiration><ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker></Expiration>
          </Rule>
        </LifecycleConfiguration>
    "#;

    let rules = parse_lifecycle(xml).expect("valid config parses");
    assert_eq!(rules.len(), 2);

    let r0 = &rules[0];
    assert_eq!(r0.id, "expire-logs");
    assert!(r0.enabled);
    assert_eq!(r0.filter.prefix.as_deref(), Some("logs/"));
    assert_eq!(
        r0.filter.tags,
        vec![("archive".to_owned(), "yes".to_owned())]
    );
    assert_eq!(r0.filter.object_size_greater_than, Some(1024));
    assert_eq!(r0.filter.object_size_less_than, Some(1_048_576));
    assert!(
        r0.actions
            .contains(&Action::Expiration(Expiration::Days(30)))
    );
    assert!(r0.actions.contains(&Action::NoncurrentVersionExpiration {
        days: 10,
        newer_noncurrent_versions: Some(3),
    }));
    assert!(
        r0.actions
            .contains(&Action::AbortIncompleteMultipartUpload {
                days_after_initiation: 7,
            })
    );

    let r1 = &rules[1];
    assert_eq!(r1.id, "kill-markers");
    assert!(!r1.enabled, "Disabled status parsed");
    assert_eq!(r1.filter.prefix.as_deref(), Some("tmp/"));
    assert!(r1.actions.contains(&Action::ExpiredObjectDeleteMarker));
}

#[test]
fn parse_lifecycle_empty_config_is_empty_list() {
    assert_eq!(
        parse_lifecycle(b"<LifecycleConfiguration></LifecycleConfiguration>").unwrap(),
        Vec::new()
    );
    assert_eq!(
        parse_lifecycle(b"<LifecycleConfiguration/>").unwrap(),
        Vec::new()
    );
}

#[test]
fn parse_lifecycle_accepts_date_forms() {
    // ISO-8601 instant.
    let iso = br#"<LifecycleConfiguration><Rule><ID>d</ID><Status>Enabled</Status>
        <Expiration><Date>2026-01-01T00:00:00Z</Date></Expiration></Rule></LifecycleConfiguration>"#;
    let rules = parse_lifecycle(iso).unwrap();
    match rules[0].actions.first() {
        Some(Action::Expiration(Expiration::Date(secs))) => {
            // 2026-01-01T00:00:00Z = 1767225600 epoch seconds.
            assert_eq!(*secs, 1_767_225_600);
        }
        other => panic!("expected a date expiration, got {other:?}"),
    }

    // Bare epoch seconds.
    let epoch = br#"<LifecycleConfiguration><Rule><ID>d</ID><Status>Enabled</Status>
        <Expiration><Date>1767225600</Date></Expiration></Rule></LifecycleConfiguration>"#;
    let rules = parse_lifecycle(epoch).unwrap();
    assert_eq!(
        rules[0].actions.first(),
        Some(&Action::Expiration(Expiration::Date(1_767_225_600)))
    );
}

#[test]
fn parse_lifecycle_rejects_malformed_xml() {
    // Unbalanced tags.
    assert!(parse_lifecycle(b"<LifecycleConfiguration><Rule>").is_err());
    // Mismatched end tag.
    assert!(
        parse_lifecycle(b"<LifecycleConfiguration><Rule></Wrong></LifecycleConfiguration>")
            .is_err()
    );
    // Non-numeric Days.
    let bad_days = br#"<LifecycleConfiguration><Rule><ID>x</ID><Status>Enabled</Status>
        <Expiration><Days>soon</Days></Expiration></Rule></LifecycleConfiguration>"#;
    assert!(parse_lifecycle(bad_days).is_err());
    // Unrecognized status.
    let bad_status = br#"<LifecycleConfiguration><Rule><ID>x</ID><Status>Paused</Status>
        <Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>"#;
    assert!(parse_lifecycle(bad_status).is_err());
    // Invalid UTF-8.
    assert!(parse_lifecycle(&[0xff, 0xfe, 0x00]).is_err());
}

fn transition_config(rule: &str) -> Result<Vec<LifecycleRule>, cairn_types::Error> {
    parse_lifecycle(
        format!(
            "<LifecycleConfiguration><Rule><Status>Enabled</Status>{rule}</Rule></LifecycleConfiguration>"
        )
        .as_bytes(),
    )
}

#[test]
fn parse_glacier_transition_preserves_other_actions() {
    let rules = transition_config(
        "<Expiration><Days>30</Days></Expiration>\
         <Transition><StorageClass>GLACIER</StorageClass><Days>0</Days></Transition>",
    )
    .unwrap();
    assert_eq!(
        rules[0].actions,
        [
            Action::Expiration(Expiration::Days(30)),
            Action::Transition(Transition::Days(0)),
        ]
    );
    for date in [
        "1970-01-02T00:00:00.000Z",
        "1970-01-02T00:00:00+00:00",
        "86400",
    ] {
        let rules = transition_config(&format!(
            "<Transition><Date>{date}</Date><StorageClass>GLACIER</StorageClass></Transition>"
        ))
        .unwrap();
        assert_eq!(
            rules[0].actions,
            [Action::Transition(Transition::Date(DAY))]
        );
    }
}

#[test]
fn parse_transition_rejects_missing_repeated_conflicting_or_malformed_fields() {
    for fields in [
        "",
        "<Days>1</Days>",
        "<StorageClass>GLACIER</StorageClass>",
        "<Days>1</Days><StorageClass/>",
        "<StorageClass>GLACIER</StorageClass><Days/><Days>1</Days>",
        "<StorageClass>GLACIER</StorageClass><Days>1</Days><Days>2</Days>",
        "<StorageClass>GLACIER</StorageClass><Date>0</Date><Date>86400</Date>",
        "<StorageClass>GLACIER</StorageClass><Days>1</Days><Date>0</Date>",
        "<StorageClass>GLACIER</StorageClass><Days>1</Days><StorageClass>GLACIER</StorageClass>",
        "<StorageClass>GLACIER</StorageClass><Days>-1</Days>",
        "<StorageClass>GLACIER</StorageClass><Days>4294967296</Days>",
        "<StorageClass>GLACIER</StorageClass><Days><Value>1</Value></Days>",
        "<StorageClass>GLACIER</StorageClass><Date>2026-02-29T00:00:00Z</Date>",
        "<StorageClass>GLACIER</StorageClass><Date>2026-01-01T01:00:00Z</Date>",
        "<StorageClass>GLACIER</StorageClass><Date>2026-01-01T00:00:00.001Z</Date>",
        "<StorageClass>GLACIER</StorageClass><Date>2026-01-01T00:00:00Zjunk</Date>",
    ] {
        assert!(
            matches!(
                transition_config(&format!("<Transition>{fields}</Transition>")),
                Err(cairn_types::Error::MalformedXml)
            ),
            "invalid transition fields: {fields:?}"
        );
    }
    let valid = "<Transition><StorageClass>GLACIER</StorageClass><Days>1</Days></Transition>";
    for invalid_rule in [
        format!("{valid}{valid}"),
        format!("<Filter>{valid}</Filter>"),
        format!("{valid}<Rule><Status>Disabled</Status></Rule>"),
        format!("<Filter><ObjectSizeLessThan/></Filter>{valid}"),
        format!(
            "<Filter><And><ObjectSizeGreaterThan>100</ObjectSizeGreaterThan>\
             <ObjectSizeLessThan>50</ObjectSizeLessThan></And></Filter>{valid}"
        ),
    ] {
        assert!(
            matches!(
                transition_config(&invalid_rule),
                Err(cairn_types::Error::MalformedXml)
            ),
            "invalid transition rule: {invalid_rule}"
        );
    }
}

#[test]
fn parse_transition_rejects_unsupported_classes_noncurrent_and_tag_filters() {
    for rule in [
        "<Transition><StorageClass>STANDARD_IA</StorageClass><Days>30</Days></Transition>",
        "<Transition><StorageClass>glacier</StorageClass><Days>0</Days></Transition>",
        "<NoncurrentVersionTransition/>",
        "<NoncurrentVersionTransition><StorageClass>GLACIER</StorageClass>\
         <NoncurrentDays>1</NoncurrentDays></NoncurrentVersionTransition>",
        "<Filter><And><Prefix>logs/</Prefix><Tag><Key>archive</Key><Value>yes</Value></Tag></And></Filter>\
         <Transition><StorageClass>GLACIER</StorageClass><Days>0</Days></Transition>",
    ] {
        assert!(
            matches!(
                transition_config(rule),
                Err(cairn_types::Error::NotImplemented)
            ),
            "unsupported transition rule: {rule}"
        );
    }
}

#[test]
fn transition_days_round_up_to_utc_midnight_at_millisecond_precision() {
    let mut rules = transition_config(
        "<Transition><Days>1</Days><StorageClass>GLACIER</StorageClass></Transition>",
    )
    .unwrap();
    for (last_modified, due_at) in [(0, DAY), (1, 2 * DAY), (-1, DAY), (-1_000 * DAY, 0)] {
        let due = Timestamp::from_secs(due_at);
        assert!(!transition_due(
            &rules,
            "key",
            128 * 1024,
            &[],
            Timestamp(last_modified),
            Timestamp(due.as_millis() - 1)
        ));
        assert!(transition_due(
            &rules,
            "key",
            128 * 1024,
            &[],
            Timestamp(last_modified),
            due
        ));
    }
    rules[0].actions = vec![Action::Transition(Transition::Days(0))];
    assert!(!transition_due(
        &rules,
        "key",
        128 * 1024,
        &[],
        Timestamp(1),
        Timestamp(1)
    ));
    assert!(transition_due(
        &rules,
        "key",
        128 * 1024,
        &[],
        Timestamp(1),
        Timestamp::from_secs(DAY)
    ));
}

#[test]
fn transition_size_bounds_override_the_default_floor_and_stay_exclusive() {
    let mut rules = transition_config(
        "<Filter><Prefix>logs/</Prefix></Filter>\
         <Transition><Date>86400</Date><StorageClass>GLACIER</StorageClass></Transition>",
    )
    .unwrap();
    let due = |rules: &[LifecycleRule], key, size, now| {
        transition_due(
            rules,
            key,
            size,
            &[],
            Timestamp::EPOCH,
            Timestamp::from_secs(now),
        )
    };
    assert!(!due(&rules, "logs/a", 128 * 1024 - 1, DAY));
    assert!(!due(&rules, "logs/a", 128 * 1024, DAY - 1));
    assert!(!due(&rules, "other", 128 * 1024, DAY));
    assert!(due(&rules, "logs/a", 128 * 1024, DAY));

    rules[0].filter.object_size_greater_than = Some(10);
    assert!(!due(&rules, "logs/a", 10, DAY));
    assert!(due(&rules, "logs/a", 11, DAY));
    rules[0].filter.object_size_less_than = Some(20);
    assert!(due(&rules, "logs/a", 19, DAY));
    assert!(!due(&rules, "logs/a", 20, DAY));
    rules[0].filter.object_size_greater_than = None;
    assert!(due(&rules, "logs/a", 0, DAY));
    rules[0].enabled = false;
    assert!(!due(&rules, "logs/a", 0, DAY));
}

#[test]
fn due_expiration_takes_precedence_across_rules_and_uses_tags() {
    let tags = [("ttl".to_owned(), "short".to_owned())];
    let mut rules = transition_config(
        "<Transition><Date>0</Date><StorageClass>GLACIER</StorageClass></Transition>",
    )
    .unwrap();
    rules.extend(
        transition_config(
            "<Filter><Tag><Key>ttl</Key><Value>short</Value></Tag></Filter>\
             <Expiration><Days>1</Days></Expiration>",
        )
        .unwrap(),
    );
    let size = 128 * 1024;
    let now = Timestamp::from_secs(DAY);
    assert!(transition_due(
        &rules,
        "key",
        size,
        &tags,
        Timestamp(1),
        now
    ));
    assert!(!transition_due(
        &rules,
        "key",
        size,
        &tags,
        Timestamp::EPOCH,
        now
    ));
    assert!(transition_due(
        &rules,
        "key",
        size,
        &[],
        Timestamp::EPOCH,
        now
    ));
    rules[1].enabled = false;
    assert!(transition_due(
        &rules,
        "key",
        size,
        &tags,
        Timestamp::EPOCH,
        now
    ));
    rules[0]
        .actions
        .push(Action::Expiration(Expiration::Date(DAY)));
    assert!(!transition_due(
        &rules,
        "key",
        size,
        &[],
        Timestamp::EPOCH,
        now
    ));
    assert_eq!(
        rules[0].actions.pop(),
        Some(Action::Expiration(Expiration::Date(DAY)))
    );
    rules[0].filter.tags = tags.to_vec();
    assert!(!transition_due(
        &rules,
        "key",
        size,
        &tags,
        Timestamp::EPOCH,
        now
    ));
}

#[test]
fn parse_lifecycle_coalesces_entities_and_cdata_after_quick_xml_upgrade() {
    let xml = br#"<LifecycleConfiguration><Rule>
        <ID>archive<![CDATA[-cold]]>&#x2d;one</ID><Status>Enabled</Status>
        <Filter><Prefix>logs &#x2f; &amp; /</Prefix></Filter>
        <Expiration><Days>1</Days></Expiration>
    </Rule></LifecycleConfiguration>"#;
    let rules = parse_lifecycle(xml).unwrap();
    assert_eq!(rules[0].id, "archive-cold-one");
    assert_eq!(rules[0].filter.prefix.as_deref(), Some("logs / & /"));

    assert!(
        parse_lifecycle(
            b"<LifecycleConfiguration><Rule><ID>&unknown;</ID></Rule></LifecycleConfiguration>"
        )
        .is_err()
    );
}

#[test]
fn filter_matches_semantics() {
    let f = Filter {
        prefix: Some("a/".to_owned()),
        tags: vec![("k".to_owned(), "v".to_owned())],
        object_size_greater_than: Some(10),
        object_size_less_than: Some(100),
    };
    let tags = vec![("k".to_owned(), "v".to_owned())];
    assert!(f.matches("a/x", 50, &tags));
    assert!(!f.matches("b/x", 50, &tags), "wrong prefix");
    assert!(!f.matches("a/x", 5, &tags), "too small");
    assert!(!f.matches("a/x", 200, &tags), "too large");
    assert!(!f.matches("a/x", 50, &[]), "missing tag");
    assert!(
        Filter::default().matches("anything", 0, &[]),
        "empty filter matches all"
    );
}

#[tokio::test]
async fn noncurrent_expiration_preserves_object_locked_version() {
    let meta = InMemoryMetadataStore::new();
    let fixture = meta.begin_fixture().await.unwrap();
    let blob = InMemoryBlobStore::new();
    let clock = TestClock::at_secs(0);
    make_object_lock_bucket(&meta).await;

    // Three versions of one key on days 0,1,2 — after the third put, day0 and day1 are noncurrent.
    let mut versions = Vec::new();
    for day in 0..3 {
        let v = VersionId::generate();
        std::thread::sleep(std::time::Duration::from_millis(2));
        put_object(
            &fixture,
            &meta,
            &blob,
            "doc.txt",
            format!("body-{day}").as_bytes(),
            day,
            v.clone(),
        )
        .await;
        versions.push(v);
    }
    assert_eq!(count_versions(&meta).await, 3);

    // Object Lock the OLDEST noncurrent version (day 0) under a far-future COMPLIANCE retention.
    meta.submit(Mutation::SetObjectRetention {
        bucket: bucket_name(),
        key: ObjectKey::parse("doc.txt").unwrap(),
        version_id: versions[0].clone(),
        retention: Some(cairn_types::object::ObjectRetention {
            mode: cairn_types::object::ObjectLockMode::Compliance,
            retain_until: Timestamp::from_secs(1000 * DAY),
        }),
        now: Timestamp::from_secs(3 * DAY),
        bypass: GovernanceBypass::Denied,
    })
    .await
    .unwrap();

    // Rule: expire EVERY noncurrent version older than 1 day (keep none).
    let rule = LifecycleRule {
        id: "ncv".to_owned(),
        enabled: true,
        filter: Filter::default(),
        actions: vec![Action::NoncurrentVersionExpiration {
            days: 1,
            newer_noncurrent_versions: None,
        }],
    };

    clock.set(Timestamp::from_secs(10 * DAY));
    let scanner = LifecycleScanner::new();
    let report = scanner
        .run_once(&meta, &blob, &clock, &cfg(vec![rule]))
        .await
        .unwrap();

    // day1 (unlocked noncurrent) is deleted; day0 (locked) is preserved — not counted as expired
    // and not an error.
    assert_eq!(
        report.versions_expired, 1,
        "only the unlocked noncurrent version expired"
    );
    assert_eq!(report.errors, 0);
    // Remaining: latest (day2) + locked (day0) = 2.
    assert_eq!(
        count_versions(&meta).await,
        2,
        "locked version survives expiration"
    );
    assert!(
        meta.get_version(
            &bucket_name(),
            &ObjectKey::parse("doc.txt").unwrap(),
            &versions[0]
        )
        .await
        .unwrap()
        .is_some(),
        "the Object-Locked version is still present",
    );
    assert_eq!(
        blob.blob_count(),
        3,
        "unlocked deletion is pending exact cleanup"
    );
    let removed = drain_cleanup(&fixture, &meta, &blob).await;
    assert_eq!(
        object_data_paths(&removed, "test-bucket/").len(),
        1,
        "the unlocked version's data file and sidecar were retired"
    );
    assert_eq!(blob.blob_count(), 2);
    let protected = meta
        .get_version(
            &bucket_name(),
            &ObjectKey::parse("doc.txt").unwrap(),
            &versions[0],
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        blob.get_bytes(protected.storage_path.as_ref().unwrap())
            .unwrap(),
        b"body-0"
    );
}

#[test]
fn earliest_expiration_matches_filters_and_chooses_earliest() {
    let last_modified = Timestamp::from_secs(1_700_000_000);
    let rules = vec![
        LifecycleRule {
            id: "disabled".to_owned(),
            enabled: false,
            filter: Filter::default(),
            actions: vec![Action::Expiration(Expiration::Days(1))],
        },
        LifecycleRule {
            id: "prefix".to_owned(),
            enabled: true,
            filter: Filter {
                prefix: Some("logs/".to_owned()),
                ..Filter::default()
            },
            actions: vec![Action::Expiration(Expiration::Days(7))],
        },
        LifecycleRule {
            id: "tags".to_owned(),
            enabled: true,
            filter: Filter {
                tags: vec![("ttl".to_owned(), "1d".to_owned())],
                ..Filter::default()
            },
            actions: vec![Action::Expiration(Expiration::Days(1))],
        },
        LifecycleRule {
            id: "date".to_owned(),
            enabled: true,
            filter: Filter::default(),
            actions: vec![Action::Expiration(Expiration::Date(1_800_000_000))],
        },
    ];

    assert_eq!(
        earliest_expiration(&rules, "other", 10, &[], last_modified),
        Some((Timestamp::from_secs(1_800_000_000), "date")),
        "disabled rules are ignored and a matching date is used"
    );
    assert_eq!(
        earliest_expiration(&rules, "logs/a", 10, &[], last_modified),
        Some((last_modified.plus_secs(7 * DAY), "prefix")),
        "a prefix rule ages from the object's last-modified time"
    );
    assert_eq!(
        earliest_expiration(
            &rules,
            "logs/a",
            10,
            &[("ttl".to_owned(), "1d".to_owned())],
            last_modified
        ),
        Some((last_modified.plus_secs(DAY), "tags")),
        "the earliest matching rule wins"
    );
    assert_eq!(
        earliest_expiration(
            &rules,
            "other",
            10,
            &[("ttl".to_owned(), "wrong".to_owned())],
            last_modified
        ),
        Some((Timestamp::from_secs(1_800_000_000), "date")),
        "tag values must match exactly"
    );
}

#[tokio::test]
async fn ttl_sweep_deletes_expired_noncurrent_and_marks_expired_current() {
    let meta = InMemoryMetadataStore::new();
    let fixture = meta.begin_fixture().await.unwrap();
    let blob = InMemoryBlobStore::new();
    let clock = TestClock::at_secs(1_700_000_000);
    make_bucket(&meta, VersioningState::Enabled).await;
    let key = ObjectKey::parse("ttl-key").unwrap();
    let v1 = VersionId::from_string("v1".to_owned());
    let v2 = VersionId::from_string("v2".to_owned());

    // A noncurrent version whose TTL has passed is permanently deleted.
    put_object_with_ttl(
        &fixture,
        &meta,
        &blob,
        "ttl-key",
        b"old",
        1_699_999_000,
        v1.clone(),
        Some(Timestamp::from_secs(1_699_999_600)),
    )
    .await;
    put_object(
        &fixture,
        &meta,
        &blob,
        "ttl-key",
        b"new",
        1_699_999_500,
        v2.clone(),
    )
    .await;
    let report = LifecycleScanner::new()
        .run_ttl_once(&meta, &blob, &clock, &[bucket_name()])
        .await
        .unwrap();
    assert_eq!(report.versions_expired, 1);
    assert!(
        meta.get_version(&bucket_name(), &key, &v1)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        meta.get_version(&bucket_name(), &key, &v2)
            .await
            .unwrap()
            .is_some()
    );

    // A current version whose TTL has passed is hidden behind a delete marker.
    let current_key = ObjectKey::parse("ttl-current").unwrap();
    let v3 = VersionId::from_string("v3".to_owned());
    put_object_with_ttl(
        &fixture,
        &meta,
        &blob,
        "ttl-current",
        b"current",
        1_699_999_000,
        v3.clone(),
        Some(Timestamp::from_secs(1_699_999_600)),
    )
    .await;
    let report = LifecycleScanner::new()
        .run_ttl_once(&meta, &blob, &clock, &[bucket_name()])
        .await
        .unwrap();
    assert_eq!(report.objects_expired, 1);
    let marker = meta
        .current_version(&bucket_name(), &current_key)
        .await
        .unwrap()
        .expect("current version");
    assert!(marker.is_delete_marker);
    assert!(
        meta.get_version(&bucket_name(), &current_key, &v3)
            .await
            .unwrap()
            .is_some()
    );
}
