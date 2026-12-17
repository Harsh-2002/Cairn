//! Gate tests for the SQLite metadata store: group-commit savepoint isolation, conditional
//! write atomicity, versioning bookkeeping, listing pagination/delimiter correctness, and the
//! reconcile oracle.

use cairn_types::meta::MultipartLimits;
use cairn_types::object::{
    CompressionDescriptor, ETag, MultipartPartRecord, ObjectVersionRow, StorageClass,
};
use cairn_types::testing::{FixtureMetadataStore, PublicationFixture};
use cairn_types::traits::{MetadataStore, ReconcileOracle};
use cairn_types::*;

#[path = "common/multipart_publication.rs"]
mod multipart_publication;
#[path = "common/object_lock_races.rs"]
mod object_lock_races;
use multipart_publication::MultipartPublication;

fn row(
    bucket: &BucketName,
    key: &str,
    version: VersionId,
    etag: &str,
    with_blob: bool,
) -> ObjectVersionRow {
    ObjectVersionRow {
        id: uuid::Uuid::new_v4().simple().to_string(),
        bucket: bucket.clone(),
        key: ObjectKey::parse(key).unwrap(),
        version_id: version,
        is_latest: true,
        is_delete_marker: false,
        size_logical: 3,
        size_physical: 3,
        etag: ETag::from_string(etag.to_owned()),
        content_type: "text/plain".to_owned(),
        content_encoding: None,
        cache_control: None,
        content_disposition: None,
        content_language: None,
        expires: None,
        expire_at: None,
        storage_path: with_blob.then(|| StoragePath::generate(bucket)),
        compression: CompressionDescriptor::Uncompressed,
        storage_class: StorageClass::Standard,
        cold_locator: None,
        owner_id: UserId::generate(),
        user_metadata: Vec::new(),
        acl: None,
        checksums: Vec::new(),
        sse_descriptor: None,
        replication_status: None,
        internal_blake3: None,
        internal_sha256: None,
        replicated_at: None,
        created_at: Timestamp(1),
        updated_at: Timestamp(1),
        multipart_parts: None,
    }
}

fn put(row: ObjectVersionRow, pc: Precondition) -> Mutation {
    Mutation::PutObjectVersion {
        row: Box::new(row),
        precondition: pc,
        initial_state: InitialObjectState::default(),
        replication: Vec::new(),
    }
}

#[tokio::test]
async fn user_policy_round_trips() {
    let store = cairn_meta::open_in_memory().unwrap();
    let id = UserId::generate();
    store
        .submit(Mutation::CreateUser(Box::new(UserRecord {
            user: User {
                id: id.clone(),
                display_name: "alice".to_owned(),
                access_key_id: "cairn_alice".to_owned(),
                sigv4_access_key_id: None,
                role: Role::Member,
                is_active: true,
                quota_bytes: None,
                created_at: Timestamp(1),
                updated_at: Timestamp(1),
            },
            bearer_secret_hash: "h".to_owned(),
            sigv4_secret_ciphertext: None,
            sigv4_secret_nonce: None,
        })))
        .await
        .unwrap();
    // No policy initially.
    assert_eq!(store.get_user_policy(&id).await.unwrap(), None);
    // Set → read back the exact stored JSON.
    let doc = r#"{"Version":"2012-10-17","Statement":[]}"#.to_owned();
    store
        .submit(Mutation::SetUserPolicy {
            user_id: id.clone(),
            policy: Some(doc.clone()),
        })
        .await
        .unwrap();
    assert_eq!(store.get_user_policy(&id).await.unwrap(), Some(doc));
    // Clear → back to None.
    store
        .submit(Mutation::SetUserPolicy {
            user_id: id.clone(),
            policy: None,
        })
        .await
        .unwrap();
    assert_eq!(store.get_user_policy(&id).await.unwrap(), None);
    // An unknown user has no policy.
    assert_eq!(
        store.get_user_policy(&UserId::generate()).await.unwrap(),
        None
    );
}

#[tokio::test]
async fn object_shares_round_trip_and_revoke() {
    let store = cairn_meta::open_in_memory().unwrap();
    let bucket = BucketName::parse("photos").unwrap();
    let key = ObjectKey::parse("a/b.jpg").unwrap();
    let raw_token = "cairn-share-sentinel-raw-token";
    let token_hash = ShareLookupHash::for_token(raw_token);
    let row = ShareRow {
        id: "share-1".to_owned(),
        token_hash,
        bucket: bucket.clone(),
        key: key.clone(),
        version_id: Some(VersionId::from_string("v1".to_owned())),
        expires_at: None, // forever
        disposition: ShareDisposition::Attachment,
        filename: Some("download.jpg".to_owned()),
        created_by: UserId("admin".to_owned()),
        created_at: Timestamp(100),
        revoked_at: None,
    };
    store
        .submit(Mutation::CreateShare(Box::new(row.clone())))
        .await
        .unwrap();

    // Management round-trips by stable id, while redemption uses only the fixed-width lookup
    // hash. The raw token is absent from the domain row and its redacted Debug representation.
    let got = store.get_share_by_id("share-1").await.unwrap().unwrap();
    assert_eq!(got, row);
    assert_eq!(
        store
            .get_share_by_token_hash(&token_hash)
            .await
            .unwrap()
            .unwrap(),
        row
    );
    assert!(!format!("{row:?}").contains(raw_token));
    // Listed per-key and per-bucket.
    assert_eq!(
        store.list_shares(&bucket, Some(&key)).await.unwrap().len(),
        1
    );
    assert_eq!(store.list_shares(&bucket, None).await.unwrap().len(), 1);
    // Unknown id/hash → None.
    assert!(store.get_share_by_id("nope").await.unwrap().is_none());
    assert!(
        store
            .get_share_by_token_hash(&ShareLookupHash::for_token("nope"))
            .await
            .unwrap()
            .is_none()
    );

    // Revoke by stable id sets revoked_at; the row remains readable (the resolver checks the flag).
    store
        .submit(Mutation::RevokeShare {
            id: "share-1".to_owned(),
            now: Timestamp(200),
        })
        .await
        .unwrap();
    let revoked = store.get_share_by_id("share-1").await.unwrap().unwrap();
    assert_eq!(revoked.revoked_at, Some(Timestamp(200)));

    // Revoke is idempotent: a second revoke does not move the timestamp.
    store
        .submit(Mutation::RevokeShare {
            id: "share-1".to_owned(),
            now: Timestamp(999),
        })
        .await
        .unwrap();
    assert_eq!(
        store
            .get_share_by_id("share-1")
            .await
            .unwrap()
            .unwrap()
            .revoked_at,
        Some(Timestamp(200))
    );
}

#[tokio::test]
async fn put_is_visible_only_after_commit() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("bkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(Bucket {
            name: b.clone(),
            owner_id: UserId("owner".into()),
            created_at: Timestamp(1),
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
            versioning: VersioningState::Enabled,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            region: "us-east-1".into(),
            compression: None,
        })))
        .await
        .unwrap();
    let k = ObjectKey::parse("k").unwrap();
    store
        .submit_fixture(
            &fixture,
            put(
                row(&b, "k", VersionId::null(), "e1", true),
                Precondition::default(),
            ),
        )
        .await
        .unwrap();
    // The submit future only resolved after the commit, so the row is immediately visible.
    let got = store.current_version(&b, &k).await.unwrap().unwrap();
    assert_eq!(got.etag.as_str(), "e1");
}

#[tokio::test]
async fn multipart_part_layout_round_trips() {
    let store = cairn_meta::open_in_memory().unwrap();
    let b = BucketName::parse("bkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(Bucket {
            name: b.clone(),
            owner_id: UserId("owner".into()),
            created_at: Timestamp(1),
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
            versioning: VersioningState::Enabled,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            region: "us-east-1".into(),
            compression: None,
        })))
        .await
        .unwrap();
    let k = ObjectKey::parse("k").unwrap();
    let mut r = row(&b, "k", VersionId::null(), "e1", false);
    r.multipart_parts = Some(vec![
        MultipartPartRecord {
            part_number: 1,
            size: 5 * 1024 * 1024,
        },
        MultipartPartRecord {
            part_number: 3,
            size: 9,
        },
    ]);
    store.submit(put(r, Precondition::default())).await.unwrap();
    let got = store.current_version(&b, &k).await.unwrap().unwrap();
    assert_eq!(
        got.multipart_parts,
        Some(vec![
            MultipartPartRecord {
                part_number: 1,
                size: 5 * 1024 * 1024,
            },
            MultipartPartRecord {
                part_number: 3,
                size: 9,
            },
        ])
    );
}

#[tokio::test]
async fn conditional_write_atomic() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("bkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(Bucket {
            name: b.clone(),
            owner_id: UserId("owner".into()),
            created_at: Timestamp(1),
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
            versioning: VersioningState::Enabled,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            region: "us-east-1".into(),
            compression: None,
        })))
        .await
        .unwrap();
    store
        .submit_fixture(
            &fixture,
            put(
                row(&b, "k", VersionId::null(), "e1", true),
                Precondition::default(),
            ),
        )
        .await
        .unwrap();

    // If-None-Match: * must fail now that the object exists.
    let err = store
        .submit_fixture(
            &fixture,
            put(
                row(&b, "k", VersionId::null(), "e2", true),
                Precondition {
                    if_match: None,
                    if_none_match: Some(IfNoneMatch::Any),
                },
            ),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, MetaError::PreconditionFailed));

    // If-Match the current etag succeeds.
    store
        .submit_fixture(
            &fixture,
            put(
                row(&b, "k", VersionId::null(), "e3", true),
                Precondition {
                    if_match: Some(ETag::from_string("e1".into())),
                    if_none_match: None,
                },
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .current_version(&b, &ObjectKey::parse("k").unwrap())
            .await
            .unwrap()
            .unwrap()
            .etag
            .as_str(),
        "e3"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn group_commit_isolates_failed_mutations() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("bkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(Bucket {
            name: b.clone(),
            owner_id: UserId("owner".into()),
            created_at: Timestamp(1),
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
            versioning: VersioningState::Enabled,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            region: "us-east-1".into(),
            compression: None,
        })))
        .await
        .unwrap();
    // Seed one object so the failing precondition has something to collide with.
    store
        .submit_fixture(
            &fixture,
            put(
                row(&b, "exists", VersionId::null(), "e", true),
                Precondition::default(),
            ),
        )
        .await
        .unwrap();

    // Fire many concurrent submits: 49 distinct successful puts + 1 doomed conditional put.
    // Admit each physical write before releasing concurrent publication to the real Writer.
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(51));
    let mut handles = Vec::new();
    for i in 0..49 {
        let operation = fixture
            .prepare_put(
                &store,
                put(
                    row(&b, &format!("k{i:03}"), VersionId::null(), "e", true),
                    Precondition::default(),
                ),
            )
            .await
            .unwrap();
        let s = store.clone();
        let barrier = barrier.clone();
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            s.submit(operation).await
        }));
    }
    let operation = fixture
        .prepare_put(
            &store,
            put(
                row(&b, "exists", VersionId::null(), "e2", true),
                Precondition {
                    if_match: None,
                    if_none_match: Some(IfNoneMatch::Any),
                },
            ),
        )
        .await
        .unwrap();
    let s = store.clone();
    let doomed_barrier = barrier.clone();
    let doomed = tokio::spawn(async move {
        doomed_barrier.wait().await;
        s.submit(operation).await
    });
    barrier.wait().await;

    for h in handles {
        h.await.unwrap().expect("distinct puts must all commit");
    }
    assert!(matches!(
        doomed.await.unwrap(),
        Err(MetaError::PreconditionFailed)
    ));

    // The doomed mutation's rollback must not have touched its batch-mates: exactly 50 objects.
    let counts = store.aggregate_counts().await.unwrap();
    assert_eq!(
        counts.objects, 50,
        "all successful puts committed, the failed one isolated"
    );
}

#[tokio::test]
async fn versioning_history_and_promotion() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("bkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(Bucket {
            name: b.clone(),
            owner_id: UserId("owner".into()),
            created_at: Timestamp(1),
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
            versioning: VersioningState::Enabled,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            region: "us-east-1".into(),
            compression: None,
        })))
        .await
        .unwrap();
    let k = ObjectKey::parse("doc").unwrap();
    let v1 = VersionId::from_string("00000001".into());
    let v2 = VersionId::from_string("00000002".into());
    let v3 = VersionId::from_string("00000003".into());
    for v in [&v1, &v2, &v3] {
        store
            .submit_fixture(
                &fixture,
                put(
                    row(&b, "doc", v.clone(), "e", true),
                    Precondition::default(),
                ),
            )
            .await
            .unwrap();
    }
    assert_eq!(
        store
            .current_version(&b, &k)
            .await
            .unwrap()
            .unwrap()
            .version_id,
        v3
    );

    let del = store
        .submit(Mutation::DeleteVersion {
            bucket: b.clone(),
            key: k.clone(),
            version_id: v3.clone(),
            expected_row_id: None,
            expected_updated_at: None,
            require_sole_key_version: false,
            now: Timestamp(i64::MAX),
            bypass: GovernanceBypass::Denied,
        })
        .await
        .unwrap();
    assert!(matches!(
        del,
        MutationOutcome::Deleted {
            promoted_latest: true,
            ..
        }
    ));
    assert_eq!(
        store
            .current_version(&b, &k)
            .await
            .unwrap()
            .unwrap()
            .version_id,
        v2
    );

    let all = store
        .list_versions(
            &b,
            &ListQuery {
                limit: 100,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(all.items.len(), 2);
}

#[tokio::test]
async fn object_write_resolution_is_exact_and_unversioned_aba_safe() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let bucket = BucketName::parse("write-resolution").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(Bucket {
            name: bucket.clone(),
            owner_id: UserId("owner".into()),
            created_at: Timestamp(1),
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
            versioning: VersioningState::Enabled,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            region: "us-east-1".into(),
            compression: None,
        })))
        .await
        .unwrap();
    let key = ObjectKey::parse("object").unwrap();
    let version_id = VersionId::null();
    let first = row(&bucket, "object", version_id.clone(), "first", true);
    let first_id = first.id.clone();
    let first_path = first.storage_path.clone().unwrap();
    store
        .submit_fixture(&fixture, put(first, Precondition::default()))
        .await
        .unwrap();

    let resolve = |row_id: String, storage_path: StoragePath| Mutation::ResolveObjectWrite {
        bucket: bucket.clone(),
        key: key.clone(),
        version_id: version_id.clone(),
        row_id,
        storage_path,
    };
    assert_eq!(
        store
            .submit(resolve(first_id.clone(), first_path.clone()))
            .await
            .unwrap(),
        MutationOutcome::ObjectWriteResolved { referenced: true }
    );
    assert_eq!(
        store
            .submit(resolve("wrong-row".to_owned(), first_path.clone()))
            .await
            .unwrap(),
        MutationOutcome::ObjectWriteResolved { referenced: false }
    );
    assert_eq!(
        store
            .submit(resolve(first_id.clone(), StoragePath::generate(&bucket)))
            .await
            .unwrap(),
        MutationOutcome::ObjectWriteResolved { referenced: false }
    );

    let second = row(&bucket, "object", version_id.clone(), "second", true);
    let second_id = second.id.clone();
    let second_path = second.storage_path.clone().unwrap();
    store
        .submit_fixture(&fixture, put(second, Precondition::default()))
        .await
        .unwrap();
    assert_eq!(
        store.submit(resolve(first_id, first_path)).await.unwrap(),
        MutationOutcome::ObjectWriteResolved { referenced: false },
        "a delayed recovery cannot mistake a newer null-version row for the old write"
    );
    assert_eq!(
        store.submit(resolve(second_id, second_path)).await.unwrap(),
        MutationOutcome::ObjectWriteResolved { referenced: true }
    );
}

#[tokio::test]
async fn multipart_part_write_resolution_is_exact_and_retry_aba_safe() {
    let sqlite = cairn_meta::open_in_memory().unwrap();
    let double = cairn_types::testing::InMemoryMetadataStore::new();
    for (index, store) in [&sqlite as &dyn MetadataStore, &double as &dyn MetadataStore]
        .into_iter()
        .enumerate()
    {
        let fixture = store.begin_fixture().await.unwrap();
        let mut publications = MultipartPublication::new(&fixture);
        let bucket_name = format!("part-resolution-{index}");
        let bucket = BucketName::parse(&bucket_name).unwrap();
        let upload_id = UploadId::generate();
        store
            .submit(Mutation::CreateBucket(Box::new(crate::bucket(
                &bucket_name,
            ))))
            .await
            .unwrap();
        store
            .submit(multipart(&bucket, "object", upload_id.as_str()))
            .await
            .unwrap();

        let record = |attempt: &str, path: StoragePath| Mutation::RecordPart {
            upload_id: upload_id.clone(),
            attempt_id: attempt.to_owned(),
            part: PartRecord {
                part_number: 1,
                size: 4,
                etag: attempt.to_owned(),
                storage_path: path,
                checksum: None,
                part_dek: None,
            },
        };
        let reserve = |attempt: &str| Mutation::ReserveMultipartPart {
            upload_id: upload_id.clone(),
            part_number: 1,
            attempt_id: attempt.to_owned(),
            reserved_bytes: 4,
            max_parts_per_upload: 10_000,
            now: Timestamp(2),
        };
        let resolve = |path: StoragePath| Mutation::ResolveMultipartPartWrite {
            upload_id: upload_id.clone(),
            part_number: 1,
            storage_path: path,
        };
        let first_path = StoragePath::from_string(format!(
            ".staging/multipart/{}/00001-first",
            upload_id.as_str()
        ));
        publications
            .reserve_part(store, reserve("first"))
            .await
            .unwrap();
        publications
            .record_part(store, record("first", first_path.clone()))
            .await
            .unwrap();
        assert_eq!(
            store.submit(resolve(first_path.clone())).await.unwrap(),
            MutationOutcome::MultipartPartWriteResolved { referenced: true }
        );

        let second_path = StoragePath::from_string(format!(
            ".staging/multipart/{}/00001-second",
            upload_id.as_str()
        ));
        publications
            .reserve_part(store, reserve("second"))
            .await
            .unwrap();
        publications
            .record_part(store, record("second", second_path.clone()))
            .await
            .unwrap();
        assert_eq!(
            store.submit(resolve(first_path)).await.unwrap(),
            MutationOutcome::MultipartPartWriteResolved { referenced: false },
            "delayed recovery for the first attempt must not match its superseding retry"
        );
        assert_eq!(
            store.submit(resolve(second_path)).await.unwrap(),
            MutationOutcome::MultipartPartWriteResolved { referenced: true }
        );
    }
}

#[tokio::test]
async fn listing_prefix_delimiter_and_pagination() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("bkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(Bucket {
            name: b.clone(),
            owner_id: UserId("owner".into()),
            created_at: Timestamp(1),
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
            versioning: VersioningState::Enabled,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            region: "us-east-1".into(),
            compression: None,
        })))
        .await
        .unwrap();
    for k in ["a/1", "a/2", "a/3", "b/1", "c"] {
        store
            .submit_fixture(
                &fixture,
                put(
                    row(&b, k, VersionId::null(), "e", true),
                    Precondition::default(),
                ),
            )
            .await
            .unwrap();
    }

    // Delimiter groups a/* and b/* into common prefixes; c is a direct object.
    let page = store
        .list_current(
            &b,
            &ListQuery {
                delimiter: Some("/".into()),
                limit: 100,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(page.common_prefixes, vec!["a/".to_owned(), "b/".to_owned()]);
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].key.as_str(), "c");

    // Prefix a/ with no delimiter returns the three objects.
    let page = store
        .list_current(
            &b,
            &ListQuery {
                prefix: Some("a/".into()),
                limit: 100,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(page.items.len(), 3);

    // Pagination: page size 2 across the full keyspace concatenates to the full listing.
    let mut all = Vec::new();
    let mut cursor = None;
    loop {
        let page = store
            .list_current(
                &b,
                &ListQuery {
                    cursor: cursor.clone(),
                    limit: 2,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        all.extend(page.items.iter().map(|i| i.key.as_str().to_owned()));
        if !page.truncated {
            break;
        }
        cursor = page.next_cursor.clone();
        assert!(cursor.is_some());
    }
    assert_eq!(all, vec!["a/1", "a/2", "a/3", "b/1", "c"]);
}

// Regression: an empty-but-present delimiter ("") must behave as "no delimiter" (S3 semantics),
// not as a zero-width separator. `str::find("")` is `Some(0)`, so an unguarded scan would collapse
// every key into one CommonPrefix and return zero objects — which is exactly what made warp's
// (minio-go) recursive list, always sent with `delimiter=`, error against Cairn on every op.
#[tokio::test]
async fn listing_empty_delimiter_lists_all_objects() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("bkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(Bucket {
            name: b.clone(),
            owner_id: UserId("owner".into()),
            created_at: Timestamp(1),
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
            versioning: VersioningState::Enabled,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            region: "us-east-1".into(),
            compression: None,
        })))
        .await
        .unwrap();
    for k in ["a/1", "a/2", "b/1", "c"] {
        store
            .submit_fixture(
                &fixture,
                put(
                    row(&b, k, VersionId::null(), "e", true),
                    Precondition::default(),
                ),
            )
            .await
            .unwrap();
    }

    let page = store
        .list_current(
            &b,
            &ListQuery {
                delimiter: Some("".into()),
                limit: 100,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // Same as no delimiter: every key is a direct object, no common prefixes.
    assert!(page.common_prefixes.is_empty());
    assert_eq!(
        page.items
            .iter()
            .map(|i| i.key.as_str().to_owned())
            .collect::<Vec<_>>(),
        vec!["a/1", "a/2", "b/1", "c"],
    );
}

/// An ACTIVE multipart session on `bucket`/`key` with upload id `id`. Only the fields the listing
/// reads (bucket, key, status, upload id) matter; the rest are placeholders.
fn multipart(bucket: &BucketName, key: &str, id: &str) -> Mutation {
    Mutation::CreateMultipart {
        session: Box::new(MultipartSession {
            upload_id: UploadId::from_string(id.to_owned()),
            bucket: bucket.clone(),
            key: ObjectKey::parse(key).unwrap(),
            content_type: "application/octet-stream".to_owned(),
            content_disposition: None,
            status: MultipartStatus::Active,
            owner_id: UserId("owner".to_owned()),
            initiated_by: UserId("owner".to_owned()),
            intended_acl: None,
            replica_intent: None,
            user_metadata: Vec::new(),
            initial_tags: Vec::new(),
            lock_intent: ExplicitObjectLockIntent::default(),
            sse_requested: false,
            encrypt_parts: false,
            sse_kms_requested: false,
            sse_kms_key_id: None,
            sse_bucket_key_enabled: false,
            created_at: Timestamp(1),
            updated_at: Timestamp(1),
        }),
        limits: cairn_types::meta::MultipartLimits::default(),
    }
}

/// AUD-026: the writer, not a preflight read, owns the Abort-vs-Complete decision. Exercise both
/// deterministic submission orders against the production SQLite store and the canonical
/// in-memory double so downstream protocol tests cannot observe a more permissive model.
#[tokio::test]
async fn multipart_terminal_owner_is_atomic_in_sqlite_and_double() {
    let sqlite = cairn_meta::open_in_memory().unwrap();
    let double = cairn_types::testing::InMemoryMetadataStore::new();

    for (index, store) in [&sqlite as &dyn MetadataStore, &double as &dyn MetadataStore]
        .into_iter()
        .enumerate()
    {
        let fixture = store.begin_fixture().await.unwrap();
        let mut publications = MultipartPublication::new(&fixture);
        let bucket_name = format!("terminal-{index}");
        let b = BucketName::parse(&bucket_name).unwrap();
        store
            .submit(Mutation::CreateBucket(Box::new(bucket(&bucket_name))))
            .await
            .unwrap();

        // Complete claims first: Abort loses and cannot consume the session. A failed completer can
        // release and reclaim, after which the guarded final mutation commits exactly once.
        let complete_wins = UploadId::generate();
        store
            .submit(multipart(&b, "complete", complete_wins.as_str()))
            .await
            .unwrap();
        let orphan_row = row(
            &b,
            "complete",
            VersionId::from_string("orphan".into()),
            "orphan",
            true,
        );
        let stale_row = row(
            &b,
            "complete",
            VersionId::from_string("stale".into()),
            "must-not-land",
            true,
        );
        let completed_row = row(
            &b,
            "complete",
            VersionId::from_string("v1".into()),
            "completed",
            true,
        );
        let restart_orphan_token = MultipartClaimToken::generate();
        assert!(matches!(
            publications
                .claim(
                    store,
                    Mutation::ClaimMultipart {
                        upload_id: complete_wins.clone(),
                        claim_token: restart_orphan_token,
                    },
                    &orphan_row
                )
                .await
                .unwrap(),
            MutationOutcome::StorageMultipartClaim {
                claim: ClaimOutcome::Claimed(_),
                ..
            }
        ));
        assert!(matches!(
            store
                .submit(Mutation::AbortMultipart(complete_wins.clone()))
                .await
                .unwrap(),
            MutationOutcome::MultipartTerminal(MultipartTerminalOutcome::NotOwner)
        ));
        assert!(store.get_multipart(&complete_wins).await.unwrap().is_some());
        // A process restart has no surviving completion request. Its pre-bind recovery returns the
        // orphaned claim to active without consuming the session or parts.
        store
            .submit(Mutation::RecoverMultipartClaims)
            .await
            .unwrap();
        assert_eq!(
            store
                .get_multipart(&complete_wins)
                .await
                .unwrap()
                .expect("recovered session")
                .status,
            MultipartStatus::Active
        );
        let stale_token = MultipartClaimToken::generate();
        assert!(matches!(
            publications
                .claim(
                    store,
                    Mutation::ClaimMultipart {
                        upload_id: complete_wins.clone(),
                        claim_token: stale_token.clone(),
                    },
                    &stale_row
                )
                .await
                .unwrap(),
            MutationOutcome::StorageMultipartClaim {
                claim: ClaimOutcome::Claimed(_),
                ..
            }
        ));
        assert!(matches!(
            store
                .submit(Mutation::ReleaseMultipartClaim {
                    upload_id: complete_wins.clone(),
                    claim_token: stale_token.clone(),
                })
                .await
                .unwrap(),
            MutationOutcome::MultipartClaimRelease(ClaimReleaseOutcome::Released)
        ));
        let completing_token = MultipartClaimToken::generate();
        assert!(matches!(
            publications
                .claim(
                    store,
                    Mutation::ClaimMultipart {
                        upload_id: complete_wins.clone(),
                        claim_token: completing_token.clone(),
                    },
                    &completed_row
                )
                .await
                .unwrap(),
            MutationOutcome::StorageMultipartClaim {
                claim: ClaimOutcome::Claimed(_),
                ..
            }
        ));
        assert!(matches!(
            store
                .submit(Mutation::ReleaseMultipartClaim {
                    upload_id: complete_wins.clone(),
                    claim_token: stale_token.clone(),
                })
                .await
                .unwrap(),
            MutationOutcome::MultipartClaimRelease(ClaimReleaseOutcome::NotOwner)
        ));
        assert!(matches!(
            publications
                .complete(
                    store,
                    Mutation::CompleteMultipart {
                        upload_id: complete_wins.clone(),
                        claim_token: stale_token,
                        row: Box::new(stale_row),
                        precondition: Precondition::default(),
                        replication: Vec::new(),
                    }
                )
                .await
                .unwrap(),
            MutationOutcome::MultipartTerminal(MultipartTerminalOutcome::NotOwner)
        ));
        assert_eq!(
            store
                .get_multipart(&complete_wins)
                .await
                .unwrap()
                .expect("new claimant remains owner")
                .status,
            MultipartStatus::Completing
        );
        assert!(matches!(
            publications
                .complete(
                    store,
                    Mutation::CompleteMultipart {
                        upload_id: complete_wins,
                        claim_token: completing_token,
                        row: Box::new(completed_row),
                        precondition: Precondition::default(),
                        replication: Vec::new(),
                    }
                )
                .await
                .unwrap(),
            MutationOutcome::MultipartTerminal(MultipartTerminalOutcome::Completed { .. })
        ));

        // Abort removes active first: Claim and a direct final mutation both lose, and no object
        // row may be installed after the session has gone.
        let aborted_token = MultipartClaimToken::generate();
        let aborted_row = row(
            &b,
            "aborted",
            VersionId::from_string("v1".into()),
            "must-not-land",
            true,
        );
        let abort_wins = UploadId::generate();
        store
            .submit(multipart(&b, "aborted", abort_wins.as_str()))
            .await
            .unwrap();
        assert!(matches!(
            store
                .submit(Mutation::AbortMultipart(abort_wins.clone()))
                .await
                .unwrap(),
            MutationOutcome::MultipartTerminal(MultipartTerminalOutcome::Aborted)
        ));
        assert!(matches!(
            publications
                .claim(
                    store,
                    Mutation::ClaimMultipart {
                        upload_id: abort_wins.clone(),
                        claim_token: aborted_token.clone(),
                    },
                    &aborted_row
                )
                .await
                .unwrap(),
            MutationOutcome::StorageMultipartClaim {
                claim: ClaimOutcome::NotFound,
                ..
            }
        ));
        assert!(matches!(
            publications
                .complete(
                    store,
                    Mutation::CompleteMultipart {
                        upload_id: abort_wins,
                        claim_token: aborted_token.clone(),
                        row: Box::new(aborted_row),
                        precondition: Precondition::default(),
                        replication: Vec::new(),
                    }
                )
                .await,
            Ok(MutationOutcome::StoragePublicationNotApplied)
        ));
        assert!(
            store
                .current_version(&b, &ObjectKey::parse("aborted").unwrap())
                .await
                .unwrap()
                .is_none()
        );
    }
}

/// Even a zero-length part creates a session-directory entry. Terminal cleanup therefore needs a
/// retry token independent of the byte charge; otherwise an unlink failure for that directory
/// would vanish from the sweeper simply because the ledger total is zero.
#[tokio::test]
async fn zero_length_multipart_terminal_cleanup_remains_retryable() {
    let sqlite = cairn_meta::open_in_memory().unwrap();
    let double = cairn_types::testing::InMemoryMetadataStore::new();

    for (index, store) in [&sqlite as &dyn MetadataStore, &double as &dyn MetadataStore]
        .into_iter()
        .enumerate()
    {
        let fixture = store.begin_fixture().await.unwrap();
        let mut publications = MultipartPublication::new(&fixture);
        let bucket_name = format!("zero-cleanup-{index}");
        let bucket_id = BucketName::parse(&bucket_name).unwrap();
        let upload_id = UploadId::generate();
        store
            .submit(Mutation::CreateBucket(Box::new(bucket(&bucket_name))))
            .await
            .unwrap();
        store
            .submit(multipart(&bucket_id, "empty", upload_id.as_str()))
            .await
            .unwrap();
        publications
            .reserve_part(
                store,
                Mutation::ReserveMultipartPart {
                    upload_id: upload_id.clone(),
                    part_number: 1,
                    attempt_id: "zero-attempt".to_owned(),
                    reserved_bytes: 0,
                    max_parts_per_upload: 10_000,
                    now: Timestamp(2),
                },
            )
            .await
            .unwrap();
        publications
            .record_part(
                store,
                Mutation::RecordPart {
                    upload_id: upload_id.clone(),
                    attempt_id: "zero-attempt".to_owned(),
                    part: PartRecord {
                        part_number: 1,
                        size: 0,
                        etag: "empty".to_owned(),
                        storage_path: StoragePath::from_string(format!(
                            ".staging/multipart/{}/00001-zero-attempt",
                            upload_id.as_str()
                        )),
                        checksum: None,
                        part_dek: None,
                    },
                },
            )
            .await
            .unwrap();
        store
            .submit(Mutation::AbortMultipart(upload_id.clone()))
            .await
            .unwrap();

        assert!(store.list_multipart_cleanups(10).await.unwrap().is_empty());
        let batch = claim_fixture_cleanup(store, &fixture, Timestamp(3)).await;
        let path = format!(".staging/multipart/{upload_id}/00001-zero-attempt");
        assert!(
            batch
                .iter()
                .any(|cleanup| cleanup.path.as_str() == path && cleanup.quota_debt_id.is_some()),
            "even a zero-byte terminal part retains exact retryable cleanup debt"
        );
        retire_fixture_cleanup(store, batch, Timestamp(3)).await;
        assert!(
            claim_fixture_cleanup(store, &fixture, Timestamp(4))
                .await
                .is_empty()
        );
    }
}

/// Double-vs-engine parity for `list_multipart_uploads`. `cairn-types`' in-memory double is the
/// reference engine every other crate unit-tests against, so a divergence from this store is a bug
/// in its own right: downstream tests pin behaviour production does not have. `cairn-types` cannot
/// depend on `cairn-meta` (that is the dependency direction of the whole workspace), and the
/// `cairn-meta-async` parity gate is glibc-only and scoped to libSQL-vs-rusqlite — so the one place
/// that can hold BOTH the double and the real engine, and that always compiles, is here.
///
/// Issue #2 flipped this test's expectation on purpose — it is a deliberate behaviour change, not a
/// weakened assertion. All three engines used to filter the key-marker with `> prefix`, so a marker
/// EQUAL to the prefix was discarded and the key that IS the prefix was listed. Per S3, `key-marker`
/// alone means "begin AFTER that key", so an equal marker must be RETAINED and must then exclude its
/// own key: the filter is now `>= prefix` and the assertion below expects "p" to be skipped. Keeping
/// the marker is also what stops the pagination loop the corrected-boundary test pins.
#[tokio::test]
async fn list_multipart_uploads_key_marker_equal_to_prefix_matches_the_double() {
    let sqlite = cairn_meta::open_in_memory().unwrap();
    let double = cairn_types::testing::InMemoryMetadataStore::new();
    let b = BucketName::parse("bkt").unwrap();

    for s in [&sqlite as &dyn MetadataStore, &double as &dyn MetadataStore] {
        s.submit(Mutation::CreateBucket(Box::new(bucket("bkt"))))
            .await
            .unwrap();
        // "p" is BOTH the prefix and a real key; "pa" sorts after it.
        s.submit(multipart(&b, "p", "u-1")).await.unwrap();
        s.submit(multipart(&b, "pa", "u-2")).await.unwrap();
    }

    let query = ListQuery {
        prefix: Some("p".into()),
        // The boundary marker: equal to the prefix, i.e. "resume after the key 'p'".
        cursor: Some("p".into()),
        limit: 100,
        ..Default::default()
    };
    let mut listed = Vec::new();
    for s in [&sqlite as &dyn MetadataStore, &double as &dyn MetadataStore] {
        let page = s.list_multipart_uploads(&b, &query).await.unwrap();
        listed.push(
            page.items
                .iter()
                .map(|u| u.key.as_str().to_owned())
                .collect::<Vec<_>>(),
        );
    }
    assert_eq!(
        listed[0], listed[1],
        "the double diverged from the SQLite engine on key-marker == prefix"
    );
    assert_eq!(
        listed[0],
        vec!["pa"],
        "a key-marker skips its own key, even when that key is also the prefix"
    );

    // Not over-tight: a marker strictly ABOVE the prefix still skips that key, in both engines.
    let query = ListQuery {
        prefix: Some("p".into()),
        cursor: Some("pa".into()),
        limit: 100,
        ..Default::default()
    };
    let mut listed = Vec::new();
    for s in [&sqlite as &dyn MetadataStore, &double as &dyn MetadataStore] {
        let page = s.list_multipart_uploads(&b, &query).await.unwrap();
        listed.push(page.items.len());
    }
    assert_eq!(listed[0], listed[1]);
    assert_eq!(listed[0], 0, "key-marker 'pa' consumes both 'p' and 'pa'");
}

/// Issue #2, the actual bug: a truncation boundary landing on a key EQUAL to the prefix must
/// ADVANCE the listing, not restart it. Both SQL engines and the double used to drop a key-marker
/// equal to the prefix, and the upload-id-marker is gated on the key-marker being present — so the
/// pair that resumes mid-key was thrown away and every page was page 1. A client paging a key with
/// more concurrent sessions than `max-uploads` looped forever.
///
/// Driven as a real pagination loop (page N's markers feed page N+1) against BOTH the engine and
/// the double, because the loop is the failure: asserting on one page in isolation cannot see it.
#[tokio::test]
async fn list_multipart_uploads_paginates_past_a_key_equal_to_the_prefix() {
    let sqlite = cairn_meta::open_in_memory().unwrap();
    let double = cairn_types::testing::InMemoryMetadataStore::new();
    let b = BucketName::parse("bkt").unwrap();

    for s in [&sqlite as &dyn MetadataStore, &double as &dyn MetadataStore] {
        s.submit(Mutation::CreateBucket(Box::new(bucket("bkt"))))
            .await
            .unwrap();
        // One key holding 5 concurrent sessions, and the key is exactly the prefix below.
        for i in 1..=5 {
            s.submit(multipart(&b, "video.mp4", &format!("u-{i}")))
                .await
                .unwrap();
        }
    }

    for s in [&sqlite as &dyn MetadataStore, &double as &dyn MetadataStore] {
        let mut pages: Vec<Vec<String>> = Vec::new();
        let (mut cursor, mut upload_marker) = (None, None);
        loop {
            let query = ListQuery {
                prefix: Some("video.mp4".into()),
                cursor: cursor.clone(),
                version_id_marker: upload_marker.clone(),
                limit: 2,
                ..Default::default()
            };
            let page = s.list_multipart_uploads(&b, &query).await.unwrap();
            pages.push(
                page.items
                    .iter()
                    .map(|u| u.upload_id.as_str().to_owned())
                    .collect(),
            );
            if !page.truncated {
                break;
            }
            // A truncated page that fails to advance its markers would spin here forever; bound the
            // loop so the regression fails as an assertion rather than hanging the suite.
            assert!(
                pages.len() <= 4,
                "listing never terminated — pages so far: {pages:?}"
            );
            (cursor, upload_marker) = (page.next_cursor, page.next_version_id_marker);
        }

        // 5 sessions at 2 per page: three pages, strictly advancing, no duplicates, no gaps.
        assert_eq!(
            pages,
            vec![vec!["u-1", "u-2"], vec!["u-3", "u-4"], vec!["u-5"]],
            "paging did not advance past the key that is also the prefix"
        );
    }
}

#[tokio::test]
async fn reconcile_oracle_reports_membership() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("bkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(Bucket {
            name: b.clone(),
            owner_id: UserId("owner".into()),
            created_at: Timestamp(1),
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
            versioning: VersioningState::Enabled,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            region: "us-east-1".into(),
            compression: None,
        })))
        .await
        .unwrap();
    let r = row(&b, "k", VersionId::null(), "e", true);
    let live_path = r.storage_path.clone().unwrap();
    store
        .submit_fixture(&fixture, put(r, Precondition::default()))
        .await
        .unwrap();

    let oracle = store.reconcile_oracle();
    let orphan = StoragePath::from_string("b/orphan".into());
    let answers = oracle.live_blobs(&[live_path, orphan]).await.unwrap();
    assert_eq!(answers, vec![true, false]);
}

#[tokio::test]
async fn checkpoint_truncates_wal_and_reports_frames() {
    // The checkpointer needs an on-disk database so a real -wal sidecar exists to stat/truncate.
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("meta.sqlite");
    let store = cairn_meta::open(&db, &cairn_meta::OpenOptions::default()).unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("bkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(Bucket {
            name: b.clone(),
            owner_id: UserId("owner".into()),
            created_at: Timestamp(1),
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
            versioning: VersioningState::Enabled,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            region: "us-east-1".into(),
            compression: None,
        })))
        .await
        .unwrap();

    // Write enough versions to grow the WAL.
    for i in 0..64 {
        store
            .submit_fixture(
                &fixture,
                put(
                    row(&b, &format!("k{i:03}"), VersionId::null(), "e", true),
                    Precondition::default(),
                ),
            )
            .await
            .unwrap();
    }

    // The writes left frames in the -wal file.
    let before = store.wal_size_bytes().await.unwrap();
    assert!(before > 0, "writes should have grown the WAL");

    // A truncating checkpoint runs on the writer thread without error and reports its frame
    // counts. SQLite's implicit PASSIVE autocheckpoint may already have moved some frames into
    // the database (without shrinking the file), so `log_frames` is the count still present at
    // checkpoint time; what we require is that the run completes uncontended and the counts are
    // internally consistent.
    let stats = store.checkpoint().await.unwrap();
    assert!(
        !stats.busy,
        "the single-writer design means the checkpoint is never blocked, got {stats:?}"
    );
    assert!(
        stats.checkpointed_frames <= stats.log_frames,
        "cannot checkpoint more frames than the WAL holds, got {stats:?}"
    );

    // TRUNCATE resets the -wal file (the F-3 fix: the file would otherwise grow unbounded), so
    // it is now strictly smaller than before — typically zero.
    let after = store.wal_size_bytes().await.unwrap();
    assert!(
        after < before,
        "truncating checkpoint should shrink the WAL: before={before} after={after}"
    );

    // A second checkpoint immediately after a truncate finds an (almost) empty WAL and still
    // reports frames cleanly, proving the control path stays responsive.
    let again = store.checkpoint().await.unwrap();
    assert!(!again.busy, "follow-up checkpoint is also uncontended");

    // The store is still fully functional after the checkpoint.
    store
        .submit_fixture(
            &fixture,
            put(
                row(&b, "after", VersionId::null(), "e", true),
                Precondition::default(),
            ),
        )
        .await
        .unwrap();
    let counts = store.aggregate_counts().await.unwrap();
    assert_eq!(counts.objects, 65);
}

#[tokio::test]
async fn wal_size_is_zero_for_in_memory_store() {
    let store = cairn_meta::open_in_memory().unwrap();
    // An in-memory store has no -wal sidecar; the size is reported as zero rather than erroring.
    assert_eq!(store.wal_size_bytes().await.unwrap(), 0);
    // Checkpoint is still safe to call (it is a no-op against the in-memory journal).
    store.checkpoint().await.unwrap();
}

/// Readiness must exercise the WAL read pool without enumerating the bucket table. Seed a
/// deliberately large bucket population, then drive enough probes that the old `list_buckets`
/// implementation would repeatedly materialize millions of rows. The constant-row probe remains
/// comfortably bounded because its work is independent of that population.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn read_probe_stays_bounded_with_thousands_of_buckets() {
    const BUCKETS: usize = 4_096;
    const PROBES: usize = 4_096;

    let store = cairn_meta::open_in_memory().unwrap();
    let mut writes = tokio::task::JoinSet::new();
    for i in 0..BUCKETS {
        let store = store.clone();
        writes.spawn(async move {
            store
                .submit(Mutation::CreateBucket(Box::new(bucket(&format!(
                    "probe-{i:05}"
                )))))
                .await
        });
    }
    while let Some(result) = writes.join_next().await {
        result.unwrap().unwrap();
    }
    assert_eq!(store.list_buckets(None).await.unwrap().len(), BUCKETS);

    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        for _ in 0..PROBES {
            store.read_probe().await.unwrap();
        }
    })
    .await
    .expect("constant-row readiness probes must not scale with bucket count");
}

#[tokio::test]
async fn create_bucket_conflict() {
    let store = cairn_meta::open_in_memory().unwrap();
    let bucket = Bucket {
        name: BucketName::parse("dup").unwrap(),
        owner_id: UserId::generate(),
        created_at: Timestamp(1),
        incarnation_id: cairn_types::BucketIncarnationId::generate(),
        versioning: VersioningState::Unversioned,
        ownership_mode: OwnershipMode::BucketOwnerEnforced,
        region: "us-east-1".to_owned(),
        compression: None,
    };
    store
        .submit(Mutation::CreateBucket(Box::new(bucket.clone())))
        .await
        .unwrap();
    let err = store
        .submit(Mutation::CreateBucket(Box::new(bucket)))
        .await
        .unwrap_err();
    assert!(matches!(err, MetaError::Conflict));
}

/// Create a versioning-enabled bucket so quota/ACL fixtures have a parent row to read/update.
fn bucket(name: &str) -> Bucket {
    Bucket {
        name: BucketName::parse(name).unwrap(),
        owner_id: UserId::generate(),
        created_at: Timestamp(1),
        incarnation_id: cairn_types::BucketIncarnationId::generate(),
        versioning: VersioningState::Enabled,
        ownership_mode: OwnershipMode::BucketOwnerEnforced,
        region: "us-east-1".to_owned(),
        compression: None,
    }
}

/// A minimal sealed-DEK descriptor: enough for `sse_descriptor IS NOT NULL` to select the row.
const ENC_DESCRIPTOR: &str = r#"{"alg":"AES256-GCM","wrapped_dek_b64":"AAAA","nonce_b64":""}"#;

/// Commit one object version carrying a replication outbox entry, returning the entry id.
/// A pending `ObjectCreate` outbox entry for (bucket, key, version) under a caller-chosen id.
fn outbox_entry(b: &BucketName, key: &str, version: VersionId, id: &str) -> OutboxEntry {
    OutboxEntry {
        claim_token: None,
        enqueued_at: Timestamp(0),
        id: id.to_owned(),
        bucket: b.clone(),
        key: ObjectKey::parse(key).unwrap(),
        version_id: version,
        operation: ReplicationOp::ObjectCreate,
        rule_id: "rule-1".to_owned(),
        target_arn: None,
        attempts: 0,
        next_attempt_at: Timestamp(0),
        status: ReplicationStatus::Pending,
        last_error: None,
        priority: 0,
        lease_until: None,
    }
}

async fn plant_outbox(
    store: &cairn_meta::SqliteMetadataStore,
    fixture: &PublicationFixture,
    b: &BucketName,
    key: &str,
    version: VersionId,
    id: &str,
) {
    let entry = outbox_entry(b, key, version.clone(), id);
    store
        .submit_fixture(
            fixture,
            Mutation::PutObjectVersion {
                row: Box::new(row(b, key, version, "e", true)),
                precondition: Precondition::default(),
                initial_state: InitialObjectState::default(),
                replication: vec![entry],
            },
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn list_failed_replication_reports_terminal_entries_only() {
    let mut replication_claims = cairn_types::testing::ReplicationClaims::default();
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("bkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("bkt"))))
        .await
        .unwrap();

    let v1 = VersionId::from_string("00000001".into());
    let v2 = VersionId::from_string("00000002".into());
    plant_outbox(&store, &fixture, &b, "k1", v1.clone(), "pending-1").await;
    plant_outbox(&store, &fixture, &b, "k2", v2.clone(), "doomed-1").await;

    // Nothing terminal yet.
    assert!(store.list_failed_replication(100).await.unwrap().is_empty());

    // Mark one entry terminally failed (next_attempt_at = None).
    store
        .submit(Mutation::MarkReplicationFailed {
            claim_token: replication_claims
                .take(&store, "doomed-1", cairn_types::Timestamp(1))
                .await,
            now: cairn_types::Timestamp(1),
            id: "doomed-1".to_owned(),
            error: "destination unreachable".to_owned(),
            next_attempt_at: None,
        })
        .await
        .unwrap();

    let failed = store.list_failed_replication(100).await.unwrap();
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].id, "doomed-1");
    assert_eq!(failed[0].version_id, v2);
    assert_eq!(failed[0].attempts, 1);
    assert_eq!(
        failed[0].last_error.as_deref(),
        Some("destination unreachable")
    );

    // A retryable failure (next_attempt_at = Some) stays pending and out of the failed list.
    store
        .submit(Mutation::MarkReplicationFailed {
            claim_token: replication_claims
                .take(&store, "pending-1", cairn_types::Timestamp(1))
                .await,
            now: cairn_types::Timestamp(1),
            id: "pending-1".to_owned(),
            error: "transient".to_owned(),
            next_attempt_at: Some(Timestamp(60_000)),
        })
        .await
        .unwrap();
    let failed = store.list_failed_replication(100).await.unwrap();
    assert_eq!(failed.len(), 1, "retryable entry is not terminal");
    assert_eq!(failed[0].id, "doomed-1");

    // The limit is honoured.
    assert!(store.list_failed_replication(0).await.unwrap().is_empty());
}

#[tokio::test]
async fn replication_counts_aggregates_by_status_and_target() {
    let mut replication_claims = cairn_types::testing::ReplicationClaims::default();
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("rcbkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("rcbkt"))))
        .await
        .unwrap();

    // (id, key, version, target, enqueued_at): three pending (X@300, X@100, Y@200) and one to X
    // that we then fail (@400). The fan-out routing key is the target ARN.
    for (id, key, vid, target, enq) in [
        ("x1", "k1", "00000001", "arn:X", 300_i64),
        ("x2", "k2", "00000002", "arn:X", 100),
        ("y1", "k3", "00000003", "arn:Y", 200),
        ("xf", "k4", "00000004", "arn:X", 400),
    ] {
        let v = VersionId::from_string(vid.to_owned());
        let entry = OutboxEntry {
            claim_token: None,
            enqueued_at: Timestamp(enq),
            id: id.to_owned(),
            bucket: b.clone(),
            key: ObjectKey::parse(key).unwrap(),
            version_id: v.clone(),
            operation: ReplicationOp::ObjectCreate,
            rule_id: "r".to_owned(),
            target_arn: Some(target.to_owned()),
            attempts: 0,
            next_attempt_at: Timestamp(0),
            status: ReplicationStatus::Pending,
            last_error: None,
            priority: 0,
            lease_until: None,
        };
        store
            .submit_fixture(
                &fixture,
                Mutation::PutObjectVersion {
                    row: Box::new(row(&b, key, v, "e", true)),
                    precondition: Precondition::default(),
                    initial_state: InitialObjectState::default(),
                    replication: vec![entry],
                },
            )
            .await
            .unwrap();
    }
    store
        .submit(Mutation::MarkReplicationFailed {
            claim_token: replication_claims
                .take(&store, "xf", cairn_types::Timestamp(1))
                .await,
            now: cairn_types::Timestamp(1),
            id: "xf".to_owned(),
            error: "x".to_owned(),
            next_attempt_at: None,
        })
        .await
        .unwrap();

    let c = store.replication_counts(Some(&b)).await.unwrap();
    assert_eq!(c.pending, 3);
    assert_eq!(c.failed, 1);
    assert_eq!(c.completed, 0);
    // Oldest still-pending enqueue time: min over pending (100), ignoring the failed entry (400).
    assert_eq!(c.oldest_pending_at_ms, 100);
    let mut by: Vec<(Option<&str>, u64, u64)> = c
        .by_target
        .iter()
        .map(|t| (t.target_arn.as_deref(), t.pending, t.failed))
        .collect();
    by.sort();
    assert_eq!(by, vec![(Some("arn:X"), 2, 1), (Some("arn:Y"), 1, 0)]);

    // Store-wide (None) matches here since there is a single bucket.
    let all = store.replication_counts(None).await.unwrap();
    assert_eq!((all.pending, all.failed), (3, 1));
}

#[tokio::test]
async fn prune_reclaims_old_terminal_entries_only() {
    let store = cairn_meta::open_in_memory().unwrap();
    let b = BucketName::parse("prunebkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("prunebkt"))))
        .await
        .unwrap();
    let mk = |id: &str, status: ReplicationStatus, enq: i64| OutboxEntry {
        claim_token: None,
        enqueued_at: Timestamp(enq),
        id: id.to_owned(),
        bucket: b.clone(),
        key: ObjectKey::parse("k").unwrap(),
        version_id: VersionId::from_string(id.to_owned()),
        operation: ReplicationOp::ObjectCreate,
        rule_id: "r".to_owned(),
        target_arn: None,
        attempts: 0,
        next_attempt_at: Timestamp(0),
        status,
        last_error: None,
        priority: 0,
        lease_until: None,
    };
    for e in [
        mk("old-done", ReplicationStatus::Completed, 1000),
        mk("old-fail", ReplicationStatus::Failed, 1000),
        mk("new-fail", ReplicationStatus::Failed, 9000),
        mk("old-pending", ReplicationStatus::Pending, 1000),
    ] {
        store
            .submit(Mutation::EnqueueReplication(Box::new(e)))
            .await
            .unwrap();
    }
    // Reclaim terminal rows enqueued before t=5000.
    store
        .submit(Mutation::PruneReplicationOutbox { before_ms: 5000 })
        .await
        .unwrap();

    let counts = store.replication_counts(Some(&b)).await.unwrap();
    assert_eq!(counts.completed, 0, "old completed pruned");
    assert_eq!(counts.failed, 1, "old failed pruned; recent failed kept");
    assert_eq!(
        counts.pending, 1,
        "pending is outstanding work and never pruned"
    );
    let failed = store.list_failed_replication(10).await.unwrap();
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].id, "new-fail");
}

#[tokio::test]
async fn prune_events_outbox_reclaims_old_failed_only() {
    // Audit 2026-07: terminally-failed webhook rows must be reclaimable so a dead sink can't grow the
    // metadata DB without bound. Only 'failed' rows past the horizon are pruned; pending (outstanding
    // work) is never touched, and a recent failure survives.
    let store = cairn_meta::open_in_memory().unwrap();
    let b = BucketName::parse("whprune").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("whprune"))))
        .await
        .unwrap();
    let mk = |id: &str, status: WebhookStatus, next: i64| WebhookEntry {
        id: id.to_owned(),
        bucket: b.clone(),
        key: ObjectKey::parse("k").unwrap(),
        version_id: VersionId::from_string(id.to_owned()),
        event: cairn_types::notification::EventKind::ObjectCreatedPut,
        endpoint_id: "ep".to_owned(),
        payload: "{}".to_owned(),
        attempts: 0,
        next_attempt_at: Timestamp(next),
        status,
        last_error: None,
        priority: 0,
        lease_until: None,
    };
    for e in [
        mk("old-fail", WebhookStatus::Failed, 1000),
        mk("new-fail", WebhookStatus::Failed, 9000),
        mk("old-pending", WebhookStatus::Pending, 1000),
    ] {
        store
            .submit(Mutation::EnqueueWebhooks(vec![e]))
            .await
            .unwrap();
    }
    // Reclaim failed rows whose next_attempt_at is before t=5000.
    store
        .submit(Mutation::PruneEventsOutbox { before_ms: 5000 })
        .await
        .unwrap();

    let failed = store.list_failed_webhooks(10).await.unwrap();
    assert_eq!(failed.len(), 1, "old failed pruned; recent failed kept");
    assert_eq!(failed[0].id, "new-fail");
    // The pending entry (outstanding work) is never pruned — still due.
    let due = store.list_due_webhooks(10, Timestamp(2000)).await.unwrap();
    assert!(
        due.iter().any(|e| e.id == "old-pending"),
        "pending webhook must survive the prune"
    );
}

#[tokio::test]
async fn delete_version_clears_object_tags() {
    // Audit 2026-07: DeleteVersion must delete the version's object_tags. There is no FK cascade, and
    // an unversioned bucket reuses the version id, so without this a re-created object at the same key
    // silently inherits the deleted object's tags — mis-firing tag lifecycle/replication rules.
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("tagbkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("tagbkt"))))
        .await
        .unwrap();
    let k = ObjectKey::parse("k").unwrap();
    let v = VersionId::from_string("v1".into());
    store
        .submit_fixture(
            &fixture,
            put(row(&b, "k", v.clone(), "e1", true), Precondition::default()),
        )
        .await
        .unwrap();
    store
        .submit(Mutation::PutObjectTags {
            bucket: b.clone(),
            key: k.clone(),
            version_id: v.clone(),
            tags: vec![("team".to_owned(), "blue".to_owned())],
        })
        .await
        .unwrap();
    assert_eq!(
        store.get_object_tags(&b, &k, &v).await.unwrap().len(),
        1,
        "tag is set before delete"
    );

    // Delete, then re-create at the same key + reused version id (an unversioned overwrite).
    store
        .submit(Mutation::DeleteVersion {
            bucket: b.clone(),
            key: k.clone(),
            version_id: v.clone(),
            expected_row_id: None,
            expected_updated_at: None,
            require_sole_key_version: false,
            now: Timestamp(i64::MAX),
            bypass: GovernanceBypass::Denied,
        })
        .await
        .unwrap();
    store
        .submit_fixture(
            &fixture,
            put(row(&b, "k", v.clone(), "e2", true), Precondition::default()),
        )
        .await
        .unwrap();
    let tags = store.get_object_tags(&b, &k, &v).await.unwrap();
    assert!(
        tags.is_empty(),
        "tags must not outlive the deleted version, got {tags:?}"
    );
}

#[tokio::test]
async fn delete_bucket_rejects_nonempty_inside_the_savepoint() {
    // Audit 2026-07: DeleteBucket must re-check emptiness INSIDE its savepoint (atomic with the
    // delete), and both objects AND in-progress multipart uploads keep a bucket non-empty.
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("delbkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("delbkt"))))
        .await
        .unwrap();

    // (1) A bucket holding an object cannot be deleted.
    let v = VersionId::from_string("v1".into());
    store
        .submit_fixture(
            &fixture,
            put(row(&b, "k", v.clone(), "e1", true), Precondition::default()),
        )
        .await
        .unwrap();
    assert!(
        matches!(
            store.submit(Mutation::DeleteBucket(b.clone())).await,
            Err(MetaError::NotEmpty)
        ),
        "bucket with an object must not be deletable"
    );

    // Remove the object; now only an in-progress multipart upload remains.
    store
        .submit(Mutation::DeleteVersion {
            bucket: b.clone(),
            key: ObjectKey::parse("k").unwrap(),
            version_id: v,
            expected_row_id: None,
            expected_updated_at: None,
            require_sole_key_version: false,
            now: Timestamp(i64::MAX),
            bypass: GovernanceBypass::Denied,
        })
        .await
        .unwrap();
    let session = MultipartSession {
        upload_id: UploadId::generate(),
        bucket: b.clone(),
        key: ObjectKey::parse("big").unwrap(),
        content_type: "application/octet-stream".to_owned(),
        content_disposition: None,
        status: cairn_types::meta::MultipartStatus::Active,
        owner_id: UserId("owner".to_owned()),
        initiated_by: UserId("owner".to_owned()),
        intended_acl: None,
        replica_intent: None,
        user_metadata: Vec::new(),
        initial_tags: Vec::new(),
        lock_intent: ExplicitObjectLockIntent::default(),
        sse_requested: false,
        encrypt_parts: false,
        sse_kms_requested: false,
        sse_kms_key_id: None,
        sse_bucket_key_enabled: false,
        created_at: Timestamp(1),
        updated_at: Timestamp(1),
    };
    let outcome = store
        .submit(Mutation::CreateMultipart {
            session: Box::new(session),
            limits: cairn_types::meta::MultipartLimits::default(),
        })
        .await
        .unwrap();
    let upload_id = match outcome {
        MutationOutcome::MultipartCreated(id) => id,
        other => panic!("expected MultipartCreated, got {other:?}"),
    };
    assert!(
        !store.is_bucket_empty(&b).await.unwrap(),
        "MPU keeps it non-empty"
    );
    assert!(
        matches!(
            store.submit(Mutation::DeleteBucket(b.clone())).await,
            Err(MetaError::NotEmpty)
        ),
        "bucket with an in-progress multipart upload must not be deletable"
    );

    // (2) Once the upload is aborted and no objects remain, the bucket is empty and deletable.
    store
        .submit(Mutation::AbortMultipart(upload_id))
        .await
        .unwrap();
    assert!(store.is_bucket_empty(&b).await.unwrap());
    store
        .submit(Mutation::DeleteBucket(b.clone()))
        .await
        .expect("empty bucket deletes");
}

#[tokio::test]
async fn defer_releases_claim_without_consuming_attempts() {
    let mut replication_claims = cairn_types::testing::ReplicationClaims::default();
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("deferbkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("deferbkt"))))
        .await
        .unwrap();
    let v = VersionId::from_string("00000001".into());
    plant_outbox(&store, &fixture, &b, "k", v.clone(), "d1").await;

    // Claim the entry: it goes `claimed` under a lease, so it leaves the due (pending) set.
    let claimed = replication_claims
        .claim(&store, 10, Timestamp(1_000))
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1);
    assert!(
        store
            .list_due_replication(10, Timestamp(1_000))
            .await
            .unwrap()
            .is_empty()
    );

    // Defer it: released back to pending, re-scheduled, attempts untouched, error recorded.
    store
        .submit(Mutation::DeferReplication {
            claim_token: replication_claims
                .take(&store, "d1", cairn_types::Timestamp(1))
                .await,
            now: cairn_types::Timestamp(1),
            id: "d1".to_owned(),
            next_attempt_at: Timestamp(5_000),
            last_error: Some("target unavailable: down".to_owned()),
        })
        .await
        .unwrap();

    // Not due yet at its re-check time minus one, then due at the scheduled time.
    assert!(
        store
            .list_due_replication(10, Timestamp(4_999))
            .await
            .unwrap()
            .is_empty()
    );
    let due = store
        .list_due_replication(10, Timestamp(5_000))
        .await
        .unwrap();
    assert_eq!(due.len(), 1, "the deferred entry is promptly re-claimable");
    assert_eq!(due[0].id, "d1");
    assert_eq!(due[0].status, ReplicationStatus::Pending);
    assert_eq!(
        due[0].attempts, 0,
        "a deferral never consumes the attempt budget"
    );
    assert_eq!(due[0].lease_until, None, "the claim lease was cleared");
    assert_eq!(
        due[0].last_error.as_deref(),
        Some("target unavailable: down")
    );
}

#[tokio::test]
async fn replica_preserves_id_and_orders_by_version_id() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("rvbkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("rvbkt"))))
        .await
        .unwrap();
    let k = ObjectKey::parse("k").unwrap();
    let replica = |bk: &BucketName, key, vid: VersionId, etag| {
        let mut r = row(bk, key, vid, etag, true);
        r.replication_status = Some(ReplicationStatus::Replica);
        r
    };
    async fn version_count(store: &cairn_meta::SqliteMetadataStore, b: &BucketName) -> usize {
        store
            .list_versions(
                b,
                &ListQuery {
                    limit: 100,
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .items
            .len()
    }
    let v1 = VersionId::from_string("00000001".into());
    let v2 = VersionId::from_string("00000002".into());
    let v3 = VersionId::from_string("00000003".into());

    // A normal local write of v2 is the latest.
    store
        .submit_fixture(
            &fixture,
            put(
                row(&b, "k", v2.clone(), "e2", true),
                Precondition::default(),
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .current_version(&b, &k)
            .await
            .unwrap()
            .unwrap()
            .version_id,
        v2
    );

    // A replica carrying an OLDER id is preserved as a version but does NOT demote the newer latest.
    store
        .submit_fixture(
            &fixture,
            put(replica(&b, "k", v1.clone(), "e1"), Precondition::default()),
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .current_version(&b, &k)
            .await
            .unwrap()
            .unwrap()
            .version_id,
        v2,
        "an older replica must not become latest"
    );
    assert!(
        store.get_version(&b, &k, &v1).await.unwrap().is_some(),
        "v1 is stored"
    );

    // A replica carrying a NEWER id becomes the latest.
    store
        .submit_fixture(
            &fixture,
            put(replica(&b, "k", v3.clone(), "e3"), Precondition::default()),
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .current_version(&b, &k)
            .await
            .unwrap()
            .unwrap()
            .version_id,
        v3,
        "a newer replica becomes latest"
    );
    assert_eq!(
        version_count(&store, &b).await,
        3,
        "three distinct versions"
    );

    // Re-delivering v3 (the SAME id) is an idempotent upsert — no duplicate version.
    store
        .submit_fixture(
            &fixture,
            put(replica(&b, "k", v3.clone(), "e3"), Precondition::default()),
        )
        .await
        .unwrap();
    assert_eq!(
        version_count(&store, &b).await,
        3,
        "re-delivery did not duplicate"
    );
    assert_eq!(
        store
            .current_version(&b, &k)
            .await
            .unwrap()
            .unwrap()
            .version_id,
        v3
    );
}

#[tokio::test]
async fn recover_claimed_resets_to_pending() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("recbkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("recbkt"))))
        .await
        .unwrap();
    let v = VersionId::from_string("00000001".into());
    plant_outbox(&store, &fixture, &b, "k", v, "r1").await;

    // Claim it: now `claimed` under a 300s lease, so it leaves the due (pending) set.
    store
        .claim_replication_batch(10, Timestamp(1_000))
        .await
        .unwrap();
    assert!(
        store
            .list_due_replication(10, Timestamp(2_000))
            .await
            .unwrap()
            .is_empty(),
        "a claimed entry is not in the due set before its lease expires"
    );

    // Startup recovery releases it immediately, without waiting out the lease.
    store
        .submit(Mutation::RecoverClaimedReplication)
        .await
        .unwrap();
    let due = store
        .list_due_replication(10, Timestamp(2_000))
        .await
        .unwrap();
    assert_eq!(due.len(), 1, "the orphaned claim was reclaimed to pending");
    assert_eq!(due[0].id, "r1");
    assert_eq!(due[0].status, ReplicationStatus::Pending);
}

#[tokio::test]
async fn get_bucket_quota_reads_the_column() {
    let store = cairn_meta::open_in_memory().unwrap();
    let b = BucketName::parse("quotab").unwrap();

    // A bucket that does not exist reads as no-quota (None), not an error.
    assert_eq!(store.get_bucket_quota(&b).await.unwrap(), None);

    store
        .submit(Mutation::CreateBucket(Box::new(bucket("quotab"))))
        .await
        .unwrap();
    // A freshly created bucket has quota_bytes = NULL.
    assert_eq!(store.get_bucket_quota(&b).await.unwrap(), None);

    // Setting the quota is read back from the buckets.quota_bytes column.
    store
        .submit(Mutation::SetBucketQuota {
            bucket: b.clone(),
            quota_bytes: Some(4_096),
        })
        .await
        .unwrap();
    assert_eq!(store.get_bucket_quota(&b).await.unwrap(), Some(4_096));

    // Clearing it returns to NULL/None.
    store
        .submit(Mutation::SetBucketQuota {
            bucket: b.clone(),
            quota_bytes: None,
        })
        .await
        .unwrap();
    assert_eq!(store.get_bucket_quota(&b).await.unwrap(), None);
}

#[tokio::test]
async fn set_object_acl_updates_the_version_row() {
    use cairn_types::authz::{Acl, Grant, Grantee, Permission};

    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("aclb").unwrap();
    let k = ObjectKey::parse("obj").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("aclb"))))
        .await
        .unwrap();

    let v = VersionId::from_string("00000001".into());
    store
        .submit_fixture(
            &fixture,
            put(
                row(&b, "obj", v.clone(), "e", true),
                Precondition::default(),
            ),
        )
        .await
        .unwrap();
    assert!(
        store
            .get_version(&b, &k, &v)
            .await
            .unwrap()
            .unwrap()
            .acl
            .is_none()
    );

    let acl = Acl {
        owner: UserId::generate(),
        grants: vec![Grant {
            grantee: Grantee::AllUsers,
            permission: Permission::Read,
        }],
    };
    store
        .submit(Mutation::SetObjectAcl {
            bucket: b.clone(),
            key: k.clone(),
            version_id: v.clone(),
            acl: Some(acl.clone()),
        })
        .await
        .unwrap();
    let got = store.get_version(&b, &k, &v).await.unwrap().unwrap();
    assert_eq!(got.acl, Some(acl));

    // Clearing it stores SQL NULL and reads back as None.
    store
        .submit(Mutation::SetObjectAcl {
            bucket: b.clone(),
            key: k.clone(),
            version_id: v.clone(),
            acl: None,
        })
        .await
        .unwrap();
    assert!(
        store
            .get_version(&b, &k, &v)
            .await
            .unwrap()
            .unwrap()
            .acl
            .is_none()
    );
}

/// Audit #29 regression: re-wrap completion must NOT be inferred from a cleared cursor (which is
/// also the never-started state). `done_active_id` only reaches the active id after a real pass.
#[tokio::test]
async fn rewrap_completion_is_not_inferred_from_a_cleared_cursor() {
    let store = cairn_meta::open_in_memory().unwrap();
    let stream = "object_versions.sse_descriptor".to_owned();

    // Never started: no row at all -> the endpoint sees no done id, so it is NOT complete.
    assert!(store.rewrap_done_active_ids().await.unwrap().is_empty());
    assert!(store.rewrap_cursor(stream.clone()).await.unwrap().is_none());

    // Mid-pass: the cursor advances but completion stays 0 (not the active id).
    store
        .rewrap_set_progress(stream.clone(), Some("v-100".to_owned()), 50, 0, 1)
        .await
        .unwrap();
    assert_eq!(
        store.rewrap_cursor(stream.clone()).await.unwrap(),
        Some("v-100".to_owned())
    );
    let done: std::collections::HashMap<String, u16> = store
        .rewrap_done_active_ids()
        .await
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(
        done.get(stream.as_str()).copied(),
        Some(0),
        "mid-pass is not complete"
    );

    // A full pass under active id 2 finishes: cursor cleared AND done_active_id = 2.
    store
        .rewrap_finish_pass(stream.clone(), 2, 2)
        .await
        .unwrap();
    assert!(store.rewrap_cursor(stream.clone()).await.unwrap().is_none());
    let done: std::collections::HashMap<String, u16> = store
        .rewrap_done_active_ids()
        .await
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(
        done.get(stream.as_str()).copied(),
        Some(2),
        "complete under active id 2"
    );

    // A failed/partial pass records 0 again -> a later rotation is never falsely retire-eligible.
    store
        .rewrap_finish_pass(stream.clone(), 0, 3)
        .await
        .unwrap();
    let done: std::collections::HashMap<String, u16> = store
        .rewrap_done_active_ids()
        .await
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(
        done.get(stream.as_str()).copied(),
        Some(0),
        "a pass with failures is not complete"
    );
}

// Deleting a bucket must take its usage-analytics with it: the per-bucket request_metrics rows are
// dropped in the same commit as the bucket, so its history never lingers and a recreated bucket of
// the same name can't inherit the old series. Non-bucket roll-up rows (bucket_name "") survive, and
// because the delete is per-bucket it covers one, two, or N buckets the same way.
#[tokio::test]
async fn deleting_a_bucket_drops_its_request_metrics() {
    let store = cairn_meta::open_in_memory().unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("alpha"))))
        .await
        .unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("beta"))))
        .await
        .unwrap();

    let now = 100_000i64;
    let ts = now - 60;
    let metric = |b: &str, n: u64| RequestMetricRow {
        ts_bucket: ts,
        operation: if b.is_empty() {
            "Management".to_owned() // a non-bucket op (e.g. ListBuckets), keyed bucket_name ""
        } else {
            "GetObject".to_owned()
        },
        bucket: b.to_owned(),
        status_class: "2xx".to_owned(),
        count: n,
        bytes_in: 0,
        bytes_out: 0,
        lat_sum_ms: 0,
        lat_hist: [0u64; LATENCY_BUCKETS],
    };
    store
        .submit(Mutation::RecordRequestMetrics {
            rows: vec![metric("alpha", 10), metric("beta", 5), metric("", 3)],
            prune_before: None,
        })
        .await
        .unwrap();

    let names = |s: &RequestMetricsSeries| {
        s.top_buckets
            .iter()
            .map(|b| b.bucket.clone())
            .collect::<Vec<_>>()
    };

    // Before: both buckets appear in the analytics; the grand total counts every row.
    let before = store
        .query_request_metrics(MetricsRange::OneDay, now)
        .await
        .unwrap();
    assert_eq!(before.total, 18);
    assert!(names(&before).contains(&"alpha".to_owned()));
    assert!(names(&before).contains(&"beta".to_owned()));

    // Delete alpha → its per-bucket analytics go with it; beta and the non-bucket row remain.
    store
        .submit(Mutation::DeleteBucket(BucketName::parse("alpha").unwrap()))
        .await
        .unwrap();
    let after = store
        .query_request_metrics(MetricsRange::OneDay, now)
        .await
        .unwrap();
    assert_eq!(
        after.total, 8,
        "alpha's 10 are gone; beta (5) + non-bucket (3) remain"
    );
    assert!(
        !names(&after).contains(&"alpha".to_owned()),
        "alpha must not linger in the analytics after its bucket is deleted"
    );
    assert!(names(&after).contains(&"beta".to_owned()));

    // Deleting the rest clears their analytics too (the same per-bucket delete covers N buckets);
    // only the non-bucket ("") roll-up survives.
    store
        .submit(Mutation::DeleteBucket(BucketName::parse("beta").unwrap()))
        .await
        .unwrap();
    let last = store
        .query_request_metrics(MetricsRange::OneDay, now)
        .await
        .unwrap();
    assert_eq!(last.total, 3, "only the non-bucket roll-up remains");
    assert!(names(&last).is_empty());
}

// Deleting a user removes the user record and cascades its session credentials, so the user can no
// longer authenticate by any path (instant access revocation). Other users and their sessions are
// untouched. (The control-plane guards — root / last-admin / self / owns-buckets — live in
// cairn-control; this is the storage-level cascade the mutation guarantees.)
#[tokio::test]
async fn deleting_a_user_cascades_its_sessions() {
    let store = cairn_meta::open_in_memory().unwrap();

    let mk_user = |id: &str, key: &str| {
        Mutation::CreateUser(Box::new(UserRecord {
            user: User {
                id: UserId(id.to_owned()),
                display_name: id.to_owned(),
                access_key_id: key.to_owned(),
                sigv4_access_key_id: Some(key.to_owned()),
                role: Role::Member,
                is_active: true,
                quota_bytes: None,
                created_at: Timestamp(1),
                updated_at: Timestamp(1),
            },
            bearer_secret_hash: "h".to_owned(),
            sigv4_secret_ciphertext: None,
            sigv4_secret_nonce: None,
        }))
    };
    let mk_session = |akid: &str, parent: &str| {
        Mutation::CreateSessionCredential(Box::new(SessionCredentialRecord {
            access_key_id: akid.to_owned(),
            parent_user_id: UserId(parent.to_owned()),
            secret_ciphertext: vec![1, 2, 3],
            secret_nonce: None,
            session_token_hash: "th".to_owned(),
            inline_policy: None,
            expires_at: Timestamp(9_000_000_000_000),
            created_at: Timestamp(1),
        }))
    };

    store.submit(mk_user("alice", "cairn_alice")).await.unwrap();
    store.submit(mk_user("bob", "cairn_bob")).await.unwrap();
    store.submit(mk_session("sess-a", "alice")).await.unwrap();
    store.submit(mk_session("sess-b", "bob")).await.unwrap();

    // Before: both users exist and alice's session resolves.
    let ids = |us: &[User]| us.iter().map(|u| u.id.0.clone()).collect::<Vec<_>>();
    let before = store.list_users().await.unwrap();
    assert!(ids(&before).contains(&"alice".to_owned()));
    assert!(ids(&before).contains(&"bob".to_owned()));
    assert!(store.user_by_session_key("sess-a").await.unwrap().is_some());

    // Delete alice → her record and her session are gone; bob and his session are untouched.
    store
        .submit(Mutation::DeleteUser(UserId("alice".to_owned())))
        .await
        .unwrap();

    let after = store.list_users().await.unwrap();
    assert!(!ids(&after).contains(&"alice".to_owned()), "alice is gone");
    assert!(ids(&after).contains(&"bob".to_owned()), "bob is untouched");
    assert!(
        store.user_by_session_key("sess-a").await.unwrap().is_none(),
        "alice's session no longer authenticates"
    );
    assert!(
        store.user_by_session_key("sess-b").await.unwrap().is_some(),
        "bob's session is untouched"
    );
}

#[tokio::test]
async fn delete_version_row_identity_skips_same_timestamp_unversioned_overwrite() {
    // An unversioned overwrite reuses the null version sentinel and may land in the same clock
    // tick. Lifecycle therefore compares the immutable object_versions.id captured by listing.
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("cadbkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("cadbkt"))))
        .await
        .unwrap();
    let k = ObjectKey::parse("k").unwrap();
    let v = VersionId::null();

    // v1 committed with updated_at=100 (what a scan would capture).
    let mut r1 = row(&b, "k", v.clone(), "e1", true);
    r1.updated_at = Timestamp(100);
    store
        .submit_fixture(&fixture, put(r1, Precondition::default()))
        .await
        .unwrap();
    let observed = store
        .list_current(
            &b,
            &ListQuery {
                limit: 1,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .items
        .into_iter()
        .next()
        .unwrap();

    // Client overwrites the object between the scan and delete, deliberately at updated_at=100.
    let mut r2 = row(&b, "k", v.clone(), "e2", true);
    r2.updated_at = Timestamp(100);
    let replacement_id = r2.id.clone();
    assert_ne!(replacement_id, observed.row_id);
    store
        .submit_fixture(&fixture, put(r2, Precondition::default()))
        .await
        .unwrap();

    // Version id and timestamp both still match; only the stale row id prevents data loss.
    let stale = store
        .submit(Mutation::DeleteVersion {
            bucket: b.clone(),
            key: k.clone(),
            version_id: v.clone(),
            expected_row_id: Some(observed.row_id),
            expected_updated_at: Some(Timestamp(100)),
            require_sole_key_version: false,
            now: Timestamp(i64::MAX),
            bypass: GovernanceBypass::Denied,
        })
        .await
        .unwrap();
    assert_eq!(stale, MutationOutcome::DeleteNotApplied);
    let cur = store.current_version(&b, &k).await.unwrap();
    assert_eq!(
        cur.map(|r| r.etag.as_str().to_owned()),
        Some("e2".to_owned()),
        "the same-timestamp replacement must survive a stale lifecycle delete"
    );

    let missing = store
        .submit(Mutation::DeleteVersion {
            bucket: b.clone(),
            key: k.clone(),
            version_id: VersionId::from_string("missing".to_owned()),
            expected_row_id: None,
            expected_updated_at: None,
            require_sole_key_version: false,
            now: Timestamp(i64::MAX),
            bypass: GovernanceBypass::Denied,
        })
        .await
        .unwrap();
    assert_eq!(missing, MutationOutcome::DeleteNotApplied);

    // Delete with the current row identity and timestamp -> actually deletes.
    let deleted = store
        .submit(Mutation::DeleteVersion {
            bucket: b.clone(),
            key: k.clone(),
            version_id: v.clone(),
            expected_row_id: Some(replacement_id),
            expected_updated_at: Some(Timestamp(100)),
            require_sole_key_version: false,
            now: Timestamp(i64::MAX),
            bypass: GovernanceBypass::Denied,
        })
        .await
        .unwrap();
    assert!(matches!(deleted, MutationOutcome::Deleted { .. }));
    assert!(
        store.current_version(&b, &k).await.unwrap().is_none(),
        "matching row identity and timestamp delete"
    );
}

#[tokio::test]
async fn lifecycle_delete_marker_guard_rejects_replaced_current_version() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("marker-guard").unwrap();
    let k = ObjectKey::parse("k").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("marker-guard"))))
        .await
        .unwrap();

    let v1 = VersionId::from_string("00000001".to_owned());
    let mut first = row(&b, "k", v1.clone(), "e1", true);
    first.updated_at = Timestamp(100);
    store
        .submit_fixture(&fixture, put(first, Precondition::default()))
        .await
        .unwrap();

    // Lifecycle captured v1, but a fresh current version committed before its marker mutation.
    let v2 = VersionId::from_string("00000002".to_owned());
    let mut second = row(&b, "k", v2.clone(), "e2", true);
    second.updated_at = Timestamp(200);
    store
        .submit_fixture(&fixture, put(second, Precondition::default()))
        .await
        .unwrap();

    let marker = VersionId::from_string("00000003".to_owned());
    let outcome = store
        .submit(Mutation::CreateDeleteMarker {
            bucket: b.clone(),
            key: k.clone(),
            version_id: marker.clone(),
            owner_id: UserId::generate(),
            now: Timestamp(300),
            bypass: GovernanceBypass::Denied,
            expected_current: Some(CurrentVersionGuard {
                version_id: v1,
                updated_at: Timestamp(100),
            }),
            replication: vec![OutboxEntry {
                operation: ReplicationOp::DeleteMarker,
                ..outbox_entry(&b, "k", marker, "stale-marker")
            }],
        })
        .await
        .unwrap();

    assert_eq!(outcome, MutationOutcome::DeleteNotApplied);
    let current = store.current_version(&b, &k).await.unwrap().unwrap();
    assert_eq!(current.version_id, v2);
    assert!(!current.is_delete_marker);
    let versions = store
        .list_versions(
            &b,
            &ListQuery {
                limit: 10,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(versions.items.len(), 2);
    assert!(versions.items.iter().all(|item| !item.is_delete_marker));
    assert!(
        store
            .list_due_replication(10, Timestamp(i64::MAX))
            .await
            .unwrap()
            .is_empty(),
        "a rejected marker must not enqueue replication"
    );

    let accepted_marker = VersionId::from_string("00000004".to_owned());
    let accepted = store
        .submit(Mutation::CreateDeleteMarker {
            bucket: b.clone(),
            key: k.clone(),
            version_id: accepted_marker.clone(),
            owner_id: UserId::generate(),
            now: Timestamp(400),
            bypass: GovernanceBypass::Denied,
            expected_current: Some(CurrentVersionGuard {
                version_id: v2,
                updated_at: Timestamp(200),
            }),
            replication: vec![OutboxEntry {
                operation: ReplicationOp::DeleteMarker,
                ..outbox_entry(&b, "k", accepted_marker.clone(), "fresh-marker")
            }],
        })
        .await
        .unwrap();
    assert!(matches!(accepted, MutationOutcome::DeleteMarker { .. }));
    let current = store.current_version(&b, &k).await.unwrap().unwrap();
    assert_eq!(current.version_id, accepted_marker);
    assert!(current.is_delete_marker);
    assert_eq!(
        store
            .list_due_replication(10, Timestamp(i64::MAX))
            .await
            .unwrap()
            .len(),
        1,
        "a matching guard commits its marker and outbox together"
    );
}

#[tokio::test]
async fn sole_delete_marker_guard_rejects_concurrently_arrived_version() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("sole-marker-guard").unwrap();
    let k = ObjectKey::parse("k").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket(
            "sole-marker-guard",
        ))))
        .await
        .unwrap();

    let marker = VersionId::from_string("00000002".to_owned());
    store
        .submit(Mutation::CreateDeleteMarker {
            bucket: b.clone(),
            key: k.clone(),
            version_id: marker.clone(),
            owner_id: UserId::generate(),
            now: Timestamp(200),
            bypass: GovernanceBypass::Denied,
            expected_current: None,
            replication: Vec::new(),
        })
        .await
        .unwrap();

    // The scanner enumerated the sole marker. Before deletion, an older replicated version arrives;
    // it remains noncurrent, but deleting the marker would expose it.
    let mut replica = row(
        &b,
        "k",
        VersionId::from_string("00000001".to_owned()),
        "replica",
        true,
    );
    replica.replication_status = Some(ReplicationStatus::Replica);
    replica.updated_at = Timestamp(150);
    store
        .submit_fixture(&fixture, put(replica, Precondition::default()))
        .await
        .unwrap();

    let outcome = store
        .submit(Mutation::DeleteVersion {
            bucket: b.clone(),
            key: k.clone(),
            version_id: marker.clone(),
            expected_row_id: None,
            expected_updated_at: Some(Timestamp(200)),
            require_sole_key_version: true,
            now: Timestamp(300),
            bypass: GovernanceBypass::Denied,
        })
        .await
        .unwrap();

    assert_eq!(outcome, MutationOutcome::DeleteNotApplied);
    let current = store.current_version(&b, &k).await.unwrap().unwrap();
    assert_eq!(current.version_id, marker);
    assert!(current.is_delete_marker);
    let versions = store
        .list_versions(
            &b,
            &ListQuery {
                limit: 10,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(versions.items.len(), 2);

    let sole_key = ObjectKey::parse("sole").unwrap();
    let sole_marker = VersionId::from_string("00000003".to_owned());
    store
        .submit(Mutation::CreateDeleteMarker {
            bucket: b.clone(),
            key: sole_key.clone(),
            version_id: sole_marker.clone(),
            owner_id: UserId::generate(),
            now: Timestamp(400),
            bypass: GovernanceBypass::Denied,
            expected_current: None,
            replication: Vec::new(),
        })
        .await
        .unwrap();
    let deleted = store
        .submit(Mutation::DeleteVersion {
            bucket: b.clone(),
            key: sole_key.clone(),
            version_id: sole_marker,
            expected_row_id: None,
            expected_updated_at: Some(Timestamp(400)),
            require_sole_key_version: true,
            now: Timestamp(500),
            bypass: GovernanceBypass::Denied,
        })
        .await
        .unwrap();
    assert_eq!(
        deleted,
        MutationOutcome::Deleted {
            freed: None,
            promoted_latest: false,
        }
    );
    assert!(
        store
            .current_version(&b, &sole_key)
            .await
            .unwrap()
            .is_none()
    );
}

// Marker semantics (conformance/listing.py). The store has two resume channels and they mean
// different things: `cursor` is an INCLUSIVE lower bound (the opaque v2 token, and the S3
// key-marker when PAIRED with a version-id-marker, which must resume *within* a multi-version
// key), while `start_after` is EXCLUSIVE — it names the last entry the client already saw, which
// is what S3's `start-after`, v1 `marker`, and a bare `key-marker` all mean. Conflating them
// re-reads one key per page boundary.
#[tokio::test]
async fn start_after_is_exclusive_and_a_prefix_marker_skips_its_whole_group() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    // 3 chars minimum — "mk" is not a legal S3 bucket name and `parse` rejects it as `Length`.
    let b = BucketName::parse("mkr").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(Bucket {
            name: b.clone(),
            owner_id: UserId("owner".into()),
            created_at: Timestamp(1),
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
            versioning: VersioningState::Enabled,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            region: "us-east-1".into(),
            compression: None,
        })))
        .await
        .unwrap();
    for k in ["a/1", "a/2", "b/1", "m::n", "m::o"] {
        store
            .submit_fixture(
                &fixture,
                put(
                    row(&b, k, VersionId::null(), "e", true),
                    Precondition::default(),
                ),
            )
            .await
            .unwrap();
    }

    // Plain key marker: strictly after, and the named key itself is NOT returned.
    let page = store
        .list_current(
            &b,
            &ListQuery {
                start_after: Some("a/1".into()),
                limit: 100,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        page.items
            .iter()
            .map(|i| i.key.as_str())
            .collect::<Vec<_>>(),
        ["a/2", "b/1", "m::n", "m::o"]
    );

    // A marker naming a rolled-up CommonPrefix excludes the WHOLE group: the group was already
    // returned in full, so resuming at its first member would re-emit it on every page.
    let page = store
        .list_current(
            &b,
            &ListQuery {
                delimiter: Some("/".into()),
                start_after: Some("b/".into()),
                limit: 100,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(
        page.common_prefixes.is_empty(),
        "the grouped prefix must not repeat: {:?}",
        page.common_prefixes
    );
    assert_eq!(
        page.items
            .iter()
            .map(|i| i.key.as_str())
            .collect::<Vec<_>>(),
        ["m::n", "m::o"]
    );

    // ...but only when the marker really is a group. Under `prefix=a/` nothing rolls up, so a
    // marker of "a/" is an ordinary exclusive key marker and must not swallow a/1 and a/2.
    let page = store
        .list_current(
            &b,
            &ListQuery {
                prefix: Some("a/".into()),
                delimiter: Some("/".into()),
                start_after: Some("a/".into()),
                limit: 100,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        page.items
            .iter()
            .map(|i| i.key.as_str())
            .collect::<Vec<_>>(),
        ["a/1", "a/2"],
        "a key marker that merely ends in the delimiter is not a group"
    );
}

#[tokio::test]
async fn version_listing_page_ending_on_a_group_resumes_past_it() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("vmk").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(Bucket {
            name: b.clone(),
            owner_id: UserId("owner".into()),
            created_at: Timestamp(1),
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
            versioning: VersioningState::Enabled,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            region: "us-east-1".into(),
            compression: None,
        })))
        .await
        .unwrap();
    for k in ["a/1", "b/1", "m::n", "m::o"] {
        store
            .submit_fixture(
                &fixture,
                put(
                    row(&b, k, VersionId::null(), "e", true),
                    Precondition::default(),
                ),
            )
            .await
            .unwrap();
    }

    // A page made entirely of CommonPrefixes must hand back a marker that ADVANCES. The bare
    // (unpaired) next_cursor names the last group; a first-unreturned-key marker would be
    // re-consumed as an exclusive marker and silently skip that key.
    let page = store
        .list_versions(
            &b,
            &ListQuery {
                delimiter: Some("/".into()),
                limit: 2,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(page.truncated);
    assert_eq!(page.common_prefixes, vec!["a/".to_owned(), "b/".to_owned()]);
    assert_eq!(page.next_cursor.as_deref(), Some("b/"));
    assert_eq!(
        page.next_version_id_marker, None,
        "a group marker is unpaired: it is exclusive on its own"
    );

    let page2 = store
        .list_versions(
            &b,
            &ListQuery {
                delimiter: Some("/".into()),
                start_after: page.next_cursor.clone(),
                limit: 2,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        page2
            .items
            .iter()
            .map(|i| i.key.as_str())
            .collect::<Vec<_>>(),
        ["m::n", "m::o"],
        "the second page advances past the grouped prefixes"
    );
}

#[tokio::test]
async fn version_listing_paginates_a_many_version_key_without_re_listing() {
    // Issue #7: a version page resumes on the (key-marker, version-id-marker) PAIR. A key holding
    // more versions than a single page must paginate to completion — returning each version exactly
    // once — ONLY when the caller threads BOTH `next_cursor` and `next_version_id_marker` back into
    // the next query. This is the store-level proof for the production loops that page `list_versions`
    // and now thread both markers: cairn-lifecycle's scanner (`expire_noncurrent_versions` and
    // `remove_expired_delete_markers`) and cairn-server's `repair_dangling_rows`.
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("mvk").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(Bucket {
            name: b.clone(),
            owner_id: UserId("owner".into()),
            created_at: Timestamp(1),
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
            versioning: VersioningState::Enabled,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            region: "us-east-1".into(),
            compression: None,
        })))
        .await
        .unwrap();
    // One key, five distinct versions — more than one page at limit=2.
    let versions: Vec<VersionId> = (1..=5)
        .map(|i| VersionId::from_string(format!("{i:08}")))
        .collect();
    for v in &versions {
        store
            .submit_fixture(
                &fixture,
                put(
                    row(&b, "doc", v.clone(), "e", true),
                    Precondition::default(),
                ),
            )
            .await
            .unwrap();
    }

    // The FIXED production shape: thread both markers. Bounded so a hang is a failure, not a stall.
    let mut seen: Vec<String> = Vec::new();
    let mut cursor: Option<String> = None;
    let mut vmarker: Option<String> = None;
    let mut pages = 0;
    for _ in 0..100 {
        pages += 1;
        let page = store
            .list_versions(
                &b,
                &ListQuery {
                    cursor: cursor.clone(),
                    version_id_marker: vmarker.clone(),
                    limit: 2,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        for it in &page.items {
            seen.push(it.version_id.as_str().to_owned());
        }
        match page.next_cursor {
            Some(c) if page.truncated => {
                cursor = Some(c);
                vmarker = page.next_version_id_marker;
            }
            _ => break,
        }
    }
    let mut unique = seen.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(
        seen.len(),
        5,
        "each version returned exactly once: {seen:?}"
    );
    assert_eq!(
        unique.len(),
        5,
        "no version re-listed across a page boundary: {seen:?}"
    );
    assert!(
        pages <= 4,
        "five versions at limit=2 terminate promptly, took {pages} pages"
    );

    // Contrast — the PRE-FIX shape (drop the version-id marker, feed only the key). It must NOT
    // cleanly enumerate the key: it either re-lists already-seen versions or skips the remainder.
    // Bounded to 20 iterations so a re-listing regression can never hang this test.
    let mut broken: Vec<String> = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..20 {
        let page = store
            .list_versions(
                &b,
                &ListQuery {
                    cursor: cursor.clone(),
                    limit: 2,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        for it in &page.items {
            broken.push(it.version_id.as_str().to_owned());
        }
        match page.next_cursor {
            Some(c) if page.truncated => cursor = Some(c),
            _ => break,
        }
    }
    let mut broken_unique = broken.clone();
    broken_unique.sort();
    broken_unique.dedup();
    let clean = broken.len() == 5 && broken_unique.len() == 5;
    assert!(
        !clean,
        "dropping the version-id marker must not cleanly enumerate the key; got {broken:?}"
    );
}

/// The writer records a per-commit sample for every durable batch, which the server drains into the
/// `cairn_writer_commit_seconds` / `cairn_writer_batch_size` histograms. Driving a few real writes
/// through the writer must leave sane samples behind: at least one per commit, each with a coalesced
/// batch of >= 1 mutation and a measured (non-negative, finite) barrier duration. A second drain
/// returns nothing, proving the buffer is drained (not merely peeked).
#[tokio::test]
async fn writer_records_commit_samples_for_group_committed_batches() {
    let store = cairn_meta::open_in_memory().unwrap();

    // A handful of writes. Each `submit` awaits its batch's durability barrier, so by the time these
    // return the writer has committed — and recorded a sample for — every batch that carried them.
    for i in 0..5 {
        store
            .submit(Mutation::CreateBucket(Box::new(bucket(&format!(
                "bkt-{i}"
            )))))
            .await
            .unwrap();
    }

    let samples = store.drain_writer_commit_samples();
    assert!(
        !samples.is_empty(),
        "the writer must record at least one commit sample after committing writes"
    );
    let total_batched: usize = samples.iter().map(|s| s.batch_size).sum();
    assert!(
        total_batched >= 5,
        "every committed mutation must be counted in some batch; got {total_batched} across {} samples",
        samples.len()
    );
    for s in &samples {
        assert!(
            s.batch_size >= 1,
            "a committed batch coalesces >= 1 mutation"
        );
        assert!(
            s.commit_seconds.is_finite() && s.commit_seconds >= 0.0,
            "commit_seconds must be a sane, finite duration; got {}",
            s.commit_seconds
        );
    }

    // Draining consumes the buffer: a second drain (no writes in between) is empty.
    assert!(
        store.drain_writer_commit_samples().is_empty(),
        "commit samples must be drained, not peeked"
    );
}

/// The Stage-2 repair primitive (ARCH 20.5): a version that replicated *successfully but wrongly*
/// (the pre-release-X SSE plaintext seam) has a `completed` outbox row, and the deterministic
/// backfill id means `EnqueueReplication`'s `INSERT OR IGNORE` silently no-ops for it — so a repeat
/// resync repairs NOTHING until that row is requeued. `RequeueReplicationVersions` is what makes the
/// second pass real; `only_encrypted` keeps it scoped to the blast radius.
#[tokio::test]
async fn requeue_replication_versions_reships_completed_encrypted_work() {
    let mut replication_claims = cairn_types::testing::ReplicationClaims::default();
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("bkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("bkt"))))
        .await
        .unwrap();

    // An ENCRYPTED version that "replicated" (completed) — the dangerous population.
    let venc = VersionId::from_string("00000001".into());
    let mut enc = row(&b, "enc", venc.clone(), "e", true);
    enc.sse_descriptor = Some(ENC_DESCRIPTOR.to_owned());
    let enc_entry = OutboxEntry {
        claim_token: None,
        enqueued_at: Timestamp(0),
        id: "backfill:r1:enc:00000001".to_owned(),
        bucket: b.clone(),
        key: ObjectKey::parse("enc").unwrap(),
        version_id: venc.clone(),
        operation: ReplicationOp::ObjectCreate,
        rule_id: "r1".to_owned(),
        target_arn: None,
        attempts: 0,
        next_attempt_at: Timestamp(0),
        status: ReplicationStatus::Pending,
        last_error: None,
        priority: 0,
        lease_until: None,
    };
    store
        .submit_fixture(
            &fixture,
            Mutation::PutObjectVersion {
                row: Box::new(enc),
                precondition: Precondition::default(),
                initial_state: InitialObjectState::default(),
                replication: vec![enc_entry.clone()],
            },
        )
        .await
        .unwrap();
    // A PLAINTEXT version that also completed — unaffected by the incident.
    let vplain = VersionId::from_string("00000002".into());
    plant_outbox(
        &store,
        &fixture,
        &b,
        "plain",
        vplain.clone(),
        "backfill:r1:plain:00000002",
    )
    .await;

    // Drain both to `completed`, stamping the version ledger.
    replication_claims
        .claim(&store, 10, Timestamp(1))
        .await
        .unwrap();
    for id in ["backfill:r1:enc:00000001", "backfill:r1:plain:00000002"] {
        store
            .submit(Mutation::MarkReplicationDone {
                claim_token: replication_claims.take(&store, id, Timestamp(0)).await,
                id: id.to_owned(),
                now: Timestamp(0),
            })
            .await
            .unwrap();
    }
    let counts = store.replication_counts(Some(&b)).await.unwrap();
    assert_eq!((counts.pending, counts.completed), (0, 2));

    // A repeat resync is a NO-OP: the deterministic id still has a row, so INSERT OR IGNORE ignores.
    store
        .submit(Mutation::EnqueueReplication(Box::new(enc_entry)))
        .await
        .unwrap();
    let counts = store.replication_counts(Some(&b)).await.unwrap();
    assert_eq!(
        (counts.pending, counts.completed),
        (0, 2),
        "the idempotent enqueue cannot resurrect a completed entry — this is the trap"
    );

    // The forced requeue, scoped to encrypted versions.
    store
        .submit(Mutation::RequeueReplicationVersions {
            bucket: b.clone(),
            only_encrypted: true,
            after_key: None,
            now: Timestamp(5000),
            limit: 1000,
        })
        .await
        .unwrap();

    let counts = store.replication_counts(Some(&b)).await.unwrap();
    assert_eq!(
        (counts.pending, counts.completed),
        (1, 1),
        "only the encrypted version's entry is requeued"
    );
    // The durable ledger is reset too, so the audit stops calling it replicated.
    assert_eq!(
        store
            .object_replication_status(&b, &ObjectKey::parse("enc").unwrap(), &venc)
            .await
            .unwrap(),
        Some(ReplicationStatus::Pending)
    );
    assert_eq!(
        store
            .object_replication_status(&b, &ObjectKey::parse("plain").unwrap(), &vplain)
            .await
            .unwrap(),
        Some(ReplicationStatus::Completed),
        "a plaintext version was never corrupt and must not be re-shipped"
    );
    // And the requeued entry is genuinely claimable again (attempts reset, lease cleared).
    let claimed = replication_claims
        .claim(&store, 10, Timestamp(6000))
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, "backfill:r1:enc:00000001");
    assert_eq!(claimed[0].attempts, 0);
}

/// `only_encrypted: false` widens the requeue to every terminal entry in the bucket — and a
/// terminally FAILED entry is requeued with its attempt budget reset (it sits at the max-attempts
/// boundary and would otherwise re-fail on the very next attempt). An inbound `replica` stamp is
/// never resurrected: that is the only cycle-breaker replication has (ARCH 20.4).
#[tokio::test]
async fn requeue_replication_versions_can_widen_and_never_touches_replicas() {
    let mut replication_claims = cairn_types::testing::ReplicationClaims::default();
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("bkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("bkt"))))
        .await
        .unwrap();

    let v1 = VersionId::from_string("00000001".into());
    plant_outbox(&store, &fixture, &b, "failed", v1.clone(), "e-failed").await;
    replication_claims
        .claim(&store, 10, Timestamp(1))
        .await
        .unwrap();
    store
        .submit(Mutation::MarkReplicationFailed {
            claim_token: replication_claims
                .take(&store, "e-failed", cairn_types::Timestamp(1))
                .await,
            now: cairn_types::Timestamp(1),
            id: "e-failed".to_owned(),
            error: "down".to_owned(),
            next_attempt_at: None,
        })
        .await
        .unwrap();

    // A version that arrived here VIA replication.
    let v2 = VersionId::from_string("00000002".into());
    let mut inbound = row(&b, "inbound", v2.clone(), "e", true);
    inbound.replication_status = Some(ReplicationStatus::Replica);
    store
        .submit_fixture(
            &fixture,
            Mutation::PutObjectVersion {
                row: Box::new(inbound),
                precondition: Precondition::default(),
                initial_state: InitialObjectState::default(),
                replication: Vec::new(),
            },
        )
        .await
        .unwrap();

    store
        .submit(Mutation::RequeueReplicationVersions {
            bucket: b.clone(),
            only_encrypted: false,
            after_key: None,
            now: Timestamp(5000),
            limit: 1000,
        })
        .await
        .unwrap();

    let counts = store.replication_counts(Some(&b)).await.unwrap();
    assert_eq!(counts.failed, 0, "the terminal entry was requeued");
    assert_eq!(counts.pending, 1);
    let claimed = replication_claims
        .claim(&store, 10, Timestamp(6000))
        .await
        .unwrap();
    assert_eq!(claimed[0].attempts, 0, "the attempt budget is reset");
    assert_eq!(
        store
            .object_replication_status(&b, &ObjectKey::parse("inbound").unwrap(), &v2)
            .await
            .unwrap(),
        Some(ReplicationStatus::Replica),
        "loop prevention must survive a forced requeue"
    );
}

/// FINDING 2 (i): a forced encrypted-only requeue must re-ship the key's **delete marker** too.
///
/// The requeue used to filter per version on that version's own `sse_descriptor`. A delete marker
/// has no descriptor, so it was never requeued — and the resync backfill that follows enumerates
/// CURRENT objects, which skips deleted keys entirely. The net effect of "repairing" such a key was
/// to PUT the old encrypted version at the destination with nothing to delete it again: **a deleted
/// object resurrected on the mirror**. Scoping to the KEY fixes it — the marker rides along, and
/// `has_unreplicated_predecessor` then holds it behind v1 so it lands last.
#[tokio::test]
async fn requeue_encrypted_only_also_reships_the_keys_delete_marker() {
    let mut replication_claims = cairn_types::testing::ReplicationClaims::default();
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("bkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("bkt"))))
        .await
        .unwrap();

    // v1: an ENCRYPTED object that "replicated".
    let v1 = VersionId::from_string("00000001".into());
    let mut enc = row(&b, "k", v1.clone(), "e", true);
    enc.sse_descriptor = Some(ENC_DESCRIPTOR.to_owned());
    store
        .submit_fixture(
            &fixture,
            Mutation::PutObjectVersion {
                row: Box::new(enc),
                precondition: Precondition::default(),
                initial_state: InitialObjectState::default(),
                replication: vec![outbox_entry(&b, "k", v1.clone(), "backfill:r1:k:1")],
            },
        )
        .await
        .unwrap();

    // v2: the DELETE MARKER that removed it. No body, and therefore no sse_descriptor.
    let v2 = VersionId::from_string("00000002".into());
    store
        .submit(Mutation::CreateDeleteMarker {
            bucket: b.clone(),
            key: ObjectKey::parse("k").unwrap(),
            version_id: v2.clone(),
            owner_id: UserId::generate(),
            now: Timestamp(2),
            bypass: GovernanceBypass::Denied,
            expected_current: None,
            replication: vec![OutboxEntry {
                operation: ReplicationOp::DeleteMarker,
                ..outbox_entry(&b, "k", v2.clone(), "backfill:r1:k:2")
            }],
        })
        .await
        .unwrap();

    // Both ship successfully.
    replication_claims
        .claim(&store, 10, Timestamp(3))
        .await
        .unwrap();
    for id in ["backfill:r1:k:1", "backfill:r1:k:2"] {
        store
            .submit(Mutation::MarkReplicationDone {
                claim_token: replication_claims.take(&store, id, Timestamp(0)).await,
                id: id.to_owned(),
                now: Timestamp(0),
            })
            .await
            .unwrap();
    }

    store
        .submit(Mutation::RequeueReplicationVersions {
            bucket: b.clone(),
            only_encrypted: true,
            after_key: None,
            now: Timestamp(5000),
            limit: 1000,
        })
        .await
        .unwrap();

    let claimed = replication_claims
        .claim(&store, 10, Timestamp(6000))
        .await
        .unwrap();
    let ids: Vec<&str> = claimed.iter().map(|e| e.id.as_str()).collect();
    assert!(
        ids.contains(&"backfill:r1:k:2"),
        "the delete marker MUST be requeued with its key, or the repair resurrects a deleted \
         object on the mirror; got {ids:?}"
    );
    assert!(ids.contains(&"backfill:r1:k:1"), "got {ids:?}");
}

/// FINDING 2 (ii): a forced encrypted-only requeue must re-ship a LATER PLAINTEXT version of the
/// same key too.
///
/// With a per-version filter, only the older encrypted v1 was requeued — so v1 was PUT at the
/// destination *after* the newer v2 had already landed there, and **the mirror's current object
/// silently reverted to the old version**. This is the ordinary state of any key written while
/// `CAIRN_ENCRYPT_AT_REST` was on and then rewritten after it was turned off.
#[tokio::test]
async fn requeue_encrypted_only_also_reships_a_later_plaintext_version_of_the_same_key() {
    let mut replication_claims = cairn_types::testing::ReplicationClaims::default();
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("bkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("bkt"))))
        .await
        .unwrap();

    let v1 = VersionId::from_string("00000001".into());
    let mut enc = row(&b, "k", v1.clone(), "e1", true);
    enc.sse_descriptor = Some(ENC_DESCRIPTOR.to_owned());
    store
        .submit_fixture(
            &fixture,
            Mutation::PutObjectVersion {
                row: Box::new(enc),
                precondition: Precondition::default(),
                initial_state: InitialObjectState::default(),
                replication: vec![outbox_entry(&b, "k", v1.clone(), "backfill:r1:k:1")],
            },
        )
        .await
        .unwrap();

    // v2: PLAINTEXT, current, and already replicated.
    let v2 = VersionId::from_string("00000002".into());
    store
        .submit_fixture(
            &fixture,
            Mutation::PutObjectVersion {
                row: Box::new(row(&b, "k", v2.clone(), "e2", true)),
                precondition: Precondition::default(),
                initial_state: InitialObjectState::default(),
                replication: vec![outbox_entry(&b, "k", v2.clone(), "backfill:r1:k:2")],
            },
        )
        .await
        .unwrap();

    // A DIFFERENT key with no encrypted version at all must stay untouched — `only_encrypted` is
    // still a filter, just a key-level one.
    let v3 = VersionId::from_string("00000003".into());
    plant_outbox(
        &store,
        &fixture,
        &b,
        "other",
        v3.clone(),
        "backfill:r1:other:3",
    )
    .await;

    replication_claims
        .claim(&store, 10, Timestamp(3))
        .await
        .unwrap();
    for id in ["backfill:r1:k:1", "backfill:r1:k:2", "backfill:r1:other:3"] {
        store
            .submit(Mutation::MarkReplicationDone {
                claim_token: replication_claims.take(&store, id, Timestamp(0)).await,
                id: id.to_owned(),
                now: Timestamp(0),
            })
            .await
            .unwrap();
    }

    store
        .submit(Mutation::RequeueReplicationVersions {
            bucket: b.clone(),
            only_encrypted: true,
            after_key: None,
            now: Timestamp(5000),
            limit: 1000,
        })
        .await
        .unwrap();

    let claimed = replication_claims
        .claim(&store, 10, Timestamp(6000))
        .await
        .unwrap();
    let ids: Vec<&str> = claimed.iter().map(|e| e.id.as_str()).collect();
    assert!(
        ids.contains(&"backfill:r1:k:2"),
        "the key's LATER plaintext version must be requeued too, or re-shipping v1 alone reverts \
         the mirror's current object to the old version; got {ids:?}"
    );
    assert!(ids.contains(&"backfill:r1:k:1"), "got {ids:?}");
    assert!(
        !ids.contains(&"backfill:r1:other:3"),
        "a key with no encrypted version anywhere is still out of scope; got {ids:?}"
    );
    // The ledger half is key-scoped to match: v2's stamp must not still read `completed` while its
    // entry is queued, or the audit and the queue disagree about the same object.
    assert_eq!(
        store
            .object_replication_status(&b, &ObjectKey::parse("k").unwrap(), &v2)
            .await
            .unwrap(),
        Some(ReplicationStatus::Pending)
    );
    assert_eq!(
        store
            .object_replication_status(&b, &ObjectKey::parse("other").unwrap(), &v3)
            .await
            .unwrap(),
        Some(ReplicationStatus::Completed)
    );
}

/// FINDING 3: the requeue is PAGED, and the page unit is the KEY. Each submit covers at most `limit`
/// distinct keys, moves every terminal row of every key in that page, and returns the page's last
/// key; the caller threads that back as `after_key`. A large bucket therefore never becomes one
/// unbounded UPDATE holding the single Writer's group-commit transaction, and no pass rescans what
/// an earlier pass drained. An empty page (`page_end: None`) is the caller's stop condition — NOT a
/// zero row count.
#[tokio::test]
async fn requeue_replication_versions_pages_by_key_and_threads_the_cursor() {
    let mut replication_claims = cairn_types::testing::ReplicationClaims::default();
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("bkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("bkt"))))
        .await
        .unwrap();

    for i in 1..=5u32 {
        let v = VersionId::from_string(format!("0000000{i}"));
        plant_outbox(&store, &fixture, &b, &format!("k{i}"), v, &format!("e{i}")).await;
    }
    replication_claims
        .claim(&store, 10, Timestamp(1))
        .await
        .unwrap();
    for i in 1..=5u32 {
        store
            .submit(Mutation::MarkReplicationDone {
                claim_token: replication_claims
                    .take(&store, &format!("e{i}"), Timestamp(0))
                    .await,
                id: format!("e{i}"),
                now: Timestamp(0),
            })
            .await
            .unwrap();
    }

    // Pages of 2 KEYS: each pass moves both halves for at most 2 keys (here 1 version each).
    let mut passes = 0;
    let mut total = 0u64;
    let mut after_key: Option<String> = None;
    let mut seen_ends: Vec<String> = Vec::new();
    loop {
        let outcome = store
            .submit(Mutation::RequeueReplicationVersions {
                bucket: b.clone(),
                only_encrypted: false,
                after_key: after_key.clone(),
                now: Timestamp(5000),
                limit: 2,
            })
            .await
            .unwrap();
        let MutationOutcome::RowsRequeued { rows, page_end } = outcome else {
            panic!("the requeue must report rows + a page cursor, got {outcome:?}");
        };
        total += rows;
        let Some(end) = page_end else { break };
        assert!(
            rows <= 4,
            "a page of 2 single-version keys moves at most 2 outbox + 2 ledger rows, got {rows}"
        );
        // The cursor is MONOTONE FORWARD: a pass that did not advance would rescan forever (and
        // makes a full requeue quadratic).
        if let Some(prev) = &after_key {
            assert!(&end > prev, "cursor went backwards: {prev:?} -> {end:?}");
        }
        seen_ends.push(end.clone());
        after_key = Some(end);
        passes += 1;
        assert!(passes < 100, "the loop must converge");
    }
    assert_eq!(total, 10, "5 outbox rows + 5 version rows, all requeued");
    assert_eq!(
        seen_ends,
        vec!["k2".to_owned(), "k4".to_owned(), "k5".to_owned()],
        "pages are ordered by key and resume strictly past the previous page"
    );

    let counts = store.replication_counts(Some(&b)).await.unwrap();
    assert_eq!((counts.pending, counts.completed), (5, 0));
}

/// THE ORDERING REGRESSION the paging must not reintroduce (review 2, blocking 2).
///
/// A row-bounded page (`WHERE rowid IN (SELECT rowid … LIMIT ?)`) carries no `ORDER BY`, so SQLite
/// serves rows through `idx_outbox_status_next` — which groups **every** `completed` row ahead of
/// **every** `failed` row. Key `k` here is exactly the population this incident created: its OLDER
/// encrypted version is `failed` (the destination rejected the ciphertext with `BadDigest`) and its
/// NEWER version is `completed`. Under row paging at limit 1 the claimable set after one batch was
/// `["k:2"]` — the newer row alone — and the 30 s replication heartbeat ships it long before the
/// older one is even requeued, so the mirror REVERTS to the old bytes.
///
/// Key paging makes a batch key-atomic: `k` is either wholly in a page or wholly absent.
#[tokio::test]
async fn requeue_page_never_splits_a_keys_versions_across_batches() {
    let mut replication_claims = cairn_types::testing::ReplicationClaims::default();
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("bkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("bkt"))))
        .await
        .unwrap();

    // Key "a" — sorts first, and exists only so that `limit: 1` genuinely forces a page boundary
    // between it and "k".
    let av = VersionId::from_string("00000001".into());
    let mut arow = row(&b, "a", av.clone(), "ea", true);
    arow.sse_descriptor = Some(ENC_DESCRIPTOR.to_owned());
    store
        .submit_fixture(
            &fixture,
            Mutation::PutObjectVersion {
                row: Box::new(arow),
                precondition: Precondition::default(),
                initial_state: InitialObjectState::default(),
                replication: vec![outbox_entry(&b, "a", av.clone(), "a:1")],
            },
        )
        .await
        .unwrap();

    // Key "k" v1: ENCRYPTED, and terminally `failed` — the BadDigest population.
    let v1 = VersionId::from_string("00000001".into());
    let mut enc = row(&b, "k", v1.clone(), "e1", true);
    enc.sse_descriptor = Some(ENC_DESCRIPTOR.to_owned());
    store
        .submit_fixture(
            &fixture,
            Mutation::PutObjectVersion {
                row: Box::new(enc),
                precondition: Precondition::default(),
                initial_state: InitialObjectState::default(),
                replication: vec![outbox_entry(&b, "k", v1.clone(), "k:1")],
            },
        )
        .await
        .unwrap();
    // Key "k" v2: the NEWER version, `completed`.
    let v2 = VersionId::from_string("00000002".into());
    store
        .submit_fixture(
            &fixture,
            Mutation::PutObjectVersion {
                row: Box::new(row(&b, "k", v2.clone(), "e2", true)),
                precondition: Precondition::default(),
                initial_state: InitialObjectState::default(),
                replication: vec![outbox_entry(&b, "k", v2.clone(), "k:2")],
            },
        )
        .await
        .unwrap();

    replication_claims
        .claim(&store, 10, Timestamp(1))
        .await
        .unwrap();
    store
        .submit(Mutation::MarkReplicationFailed {
            claim_token: replication_claims
                .take(&store, "k:1", cairn_types::Timestamp(1))
                .await,
            now: cairn_types::Timestamp(1),
            id: "k:1".to_owned(),
            error: "BadDigest".to_owned(),
            next_attempt_at: None,
        })
        .await
        .unwrap();
    for id in ["a:1", "k:2"] {
        store
            .submit(Mutation::MarkReplicationDone {
                claim_token: replication_claims.take(&store, id, Timestamp(2)).await,
                id: id.to_owned(),
                now: Timestamp(2),
            })
            .await
            .unwrap();
    }

    // Page 1, limit 1 key: must be "a" alone. NOTHING of "k" may become claimable yet.
    let outcome = store
        .submit(Mutation::RequeueReplicationVersions {
            bucket: b.clone(),
            only_encrypted: true,
            after_key: None,
            now: Timestamp(5000),
            limit: 1,
        })
        .await
        .unwrap();
    let MutationOutcome::RowsRequeued { page_end, .. } = outcome else {
        panic!("expected a paged outcome, got {outcome:?}");
    };
    assert_eq!(page_end.as_deref(), Some("a"));
    let claimed = replication_claims
        .claim(&store, 10, Timestamp(5001))
        .await
        .unwrap();
    let ids: Vec<&str> = claimed.iter().map(|e| e.id.as_str()).collect();
    assert_eq!(
        ids,
        vec!["a:1"],
        "a page must not leak a partial key: requeueing k's NEWER `completed` row while its OLDER \
         `failed` row waits for a later page lets the heartbeat ship them out of order and REVERT \
         the mirror; got {ids:?}"
    );

    // Page 2: "k", wholly — BOTH of its terminal rows in the same transaction.
    let outcome = store
        .submit(Mutation::RequeueReplicationVersions {
            bucket: b.clone(),
            only_encrypted: true,
            after_key: page_end,
            now: Timestamp(6000),
            limit: 1,
        })
        .await
        .unwrap();
    let MutationOutcome::RowsRequeued { page_end, .. } = outcome else {
        panic!("expected a paged outcome, got {outcome:?}");
    };
    assert_eq!(page_end.as_deref(), Some("k"));
    let claimed = replication_claims
        .claim(&store, 10, Timestamp(6001))
        .await
        .unwrap();
    let mut ids: Vec<&str> = claimed.iter().map(|e| e.id.as_str()).collect();
    ids.sort_unstable();
    assert_eq!(
        ids,
        vec!["k:1", "k:2"],
        "both of the key's terminal rows must be requeued by the SAME batch"
    );
}

/// The delete-marker shape of the same defect: `k` v1 is ENCRYPTED and `failed`, and `k` v2 is a
/// DELETE MARKER that is `completed`. Splitting the key across pages requeues the marker first, the
/// heartbeat ships it, and then v1 lands afterwards — **resurrecting a deleted object on the
/// mirror**.
#[tokio::test]
async fn requeue_page_never_splits_a_key_whose_newer_version_is_a_delete_marker() {
    let mut replication_claims = cairn_types::testing::ReplicationClaims::default();
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("bkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("bkt"))))
        .await
        .unwrap();

    let av = VersionId::from_string("00000001".into());
    let mut arow = row(&b, "a", av.clone(), "ea", true);
    arow.sse_descriptor = Some(ENC_DESCRIPTOR.to_owned());
    store
        .submit_fixture(
            &fixture,
            Mutation::PutObjectVersion {
                row: Box::new(arow),
                precondition: Precondition::default(),
                initial_state: InitialObjectState::default(),
                replication: vec![outbox_entry(&b, "a", av.clone(), "a:1")],
            },
        )
        .await
        .unwrap();

    let v1 = VersionId::from_string("00000001".into());
    let mut enc = row(&b, "k", v1.clone(), "e1", true);
    enc.sse_descriptor = Some(ENC_DESCRIPTOR.to_owned());
    store
        .submit_fixture(
            &fixture,
            Mutation::PutObjectVersion {
                row: Box::new(enc),
                precondition: Precondition::default(),
                initial_state: InitialObjectState::default(),
                replication: vec![outbox_entry(&b, "k", v1.clone(), "k:1")],
            },
        )
        .await
        .unwrap();
    let v2 = VersionId::from_string("00000002".into());
    store
        .submit(Mutation::CreateDeleteMarker {
            bucket: b.clone(),
            key: ObjectKey::parse("k").unwrap(),
            version_id: v2.clone(),
            owner_id: UserId::generate(),
            now: Timestamp(2),
            bypass: GovernanceBypass::Denied,
            expected_current: None,
            replication: vec![OutboxEntry {
                operation: ReplicationOp::DeleteMarker,
                ..outbox_entry(&b, "k", v2.clone(), "k:2")
            }],
        })
        .await
        .unwrap();

    replication_claims
        .claim(&store, 10, Timestamp(1))
        .await
        .unwrap();
    store
        .submit(Mutation::MarkReplicationFailed {
            claim_token: replication_claims
                .take(&store, "k:1", cairn_types::Timestamp(1))
                .await,
            now: cairn_types::Timestamp(1),
            id: "k:1".to_owned(),
            error: "BadDigest".to_owned(),
            next_attempt_at: None,
        })
        .await
        .unwrap();
    for id in ["a:1", "k:2"] {
        store
            .submit(Mutation::MarkReplicationDone {
                claim_token: replication_claims.take(&store, id, Timestamp(2)).await,
                id: id.to_owned(),
                now: Timestamp(2),
            })
            .await
            .unwrap();
    }

    let outcome = store
        .submit(Mutation::RequeueReplicationVersions {
            bucket: b.clone(),
            only_encrypted: true,
            after_key: None,
            now: Timestamp(5000),
            limit: 1,
        })
        .await
        .unwrap();
    let MutationOutcome::RowsRequeued { page_end, .. } = outcome else {
        panic!("expected a paged outcome, got {outcome:?}");
    };
    assert_eq!(page_end.as_deref(), Some("a"));
    let claimed = replication_claims
        .claim(&store, 10, Timestamp(5001))
        .await
        .unwrap();
    let ids: Vec<&str> = claimed.iter().map(|e| e.id.as_str()).collect();
    assert_eq!(
        ids,
        vec!["a:1"],
        "the delete marker must not be requeued ahead of the older version it deletes; got {ids:?}"
    );

    let outcome = store
        .submit(Mutation::RequeueReplicationVersions {
            bucket: b.clone(),
            only_encrypted: true,
            after_key: page_end,
            now: Timestamp(6000),
            limit: 1,
        })
        .await
        .unwrap();
    let MutationOutcome::RowsRequeued { page_end, .. } = outcome else {
        panic!("expected a paged outcome, got {outcome:?}");
    };
    assert_eq!(page_end.as_deref(), Some("k"));
    let claimed = replication_claims
        .claim(&store, 10, Timestamp(6001))
        .await
        .unwrap();
    let mut ids: Vec<&str> = claimed.iter().map(|e| e.id.as_str()).collect();
    ids.sort_unstable();
    assert_eq!(ids, vec!["k:1", "k:2"]);
}

/// `MarkReplicationDone` stamps `replicated_at` in the same step as the status (schema v23). Without
/// it the replication audit cannot tell a version that shipped BEFORE a fix from one that was
/// force-requeued and has since re-shipped correctly — both read `completed`, and `created_at` is
/// never rewritten — so its gauge can never fall back to zero after a successful repair.
#[tokio::test]
async fn mark_replication_done_stamps_replicated_at() {
    let mut replication_claims = cairn_types::testing::ReplicationClaims::default();
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("bkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("bkt"))))
        .await
        .unwrap();
    let v = VersionId::from_string("00000001".into());
    plant_outbox(&store, &fixture, &b, "k", v.clone(), "e1").await;
    let key = ObjectKey::parse("k").unwrap();

    // Fresh version: never shipped, so the stamp is absent.
    assert_eq!(
        store
            .get_version(&b, &key, &v)
            .await
            .unwrap()
            .unwrap()
            .replicated_at,
        None,
        "a version that has never shipped carries no completion stamp"
    );

    replication_claims
        .claim(&store, 10, Timestamp(1))
        .await
        .unwrap();
    store
        .submit(Mutation::MarkReplicationDone {
            claim_token: replication_claims
                .take(&store, "e1", Timestamp(9_000))
                .await,
            id: "e1".to_owned(),
            now: Timestamp(9_000),
        })
        .await
        .unwrap();
    let row = store.get_version(&b, &key, &v).await.unwrap().unwrap();
    assert_eq!(row.replication_status, Some(ReplicationStatus::Completed));
    assert_eq!(row.replicated_at, Some(Timestamp(9_000)));
    assert_eq!(
        row.updated_at,
        Timestamp(1),
        "replication must NOT touch updated_at — it feeds the client-visible S3 LastModified"
    );

    // A re-ship advances it, which is the whole point: this is what drops a REPAIRED version out of
    // the audit's suspect population.
    store
        .submit(Mutation::RequeueReplicationVersions {
            bucket: b.clone(),
            only_encrypted: false,
            after_key: None,
            now: Timestamp(9_500),
            limit: 100,
        })
        .await
        .unwrap();
    assert_eq!(
        store
            .get_version(&b, &key, &v)
            .await
            .unwrap()
            .unwrap()
            .replicated_at,
        Some(Timestamp(9_000)),
        "a requeue must NOT advance or clear the stamp — the re-ship has not happened yet"
    );
    replication_claims
        .claim(&store, 10, Timestamp(9_600))
        .await
        .unwrap();
    store
        .submit(Mutation::MarkReplicationDone {
            claim_token: replication_claims
                .take(&store, "e1", Timestamp(10_000))
                .await,
            id: "e1".to_owned(),
            now: Timestamp(10_000),
        })
        .await
        .unwrap();
    assert_eq!(
        store
            .get_version(&b, &key, &v)
            .await
            .unwrap()
            .unwrap()
            .replicated_at,
        Some(Timestamp(10_000))
    );
}

/// A `replica` row (inbound, loop prevention ARCH 20.4) is excluded from the `replicated_at` stamp
/// by the same `IS NOT 'replica'` guard that protects its status — the two move together or not
/// at all.
#[tokio::test]
async fn mark_replication_done_leaves_a_replica_row_entirely_alone() {
    let mut replication_claims = cairn_types::testing::ReplicationClaims::default();
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("bkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("bkt"))))
        .await
        .unwrap();
    let v = VersionId::from_string("00000001".into());
    let mut inbound = row(&b, "k", v.clone(), "e", true);
    inbound.replication_status = Some(ReplicationStatus::Replica);
    store
        .submit_fixture(
            &fixture,
            Mutation::PutObjectVersion {
                row: Box::new(inbound),
                precondition: Precondition::default(),
                initial_state: InitialObjectState::default(),
                replication: vec![outbox_entry(&b, "k", v.clone(), "e1")],
            },
        )
        .await
        .unwrap();
    store
        .submit(Mutation::MarkReplicationDone {
            claim_token: replication_claims
                .take(&store, "e1", Timestamp(9_000))
                .await,
            id: "e1".to_owned(),
            now: Timestamp(9_000),
        })
        .await
        .unwrap();
    let row = store
        .get_version(&b, &ObjectKey::parse("k").unwrap(), &v)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.replication_status, Some(ReplicationStatus::Replica));
    assert_eq!(
        row.replicated_at, None,
        "an inbound replica is never stamped as shipped FROM here"
    );
}

/// THE LEDGER MAY NOT CLAIM QUEUED WORK THAT NO QUEUE HOLDS.
///
/// A forced requeue flips version rows to `pending`, and `pending` is what the replication audit
/// reports as `repair_pending` — "repair in flight". For a NON-CURRENT version whose outbox row the
/// retention sweep already pruned (24 h after an incident, essentially all of them) nothing will
/// ever enqueue that work: the resync backfill that follows enumerates `list_current` only. So such
/// a row would sit `pending` forever, `repair_pending` could never reach zero, the runbook's
/// done-state would be unreachable, and the alert `docs/operations.md` 8.7 tells operators to raise
/// on that gauge would fire permanently.
///
/// The ledger half is therefore narrower than the outbox half: a version may go back to `pending`
/// only if it is CURRENT (the backfill will re-enqueue it) or if it still HAS an outbox row for its
/// exact (bucket, key, version_id) (the outbox half just requeued it). A non-current version with a
/// pruned row stays `completed` — still counted as `present_and_suspect` / `non_current_suspect`,
/// which is the truth, and which TRAP 2 already explains is unrepairable without rebuilding the
/// destination bucket.
#[tokio::test]
async fn requeue_ledger_skips_a_non_current_version_no_queue_can_ever_ship() {
    let mut replication_claims = cairn_types::testing::ReplicationClaims::default();
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("bkt").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("bkt"))))
        .await
        .unwrap();
    let v1 = VersionId::from_string("00000001".into());
    let v2 = VersionId::from_string("00000002".into());

    // Key `pruned`: an encrypted v1 that "replicated", then a v2 that demotes it. v1's outbox row
    // is enqueued in the distant past so the retention sweep reclaims it; v2's is recent.
    // Key `kept`: the same shape, but v1's outbox row is recent and SURVIVES the sweep.
    for key in ["pruned", "kept"] {
        let mut enc = row(&b, key, v1.clone(), "e1", true);
        enc.sse_descriptor = Some(ENC_DESCRIPTOR.to_owned());
        store
            .submit_fixture(
                &fixture,
                Mutation::PutObjectVersion {
                    row: Box::new(enc),
                    precondition: Precondition::default(),
                    initial_state: InitialObjectState::default(),
                    replication: vec![OutboxEntry {
                        claim_token: None,
                        enqueued_at: if key == "pruned" {
                            Timestamp(0)
                        } else {
                            Timestamp(1_000)
                        },
                        ..outbox_entry(&b, key, v1.clone(), &format!("{key}:1"))
                    }],
                },
            )
            .await
            .unwrap();
        store
            .submit_fixture(
                &fixture,
                Mutation::PutObjectVersion {
                    row: Box::new(row(&b, key, v2.clone(), "e2", true)),
                    precondition: Precondition::default(),
                    initial_state: InitialObjectState::default(),
                    replication: vec![OutboxEntry {
                        claim_token: None,
                        enqueued_at: Timestamp(1_000),
                        ..outbox_entry(&b, key, v2.clone(), &format!("{key}:2"))
                    }],
                },
            )
            .await
            .unwrap();
    }
    replication_claims
        .claim(&store, 10, Timestamp(1))
        .await
        .unwrap();
    for id in ["pruned:1", "pruned:2", "kept:1", "kept:2"] {
        store
            .submit(Mutation::MarkReplicationDone {
                claim_token: replication_claims.take(&store, id, Timestamp(2)).await,
                id: id.to_owned(),
                now: Timestamp(2),
            })
            .await
            .unwrap();
    }
    // The retention sweep: `pruned:1` is gone, and with it any way to ship that version.
    store
        .submit(Mutation::PruneReplicationOutbox { before_ms: 500 })
        .await
        .unwrap();

    store
        .submit(Mutation::RequeueReplicationVersions {
            bucket: b.clone(),
            only_encrypted: true,
            after_key: None,
            now: Timestamp(5_000),
            limit: 1_000,
        })
        .await
        .unwrap();

    let status = async |key: &str, v: &VersionId| {
        store
            .object_replication_status(&b, &ObjectKey::parse(key).unwrap(), v)
            .await
            .unwrap()
    };
    assert_eq!(
        status("pruned", &v1).await,
        Some(ReplicationStatus::Completed),
        "a non-current version whose outbox row was pruned has NOTHING that could ship it; \
         marking it `pending` would make repair_pending permanently non-zero"
    );
    assert_eq!(
        status("pruned", &v2).await,
        Some(ReplicationStatus::Pending),
        "the CURRENT version is requeued — the resync backfill enumerates list_current, so this \
         one really will be re-enqueued"
    );
    assert_eq!(
        status("kept", &v1).await,
        Some(ReplicationStatus::Pending),
        "a non-current version that STILL has an outbox row is genuinely queued work"
    );
    assert_eq!(status("kept", &v2).await, Some(ReplicationStatus::Pending));

    // KEY ATOMICITY IS UNCHANGED: the OUTBOX half still moves every terminal row of every paged
    // key. Only the ledger half narrowed.
    let claimed = replication_claims
        .claim(&store, 10, Timestamp(5_001))
        .await
        .unwrap();
    let mut ids: Vec<&str> = claimed.iter().map(|e| e.id.as_str()).collect();
    ids.sort_unstable();
    assert_eq!(
        ids,
        vec!["kept:1", "kept:2", "pruned:2"],
        "every surviving terminal outbox row of a paged key is requeued together; got {ids:?}"
    );

    // And the ledger row that stayed `completed` is not a leak in the other direction either: the
    // requeue is idempotent, so a second pass does not quietly flip it.
    store
        .submit(Mutation::RequeueReplicationVersions {
            bucket: b.clone(),
            only_encrypted: true,
            after_key: None,
            now: Timestamp(6_000),
            limit: 1_000,
        })
        .await
        .unwrap();
    assert_eq!(
        status("pruned", &v1).await,
        Some(ReplicationStatus::Completed)
    );
}

#[tokio::test]
async fn key_ring_id_binding_rejects_replacement_and_preserves_original_hash() {
    let store = cairn_meta::open_in_memory().unwrap();
    let original = "11".repeat(32);
    let replacement = "22".repeat(32);
    store
        .key_ring_apply_config(vec![(7, original.clone(), true)], 10)
        .await
        .unwrap();

    let err = store
        .key_ring_apply_config(vec![(7, replacement, true)], 20)
        .await
        .expect_err("an existing ring id is permanently bound to its first key hash");
    assert!(
        matches!(err, MetaError::Conflict),
        "binding mismatch must be a hard metadata conflict, got {err:?}"
    );

    let states = store.key_ring_states().await.unwrap();
    assert_eq!(states.len(), 1);
    assert_eq!(states[0].id, 7);
    assert_eq!(
        states[0].key_hash, original,
        "a rejected same-id replacement must never overwrite the durable binding"
    );
    assert_eq!(
        states[0].key_hash.len(),
        64,
        "new durable bindings retain the complete SHA-256 identity"
    );
    assert_eq!(
        states[0].created_at, 10,
        "a rejected replacement must preserve the original row"
    );
}

#[tokio::test]
async fn key_ring_refuses_to_create_a_legacy_width_binding() {
    let store = cairn_meta::open_in_memory().unwrap();
    let err = store
        .key_ring_apply_config(vec![(7, "deadbeef".to_owned(), true)], 10)
        .await
        .expect_err("new key bindings must always retain all 64 SHA-256 hex characters");
    assert!(matches!(err, MetaError::Conflict));
    assert!(
        store.key_ring_states().await.unwrap().is_empty(),
        "rejecting a short configured hash must not seed a legacy row"
    );
}

#[tokio::test]
async fn vacuum_snapshot_runs_through_store_and_contains_committed_rows() {
    let store = cairn_meta::open_in_memory().unwrap();
    let id = UserId("snapshot-user".to_owned());
    store
        .submit(Mutation::CreateUser(Box::new(UserRecord {
            user: User {
                id: id.clone(),
                display_name: "Snapshot User".to_owned(),
                access_key_id: "snapshot-access".to_owned(),
                sigv4_access_key_id: None,
                role: Role::Member,
                is_active: true,
                quota_bytes: None,
                created_at: Timestamp(1),
                updated_at: Timestamp(1),
            },
            bearer_secret_hash: "hash".to_owned(),
            sigv4_secret_ciphertext: None,
            sigv4_secret_nonce: None,
        })))
        .await
        .unwrap();

    let bucket = bucket("snapshot-bucket");
    store
        .submit(Mutation::CreateBucket(Box::new(bucket.clone())))
        .await
        .unwrap();
    let mut version = row(&bucket.name, "key", VersionId::null(), "etag-2", true);
    version.internal_blake3 =
        Some("6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85".to_owned());
    let fixture = store.begin_fixture().await.unwrap();
    store
        .submit_fixture(&fixture, put(version, Precondition::default()))
        .await
        .unwrap();

    let dir = tempfile::tempdir().unwrap();
    let snapshot = dir.path().join("snapshot.db");
    store.vacuum_into_snapshot(snapshot.clone()).await.unwrap();

    let conn = rusqlite::Connection::open(snapshot).unwrap();
    let count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM users WHERE id=?1",
            rusqlite::params![id.0],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(count, 1);
    let digest: Option<String> = conn
        .query_row(
            "SELECT internal_blake3 FROM object_versions WHERE key='key'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        digest.as_deref(),
        Some("6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85")
    );
}

async fn claim_fixture_cleanup(
    store: &dyn MetadataStore,
    fixture: &PublicationFixture,
    now: Timestamp,
) -> Vec<cairn_types::storage::StorageCleanup> {
    let MutationOutcome::StorageCleanupBatch(batch) = store
        .submit(Mutation::ClaimStorageCleanup {
            generation: fixture.generation().clone(),
            limit: 100,
            now,
            lease_secs: 60,
        })
        .await
        .unwrap()
    else {
        panic!("exact storage cleanup batch")
    };
    batch
}

async fn retire_fixture_cleanup(
    store: &dyn MetadataStore,
    batch: Vec<cairn_types::storage::StorageCleanup>,
    now: Timestamp,
) {
    // These metadata-only fixtures create no physical files. Explicitly model the blob layer's
    // successful absence barrier, then retire only the exact Writer-issued cleanup claims.
    for cleanup in batch {
        assert_eq!(
            store
                .submit(Mutation::Storage {
                    bucket: cleanup.bucket.clone(),
                    operation: cairn_types::storage::StorageMutation::FinishCleanup {
                        cleanup,
                        now
                    }
                })
                .await
                .unwrap(),
            MutationOutcome::StorageUpdated { applied: true }
        );
    }
}

#[tokio::test]
async fn multipart_reservations_bound_quota_cardinality_and_cleanup_debt() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let mut publications = MultipartPublication::new(&fixture);
    let bucket_row = bucket("mpquota");
    let bucket_name = bucket_row.name.clone();
    let principal = bucket_row.owner_id.clone();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket_row)))
        .await
        .unwrap();
    store
        .submit(Mutation::SetBucketQuota {
            bucket: bucket_name.clone(),
            quota_bytes: Some(20),
        })
        .await
        .unwrap();

    let upload_id = UploadId::generate();
    let mut session = MultipartSession {
        upload_id: upload_id.clone(),
        bucket: bucket_name.clone(),
        key: ObjectKey::parse("large").unwrap(),
        content_type: "application/octet-stream".to_owned(),
        content_disposition: None,
        status: MultipartStatus::Active,
        owner_id: principal.clone(),
        initiated_by: principal.clone(),
        intended_acl: None,
        replica_intent: None,
        user_metadata: Vec::new(),
        initial_tags: Vec::new(),
        lock_intent: ExplicitObjectLockIntent::default(),
        sse_requested: false,
        encrypt_parts: false,
        sse_kms_requested: false,
        sse_kms_key_id: None,
        sse_bucket_key_enabled: false,
        created_at: Timestamp(1),
        updated_at: Timestamp(1),
    };
    let limits = MultipartLimits {
        max_active_uploads_per_bucket: 1,
        max_active_uploads_per_principal: 1,
        max_parts_per_upload: 2,
    };
    store
        .submit(Mutation::CreateMultipart {
            session: Box::new(session.clone()),
            limits,
        })
        .await
        .unwrap();
    let mut second = session.clone();
    second.upload_id = UploadId::generate();
    assert!(matches!(
        store
            .submit(Mutation::CreateMultipart {
                session: Box::new(second),
                limits,
            })
            .await,
        Err(MetaError::QuotaExceeded)
    ));

    publications
        .reserve_part(
            &store,
            Mutation::ReserveMultipartPart {
                upload_id: upload_id.clone(),
                part_number: 1,
                attempt_id: "first".to_owned(),
                reserved_bytes: 6,
                max_parts_per_upload: limits.max_parts_per_upload,
                now: Timestamp(2),
            },
        )
        .await
        .unwrap();
    publications
        .record_part(
            &store,
            Mutation::RecordPart {
                upload_id: upload_id.clone(),
                attempt_id: "first".to_owned(),
                part: PartRecord {
                    part_number: 1,
                    size: 6,
                    etag: "first".to_owned(),
                    storage_path: StoragePath::from_string(format!(
                        ".staging/multipart/{upload_id}/00001-first"
                    )),
                    checksum: None,
                    part_dek: None,
                },
            },
        )
        .await
        .unwrap();

    publications
        .reserve_part(
            &store,
            Mutation::ReserveMultipartPart {
                upload_id: upload_id.clone(),
                part_number: 1,
                attempt_id: "replacement".to_owned(),
                reserved_bytes: 7,
                max_parts_per_upload: limits.max_parts_per_upload,
                now: Timestamp(3),
            },
        )
        .await
        .unwrap();
    let cleanup = match publications
        .record_part(
            &store,
            Mutation::RecordPart {
                upload_id: upload_id.clone(),
                attempt_id: "replacement".to_owned(),
                part: PartRecord {
                    part_number: 1,
                    size: 7,
                    etag: "replacement".to_owned(),
                    storage_path: StoragePath::from_string(format!(
                        ".staging/multipart/{upload_id}/00001-replacement"
                    )),
                    checksum: None,
                    part_dek: None,
                },
            },
        )
        .await
        .unwrap()
    {
        MutationOutcome::PartRecorded {
            cleanup: Some(cleanup),
        } => cleanup,
        outcome => panic!("expected replacement cleanup debt, got {outcome:?}"),
    };
    let recorded = store.list_parts(&upload_id, 0, 10).await.unwrap().items;
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].size, 7);
    assert_eq!(recorded[0].etag, "replacement");
    assert_eq!(
        recorded[0].storage_path.as_str(),
        format!(".staging/multipart/{upload_id}/00001-replacement")
    );

    assert!(matches!(
        publications
            .reserve_part(
                &store,
                Mutation::ReserveMultipartPart {
                    upload_id: upload_id.clone(),
                    part_number: 2,
                    attempt_id: "blocked-by-debt".to_owned(),
                    reserved_bytes: 9,
                    max_parts_per_upload: limits.max_parts_per_upload,
                    now: Timestamp(4),
                }
            )
            .await,
        Err(MetaError::QuotaExceeded)
    ));
    store
        .submit(Mutation::ReleaseMultipartCleanup {
            cleanup_id: cleanup.id,
        })
        .await
        .unwrap();
    let batch = claim_fixture_cleanup(&store, &fixture, Timestamp(4)).await;
    assert!(
        batch.iter().any(|item| item.quota_debt_id.is_some()),
        "superseded bytes have exact durable debt"
    );
    retire_fixture_cleanup(&store, batch, Timestamp(4)).await;
    let admitted_reservation = publications
        .reserve_part(
            &store,
            Mutation::ReserveMultipartPart {
                upload_id: upload_id.clone(),
                part_number: 2,
                attempt_id: "fits-after-cleanup".to_owned(),
                reserved_bytes: 9,
                max_parts_per_upload: limits.max_parts_per_upload,
                now: Timestamp(5),
            },
        )
        .await
        .unwrap();
    let MutationOutcome::StorageAdmission(cairn_types::storage::StorageAdmission::Granted(
        reservation_plan,
    )) = admitted_reservation
    else {
        panic!("admitted reservation")
    };
    let (mut io, lease) = cairn_types::storage::io::StorageIoWatch::new(
        reservation_plan.attempt.clone(),
        reservation_plan.generation.clone(),
        std::sync::Arc::new(()),
    );
    assert!(matches!(
        publications
            .reserve_part(
                &store,
                Mutation::ReserveMultipartPart {
                    upload_id: upload_id.clone(),
                    part_number: 3,
                    attempt_id: "too-many-parts".to_owned(),
                    reserved_bytes: 0,
                    max_parts_per_upload: limits.max_parts_per_upload,
                    now: Timestamp(6),
                }
            )
            .await,
        Err(MetaError::QuotaExceeded)
    ));
    assert_eq!(
        store
            .enumerate_stale_multipart_reservations(Timestamp(6), 10)
            .await
            .unwrap()
            .len(),
        0,
        "legacy sweeps cannot reclaim journal-owned reservations merely because they are old"
    );
    assert!(
        claim_fixture_cleanup(&store, &fixture, Timestamp(6))
            .await
            .is_empty()
    );

    assert_eq!(
        store
            .submit(Mutation::AbortMultipart(upload_id.clone()))
            .await
            .unwrap(),
        MutationOutcome::MultipartTerminal(MultipartTerminalOutcome::Aborted)
    );
    assert!(
        store.list_multipart_cleanups(10).await.unwrap().is_empty(),
        "journal debt is excluded from legacy cleanup"
    );
    let mut terminal_cleanup = claim_fixture_cleanup(&store, &fixture, Timestamp(7)).await;
    assert!(
        !terminal_cleanup
            .iter()
            .any(|item| &item.path == reservation_plan.final_path().unwrap()),
        "abort cannot expose a still-owned reservation to physical reclamation"
    );
    drop(lease);
    store
        .submit(Mutation::Storage {
            bucket: bucket_name.clone(),
            operation: cairn_types::storage::StorageMutation::Resolve {
                quiescence: io.quiescent().await,
            },
        })
        .await
        .unwrap();
    terminal_cleanup.extend(claim_fixture_cleanup(&store, &fixture, Timestamp(7)).await);
    assert_eq!(
        terminal_cleanup
            .iter()
            .filter_map(|item| item.quota_debt_id.as_ref())
            .collect::<std::collections::HashSet<_>>()
            .len(),
        2,
        "aliases share debt: terminal cleanup retains the seven-byte part and nine-byte reservation"
    );

    let next_upload = UploadId::generate();
    session.upload_id = next_upload.clone();
    session.created_at = Timestamp(7);
    session.updated_at = Timestamp(7);
    store
        .submit(Mutation::CreateMultipart {
            session: Box::new(session),
            limits,
        })
        .await
        .unwrap();
    assert!(matches!(
        publications
            .reserve_part(
                &store,
                Mutation::ReserveMultipartPart {
                    upload_id: next_upload.clone(),
                    part_number: 1,
                    attempt_id: "blocked-by-terminal-debt".to_owned(),
                    reserved_bytes: 20,
                    max_parts_per_upload: limits.max_parts_per_upload,
                    now: Timestamp(8),
                }
            )
            .await,
        Err(MetaError::QuotaExceeded)
    ));
    store
        .submit(Mutation::ReleaseMultipartUploadCleanups { upload_id })
        .await
        .unwrap();
    retire_fixture_cleanup(&store, terminal_cleanup, Timestamp(8)).await;
    publications
        .reserve_part(
            &store,
            Mutation::ReserveMultipartPart {
                upload_id: next_upload,
                part_number: 1,
                attempt_id: "fits-after-terminal-cleanup".to_owned(),
                reserved_bytes: 20,
                max_parts_per_upload: limits.max_parts_per_upload,
                now: Timestamp(9),
            },
        )
        .await
        .unwrap();
}

fn day_retention(mode: ObjectLockMode, days: u32) -> DefaultRetention {
    DefaultRetention {
        mode,
        period: RetentionPeriod::Days(days),
    }
}

#[tokio::test]
async fn object_lock_concurrent_mutations_have_safe_writer_serialization() {
    let store: std::sync::Arc<dyn MetadataStore> =
        std::sync::Arc::new(cairn_meta::open_in_memory().unwrap());
    object_lock_races::assert_writer_lock_races(store, "sqlite-lock-races").await;
}

#[tokio::test]
async fn object_lock_writer_atomically_installs_side_state_and_enforces_compliance() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let bucket = bucket("worm-bucket");
    let bucket_name = bucket.name.clone();
    store
        .submit(Mutation::CreateObjectLockBucket(Box::new(bucket)))
        .await
        .unwrap();
    store
        .submit(Mutation::UpdateObjectLockConfiguration {
            bucket: bucket_name.clone(),
            default_retention: Some(day_retention(ObjectLockMode::Compliance, 1)),
        })
        .await
        .unwrap();

    assert!(matches!(
        store
            .submit(Mutation::SetVersioning {
                bucket: bucket_name.clone(),
                state: VersioningState::Suspended,
            })
            .await,
        Err(MetaError::InvalidBucketState)
    ));
    assert!(matches!(
        store
            .submit(Mutation::SetBucketConfig {
                bucket: bucket_name.clone(),
                aspect: ConfigAspect::ObjectLock,
                doc: None,
            })
            .await,
        Err(MetaError::InvalidBucketState)
    ));

    let key = ObjectKey::parse("archive.tar").unwrap();
    let version = VersionId::from_string("locked-v1".to_owned());
    let mut object = row(
        &bucket_name,
        key.as_str(),
        version.clone(),
        "old-etag",
        true,
    );
    object.created_at = Timestamp(1_000);
    object.updated_at = Timestamp(1_000);
    store
        .submit_fixture(
            &fixture,
            Mutation::PutObjectVersion {
                row: Box::new(object),
                precondition: Precondition::default(),
                initial_state: InitialObjectState {
                    tags: vec![("class".to_owned(), "archive".to_owned())],
                    lock_intent: ExplicitObjectLockIntent {
                        retention: None,
                        legal_hold: Some(true),
                    },
                },
                replication: Vec::new(),
            },
        )
        .await
        .unwrap();

    assert_eq!(
        store
            .get_object_tags(&bucket_name, &key, &version)
            .await
            .unwrap(),
        vec![("class".to_owned(), "archive".to_owned())]
    );
    let lock = store
        .get_object_lock(&bucket_name, &key, &version)
        .await
        .unwrap();
    assert_eq!(
        lock,
        ObjectLockState {
            retention: Some(ObjectRetention {
                mode: ObjectLockMode::Compliance,
                retain_until: Timestamp(86_401_000),
            }),
            legal_hold: true,
        }
    );

    assert_eq!(
        store
            .submit(Mutation::DeleteVersion {
                bucket: bucket_name.clone(),
                key: key.clone(),
                version_id: version.clone(),
                expected_row_id: None,
                expected_updated_at: None,
                require_sole_key_version: false,
                now: Timestamp(2_000),
                bypass: GovernanceBypass::Authorized,
            })
            .await
            .unwrap(),
        MutationOutcome::DeleteProtected,
        "governance bypass must never defeat COMPLIANCE or a legal hold"
    );
    assert!(matches!(
        store
            .submit(Mutation::SetObjectRetention {
                bucket: bucket_name.clone(),
                key: key.clone(),
                version_id: version.clone(),
                retention: Some(ObjectRetention {
                    mode: ObjectLockMode::Compliance,
                    retain_until: Timestamp(10_000),
                }),
                now: Timestamp(2_000),
                bypass: GovernanceBypass::Authorized,
            })
            .await,
        Err(MetaError::ObjectProtected)
    ));

    store
        .submit(Mutation::SetObjectLegalHold {
            bucket: bucket_name.clone(),
            key: key.clone(),
            version_id: version.clone(),
            on: false,
        })
        .await
        .unwrap();
    let deleted = store
        .submit(Mutation::DeleteVersion {
            bucket: bucket_name.clone(),
            key: key.clone(),
            version_id: version.clone(),
            expected_row_id: None,
            expected_updated_at: None,
            require_sole_key_version: false,
            now: Timestamp(86_401_001),
            bypass: GovernanceBypass::Denied,
        })
        .await
        .unwrap();
    assert!(matches!(deleted, MutationOutcome::Deleted { .. }));
    assert_eq!(
        store
            .get_object_lock(&bucket_name, &key, &version)
            .await
            .unwrap(),
        ObjectLockState::default()
    );
}

#[tokio::test]
async fn object_lock_blocks_null_replacement_and_rolls_back_atomic_put_failure() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let bucket = bucket("sentinel-worm");
    let bucket_name = bucket.name.clone();
    store
        .submit(Mutation::CreateObjectLockBucket(Box::new(bucket)))
        .await
        .unwrap();

    let key = ObjectKey::parse("null-object").unwrap();
    let version = VersionId::null();
    let mut first = row(
        &bucket_name,
        key.as_str(),
        version.clone(),
        "protected",
        true,
    );
    first.created_at = Timestamp(10);
    store
        .submit_fixture(
            &fixture,
            Mutation::PutObjectVersion {
                row: Box::new(first),
                precondition: Precondition::default(),
                initial_state: InitialObjectState {
                    tags: vec![("generation".to_owned(), "first".to_owned())],
                    lock_intent: ExplicitObjectLockIntent {
                        retention: Some(ObjectRetention {
                            mode: ObjectLockMode::Governance,
                            retain_until: Timestamp(1_000),
                        }),
                        legal_hold: None,
                    },
                },
                replication: Vec::new(),
            },
        )
        .await
        .unwrap();

    let mut replacement = row(
        &bucket_name,
        key.as_str(),
        version.clone(),
        "replacement",
        true,
    );
    replacement.created_at = Timestamp(20);
    assert!(matches!(
        store
            .submit_fixture(
                &fixture,
                Mutation::PutObjectVersion {
                    row: Box::new(replacement),
                    precondition: Precondition::default(),
                    initial_state: InitialObjectState::default(),
                    replication: Vec::new(),
                }
            )
            .await,
        Err(MetaError::ObjectProtected)
    ));
    assert_eq!(
        store
            .current_version(&bucket_name, &key)
            .await
            .unwrap()
            .unwrap()
            .etag
            .as_str(),
        "protected"
    );
    assert_eq!(
        store
            .get_object_tags(&bucket_name, &key, &version)
            .await
            .unwrap(),
        vec![("generation".to_owned(), "first".to_owned())]
    );
    assert_eq!(
        store
            .submit(Mutation::CreateDeleteMarker {
                bucket: bucket_name.clone(),
                key: key.clone(),
                version_id: version.clone(),
                owner_id: UserId::generate(),
                now: Timestamp(20),
                bypass: GovernanceBypass::Denied,
                expected_current: None,
                replication: Vec::new(),
            })
            .await
            .unwrap(),
        MutationOutcome::DeleteProtected
    );

    let failed_key = ObjectKey::parse("atomic-failure").unwrap();
    let failed_version = VersionId::from_string("failed-v1".to_owned());
    let mut failed = row(
        &bucket_name,
        failed_key.as_str(),
        failed_version.clone(),
        "never-visible",
        true,
    );
    failed.created_at = Timestamp(30);
    let outbox = outbox_entry(
        &bucket_name,
        failed_key.as_str(),
        failed_version.clone(),
        "atomic-failure-outbox",
    );
    assert!(matches!(
        store
            .submit_fixture(
                &fixture,
                Mutation::PutObjectVersion {
                    row: Box::new(failed),
                    precondition: Precondition::default(),
                    initial_state: InitialObjectState {
                        tags: vec![
                            ("duplicate".to_owned(), "one".to_owned()),
                            ("duplicate".to_owned(), "two".to_owned()),
                        ],
                        lock_intent: ExplicitObjectLockIntent {
                            retention: Some(ObjectRetention {
                                mode: ObjectLockMode::Compliance,
                                retain_until: Timestamp(2_000),
                            }),
                            legal_hold: Some(true),
                        },
                    },
                    replication: vec![outbox],
                }
            )
            .await,
        Err(MetaError::Conflict)
    ));
    assert!(
        store
            .get_version(&bucket_name, &failed_key, &failed_version)
            .await
            .unwrap()
            .is_none(),
        "tag failure must roll the object version back"
    );
    assert!(
        store
            .get_object_tags(&bucket_name, &failed_key, &failed_version)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store
            .get_object_lock(&bucket_name, &failed_key, &failed_version)
            .await
            .unwrap(),
        ObjectLockState::default()
    );
    assert!(
        store
            .claim_replication_batch(10, Timestamp(1_000))
            .await
            .unwrap()
            .is_empty(),
        "tag failure must roll the replication outbox back"
    );
}

#[tokio::test]
async fn compare_and_set_bucket_config_rejects_stale_writes_and_applies_current_ones() {
    let store = cairn_meta::open_in_memory().unwrap();
    let bucket = BucketName::parse("cas-config").unwrap();
    let aspect = ConfigAspect::ReplicationTargets;
    // Create from unset only when the caller saw it unset.
    assert_eq!(
        store
            .submit(Mutation::CompareAndSetBucketConfig {
                bucket: bucket.clone(),
                aspect,
                expected: Some(ConfigDoc("not-unset".to_owned())),
                doc: Some(ConfigDoc("clobber".to_owned())),
            })
            .await
            .unwrap(),
        MutationOutcome::BucketConfigCompareAndSet { applied: false }
    );
    assert_eq!(
        store.get_bucket_config(&bucket, aspect).await.unwrap(),
        None
    );
    assert_eq!(
        store
            .submit(Mutation::CompareAndSetBucketConfig {
                bucket: bucket.clone(),
                aspect,
                expected: None,
                doc: Some(ConfigDoc("v1".to_owned())),
            })
            .await
            .unwrap(),
        MutationOutcome::BucketConfigCompareAndSet { applied: true }
    );
    // A stale expected snapshot must not overwrite a concurrent editor's value.
    assert_eq!(
        store
            .submit(Mutation::CompareAndSetBucketConfig {
                bucket: bucket.clone(),
                aspect,
                expected: Some(ConfigDoc("stale".to_owned())),
                doc: Some(ConfigDoc("v2".to_owned())),
            })
            .await
            .unwrap(),
        MutationOutcome::BucketConfigCompareAndSet { applied: false }
    );
    assert_eq!(
        store.get_bucket_config(&bucket, aspect).await.unwrap(),
        Some(ConfigDoc("v1".to_owned()))
    );
    assert_eq!(
        store
            .submit(Mutation::CompareAndSetBucketConfig {
                bucket: bucket.clone(),
                aspect,
                expected: Some(ConfigDoc("v1".to_owned())),
                doc: Some(ConfigDoc("v2".to_owned())),
            })
            .await
            .unwrap(),
        MutationOutcome::BucketConfigCompareAndSet { applied: true }
    );
    assert_eq!(
        store.get_bucket_config(&bucket, aspect).await.unwrap(),
        Some(ConfigDoc("v2".to_owned()))
    );
    // Clearing has the same compare-and-set contract.
    assert_eq!(
        store
            .submit(Mutation::CompareAndSetBucketConfig {
                bucket: bucket.clone(),
                aspect,
                expected: Some(ConfigDoc("v1".to_owned())),
                doc: None,
            })
            .await
            .unwrap(),
        MutationOutcome::BucketConfigCompareAndSet { applied: false }
    );
    assert_eq!(
        store
            .submit(Mutation::CompareAndSetBucketConfig {
                bucket: bucket.clone(),
                aspect,
                expected: Some(ConfigDoc("v2".to_owned())),
                doc: None,
            })
            .await
            .unwrap(),
        MutationOutcome::BucketConfigCompareAndSet { applied: true }
    );
    assert_eq!(
        store.get_bucket_config(&bucket, aspect).await.unwrap(),
        None
    );
}

#[tokio::test]
async fn claim_replication_batch_merges_priority_order_across_pending_and_expired_claims() {
    let store = cairn_meta::open_in_memory().unwrap();
    let claim_bucket = BucketName::parse("claim-order").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("claim-order"))))
        .await
        .unwrap();
    let entry = |id: &str, priority: i64, next_attempt_at: i64| OutboxEntry {
        claim_token: None,
        id: id.to_owned(),
        bucket: claim_bucket.clone(),
        key: ObjectKey::parse(id).unwrap(),
        version_id: VersionId::from_string(format!("v-{id}")),
        operation: ReplicationOp::ObjectCreate,
        rule_id: "rule".to_owned(),
        target_arn: None,
        attempts: 0,
        next_attempt_at: Timestamp(next_attempt_at),
        status: ReplicationStatus::Pending,
        last_error: None,
        priority,
        lease_until: None,
        enqueued_at: Timestamp(0),
    };
    // High-priority entry claimed at now=0 gets a 300s lease; the others stay pending.
    store
        .submit(Mutation::EnqueueReplication(Box::new(entry(
            "high", 100, 0,
        ))))
        .await
        .unwrap();
    let claimed = store
        .claim_replication_batch(1, Timestamp(0))
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, "high");
    store
        .submit(Mutation::EnqueueReplication(Box::new(entry("mid", 5, 10))))
        .await
        .unwrap();
    store
        .submit(Mutation::EnqueueReplication(Box::new(entry("low", 1, 5))))
        .await
        .unwrap();

    // At now=400s the previously claimed entry's lease is expired and due again; the two status
    // branches are merged in priority DESC / next_attempt_at ASC order and limited to 2.
    let claimed = store
        .claim_replication_batch(2, Timestamp(400_000))
        .await
        .unwrap();
    let ids: Vec<&str> = claimed.iter().map(|e| e.id.as_str()).collect();
    assert_eq!(ids, vec!["high", "mid"]);
    // `low` remains pending/unclaimed.
    let remaining = store
        .claim_replication_batch(10, Timestamp(400_000))
        .await
        .unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].id, "low");
}

#[tokio::test]
async fn multipart_completion_resolves_current_default_and_commits_tags_and_lock() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let mut publications = MultipartPublication::new(&fixture);
    let bucket = bucket("multipart-worm");
    let bucket_name = bucket.name.clone();
    store
        .submit(Mutation::CreateObjectLockBucket(Box::new(bucket)))
        .await
        .unwrap();
    store
        .submit(Mutation::UpdateObjectLockConfiguration {
            bucket: bucket_name.clone(),
            default_retention: Some(day_retention(ObjectLockMode::Governance, 2)),
        })
        .await
        .unwrap();

    let upload_id = UploadId::generate();
    let key = ObjectKey::parse("assembled").unwrap();
    store
        .submit(Mutation::CreateMultipart {
            session: Box::new(MultipartSession {
                upload_id: upload_id.clone(),
                bucket: bucket_name.clone(),
                key: key.clone(),
                content_type: "application/octet-stream".to_owned(),
                content_disposition: None,
                status: MultipartStatus::Active,
                owner_id: UserId("owner".to_owned()),
                initiated_by: UserId("owner".to_owned()),
                intended_acl: None,
                replica_intent: None,
                user_metadata: Vec::new(),
                initial_tags: vec![("source".to_owned(), "multipart".to_owned())],
                lock_intent: ExplicitObjectLockIntent {
                    retention: None,
                    legal_hold: Some(true),
                },
                sse_requested: false,
                encrypt_parts: false,
                sse_kms_requested: false,
                sse_kms_key_id: None,
                sse_bucket_key_enabled: false,
                created_at: Timestamp(10),
                updated_at: Timestamp(10),
            }),
            limits: MultipartLimits::default(),
        })
        .await
        .unwrap();
    let version = VersionId::from_string("assembled-v1".to_owned());
    let mut object = row(
        &bucket_name,
        key.as_str(),
        version.clone(),
        "multipart",
        true,
    );
    object.created_at = Timestamp(100);
    object.updated_at = Timestamp(100);
    let claim_token = MultipartClaimToken::generate();
    assert!(matches!(
        publications
            .claim(
                &store,
                Mutation::ClaimMultipart {
                    upload_id: upload_id.clone(),
                    claim_token: claim_token.clone(),
                },
                &object
            )
            .await
            .unwrap(),
        MutationOutcome::StorageMultipartClaim {
            claim: ClaimOutcome::Claimed(_),
            ..
        }
    ));

    assert!(matches!(
        publications
            .complete(
                &store,
                Mutation::CompleteMultipart {
                    upload_id: upload_id.clone(),
                    claim_token,
                    row: Box::new(object),
                    precondition: Precondition::default(),
                    replication: Vec::new(),
                }
            )
            .await
            .unwrap(),
        MutationOutcome::MultipartTerminal(MultipartTerminalOutcome::Completed { .. })
    ));

    assert_eq!(
        store
            .get_object_tags(&bucket_name, &key, &version)
            .await
            .unwrap(),
        vec![("source".to_owned(), "multipart".to_owned())]
    );
    assert_eq!(
        store
            .get_object_lock(&bucket_name, &key, &version)
            .await
            .unwrap(),
        ObjectLockState {
            retention: Some(ObjectRetention {
                mode: ObjectLockMode::Governance,
                retain_until: Timestamp(172_800_100),
            }),
            legal_hold: true,
        }
    );
    assert!(store.get_multipart(&upload_id).await.unwrap().is_none());
}

#[tokio::test]
async fn governance_bypass_and_late_outbox_failure_are_writer_atomic() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let bucket = bucket("governance-worm");
    let bucket_name = bucket.name.clone();
    store
        .submit(Mutation::CreateObjectLockBucket(Box::new(bucket)))
        .await
        .unwrap();

    let protected_key = ObjectKey::parse("protected").unwrap();
    let protected_version = VersionId::from_string("governance-v1".to_owned());
    let mut protected = row(
        &bucket_name,
        protected_key.as_str(),
        protected_version.clone(),
        "governance",
        true,
    );
    protected.created_at = Timestamp(10);
    store
        .submit_fixture(
            &fixture,
            Mutation::PutObjectVersion {
                row: Box::new(protected),
                precondition: Precondition::default(),
                initial_state: InitialObjectState {
                    tags: Vec::new(),
                    lock_intent: ExplicitObjectLockIntent {
                        retention: Some(ObjectRetention {
                            mode: ObjectLockMode::Governance,
                            retain_until: Timestamp(1_000),
                        }),
                        legal_hold: None,
                    },
                },
                replication: Vec::new(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .submit(Mutation::DeleteVersion {
                bucket: bucket_name.clone(),
                key: protected_key.clone(),
                version_id: protected_version.clone(),
                expected_row_id: None,
                expected_updated_at: None,
                require_sole_key_version: false,
                now: Timestamp(100),
                bypass: GovernanceBypass::Denied,
            })
            .await
            .unwrap(),
        MutationOutcome::DeleteProtected
    );
    assert!(matches!(
        store
            .submit(Mutation::DeleteVersion {
                bucket: bucket_name.clone(),
                key: protected_key,
                version_id: protected_version,
                expected_row_id: None,
                expected_updated_at: None,
                require_sole_key_version: false,
                now: Timestamp(100),
                bypass: GovernanceBypass::Authorized,
            })
            .await
            .unwrap(),
        MutationOutcome::Deleted { .. }
    ));

    let seed_key = ObjectKey::parse("seed").unwrap();
    let seed_version = VersionId::from_string("seed-v1".to_owned());
    let duplicate_id = "late-outbox-conflict";
    store
        .submit_fixture(
            &fixture,
            Mutation::PutObjectVersion {
                row: Box::new(row(
                    &bucket_name,
                    seed_key.as_str(),
                    seed_version.clone(),
                    "seed",
                    true,
                )),
                precondition: Precondition::default(),
                initial_state: InitialObjectState::default(),
                replication: vec![outbox_entry(
                    &bucket_name,
                    seed_key.as_str(),
                    seed_version,
                    duplicate_id,
                )],
            },
        )
        .await
        .unwrap();

    let failed_key = ObjectKey::parse("late-failure").unwrap();
    let failed_version = VersionId::from_string("late-v1".to_owned());
    let mut failed = row(
        &bucket_name,
        failed_key.as_str(),
        failed_version.clone(),
        "late",
        true,
    );
    failed.created_at = Timestamp(20);
    assert!(matches!(
        store
            .submit_fixture(
                &fixture,
                Mutation::PutObjectVersion {
                    row: Box::new(failed),
                    precondition: Precondition::default(),
                    initial_state: InitialObjectState {
                        tags: vec![("atomic".to_owned(), "yes".to_owned())],
                        lock_intent: ExplicitObjectLockIntent {
                            retention: Some(ObjectRetention {
                                mode: ObjectLockMode::Compliance,
                                retain_until: Timestamp(2_000),
                            }),
                            legal_hold: Some(true),
                        },
                    },
                    replication: vec![outbox_entry(
                        &bucket_name,
                        failed_key.as_str(),
                        failed_version.clone(),
                        duplicate_id,
                    )],
                }
            )
            .await,
        Err(MetaError::Conflict)
    ));
    assert!(
        store
            .get_version(&bucket_name, &failed_key, &failed_version)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .get_object_tags(&bucket_name, &failed_key, &failed_version)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store
            .get_object_lock(&bucket_name, &failed_key, &failed_version)
            .await
            .unwrap(),
        ObjectLockState::default()
    );
    let claimed = store
        .claim_replication_batch(10, Timestamp(1))
        .await
        .unwrap();
    assert_eq!(
        claimed
            .into_iter()
            .map(|entry| entry.id)
            .collect::<Vec<_>>(),
        vec![duplicate_id.to_owned()],
        "only the seed outbox row may survive the failed late enqueue"
    );
}

#[tokio::test]
async fn multipart_explicit_lock_survives_late_failure_and_retry() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let mut publications = MultipartPublication::new(&fixture);
    let bucket = bucket("multipart-retry-worm");
    let bucket_name = bucket.name.clone();
    store
        .submit(Mutation::CreateObjectLockBucket(Box::new(bucket)))
        .await
        .unwrap();

    let seed_key = ObjectKey::parse("seed").unwrap();
    let seed_version = VersionId::from_string("seed-v1".to_owned());
    let duplicate_id = "multipart-late-conflict";
    store
        .submit_fixture(
            &fixture,
            Mutation::PutObjectVersion {
                row: Box::new(row(
                    &bucket_name,
                    seed_key.as_str(),
                    seed_version.clone(),
                    "seed",
                    true,
                )),
                precondition: Precondition::default(),
                initial_state: InitialObjectState::default(),
                replication: vec![outbox_entry(
                    &bucket_name,
                    seed_key.as_str(),
                    seed_version,
                    duplicate_id,
                )],
            },
        )
        .await
        .unwrap();

    let upload_id = UploadId::generate();
    let key = ObjectKey::parse("assembled").unwrap();
    let explicit = ObjectRetention {
        mode: ObjectLockMode::Governance,
        retain_until: Timestamp(5_000),
    };
    store
        .submit(Mutation::CreateMultipart {
            session: Box::new(MultipartSession {
                upload_id: upload_id.clone(),
                bucket: bucket_name.clone(),
                key: key.clone(),
                content_type: "application/octet-stream".to_owned(),
                content_disposition: None,
                status: MultipartStatus::Active,
                owner_id: UserId("owner".to_owned()),
                initiated_by: UserId("owner".to_owned()),
                intended_acl: None,
                replica_intent: None,
                user_metadata: Vec::new(),
                initial_tags: vec![("retry".to_owned(), "preserved".to_owned())],
                lock_intent: ExplicitObjectLockIntent {
                    retention: Some(explicit),
                    legal_hold: Some(false),
                },
                sse_requested: false,
                encrypt_parts: false,
                sse_kms_requested: false,
                sse_kms_key_id: None,
                sse_bucket_key_enabled: false,
                created_at: Timestamp(100),
                updated_at: Timestamp(100),
            }),
            limits: MultipartLimits::default(),
        })
        .await
        .unwrap();
    store
        .submit(Mutation::UpdateObjectLockConfiguration {
            bucket: bucket_name.clone(),
            default_retention: Some(day_retention(ObjectLockMode::Compliance, 1)),
        })
        .await
        .unwrap();
    let version = VersionId::from_string("retry-v1".to_owned());
    let mut object = row(
        &bucket_name,
        key.as_str(),
        version.clone(),
        "multipart",
        true,
    );
    object.created_at = Timestamp(200);
    object.updated_at = Timestamp(200);
    let failed_claim_token = MultipartClaimToken::generate();
    publications
        .claim(
            &store,
            Mutation::ClaimMultipart {
                upload_id: upload_id.clone(),
                claim_token: failed_claim_token.clone(),
            },
            &object,
        )
        .await
        .unwrap();

    assert!(matches!(
        publications
            .complete(
                &store,
                Mutation::CompleteMultipart {
                    upload_id: upload_id.clone(),
                    claim_token: failed_claim_token.clone(),
                    row: Box::new(object.clone()),
                    precondition: Precondition::default(),
                    replication: vec![outbox_entry(
                        &bucket_name,
                        key.as_str(),
                        version.clone(),
                        duplicate_id,
                    )],
                }
            )
            .await,
        Err(MetaError::Conflict)
    ));
    assert!(
        store
            .get_version(&bucket_name, &key, &version)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store
            .get_multipart(&upload_id)
            .await
            .unwrap()
            .unwrap()
            .status,
        MultipartStatus::Completing,
        "late completion failure must preserve the claimed session for release/retry"
    );

    store
        .submit(Mutation::ReleaseMultipartClaim {
            upload_id: upload_id.clone(),
            claim_token: failed_claim_token,
        })
        .await
        .unwrap();
    object.id = uuid::Uuid::new_v4().simple().to_string();
    object.storage_path = Some(StoragePath::generate(&bucket_name));
    let retry_claim_token = MultipartClaimToken::generate();
    publications
        .claim(
            &store,
            Mutation::ClaimMultipart {
                upload_id: upload_id.clone(),
                claim_token: retry_claim_token.clone(),
            },
            &object,
        )
        .await
        .unwrap();
    publications
        .complete(
            &store,
            Mutation::CompleteMultipart {
                upload_id,
                claim_token: retry_claim_token,
                row: Box::new(object),
                precondition: Precondition::default(),
                replication: Vec::new(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .get_object_tags(&bucket_name, &key, &version)
            .await
            .unwrap(),
        vec![("retry".to_owned(), "preserved".to_owned())]
    );
    assert_eq!(
        store
            .get_object_lock(&bucket_name, &key, &version)
            .await
            .unwrap(),
        ObjectLockState {
            retention: Some(explicit),
            legal_hold: false,
        },
        "pinned explicit retention must win over the new completion-time default"
    );
}

#[tokio::test]
async fn replication_attempts_are_fenced() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("claims").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("claims"))))
        .await
        .unwrap();
    let object = row(&b, "key", VersionId::generate(), "e", true);
    store
        .submit_fixture(
            &fixture,
            Mutation::PutObjectVersion {
                row: Box::new(object.clone()),
                precondition: Precondition::default(),
                initial_state: InitialObjectState::default(),
                replication: vec![],
            },
        )
        .await
        .unwrap();
    cairn_types::testing::assert_replication_claim_fencing(&store, &object).await;
    cairn_types::testing::assert_replication_upload_journal(&store, &object.bucket).await;
}

#[path = "common/multipart_replica.rs"]
mod multipart_replica;

#[tokio::test]
async fn multipart_replica_intent_survives_claim_recovery() {
    let store = cairn_meta::open_in_memory().unwrap();
    multipart_replica::preserves_replica_intent(&store).await;
    multipart_replica::preserves_replica_intent(&cairn_types::testing::InMemoryMetadataStore::new()).await;
}

#[tokio::test]
async fn internal_integrity_digests_round_trip_through_writer() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("digest-bucket").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(Bucket {
            name: b.clone(),
            owner_id: UserId("owner".into()),
            created_at: Timestamp(1),
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
            versioning: VersioningState::Enabled,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            region: "us-east-1".into(),
            compression: None,
        })))
        .await
        .unwrap();
    for (blake3, sha256) in [
        (None, None),
        (
            Some("6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85".to_owned()),
            None,
        ),
        (
            None,
            Some("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad".to_owned()),
        ),
    ] {
        let mut version = row(&b, "key", VersionId::null(), "etag-2", true);
        version.internal_blake3 = blake3.clone();
        version.internal_sha256 = sha256.clone();
        store
            .submit_fixture(&fixture, put(version, Precondition::default()))
            .await
            .unwrap();
        let got = store
            .current_version(&b, &ObjectKey::parse("key").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got.internal_blake3, blake3);
        assert_eq!(got.internal_sha256, sha256);
        assert!(got.checksums.is_empty());
    }
}

#[tokio::test]
async fn object_ttl_and_object_lock_are_mutually_exclusive() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let bucket = bucket("ttl-lock-bucket");
    let bucket_name = bucket.name.clone();
    store
        .submit(Mutation::CreateObjectLockBucket(Box::new(bucket)))
        .await
        .unwrap();
    let key = ObjectKey::parse("ttl.bin").unwrap();
    let version = VersionId::from_string("ttl-v1".to_owned());
    let mut ttl_row = row(&bucket_name, "ttl.bin", version.clone(), "etag", false);
    ttl_row.expire_at = Some(Timestamp(10_000));

    // Explicit protection on the same put is rejected.
    assert!(matches!(
        store
            .submit_fixture(
                &fixture,
                Mutation::PutObjectVersion {
                    row: Box::new(ttl_row.clone()),
                    precondition: Precondition::default(),
                    initial_state: InitialObjectState {
                        tags: Vec::new(),
                        lock_intent: ExplicitObjectLockIntent {
                            retention: None,
                            legal_hold: Some(true),
                        },
                    },
                    replication: Vec::new(),
                },
            )
            .await,
        Err(MetaError::ObjectTtlConflict)
    ));

    // Without lock protection the TTL row is accepted.
    store
        .submit_fixture(
            &fixture,
            Mutation::PutObjectVersion {
                row: Box::new(ttl_row),
                precondition: Precondition::default(),
                initial_state: InitialObjectState::default(),
                replication: Vec::new(),
            },
        )
        .await
        .unwrap();

    // Locking an existing TTL version in either direction is rejected.
    assert!(matches!(
        store
            .submit(Mutation::SetObjectRetention {
                bucket: bucket_name.clone(),
                key: key.clone(),
                version_id: version.clone(),
                retention: Some(ObjectRetention {
                    mode: ObjectLockMode::Governance,
                    retain_until: Timestamp(20_000),
                }),
                now: Timestamp(1_000),
                bypass: GovernanceBypass::Denied,
            })
            .await,
        Err(MetaError::ObjectTtlConflict)
    ));
    assert!(matches!(
        store
            .submit(Mutation::SetObjectLegalHold {
                bucket: bucket_name.clone(),
                key,
                version_id: version,
                on: true,
            })
            .await,
        Err(MetaError::ObjectTtlConflict)
    ));

    // A bucket default retention protects a new TTL row just like explicit intent.
    store
        .submit(Mutation::UpdateObjectLockConfiguration {
            bucket: bucket_name.clone(),
            default_retention: Some(day_retention(ObjectLockMode::Compliance, 1)),
        })
        .await
        .unwrap();
    let mut second = row(
        &bucket_name,
        "ttl-2.bin",
        VersionId::from_string("ttl-v2".to_owned()),
        "etag-2",
        false,
    );
    second.expire_at = Some(Timestamp(10_000));
    assert!(matches!(
        store
            .submit_fixture(
                &fixture,
                Mutation::PutObjectVersion {
                    row: Box::new(second),
                    precondition: Precondition::default(),
                    initial_state: InitialObjectState::default(),
                    replication: Vec::new(),
                },
            )
            .await,
        Err(MetaError::ObjectTtlConflict)
    ));
}

#[tokio::test]
async fn listing_visible_at_omits_expired_versions() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let bucket = bucket("list-ttl");
    let bucket_name = bucket.name.clone();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket)))
        .await
        .unwrap();
    let mut object = row(
        &bucket_name,
        "short.txt",
        VersionId::from_string("v1".to_owned()),
        "etag",
        false,
    );
    object.expire_at = Some(Timestamp(1_000));
    store
        .submit_fixture(
            &fixture,
            Mutation::PutObjectVersion {
                row: Box::new(object),
                precondition: Precondition::default(),
                initial_state: InitialObjectState::default(),
                replication: Vec::new(),
            },
        )
        .await
        .unwrap();

    let visible = store
        .list_current(
            &bucket_name,
            &ListQuery {
                limit: 10,
                visible_at: Some(Timestamp(500)),
                ..ListQuery::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(visible.items.len(), 1);
    let hidden = store
        .list_current(
            &bucket_name,
            &ListQuery {
                limit: 10,
                visible_at: Some(Timestamp(1_000)),
                ..ListQuery::default()
            },
        )
        .await
        .unwrap();
    assert!(hidden.items.is_empty());
}

fn delete_audit_entry(id: &str, action: &str, bucket: &str, key: &str) -> ActivityEntry {
    ActivityEntry {
        id: id.to_owned(),
        action: action.to_owned(),
        bucket: Some(bucket.to_owned()),
        key: Some(key.to_owned()),
        size: None,
        etag: None,
        actor: Some("auditor".to_owned()),
        at: Timestamp(7),
    }
}

#[tokio::test]
async fn delete_with_activity_commits_the_audit_row_with_the_delete() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("audit-delete").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("audit-delete"))))
        .await
        .unwrap();
    let k = ObjectKey::parse("doc").unwrap();
    let v = VersionId::from_string("v1".into());
    store
        .submit_fixture(
            &fixture,
            put(
                row(&b, "doc", v.clone(), "e", false),
                Precondition::default(),
            ),
        )
        .await
        .unwrap();

    let entry = delete_audit_entry("audit-delete-1", "DeleteObject", "audit-delete", "doc");
    let outcome = store
        .submit(Mutation::DeleteWithActivity {
            operation: Box::new(Mutation::DeleteVersion {
                bucket: b.clone(),
                key: k.clone(),
                version_id: v,
                expected_row_id: None,
                expected_updated_at: None,
                require_sole_key_version: false,
                now: Timestamp(7),
                bypass: GovernanceBypass::Denied,
            }),
            activity: Box::new(entry.clone()),
            webhooks: Vec::new(),
        })
        .await
        .unwrap();
    assert!(matches!(outcome, MutationOutcome::Deleted { .. }));
    assert!(
        store.current_version(&b, &k).await.unwrap().is_none(),
        "the delete and its audit row must commit together"
    );
    assert_eq!(store.list_activity(10).await.unwrap(), vec![entry]);
}

#[tokio::test]
async fn delete_with_activity_audits_an_idempotent_not_applied_delete() {
    // The single-object handler answers 204 for a version that was already gone, so the audit
    // intent still holds and the co-committed row must be written.
    let store = cairn_meta::open_in_memory().unwrap();
    let b = BucketName::parse("audit-not-applied").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket(
            "audit-not-applied",
        ))))
        .await
        .unwrap();
    let entry = delete_audit_entry(
        "audit-not-applied-1",
        "DeleteObject",
        "audit-not-applied",
        "missing",
    );
    let outcome = store
        .submit(Mutation::DeleteWithActivity {
            operation: Box::new(Mutation::DeleteVersion {
                bucket: b.clone(),
                key: ObjectKey::parse("missing").unwrap(),
                version_id: VersionId::null(),
                expected_row_id: None,
                expected_updated_at: None,
                require_sole_key_version: false,
                now: Timestamp(7),
                bypass: GovernanceBypass::Denied,
            }),
            activity: Box::new(entry.clone()),
            webhooks: Vec::new(),
        })
        .await
        .unwrap();
    assert_eq!(outcome, MutationOutcome::DeleteNotApplied);
    assert_eq!(store.list_activity(10).await.unwrap(), vec![entry]);
}

#[tokio::test]
async fn delete_with_activity_ignores_a_duplicate_activity_id() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = BucketName::parse("audit-duplicate").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("audit-duplicate"))))
        .await
        .unwrap();
    let k = ObjectKey::parse("doc").unwrap();
    let v = VersionId::from_string("v1".into());
    store
        .submit_fixture(
            &fixture,
            put(
                row(&b, "doc", v.clone(), "e", false),
                Precondition::default(),
            ),
        )
        .await
        .unwrap();
    let entry = delete_audit_entry(
        "audit-duplicate-1",
        "DeleteObject",
        "audit-duplicate",
        "doc",
    );
    store
        .submit(Mutation::RecordActivity(Box::new(entry.clone())))
        .await
        .unwrap();

    let outcome = store
        .submit(Mutation::DeleteWithActivity {
            operation: Box::new(Mutation::DeleteVersion {
                bucket: b.clone(),
                key: k.clone(),
                version_id: v,
                expected_row_id: None,
                expected_updated_at: None,
                require_sole_key_version: false,
                now: Timestamp(7),
                bypass: GovernanceBypass::Denied,
            }),
            activity: Box::new(entry.clone()),
            webhooks: Vec::new(),
        })
        .await
        .unwrap();
    assert!(
        matches!(outcome, MutationOutcome::Deleted { .. }),
        "a duplicate audit id is already satisfied and must not fail the delete"
    );
    assert_eq!(store.list_activity(10).await.unwrap(), vec![entry]);
}

#[tokio::test]
async fn delete_with_activity_records_nothing_for_a_protected_delete() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = bucket("audit-protected");
    let bucket_name = b.name.clone();
    store
        .submit(Mutation::CreateObjectLockBucket(Box::new(b)))
        .await
        .unwrap();
    let k = ObjectKey::parse("locked").unwrap();
    let v = VersionId::from_string("locked-v1".into());
    let mut locked = row(&bucket_name, "locked", v.clone(), "e", false);
    locked.created_at = Timestamp(10);
    store
        .submit_fixture(
            &fixture,
            Mutation::PutObjectVersion {
                row: Box::new(locked),
                precondition: Precondition::default(),
                initial_state: InitialObjectState {
                    tags: Vec::new(),
                    lock_intent: ExplicitObjectLockIntent {
                        retention: None,
                        legal_hold: Some(true),
                    },
                },
                replication: Vec::new(),
            },
        )
        .await
        .unwrap();

    let entry = delete_audit_entry(
        "audit-protected-1",
        "DeleteObject",
        "audit-protected",
        "locked",
    );
    let outcome = store
        .submit(Mutation::DeleteWithActivity {
            operation: Box::new(Mutation::DeleteVersion {
                bucket: bucket_name.clone(),
                key: k,
                version_id: v,
                expected_row_id: None,
                expected_updated_at: None,
                require_sole_key_version: false,
                now: Timestamp(100),
                bypass: GovernanceBypass::Denied,
            }),
            activity: Box::new(entry),
            webhooks: Vec::new(),
        })
        .await
        .unwrap();
    assert_eq!(outcome, MutationOutcome::DeleteProtected);
    assert!(
        store.list_activity(10).await.unwrap().is_empty(),
        "a failed protected delete must not write an audit row"
    );
}

#[tokio::test]
async fn delete_with_activity_rejects_a_non_delete_inner_operation() {
    let store = cairn_meta::open_in_memory().unwrap();
    let b = BucketName::parse("audit-shape").unwrap();
    store
        .submit(Mutation::CreateBucket(Box::new(bucket("audit-shape"))))
        .await
        .unwrap();
    let result = store
        .submit(Mutation::DeleteWithActivity {
            operation: Box::new(Mutation::SetVersioning {
                bucket: b,
                state: VersioningState::Enabled,
            }),
            activity: Box::new(delete_audit_entry(
                "audit-shape-1",
                "DeleteObject",
                "audit-shape",
                "k",
            )),
            webhooks: Vec::new(),
        })
        .await;
    assert!(
        matches!(result, Err(MetaError::Engine(ref message)) if message.contains("DeleteVersion")),
        "only delete-family operations may carry a co-committed activity row, got {result:?}"
    );
}

#[tokio::test]
async fn versioning_cannot_downgrade_to_unversioned() {
    let store = cairn_meta::open_in_memory().unwrap();
    let b = bucket("ver-no-downgrade");
    store
        .submit(Mutation::CreateBucket(Box::new(b.clone())))
        .await
        .unwrap();
    // Enabled -> Unversioned is rejected (PR-07).
    assert!(matches!(
        store
            .submit(Mutation::SetVersioning {
                bucket: b.name.clone(),
                state: VersioningState::Unversioned,
            })
            .await,
        Err(MetaError::InvalidBucketState)
    ));
    assert_eq!(
        store.get_bucket(&b.name).await.unwrap().unwrap().versioning,
        VersioningState::Enabled
    );
    store
        .submit(Mutation::SetVersioning {
            bucket: b.name.clone(),
            state: VersioningState::Suspended,
        })
        .await
        .unwrap();
    assert!(matches!(
        store
            .submit(Mutation::SetVersioning {
                bucket: b.name.clone(),
                state: VersioningState::Unversioned,
            })
            .await,
        Err(MetaError::InvalidBucketState)
    ));
    assert_eq!(
        store.get_bucket(&b.name).await.unwrap().unwrap().versioning,
        VersioningState::Suspended
    );
    // A bucket that is already Unversioned may keep that state.
    let fresh = Bucket {
        versioning: VersioningState::Unversioned,
        ..bucket("ver-fresh")
    };
    store
        .submit(Mutation::CreateBucket(Box::new(fresh.clone())))
        .await
        .unwrap();
    store
        .submit(Mutation::SetVersioning {
            bucket: fresh.name,
            state: VersioningState::Unversioned,
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn delete_with_activity_commits_a_delete_marker_and_its_audit_row() {
    let store = cairn_meta::open_in_memory().unwrap();
    let fixture = store.begin_fixture().await.unwrap();
    let b = bucket("audit-marker");
    let owner = b.owner_id.clone();
    let bucket_name = b.name.clone();
    store
        .submit(Mutation::CreateBucket(Box::new(b)))
        .await
        .unwrap();
    store
        .submit_fixture(
            &fixture,
            put(
                row(
                    &bucket_name,
                    "doc",
                    VersionId::from_string("v1".into()),
                    "e",
                    false,
                ),
                Precondition::default(),
            ),
        )
        .await
        .unwrap();

    let marker_id = VersionId::from_string("marker-1".into());
    let entry = delete_audit_entry("audit-marker-1", "DeleteObject", "audit-marker", "doc");
    let outcome = store
        .submit(Mutation::DeleteWithActivity {
            operation: Box::new(Mutation::CreateDeleteMarker {
                bucket: bucket_name.clone(),
                key: ObjectKey::parse("doc").unwrap(),
                version_id: marker_id.clone(),
                owner_id: owner,
                now: Timestamp(7),
                bypass: GovernanceBypass::Denied,
                expected_current: None,
                replication: Vec::new(),
            }),
            activity: Box::new(entry.clone()),
            webhooks: Vec::new(),
        })
        .await
        .unwrap();
    assert!(matches!(
        outcome,
        MutationOutcome::DeleteMarker { version_id, .. } if version_id == marker_id
    ));
    let current = store
        .current_version(&bucket_name, &ObjectKey::parse("doc").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current.version_id, marker_id);
    assert!(current.is_delete_marker);
    assert_eq!(store.list_activity(10).await.unwrap(), vec![entry]);
}
