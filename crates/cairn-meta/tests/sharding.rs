//! Integration tests for [`ShardedMetadataStore`] (ARCH 30, Phase 3.2): N=1 is a faithful
//! pass-through, and N=3 routes each bucket to its owning shard while cross-bucket reads merge
//! every shard.

use cairn_types::authz::OwnershipMode;
use cairn_types::bucket::{Bucket, VersioningState};
use cairn_types::object::{CompressionDescriptor, ETag, ObjectVersionRow, StorageClass};
use cairn_types::testing::FixtureMetadataStore;
use cairn_types::traits::MetadataStore;
use cairn_types::*;
use std::sync::Arc;

#[path = "common/object_lock_races.rs"]
mod object_lock_races;

fn bucket(name: &str) -> Mutation {
    Mutation::CreateBucket(Box::new(Bucket {
        name: BucketName::parse(name).unwrap(),
        owner_id: UserId("owner".to_owned()),
        created_at: Timestamp(1),
        incarnation_id: cairn_types::BucketIncarnationId::generate(),
        versioning: VersioningState::Enabled,
        ownership_mode: OwnershipMode::BucketOwnerEnforced,
        region: "us-east-1".to_owned(),
        compression: None,
    }))
}

fn row(bucket: &str, key: &str, size: u64) -> ObjectVersionRow {
    let b = BucketName::parse(bucket).unwrap();
    ObjectVersionRow {
        id: uuid::Uuid::new_v4().simple().to_string(),
        bucket: b.clone(),
        key: ObjectKey::parse(key).unwrap(),
        version_id: VersionId::null(),
        is_latest: true,
        is_delete_marker: false,
        size_logical: size,
        size_physical: size,
        etag: ETag::from_string("e".to_owned()),
        content_type: "application/octet-stream".to_owned(),
        content_encoding: None,
        cache_control: None,
        content_disposition: None,
        content_language: None,
        expires: None,
        expire_at: None,
        storage_path: Some(StoragePath::generate(&b)),
        compression: CompressionDescriptor::Uncompressed,
        storage_class: StorageClass::Standard,
        cold_locator: None,
        owner_id: UserId("owner".to_owned()),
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

fn put(row: ObjectVersionRow) -> Mutation {
    Mutation::PutObjectVersion {
        row: Box::new(row),
        precondition: Precondition::default(),
        initial_state: InitialObjectState::default(),
        replication: Vec::new(),
    }
}

fn shards(
    n: usize,
) -> (
    cairn_meta::ShardedMetadataStore,
    Vec<Arc<dyn MetadataStore>>,
) {
    let inner: Vec<Arc<dyn MetadataStore>> = (0..n)
        .map(|_| Arc::new(cairn_meta::open_in_memory().unwrap()) as Arc<dyn MetadataStore>)
        .collect();
    (cairn_meta::ShardedMetadataStore::new(inner.clone()), inner)
}

const NAMES: &[&str] = &[
    "alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf",
];

#[tokio::test]
async fn object_lock_races_remain_serialized_through_shard_routing() {
    let (store, _) = shards(3);
    let store: Arc<dyn MetadataStore> = Arc::new(store);
    object_lock_races::assert_writer_lock_races(store, "sharded-lock-races").await;
}

#[tokio::test]
async fn n1_is_a_faithful_passthrough() {
    let (store, inner) = shards(1);
    let fixture = store.begin_fixture().await.unwrap();
    for n in NAMES {
        store.submit(bucket(n)).await.unwrap();
        store
            .submit_fixture(&fixture, put(row(n, "k", 10)))
            .await
            .unwrap();
    }
    // Everything is on the single shard, and the router reads it back identically.
    assert_eq!(store.list_buckets(None).await.unwrap().len(), NAMES.len());
    assert_eq!(
        inner[0].list_buckets(None).await.unwrap().len(),
        NAMES.len()
    );
    for n in NAMES {
        let b = BucketName::parse(n).unwrap();
        assert!(store.get_bucket(&b).await.unwrap().is_some());
        let k = ObjectKey::parse("k").unwrap();
        assert!(store.current_version(&b, &k).await.unwrap().is_some());
    }
    let counts = store.aggregate_counts().await.unwrap();
    assert_eq!(counts.buckets, NAMES.len() as u64);
    assert_eq!(counts.objects, NAMES.len() as u64);
    assert_eq!(counts.logical_bytes, 10 * NAMES.len() as u64);
}

#[tokio::test]
async fn n3_routes_each_bucket_to_its_owning_shard() {
    let n = 3;
    let (store, inner) = shards(n);
    let fixture = store.begin_fixture().await.unwrap();
    for name in NAMES {
        store.submit(bucket(name)).await.unwrap();
        store
            .submit_fixture(&fixture, put(row(name, "k", 7)))
            .await
            .unwrap();
    }

    // Each bucket lives on exactly its owning shard, and nowhere else.
    for name in NAMES {
        let b = BucketName::parse(name).unwrap();
        let owner = cairn_meta::shard_for_bucket(name, n);
        for (i, shard) in inner.iter().enumerate() {
            let present = shard.get_bucket(&b).await.unwrap().is_some();
            assert_eq!(
                present,
                i == owner,
                "bucket {name} should be only on shard {owner}, found on {i}={present}"
            );
        }
        // The router still finds it (routes to the owner) and its object.
        assert!(store.get_bucket(&b).await.unwrap().is_some());
        let k = ObjectKey::parse("k").unwrap();
        assert!(store.current_version(&b, &k).await.unwrap().is_some());
    }

    // Cross-bucket reads merge every shard.
    let mut names: Vec<String> = store
        .list_buckets(None)
        .await
        .unwrap()
        .into_iter()
        .map(|b| b.name.as_str().to_owned())
        .collect();
    names.sort();
    let mut expected: Vec<String> = NAMES.iter().map(|s| s.to_string()).collect();
    expected.sort();
    assert_eq!(names, expected, "list_buckets must merge all shards");
    // And the result must be globally sorted (the merge keeps order).
    let mut sorted = names.clone();
    sorted.sort();
    assert_eq!(names, sorted);

    let counts = store.aggregate_counts().await.unwrap();
    assert_eq!(
        counts.buckets,
        NAMES.len() as u64,
        "counts sum across shards"
    );
    assert_eq!(counts.objects, NAMES.len() as u64);
    assert_eq!(counts.logical_bytes, 7 * NAMES.len() as u64);

    let bc = store.bucket_counts().await.unwrap();
    assert_eq!(bc.len(), NAMES.len());
    assert!(
        bc.windows(2).all(|w| w[0].bucket <= w[1].bucket),
        "bucket_counts sorted"
    );
}

#[tokio::test]
async fn n3_share_for_nonzero_bucket_uses_global_hash_and_stable_id() {
    let n = 3;
    let (store, inner) = shards(n);
    let name = *NAMES
        .iter()
        .find(|name| cairn_meta::shard_for_bucket(name, n) != 0)
        .expect("fixture must include a bucket hashing off shard zero");
    let owner = cairn_meta::shard_for_bucket(name, n);
    assert_ne!(owner, 0);
    store.submit(bucket(name)).await.unwrap();

    let raw_token = "nonzero-shard-share-token-sentinel-029";
    let token_hash = ShareLookupHash::for_token(raw_token);
    let share = ShareRow {
        id: "nonzero-share-id".to_owned(),
        token_hash,
        bucket: BucketName::parse(name).unwrap(),
        key: ObjectKey::parse("private.txt").unwrap(),
        version_id: None,
        expires_at: None,
        disposition: ShareDisposition::Inline,
        filename: None,
        created_by: UserId("admin".to_owned()),
        created_at: Timestamp(10),
        revoked_at: None,
    };
    store
        .submit(Mutation::CreateShare(Box::new(share.clone())))
        .await
        .unwrap();

    assert_eq!(
        store.get_share_by_token_hash(&token_hash).await.unwrap(),
        Some(share.clone())
    );
    assert_eq!(
        store.get_share_by_id("nonzero-share-id").await.unwrap(),
        Some(share.clone())
    );
    assert_eq!(
        inner[0].get_share_by_id("nonzero-share-id").await.unwrap(),
        Some(share),
        "share registry is account-global on shard zero"
    );
    for shard in inner.iter().skip(1) {
        assert!(
            shard
                .get_share_by_token_hash(&token_hash)
                .await
                .unwrap()
                .is_none()
        );
    }

    store
        .submit(Mutation::RevokeShare {
            id: "nonzero-share-id".to_owned(),
            now: Timestamp(20),
        })
        .await
        .unwrap();
    assert_eq!(
        store
            .get_share_by_id("nonzero-share-id")
            .await
            .unwrap()
            .unwrap()
            .revoked_at,
        Some(Timestamp(20))
    );

    // Keep a second capability live, then delete/recreate the nonzero-shard bucket. Global cleanup
    // must remove both management and redemption indexes before the authoritative bucket delete,
    // so neither a revoked nor a live pre-delete link can target new same-name object bytes.
    let live_hash = ShareLookupHash::for_token("live-before-delete-sentinel-029");
    store
        .submit(Mutation::CreateShare(Box::new(ShareRow {
            id: "live-before-delete".to_owned(),
            token_hash: live_hash,
            bucket: BucketName::parse(name).unwrap(),
            key: ObjectKey::parse("private.txt").unwrap(),
            version_id: None,
            expires_at: None,
            disposition: ShareDisposition::Inline,
            filename: None,
            created_by: UserId("admin".to_owned()),
            created_at: Timestamp(11),
            revoked_at: None,
        })))
        .await
        .unwrap();
    store
        .submit(Mutation::DeleteBucket(BucketName::parse(name).unwrap()))
        .await
        .unwrap();
    for id in ["nonzero-share-id", "live-before-delete"] {
        assert!(store.get_share_by_id(id).await.unwrap().is_none());
    }
    for hash in [token_hash, live_hash] {
        assert!(
            store
                .get_share_by_token_hash(&hash)
                .await
                .unwrap()
                .is_none()
        );
    }

    store.submit(bucket(name)).await.unwrap();
    assert!(
        store
            .get_share_by_token_hash(&live_hash)
            .await
            .unwrap()
            .is_none(),
        "same-name bucket recreation must not revive the old bearer"
    );
    assert!(
        store
            .get_share_by_id("live-before-delete")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn n3_multipart_rides_the_bucket_shard_via_encoded_id() {
    let n = 3;
    let (store, inner) = shards(n);
    let name = "charlie";
    store.submit(bucket(name)).await.unwrap();

    // Create a multipart session through the router; the returned upload id encodes the shard.
    let b = BucketName::parse(name).unwrap();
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

    // The session lives on the bucket's owning shard, addressable through the router by the encoded
    // id, and is absent from the other shards.
    let owner = cairn_meta::shard_for_bucket(name, n);
    assert!(store.get_multipart(&upload_id).await.unwrap().is_some());
    for (i, shard) in inner.iter().enumerate() {
        let present = shard.get_multipart(&upload_id).await.unwrap().is_some();
        assert_eq!(
            present,
            i == owner,
            "multipart session must be only on shard {owner}"
        );
    }

    store
        .submit(Mutation::ClaimMultipart {
            upload_id: upload_id.clone(),
            claim_token: cairn_types::MultipartClaimToken::generate(),
        })
        .await
        .unwrap();
    assert_eq!(
        store
            .get_multipart(&upload_id)
            .await
            .unwrap()
            .expect("claimed session")
            .status,
        cairn_types::meta::MultipartStatus::Completing
    );
    store
        .submit(Mutation::RecoverMultipartClaims)
        .await
        .unwrap();
    assert_eq!(
        store
            .get_multipart(&upload_id)
            .await
            .unwrap()
            .expect("recovered session")
            .status,
        cairn_types::meta::MultipartStatus::Active,
        "the global recovery mutation must fan out to the upload's non-global shard"
    );
}

// A pending replication outbox entry with the source shard encoded in its id, for the fairness test.
fn outbox(shard: usize, j: usize) -> OutboxEntry {
    OutboxEntry {
        claim_token: None,
        id: format!("s{shard}-{j}"),
        bucket: BucketName::parse("obx").unwrap(),
        key: ObjectKey::parse("k").unwrap(),
        version_id: VersionId::from_string(format!("v{j}")),
        operation: ReplicationOp::ObjectCreate,
        rule_id: "r".to_owned(),
        target_arn: None,
        attempts: 0,
        next_attempt_at: Timestamp(0),
        status: ReplicationStatus::Pending,
        last_error: None,
        priority: 0,
        lease_until: None,
        enqueued_at: Timestamp(0),
    }
}

// M4: the router's cross-shard replication claim must not start at shard 0 every pass. With every
// shard over-saturated with pending entries, repeated claims through the router must eventually draw
// from every shard, not just the lowest-indexed one (which today, pre-fix, yields [24, 0, 0]).
#[tokio::test]
async fn claim_replication_batch_round_robins_across_shards() {
    let (store, inner) = shards(3);
    let batch: u32 = 4;
    let passes = 2 * 3; // each shard is the start twice
    let per_shard = batch as usize * passes + 4; // over-saturate so no shard ever empties

    for (si, shard) in inner.iter().enumerate() {
        for j in 0..per_shard {
            shard
                .submit(Mutation::EnqueueReplication(Box::new(outbox(si, j))))
                .await
                .unwrap();
        }
    }

    // A fixed `now`: claimed entries hold a live lease across passes, so each pass draws only fresh
    // pending entries and no shard is re-claimed within the run.
    let now = Timestamp(1_000);
    let mut hits = [0usize; 3];
    for _ in 0..passes {
        for e in store.claim_replication_batch(batch, now).await.unwrap() {
            let si: usize = e.id[1..e.id.find('-').unwrap()].parse().unwrap();
            hits[si] += 1;
        }
    }
    for si in 0..3 {
        assert!(hits[si] > 0, "shard {si} was starved: {hits:?}");
    }
}

#[tokio::test]
async fn delete_bucket_purges_request_metrics_on_shard_zero() {
    // Audit 2026-07: request_metrics is an account-global table on shard 0, but DeleteBucket routes
    // by bucket. When a bucket lives on a non-zero shard, deleting it must still purge its analytics
    // from shard 0 — otherwise a recreated same-name bucket inherits the old series.
    use cairn_types::meta::{LATENCY_BUCKETS, MetricsRange, RequestMetricRow};
    let (store, _inner) = shards(4);
    // Pick a bucket that hashes to a non-zero shard (the failing case).
    let name = *NAMES
        .iter()
        .find(|n| cairn_meta::shard_for_bucket(n, 4) != 0)
        .expect("some name hashes off shard 0");

    store.submit(bucket(name)).await.unwrap();
    let now = 1_000_000i64;
    store
        .submit(Mutation::RecordRequestMetrics {
            rows: vec![RequestMetricRow {
                ts_bucket: now,
                operation: "GetObject".to_owned(),
                bucket: name.to_owned(),
                status_class: "2xx".to_owned(),
                count: 5,
                bytes_in: 100,
                bytes_out: 200,
                lat_sum_ms: 50,
                lat_hist: [0u64; LATENCY_BUCKETS],
            }],
            prune_before: None,
        })
        .await
        .unwrap();
    let before = store
        .query_request_metrics(MetricsRange::OneDay, now)
        .await
        .unwrap();
    assert_eq!(before.total, 5, "metrics recorded on shard 0");

    // Delete the bucket; its request_metrics must be gone from shard 0 too.
    store
        .submit(Mutation::DeleteBucket(BucketName::parse(name).unwrap()))
        .await
        .unwrap();
    let after = store
        .query_request_metrics(MetricsRange::OneDay, now)
        .await
        .unwrap();
    assert_eq!(
        after.total, 0,
        "deleted bucket's analytics purged from shard 0"
    );
}

#[tokio::test]
async fn replication_attempts_are_fenced_on_every_shard() {
    let (store, _) = shards(3);
    let fixture = store.begin_fixture().await.unwrap();
    for name in NAMES {
        store.submit(bucket(name)).await.unwrap();
        let object = row(name, "key", 1);
        store
            .submit_fixture(&fixture, put(object.clone()))
            .await
            .unwrap();
        cairn_types::testing::assert_replication_claim_fencing(&store, &object).await;
        cairn_types::testing::assert_replication_upload_journal(&store, &object.bucket).await;
    }
}

#[tokio::test]
async fn remote_cleanup_and_delivery_use_independent_fairness_cursors() {
    use cairn_types::replication_upload::{
        RemoteMultipartDestination, RemoteMultipartUpload, ReplicationUploadMutation as Op,
    };
    let (store, inner) = shards(2);
    for (si, shard) in inner.iter().enumerate() {
        for j in 0..8 {
            let entry = outbox(si, j);
            shard
                .submit(Mutation::EnqueueReplication(Box::new(entry.clone())))
                .await
                .unwrap();
            let claimed = shard
                .claim_replication_batch(1, Timestamp(0))
                .await
                .unwrap()
                .pop()
                .unwrap();
            let token = claimed.claim_token.unwrap();
            let id = format!("remote-{}", entry.id);
            shard
                .submit(Mutation::ReplicationUpload {
                    bucket: entry.bucket.clone(),
                    operation: Op::Begin {
                        now: Timestamp(0),
                        upload: Box::new(RemoteMultipartUpload {
                            id: id.clone(),
                            outbox_id: entry.id.clone(),
                            origin_token: token.clone(),
                            destination: RemoteMultipartDestination {
                                bucket: entry.bucket.clone(),
                                key: entry.key.clone(),
                                target_arn: None,
                                endpoint: "https://remote.example".to_owned(),
                                destination_bucket: "destination".to_owned(),
                            },
                            upload_id: None,
                            cleanup_token: None,
                            lease_until: None,
                            next_attempt_at: Timestamp(0),
                            orphan_reported: false,
                            last_error: None,
                        }),
                    },
                })
                .await
                .unwrap();
            shard
                .submit(Mutation::ReplicationUpload {
                    bucket: entry.bucket.clone(),
                    operation: Op::RecordUploadId {
                        id,
                        origin_token: token.clone(),
                        upload_id: "receipt".to_owned(),
                        now: Timestamp(0),
                    },
                })
                .await
                .unwrap();
            shard
                .submit(Mutation::MarkReplicationDone {
                    id: entry.id,
                    claim_token: token,
                    now: Timestamp(0),
                })
                .await
                .unwrap();
        }
        for j in 100..108 {
            shard
                .submit(Mutation::EnqueueReplication(Box::new(outbox(si, j))))
                .await
                .unwrap();
        }
    }
    let mut cleanup_hits = [0; 2];
    let mut delivery_hits = [0; 2];
    for _ in 0..4 {
        let MutationOutcome::ReplicationUploadBatch(batch) = store
            .submit(Mutation::ClaimReplicationUploadCleanup {
                limit: 1,
                now: Timestamp(0),
                lease_secs: 300,
            })
            .await
            .unwrap()
        else {
            panic!("cleanup batch")
        };
        let entry = &batch.uploads[0];
        let shard: usize = entry.outbox_id[1..entry.outbox_id.find('-').unwrap()]
            .parse()
            .unwrap();
        cleanup_hits[shard] += 1;
        let batch = store
            .claim_replication_batch(1, Timestamp(0))
            .await
            .unwrap();
        let entry = &batch[0];
        let shard: usize = entry.id[1..entry.id.find('-').unwrap()].parse().unwrap();
        delivery_hits[shard] += 1;
    }
    assert_eq!(cleanup_hits, [2, 2]);
    assert_eq!(
        delivery_hits,
        [2, 2],
        "alternating callers must not pin one parity of shards"
    );
}

fn delete_activity_entry(id: &str, bucket: &str, key: &str) -> ActivityEntry {
    ActivityEntry {
        id: id.to_owned(),
        action: "DeleteObject".to_owned(),
        bucket: Some(bucket.to_owned()),
        key: Some(key.to_owned()),
        size: None,
        etag: None,
        actor: Some("owner".to_owned()),
        at: Timestamp(7),
    }
}

#[tokio::test]
async fn n3_delete_with_activity_deletes_on_bucket_shard_and_audits_globally() {
    let n = 3;
    let (store, inner) = shards(n);
    let fixture = store.begin_fixture().await.unwrap();
    // Force a bucket that does not map to shard 0, so the two destinations are distinguishable.
    let name = (0..64)
        .map(|i| format!("activity-route-{i}"))
        .find(|name| cairn_meta::shard_for_bucket(name, n) != 0)
        .expect("a 3-shard layout must route some bucket away from shard 0");
    store.submit(bucket(&name)).await.unwrap();
    let b = BucketName::parse(&name).unwrap();
    let key = ObjectKey::parse("k").unwrap();
    store
        .submit_fixture(&fixture, put(row(&name, "k", 5)))
        .await
        .unwrap();

    let entry = delete_activity_entry("activity-route-1", &name, "k");
    let outcome = store
        .submit(Mutation::DeleteWithActivity {
            operation: Box::new(Mutation::DeleteVersion {
                bucket: b.clone(),
                key: key.clone(),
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
    assert!(matches!(outcome, MutationOutcome::Deleted { .. }));

    let owner = cairn_meta::shard_for_bucket(&name, n);
    assert_ne!(owner, 0, "test precondition");
    assert!(
        inner[owner]
            .current_version(&b, &key)
            .await
            .unwrap()
            .is_none(),
        "the delete must apply on the bucket's own shard"
    );
    assert!(
        inner[owner].list_activity(10).await.unwrap().is_empty(),
        "the activity row must not be written into a bucket shard nobody reads"
    );
    assert_eq!(
        store.list_activity(10).await.unwrap(),
        vec![entry],
        "the activity row must be visible from the global shard"
    );
}

#[tokio::test]
async fn n2_delete_with_activity_records_nothing_for_a_protected_delete() {
    let (store, _) = shards(2);
    let fixture = store.begin_fixture().await.unwrap();
    let name = "activity-protected";
    store
        .submit(Mutation::CreateObjectLockBucket(Box::new(Bucket {
            name: BucketName::parse(name).unwrap(),
            owner_id: UserId("owner".to_owned()),
            created_at: Timestamp(1),
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
            versioning: VersioningState::Enabled,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            region: "us-east-1".to_owned(),
            compression: None,
        })))
        .await
        .unwrap();
    let b = BucketName::parse(name).unwrap();
    let key = ObjectKey::parse("locked").unwrap();
    let version = VersionId::from_string("locked-v1".into());
    let mut object = row(name, "locked", 0);
    object.version_id = version.clone();
    store
        .submit_fixture(
            &fixture,
            Mutation::PutObjectVersion {
                row: Box::new(object),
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

    let outcome = store
        .submit(Mutation::DeleteWithActivity {
            operation: Box::new(Mutation::DeleteVersion {
                bucket: b.clone(),
                key: key.clone(),
                version_id: version.clone(),
                expected_row_id: None,
                expected_updated_at: None,
                require_sole_key_version: false,
                now: Timestamp(100),
                bypass: GovernanceBypass::Denied,
            }),
            activity: Box::new(delete_activity_entry(
                "activity-protected-1",
                name,
                "locked",
            )),
            webhooks: Vec::new(),
        })
        .await
        .unwrap();
    assert_eq!(outcome, MutationOutcome::DeleteProtected);
    assert!(store.list_activity(10).await.unwrap().is_empty());
    assert!(
        store
            .get_version(&b, &key, &version)
            .await
            .unwrap()
            .is_some()
    );
}

/// STO-15 regression: a user quota set on the global shard is projected to every metadata shard
/// and enforced inside a nonzero shard's own bucket write commit.
#[tokio::test]
async fn nonzero_shard_bucket_write_enforces_projected_user_quota() {
    let n = 3;
    let (store, _) = shards(n);
    let user_id = UserId("quota-user".to_owned());
    store
        .submit(Mutation::CreateUser(Box::new(
            cairn_types::meta::UserRecord {
                user: cairn_types::meta::User {
                    id: user_id.clone(),
                    display_name: "Quota User".to_owned(),
                    access_key_id: "quota-key".to_owned(),
                    sigv4_access_key_id: None,
                    role: cairn_types::auth::Role::Member,
                    is_active: true,
                    quota_bytes: None,
                    created_at: Timestamp(1),
                    updated_at: Timestamp(1),
                },
                bearer_secret_hash: "hash".to_owned(),
                sigv4_secret_ciphertext: None,
                sigv4_secret_nonce: None,
            },
        )))
        .await
        .unwrap();
    store
        .submit(Mutation::SetUserQuota {
            user_id: user_id.clone(),
            quota_bytes: Some(100),
        })
        .await
        .unwrap();

    let name = (0..64)
        .map(|i| format!("quota-bucket-{i}"))
        .find(|name| cairn_meta::shard_for_bucket(name, n) != 0)
        .expect("a nonzero-shard bucket name exists");
    assert_ne!(cairn_meta::shard_for_bucket(&name, n), 0);
    let fixture = store.begin_fixture().await.unwrap();
    store.submit(bucket(&name)).await.unwrap();

    let mut first = row(&name, "k1", 150);
    first.owner_id = user_id.clone();
    assert!(
        matches!(
            store.submit_fixture(&fixture, put(first)).await,
            Err(MetaError::QuotaExceeded)
        ),
        "150 bytes over a projected 100-byte user quota must be rejected on the nonzero shard"
    );

    let mut second = row(&name, "k2", 60);
    second.owner_id = user_id.clone();
    store.submit_fixture(&fixture, put(second)).await.unwrap();
    let mut third = row(&name, "k3", 60);
    third.owner_id = user_id.clone();
    assert!(
        matches!(
            store.submit_fixture(&fixture, put(third)).await,
            Err(MetaError::QuotaExceeded)
        ),
        "cumulative 120 bytes must exceed the projected quota"
    );

    // Clearing the quota propagates too and lets the write through.
    store
        .submit(Mutation::SetUserQuota {
            user_id,
            quota_bytes: None,
        })
        .await
        .unwrap();
    let mut fourth = row(&name, "k4", 60);
    fourth.owner_id = UserId("quota-user".to_owned());
    store.submit_fixture(&fixture, put(fourth)).await.unwrap();
}
