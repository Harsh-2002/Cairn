//! Gate tests for the management API, exercised against the in-memory trait doubles.

use bytes::Bytes;
use cairn_control::{ControlResponse, ControlService, SystemInfo};
use cairn_types::StoragePath;
use cairn_types::auth::{AuthMethod, Principal, Role};
use cairn_types::blob::StageOptions;
use cairn_types::bucket::VersioningState;
use cairn_types::id::{BucketName, ObjectKey, UserId, VersionId};
use cairn_types::meta::{
    ImportJobRecord, ImportState, InitialObjectState, ListQuery, Mutation, MutationOutcome,
    Precondition, ShareDisposition, ShareLookupHash, ShareRow, User, UserRecord,
};
use cairn_types::object::ChecksumSet;
use cairn_types::object::{
    CompressionDescriptor, ETag, ExplicitObjectLockIntent, ObjectLockMode, ObjectRetention,
    ObjectVersionRow, StorageClass,
};
use cairn_types::storage::{
    StorageToken, StorageWriteTarget, object_data_path_for_metadata, object_metadata_path,
};
use cairn_types::testing::{FixtureMetadataStore, PublicationFixture};
use cairn_types::testing::{InMemoryBlobStore, InMemoryMetadataStore, StubCrypto, TestClock};
use cairn_types::traits::{BlobStore, Clock, Crypto, MetadataStore};
use http::{Method, StatusCode};
use std::sync::Arc;

fn admin() -> Principal {
    Principal {
        user_id: UserId("admin".to_owned()),
        display_name: "admin".to_owned(),
        access_key_id: "cairn_admin".to_owned(),
        role: Role::Administrator,
        method: AuthMethod::Bearer,
        chunk_signing: None,
        user_policy: None,
        is_session: false,
    }
}

fn member() -> Principal {
    Principal {
        user_id: UserId("bob".to_owned()),
        display_name: "bob".to_owned(),
        access_key_id: "cairn_bob".to_owned(),
        role: Role::Member,
        method: AuthMethod::Bearer,
        chunk_signing: None,
        user_policy: None,
        is_session: false,
    }
}

struct Harness {
    svc: ControlService,
    fixture: PublicationFixture,
    meta: Arc<InMemoryMetadataStore>,
    blob: Arc<InMemoryBlobStore>,
    clock: Arc<TestClock>,
}

async fn harness() -> Harness {
    let meta = Arc::new(InMemoryMetadataStore::new());
    let fixture = meta.begin_fixture().await.unwrap();
    let blob = Arc::new(InMemoryBlobStore::new());
    let crypto = Arc::new(StubCrypto);
    let clock = Arc::new(TestClock::default());
    let svc = ControlService::new(
        meta.clone() as Arc<dyn MetadataStore>,
        blob.clone() as Arc<dyn BlobStore>,
        crypto as Arc<dyn Crypto>,
        clock.clone() as Arc<dyn Clock>,
        SystemInfo {
            version: "test".to_owned(),
            api_addr: "127.0.0.1:7373".to_owned(),
            console_addr: "127.0.0.1:7374".to_owned(),
            api_public_url: None,
            console_public_url: None,
            tls: false,
            data_dir: std::env::temp_dir(),
            started_at: std::time::Instant::now(),
            update_status: Default::default(),
        },
    );
    Harness {
        svc,
        fixture,
        meta,
        blob,
        clock,
    }
}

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

/// Return the exact object *data* cleanup debt under `prefix`, and prove each data path owns
/// exactly one protocol-3 metadata sidecar in the same batch. A physical-file count must never
/// silently accept a half-retired object (data reclaimed, sidecar left behind or vice versa).
fn object_data_cleanup<'a>(removed: &'a [StoragePath], prefix: &str) -> Vec<&'a StoragePath> {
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

fn body_stream(data: &'static [u8]) -> cairn_types::BodyStream {
    let bytes = Bytes::from_static(data);
    Box::pin(futures_util::stream::once(async move {
        Ok::<Bytes, cairn_types::error::BodyError>(bytes)
    }))
}

fn json(resp: &ControlResponse) -> serde_json::Value {
    serde_json::from_slice(&resp.body).expect("response body is JSON")
}

fn session_policy_decision(
    policy_json: &str,
    action: cairn_types::Action,
    key: &str,
) -> cairn_types::Decision {
    let policy = cairn_authz::parse_user_policy(policy_json).expect("valid session policy");
    cairn_authz::evaluate(&cairn_types::AuthzInput {
        requester: cairn_types::RequesterClass::AuthenticatedMember(UserId("admin".to_owned())),
        is_session: true,
        action,
        resource: cairn_types::Resource::Object {
            bucket: BucketName::parse("secure-bucket").unwrap(),
            key: ObjectKey::parse(key).unwrap(),
        },
        bucket_owner: UserId("admin".to_owned()),
        account_bpa: cairn_types::PublicAccessBlock::default(),
        bucket_bpa: cairn_types::PublicAccessBlock::default(),
        policy: None,
        user_policy: Some(std::sync::Arc::new(policy)),
        bucket_acl: None,
        object_acl: None,
        ownership_mode: cairn_types::OwnershipMode::BucketOwnerEnforced,
        context: cairn_types::RequestContext {
            source: cairn_types::ClientSource::Direct(std::net::IpAddr::V4(
                std::net::Ipv4Addr::LOCALHOST,
            )),
            secure_transport: true,
            referer: None,
            user_agent: None,
            now: cairn_types::Timestamp(1),
            prefix: None,
            delimiter: None,
            max_keys: None,
            canned_acl: None,
            content_sha256: None,
            version_id: None,
            existing_tags: Vec::new(),
            request_tags: Vec::new(),
        },
    })
}

/// Put an object through the metadata + blob doubles, the way the data plane would, so the
/// overview/counts reflect it.
async fn put_object_with_lock(
    h: &Harness,
    bucket: &str,
    key: &str,
    data: &'static [u8],
    lock_intent: ExplicitObjectLockIntent,
) -> (VersionId, cairn_types::StoragePath) {
    let bname = BucketName::parse(bucket).unwrap();
    let bucket_row = h.meta.get_bucket(&bname).await.unwrap().unwrap();
    let now = h.clock.now();
    let version_id = if bucket_row.versioning == VersioningState::Enabled {
        VersionId::generate()
    } else {
        VersionId::null()
    };
    let row_id = StorageToken::generate().as_str().to_owned();
    let planned = h
        .blob
        .plan_write(
            bname.clone(),
            h.fixture.generation().clone(),
            StorageWriteTarget::Object {
                key: ObjectKey::parse(key).unwrap(),
                version_id: version_id.clone(),
                row_id: row_id.clone(),
            },
        )
        .unwrap();
    let (plan, permit) = h
        .fixture
        .admit_object(&*h.meta, planned, now)
        .await
        .unwrap();
    let staged = h
        .blob
        .stage(
            permit.into(),
            body_stream(data),
            StageOptions {
                compression: None,
                extra_checksums: ChecksumSet::none(),
                size_ceiling: 1 << 30,
                content_type: "application/octet-stream".to_owned(),
                encryption: None,
                content_length: Some(data.len() as u64),
                metadata_seed: None,
            },
        )
        .await
        .unwrap();
    let row = ObjectVersionRow {
        id: row_id,
        bucket: bname,
        key: ObjectKey::parse(key).unwrap(),
        version_id: version_id.clone(),
        is_latest: true,
        is_delete_marker: false,
        size_logical: staged.size_logical,
        size_physical: staged.size_physical,
        etag: ETag::from_md5_hex(
            staged
                .md5_hex
                .clone()
                .expect("single-pass staging computes the MD5"),
        ),
        content_type: "application/octet-stream".to_owned(),
        content_encoding: None,
        cache_control: None,
        content_disposition: None,
        content_language: None,
        expires: None,
        expire_at: None,
        storage_path: Some(staged.storage_path.clone()),
        compression: CompressionDescriptor::Uncompressed,
        storage_class: StorageClass::Standard,
        cold_locator: None,
        owner_id: UserId("admin".to_owned()),
        user_metadata: Vec::new(),
        acl: None,
        checksums: Vec::new(),
        sse_descriptor: None,
        replication_status: None,
        internal_blake3: None,
        internal_sha256: None,
        replicated_at: None,
        created_at: now,
        updated_at: now,
        multipart_parts: None,
    };
    h.meta
        .submit(
            PublicationFixture::publication(
                plan,
                Mutation::PutObjectVersion {
                    row: Box::new(row),
                    precondition: Precondition::default(),
                    initial_state: InitialObjectState {
                        tags: Vec::new(),
                        lock_intent,
                    },
                    replication: Vec::new(),
                },
            )
            .unwrap(),
        )
        .await
        .unwrap();
    (version_id, staged.storage_path)
}

async fn put_object(h: &Harness, bucket: &str, key: &str, data: &'static [u8]) {
    let _ = put_object_with_lock(h, bucket, key, data, ExplicitObjectLockIntent::default()).await;
}

#[tokio::test]
async fn health_is_unauthenticated_and_ok() {
    let h = harness().await;
    let resp = h
        .svc
        .handle(&Method::GET, "/health", &[], None, Bytes::new())
        .await;
    assert_eq!(resp.status, StatusCode::OK);
    let v = json(&resp);
    assert_eq!(v["status"], "ok");
    assert_eq!(v["ready"], true);
}

#[tokio::test]
async fn non_admin_is_forbidden_on_overview() {
    let h = harness().await;
    let m = member();
    let resp = h
        .svc
        .handle(&Method::GET, "/overview", &[], Some(&m), Bytes::new())
        .await;
    assert_eq!(resp.status, StatusCode::FORBIDDEN);
    assert_eq!(json(&resp)["error"], "forbidden");
}

#[tokio::test]
async fn anonymous_is_forbidden_on_overview() {
    let h = harness().await;
    let resp = h
        .svc
        .handle(&Method::GET, "/overview", &[], None, Bytes::new())
        .await;
    assert_eq!(resp.status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn admin_bucket_lifecycle() {
    let h = harness().await;
    let a = admin();

    // Create.
    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/buckets",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"name":"photos"}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::CREATED);
    assert_eq!(json(&resp)["name"], "photos");

    // Duplicate create -> 409.
    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/buckets",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"name":"photos"}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::CONFLICT);

    // List shows it.
    let resp = h
        .svc
        .handle(&Method::GET, "/buckets", &[], Some(&a), Bytes::new())
        .await;
    assert_eq!(resp.status, StatusCode::OK);
    let v = json(&resp);
    let names: Vec<&str> = v["buckets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b["name"].as_str().unwrap())
        .collect();
    assert!(names.contains(&"photos"));
    assert_eq!(v["buckets"][0]["versioning"], "unversioned");

    // Detail.
    let resp = h
        .svc
        .handle(&Method::GET, "/buckets/photos", &[], Some(&a), Bytes::new())
        .await;
    assert_eq!(resp.status, StatusCode::OK);
    let v = json(&resp);
    assert_eq!(v["name"], "photos");
    assert_eq!(v["versioning"], "unversioned");
    assert_eq!(v["ownership_mode"], "bucket-owner-enforced");
    assert_eq!(v["object_count"], 0);

    // Detail of a missing bucket -> 404.
    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/missing",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NOT_FOUND);

    // Empty bucket deletion succeeds.
    let resp = h
        .svc
        .handle(
            &Method::DELETE,
            "/buckets/photos",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NO_CONTENT);

    let resp = h
        .svc
        .handle(&Method::GET, "/buckets/photos", &[], Some(&a), Bytes::new())
        .await;
    assert_eq!(resp.status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn control_create_delete_recreate_mints_a_new_bucket_incarnation_id() {
    let h = harness().await;
    let a = admin();
    let name = BucketName::parse("reincarnate").unwrap();
    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/buckets",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"name":"reincarnate"}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::CREATED);
    let first = h
        .meta
        .get_bucket(&name)
        .await
        .unwrap()
        .expect("first bucket");
    assert!(first.incarnation_id.is_well_formed());
    assert_eq!(first.created_at, h.clock.now());
    let resp = h
        .svc
        .handle(
            &Method::DELETE,
            "/buckets/reincarnate",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NO_CONTENT);
    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/buckets",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"name":"reincarnate"}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::CREATED);
    let second = h
        .meta
        .get_bucket(&name)
        .await
        .unwrap()
        .expect("recreated bucket");
    assert_eq!(second.created_at, first.created_at);
    assert_ne!(second.incarnation_id, first.incarnation_id);
}

#[tokio::test]
async fn force_delete_removes_unprotected_bucket_and_blobs() {
    let h = harness().await;
    let a = admin();
    h.svc
        .handle(
            &Method::POST,
            "/buckets",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"name":"data"}"#),
        )
        .await;
    put_object(&h, "data", "a.txt", b"hello").await;
    put_object(&h, "data", "b.txt", b"world!!").await;
    assert_eq!(h.blob.blob_count(), 2);

    let resp = h
        .svc
        .handle(
            &Method::DELETE,
            "/buckets/data",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NO_CONTENT);

    assert!(
        h.meta
            .get_bucket(&BucketName::parse("data").unwrap())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        h.blob.blob_count(),
        2,
        "authoritative removal leaves exact physical debt"
    );
    let removed = drain_cleanup(&h.fixture, &*h.meta, &*h.blob).await;
    assert_eq!(
        object_data_cleanup(&removed, "data/").len(),
        2,
        "both data files and their metadata sidecars were retired"
    );
    assert_eq!(h.blob.blob_count(), 0);
}

#[tokio::test]
async fn recursive_delete_removes_unprotected_versions_and_blobs() {
    let h = harness().await;
    let a = admin();
    h.svc
        .handle(
            &Method::POST,
            "/buckets",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"name":"data"}"#),
        )
        .await;
    put_object(&h, "data", "folder/a.txt", b"hello").await;
    put_object(&h, "data", "folder/b.txt", b"world").await;

    let resp = h
        .svc
        .handle(
            &Method::DELETE,
            "/buckets/data/objects",
            &[("prefix".to_owned(), "folder/".to_owned())],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::OK);
    assert_eq!(json(&resp)["deleted"], 2);
    assert_eq!(json(&resp)["errors"].as_array().unwrap().len(), 0);
    assert_eq!(json(&resp)["more"], false);

    let page = h
        .meta
        .list_versions(
            &BucketName::parse("data").unwrap(),
            &ListQuery {
                limit: 100,
                ..ListQuery::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(page.items.len(), 0);
    assert_eq!(
        h.blob.blob_count(),
        2,
        "authoritative removal leaves exact physical debt"
    );
    let removed = drain_cleanup(&h.fixture, &*h.meta, &*h.blob).await;
    assert_eq!(
        object_data_cleanup(&removed, "data/").len(),
        2,
        "both data files and their metadata sidecars were retired"
    );
    assert_eq!(h.blob.blob_count(), 0);
}

async fn create_lock_bucket(h: &Harness, name: &str, principal: &Principal) {
    let body = serde_json::json!({ "name": name, "object_lock": true });
    let response = h
        .svc
        .handle(
            &Method::POST,
            "/buckets",
            &[],
            Some(principal),
            Bytes::from(serde_json::to_vec(&body).unwrap()),
        )
        .await;
    assert_eq!(
        response.status,
        StatusCode::CREATED,
        "{:?}",
        json(&response)
    );
}

fn retained(mode: ObjectLockMode) -> ExplicitObjectLockIntent {
    ExplicitObjectLockIntent {
        retention: Some(ObjectRetention {
            mode,
            retain_until: cairn_types::Timestamp(i64::MAX / 2),
        }),
        legal_hold: None,
    }
}

#[tokio::test]
async fn force_delete_preserves_every_object_lock_protection_as_root_admin() {
    let h = harness().await;
    let a = admin();
    create_lock_bucket(&h, "worm", &a).await;

    let (compliance, compliance_path) = put_object_with_lock(
        &h,
        "worm",
        "compliance",
        b"c",
        retained(ObjectLockMode::Compliance),
    )
    .await;
    let (governance, governance_path) = put_object_with_lock(
        &h,
        "worm",
        "governance",
        b"g",
        retained(ObjectLockMode::Governance),
    )
    .await;
    let (held, held_path) = put_object_with_lock(
        &h,
        "worm",
        "held",
        b"h",
        ExplicitObjectLockIntent {
            retention: None,
            legal_hold: Some(true),
        },
    )
    .await;
    let (unlocked, unlocked_path) = put_object_with_lock(
        &h,
        "worm",
        "z-unlocked",
        b"u",
        ExplicitObjectLockIntent::default(),
    )
    .await;

    let response = h
        .svc
        .handle(
            &Method::DELETE,
            "/buckets/worm",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(response.status, StatusCode::CONFLICT);
    assert_eq!(
        h.blob.blob_count(),
        4,
        "protected blobs and pending cleanup remain present"
    );
    let removed = drain_cleanup(&h.fixture, &*h.meta, &*h.blob).await;
    assert_eq!(
        object_data_cleanup(&removed, "worm/").len(),
        1,
        "the unlocked object's data file and its sidecar were retired"
    );
    assert_eq!(h.blob.blob_count(), 3);
    assert!(removed.contains(&unlocked_path));
    for (path, bytes) in [
        (&compliance_path, b"c"),
        (&governance_path, b"g"),
        (&held_path, b"h"),
    ] {
        assert!(!removed.contains(path));
        assert_eq!(h.blob.get_bytes(path).unwrap(), bytes);
    }
    assert!(
        h.meta
            .get_bucket(&BucketName::parse("worm").unwrap())
            .await
            .unwrap()
            .is_some()
    );

    for (key, version) in [
        ("compliance", compliance),
        ("governance", governance),
        ("held", held),
    ] {
        assert!(
            h.meta
                .get_version(
                    &BucketName::parse("worm").unwrap(),
                    &ObjectKey::parse(key).unwrap(),
                    &version,
                )
                .await
                .unwrap()
                .is_some(),
            "{key} row must survive force delete"
        );
        assert!(
            h.meta
                .get_object_lock(
                    &BucketName::parse("worm").unwrap(),
                    &ObjectKey::parse(key).unwrap(),
                    &version,
                )
                .await
                .unwrap()
                .is_protected(h.clock.now()),
            "{key} lock must survive force delete"
        );
    }
    assert!(
        h.meta
            .get_version(
                &BucketName::parse("worm").unwrap(),
                &ObjectKey::parse("z-unlocked").unwrap(),
                &unlocked,
            )
            .await
            .unwrap()
            .is_none(),
        "force delete must continue past protected rows and remove the unlocked version"
    );
    assert!(
        h.meta
            .list_activity(100)
            .await
            .unwrap()
            .iter()
            .any(|entry| {
                entry.action == "DeleteBucketContents"
                    && entry.bucket.as_deref() == Some("worm")
                    && entry.actor.as_deref() == Some("cairn_admin")
            }),
        "the partial destructive write must remain visible in the activity ledger"
    );
}

#[tokio::test]
async fn recursive_delete_reports_protected_and_deletes_later_unlocked_versions() {
    let h = harness().await;
    let a = admin();
    create_lock_bucket(&h, "worm-prefix", &a).await;
    let (protected_version, protected_path) = put_object_with_lock(
        &h,
        "worm-prefix",
        "folder/a-protected",
        b"protected",
        retained(ObjectLockMode::Compliance),
    )
    .await;
    let (unlocked_version, unlocked_path) = put_object_with_lock(
        &h,
        "worm-prefix",
        "folder/z-unlocked",
        b"unlocked",
        ExplicitObjectLockIntent::default(),
    )
    .await;

    let response = h
        .svc
        .handle(
            &Method::DELETE,
            "/buckets/worm-prefix/objects",
            &[("prefix".to_owned(), "folder/".to_owned())],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(response.status, StatusCode::OK);
    let body = json(&response);
    assert_eq!(body["deleted"], 1);
    assert_eq!(body["more"], true);
    assert_eq!(body["errors"].as_array().unwrap().len(), 1);
    assert_eq!(body["errors"][0]["key"], "folder/a-protected");
    assert_eq!(body["errors"][0]["version_id"], protected_version.as_str());

    let bucket = BucketName::parse("worm-prefix").unwrap();
    assert!(
        h.meta
            .get_version(
                &bucket,
                &ObjectKey::parse("folder/a-protected").unwrap(),
                &protected_version,
            )
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        h.meta
            .get_version(
                &bucket,
                &ObjectKey::parse("folder/z-unlocked").unwrap(),
                &unlocked_version,
            )
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        h.blob.blob_count(),
        2,
        "the unlocked path remains pending cleanup"
    );
    let removed = drain_cleanup(&h.fixture, &*h.meta, &*h.blob).await;
    assert_eq!(
        object_data_cleanup(&removed, "worm-prefix/").len(),
        1,
        "the unlocked object's data file and its sidecar were retired"
    );
    assert!(removed.contains(&unlocked_path));
    assert!(!removed.contains(&protected_path));
    assert_eq!(h.blob.get_bytes(&protected_path).unwrap(), b"protected");
    assert_eq!(h.blob.blob_count(), 1);
}

#[tokio::test]
async fn recursive_delete_pages_past_one_thousand_protected_versions() {
    let h = harness().await;
    let a = admin();
    create_lock_bucket(&h, "worm-paged", &a).await;

    // One key deliberately spans the whole first page. Advancing requires the paired
    // (key, version-id) cursor; a key-only continuation would either skip versions or livelock.
    for _ in 0..1_000 {
        put_object_with_lock(
            &h,
            "worm-paged",
            "folder/a-protected",
            b"x",
            retained(ObjectLockMode::Compliance),
        )
        .await;
    }
    let (unlocked_version, _) = put_object_with_lock(
        &h,
        "worm-paged",
        "folder/z-unlocked",
        b"unlocked",
        ExplicitObjectLockIntent::default(),
    )
    .await;

    let response = h
        .svc
        .handle(
            &Method::DELETE,
            "/buckets/worm-paged/objects",
            &[("prefix".to_owned(), "folder/".to_owned())],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(response.status, StatusCode::OK);
    let body = json(&response);
    assert_eq!(body["deleted"], 1, "second-page unlocked row was reached");
    let errors = body["errors"].as_array().unwrap();
    assert_eq!(errors.len(), 1_000);
    assert!(
        errors
            .iter()
            .all(|error| error["key"] == "folder/a-protected")
    );
    assert_eq!(
        errors
            .iter()
            .map(|error| error["version_id"].as_str().unwrap())
            .collect::<std::collections::HashSet<_>>()
            .len(),
        1_000,
        "every failed version keeps its exact stable identity"
    );
    assert_eq!(body["more"], true);
    assert!(
        h.meta
            .get_version(
                &BucketName::parse("worm-paged").unwrap(),
                &ObjectKey::parse("folder/z-unlocked").unwrap(),
                &unlocked_version,
            )
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn create_user_returns_secret_once_and_lists() {
    let h = harness().await;
    let a = admin();

    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/users",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"display_name":"Alice","role":"member"}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::CREATED);
    let v = json(&resp);
    let key_id = v["bearer_access_key_id"].as_str().unwrap().to_owned();
    let secret = v["bearer_secret"].as_str().unwrap().to_owned();
    assert!(key_id.starts_with("cairn_"));
    assert!(!secret.is_empty());

    // The created user is listable and its stored hash matches the returned secret.
    let resp = h
        .svc
        .handle(&Method::GET, "/users", &[], Some(&a), Bytes::new())
        .await;
    assert_eq!(resp.status, StatusCode::OK);
    let v = json(&resp);
    let users = v["users"].as_array().unwrap();
    let found = users
        .iter()
        .find(|u| u["access_key_id"] == key_id.as_str())
        .expect("new user is listed");
    assert_eq!(found["display_name"], "Alice");
    assert_eq!(found["role"], "member");
    assert_eq!(found["is_active"], true);

    // The persisted bearer hash matches what cairn-auth computes from the returned secret.
    let stored = h.meta.user_by_bearer_key(&key_id).await.unwrap().unwrap();
    assert_eq!(stored.secret_hash, cairn_auth::hash_bearer_secret(&secret));

    // Bad role -> 400.
    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/users",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"display_name":"X","role":"root"}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::BAD_REQUEST);

    // Malformed body -> 400.
    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/users",
            &[],
            Some(&a),
            Bytes::from_static(b"not json"),
        )
        .await;
    assert_eq!(resp.status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn management_session_boundary_preserves_parent_identity_denies() {
    let h = harness().await;
    let a = admin();
    h.meta
        .submit(Mutation::CreateUser(Box::new(UserRecord {
            user: User {
                id: a.user_id.clone(),
                display_name: a.display_name.clone(),
                access_key_id: a.access_key_id.clone(),
                sigv4_access_key_id: None,
                role: Role::Administrator,
                is_active: true,
                quota_bytes: None,
                created_at: cairn_types::Timestamp(0),
                updated_at: cairn_types::Timestamp(0),
            },
            bearer_secret_hash: "unused-in-this-test".to_owned(),
            sigv4_secret_ciphertext: None,
            sigv4_secret_nonce: None,
        })))
        .await
        .unwrap();
    h.meta
        .submit(Mutation::SetUserPolicy {
            user_id: a.user_id.clone(),
            policy: Some(
                r#"{"Version":"2012-10-17","Statement":[{
                    "Effect":"Deny",
                    "Action":"s3:DeleteObject",
                    "Resource":"arn:aws:s3:::secure-bucket/private/*"
                }]}"#
                    .to_owned(),
            ),
        })
        .await
        .unwrap();

    let response = h
        .svc
        .handle(
            &Method::POST,
            "/credentials/temporary",
            &[],
            Some(&a),
            Bytes::from_static(
                br#"{
                    "duration_secs":900,
                    "policy":{
                        "Version":"2012-10-17",
                        "Statement":[{
                            "Effect":"Allow",
                            "Action":["s3:GetObject","s3:DeleteObject"],
                            "Resource":"arn:aws:s3:::secure-bucket/*"
                        }]
                    }
                }"#,
            ),
        )
        .await;
    assert_eq!(response.status, StatusCode::OK);
    let access_key_id = json(&response)["access_key_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let stored = h
        .meta
        .user_by_session_key(&access_key_id)
        .await
        .unwrap()
        .expect("minted session row");
    let policy = stored.inline_policy.expect("bounded policy persisted");

    assert_eq!(
        session_policy_decision(&policy, cairn_types::Action::DeleteObject, "private/a"),
        cairn_types::Decision::Deny(cairn_types::DenyReason::ExplicitPolicyDeny),
        "the management boundary must not erase the parent administrator's Deny"
    );
    assert_eq!(
        session_policy_decision(&policy, cairn_types::Action::GetObject, "private/a"),
        cairn_types::Decision::Allow,
        "an action allowed by the boundary and not denied by the parent remains usable"
    );
    assert_eq!(
        session_policy_decision(&policy, cairn_types::Action::DeleteObject, "public/a"),
        cairn_types::Decision::Allow,
        "the parent restriction remains scoped to its named resource"
    );
}

#[tokio::test]
async fn management_session_mint_fails_closed_when_parent_policy_read_fails() {
    let h = harness().await;
    let a = admin();
    h.meta.set_fail_user_policy_reads(true);

    let response = h
        .svc
        .handle(
            &Method::POST,
            "/credentials/temporary",
            &[],
            Some(&a),
            Bytes::from_static(
                br#"{
                    "duration_secs":900,
                    "policy":{
                        "Version":"2012-10-17",
                        "Statement":[{
                            "Effect":"Allow",
                            "Action":"s3:GetObject",
                            "Resource":"arn:aws:s3:::secure-bucket/*"
                        }]
                    }
                }"#,
            ),
        )
        .await;
    assert_eq!(response.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        h.meta
            .list_session_credentials(cairn_types::Timestamp(0))
            .await
            .unwrap()
            .len(),
        0,
        "a partial credential must not be persisted"
    );
}

#[tokio::test]
async fn overview_reflects_counts_after_put() {
    let h = harness().await;
    let a = admin();
    h.svc
        .handle(
            &Method::POST,
            "/buckets",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"name":"vault"}"#),
        )
        .await;
    put_object(&h, "vault", "k1", b"12345").await; // 5 bytes
    put_object(&h, "vault", "k2", b"678").await; // 3 bytes

    let resp = h
        .svc
        .handle(&Method::GET, "/overview", &[], Some(&a), Bytes::new())
        .await;
    assert_eq!(resp.status, StatusCode::OK);
    let v = json(&resp);
    assert_eq!(v["buckets"], 1);
    assert_eq!(v["objects"], 2);
    assert_eq!(v["versions"], 2);
    assert_eq!(v["logical_bytes"], 8);
    assert!(v["compression_ratio"].as_f64().unwrap() > 0.0);

    // The per-bucket detail reports the same per-bucket totals.
    let resp = h
        .svc
        .handle(&Method::GET, "/buckets/vault", &[], Some(&a), Bytes::new())
        .await;
    let v = json(&resp);
    assert_eq!(v["object_count"], 2);
    assert_eq!(v["logical_bytes"], 8);
}

#[tokio::test]
async fn overview_buckets_breakdown_sums_to_totals() {
    let h = harness().await;
    let a = admin();
    for name in [r#"{"name":"vault"}"#, r#"{"name":"empty"}"#] {
        h.svc
            .handle(
                &Method::POST,
                "/buckets",
                &[],
                Some(&a),
                Bytes::from(name.as_bytes().to_vec()),
            )
            .await;
    }
    put_object(&h, "vault", "k1", b"12345").await; // 5 bytes
    put_object(&h, "vault", "k2", b"678").await; // 3 bytes

    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/overview/buckets",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::OK);
    let v = json(&resp);
    let buckets = v["buckets"].as_array().unwrap();
    // Sorted by name; the empty bucket is present with zeros.
    assert_eq!(buckets.len(), 2);
    assert_eq!(buckets[0]["name"], "empty");
    assert_eq!(buckets[0]["objects"], 0);
    assert_eq!(buckets[0]["logical_bytes"], 0);
    assert_eq!(buckets[1]["name"], "vault");
    assert_eq!(buckets[1]["objects"], 2);
    assert_eq!(buckets[1]["logical_bytes"], 8);

    // The breakdown sums to the /overview totals.
    let resp = h
        .svc
        .handle(&Method::GET, "/overview", &[], Some(&a), Bytes::new())
        .await;
    let totals = json(&resp);
    let sum: u64 = buckets
        .iter()
        .map(|b| b["logical_bytes"].as_u64().unwrap())
        .sum();
    assert_eq!(totals["logical_bytes"].as_u64().unwrap(), sum);
}

#[tokio::test]
async fn overview_buckets_requires_admin() {
    let h = harness().await;
    let m = member();
    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/overview/buckets",
            &[],
            Some(&m),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn system_requires_admin() {
    let h = harness().await;
    let m = member();
    for principal in [Some(&m), None] {
        let resp = h
            .svc
            .handle(&Method::GET, "/system", &[], principal, Bytes::new())
            .await;
        assert_eq!(resp.status, StatusCode::FORBIDDEN);
        assert_eq!(json(&resp)["error"], "forbidden");
    }
}

#[tokio::test]
async fn system_reports_identity_and_disk() {
    let h = harness().await;
    let a = admin();
    let resp = h
        .svc
        .handle(&Method::GET, "/system", &[], Some(&a), Bytes::new())
        .await;
    assert_eq!(resp.status, StatusCode::OK);
    let v = json(&resp);
    assert_eq!(v["version"], "test");
    assert_eq!(v["api_addr"], "127.0.0.1:7373");
    assert_eq!(v["console_addr"], "127.0.0.1:7374");
    assert_eq!(v["tls"], false);
    assert!(!v["data_dir"].as_str().unwrap().is_empty());
    assert!(v["uptime_secs"].as_u64().is_some());
    #[cfg(unix)]
    {
        let total = v["disk_total_bytes"].as_u64().expect("disk total on unix");
        let free = v["disk_free_bytes"].as_u64().expect("disk free on unix");
        assert!(total > 0);
        assert!(free <= total);
    }
}

#[tokio::test]
async fn list_objects_with_prefix_and_limit() {
    let h = harness().await;
    let a = admin();
    h.svc
        .handle(
            &Method::POST,
            "/buckets",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"name":"media"}"#),
        )
        .await;
    put_object(&h, "media", "img/1.png", b"a").await;
    put_object(&h, "media", "img/2.png", b"bb").await;
    put_object(&h, "media", "doc/1.txt", b"ccc").await;

    let q = vec![("prefix".to_owned(), "img/".to_owned())];
    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/media/objects",
            &q,
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::OK);
    let v = json(&resp);
    let objs = v["objects"].as_array().unwrap();
    assert_eq!(objs.len(), 2);
    for o in objs {
        assert!(o["key"].as_str().unwrap().starts_with("img/"));
    }

    // Objects on a missing bucket -> 404.
    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/nope/objects",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn activity_records_mutations() {
    let h = harness().await;
    let a = admin();
    h.svc
        .handle(
            &Method::POST,
            "/buckets",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"name":"logged"}"#),
        )
        .await;

    let resp = h
        .svc
        .handle(&Method::GET, "/activity", &[], Some(&a), Bytes::new())
        .await;
    assert_eq!(resp.status, StatusCode::OK);
    let v = json(&resp);
    let entries = v["entries"].as_array().unwrap();
    assert!(entries.iter().any(|e| e["action"] == "CreateBucket"));
}

#[tokio::test]
async fn unknown_subpath_is_404() {
    let h = harness().await;
    let a = admin();
    let resp = h
        .svc
        .handle(&Method::GET, "/nope/nowhere", &[], Some(&a), Bytes::new())
        .await;
    assert_eq!(resp.status, StatusCode::NOT_FOUND);
    assert_eq!(json(&resp)["error"], "not found");
}

#[tokio::test]
async fn bad_create_bucket_body_is_400() {
    let h = harness().await;
    let a = admin();
    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/buckets",
            &[],
            Some(&a),
            Bytes::from_static(b"{ not json"),
        )
        .await;
    assert_eq!(resp.status, StatusCode::BAD_REQUEST);

    // Invalid bucket name -> 400.
    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/buckets",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"name":"A"}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::BAD_REQUEST);
}

async fn make_bucket(h: &Harness, a: &Principal, name: &str) {
    let body = format!(r#"{{"name":"{name}"}}"#);
    let resp = h
        .svc
        .handle(&Method::POST, "/buckets", &[], Some(a), Bytes::from(body))
        .await;
    assert_eq!(resp.status, StatusCode::CREATED);
}

#[tokio::test]
async fn share_management_uses_stable_id_and_never_exposes_bearer_material() {
    let h = harness().await;
    let a = admin();
    make_bucket(&h, &a, "shared").await;
    let sentinel = "control-share-bearer-sentinel-029";
    h.meta
        .submit(Mutation::CreateShare(Box::new(ShareRow {
            id: "share-management-id".to_owned(),
            token_hash: ShareLookupHash::for_token(sentinel),
            bucket: BucketName::parse("shared").unwrap(),
            key: ObjectKey::parse("private.txt").unwrap(),
            version_id: None,
            expires_at: None,
            disposition: ShareDisposition::Inline,
            filename: None,
            created_by: a.user_id.clone(),
            created_at: cairn_types::Timestamp(10),
            revoked_at: None,
        })))
        .await
        .unwrap();

    for path in [
        "/buckets/shared/objects/shares",
        "/buckets/shared/objects/shares/share-management-id",
    ] {
        let resp = h
            .svc
            .handle(&Method::GET, path, &[], Some(&a), Bytes::new())
            .await;
        assert_eq!(resp.status, StatusCode::OK);
        let body = std::str::from_utf8(&resp.body).unwrap();
        assert!(body.contains(r#""id":"share-management-id""#));
        assert!(!body.contains(sentinel));
        assert!(!body.contains(r#""token""#));
        assert!(!body.contains(r#""token_hash""#));
        assert!(!body.contains(r#""url""#));
    }

    let revoke = h
        .svc
        .handle(
            &Method::DELETE,
            "/buckets/shared/objects/shares/share-management-id",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(revoke.status, StatusCode::NO_CONTENT);
    assert_eq!(
        h.meta
            .get_share_by_id("share-management-id")
            .await
            .unwrap()
            .unwrap()
            .revoked_at,
        Some(h.clock.now())
    );
}

#[tokio::test]
async fn webhook_secret_is_write_only_and_sealed_in_raw_metadata() {
    let h = harness().await;
    let a = admin();
    make_bucket(&h, &a, "hooks").await;
    let sentinel = "AUD015-raw-plaintext-must-not-survive";
    let body = format!(
        r#"{{"endpoints":[{{"id":"audit","url":"https://example.test/hook","events":["s3:ObjectCreated:*"],"secret":"{sentinel}"}}]}}"#
    );

    let put = h
        .svc
        .handle(
            &Method::PUT,
            "/buckets/hooks/notifications",
            &[],
            Some(&a),
            Bytes::from(body),
        )
        .await;
    assert_eq!(put.status, StatusCode::NO_CONTENT);

    let bucket = BucketName::parse("hooks").unwrap();
    let stored = h
        .meta
        .get_bucket_config(&bucket, cairn_types::bucket::ConfigAspect::Notification)
        .await
        .unwrap()
        .expect("notification config persisted");
    assert!(
        !stored.0.contains(sentinel),
        "plaintext HMAC key leaked into raw metadata: {}",
        stored.0
    );
    let parsed: cairn_types::NotificationConfig = serde_json::from_str(&stored.0).unwrap();
    assert!(matches!(
        parsed.endpoints[0].secret,
        Some(cairn_types::WebhookSecret::Sealed(_))
    ));
    assert!(
        !format!("{parsed:?}").contains(sentinel),
        "domain Debug output must remain redacted"
    );

    let get = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/hooks/notifications",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(get.status, StatusCode::OK);
    assert_eq!(json(&get)["endpoints"][0]["has_secret"], true);
    assert!(
        !String::from_utf8_lossy(&get.body).contains(sentinel),
        "management response must never echo the write-only key"
    );
}

#[tokio::test]
async fn editing_legacy_webhook_config_migrates_inherited_secret() {
    let h = harness().await;
    let a = admin();
    make_bucket(&h, &a, "legacy-hooks").await;
    let bucket = BucketName::parse("legacy-hooks").unwrap();
    let sentinel = "AUD015-legacy-inherited-secret";
    h.meta
        .submit(Mutation::SetBucketConfig {
            bucket: bucket.clone(),
            aspect: cairn_types::bucket::ConfigAspect::Notification,
            doc: Some(cairn_types::bucket::ConfigDoc(format!(
                r#"{{"endpoints":[{{"id":"audit","url":"https://old.example.test/hook","events":["s3:*"],"secret":"{sentinel}"}}]}}"#
            ))),
        })
        .await
        .unwrap();

    let edit = h
        .svc
        .handle(
            &Method::PUT,
            "/buckets/legacy-hooks/notifications",
            &[],
            Some(&a),
            Bytes::from_static(
                br#"{"endpoints":[{"id":"audit","url":"https://new.example.test/hook","events":["s3:*"]}]}"#,
            ),
        )
        .await;
    assert_eq!(edit.status, StatusCode::NO_CONTENT);

    let stored = h
        .meta
        .get_bucket_config(&bucket, cairn_types::bucket::ConfigAspect::Notification)
        .await
        .unwrap()
        .unwrap();
    assert!(!stored.0.contains(sentinel));
    let parsed: cairn_types::NotificationConfig = serde_json::from_str(&stored.0).unwrap();
    assert!(matches!(
        parsed.endpoints[0].secret,
        Some(cairn_types::WebhookSecret::Sealed(_))
    ));
}

#[tokio::test]
async fn bucket_config_get_reflects_aspects() {
    let h = harness().await;
    let a = admin();
    make_bucket(&h, &a, "cfg").await;

    // Initially every aspect is null and state is the bucket defaults.
    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/cfg/config",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::OK);
    let v = json(&resp);
    assert_eq!(v["versioning"], "unversioned");
    assert_eq!(v["ownership_mode"], "bucket-owner-enforced");
    assert!(v["quota_bytes"].is_null());
    assert!(v["policy"].is_null());
    assert!(v["cors"].is_null());
    assert!(v["tagging"].is_null());
    assert!(v["lifecycle"].is_null());
    assert!(v["acl"].is_null());
    assert!(v["public_access_block"].is_null());
    assert!(v["object_ttl"].is_null());

    // Missing bucket -> 404.
    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/missing/config",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NOT_FOUND);

    // Non-admin -> 403.
    let m = member();
    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/cfg/config",
            &[],
            Some(&m),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn set_versioning_updates_state() {
    let h = harness().await;
    let a = admin();
    make_bucket(&h, &a, "vers").await;

    let resp = h
        .svc
        .handle(
            &Method::PUT,
            "/buckets/vers/versioning",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"status":"Enabled"}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NO_CONTENT);
    assert!(resp.body.is_empty());

    let b = h
        .meta
        .get_bucket(&BucketName::parse("vers").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(b.versioning, VersioningState::Enabled);

    // Suspended round-trips through the config view.
    h.svc
        .handle(
            &Method::PUT,
            "/buckets/vers/versioning",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"status":"Suspended"}"#),
        )
        .await;
    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/vers/config",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(json(&resp)["versioning"], "suspended");

    // Bad status -> 400.
    let resp = h
        .svc
        .handle(
            &Method::PUT,
            "/buckets/vers/versioning",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"status":"On"}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::BAD_REQUEST);

    // Missing bucket -> 404.
    let resp = h
        .svc
        .handle(
            &Method::PUT,
            "/buckets/nope/versioning",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"status":"Enabled"}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NOT_FOUND);

    // Non-admin -> 403.
    let m = member();
    let resp = h
        .svc
        .handle(
            &Method::PUT,
            "/buckets/vers/versioning",
            &[],
            Some(&m),
            Bytes::from_static(br#"{"status":"Enabled"}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn object_lock_bucket_versioning_cannot_be_suspended_through_control_plane() {
    let h = harness().await;
    let a = admin();
    create_lock_bucket(&h, "worm-versioning", &a).await;

    for status in ["Suspended", "Unversioned"] {
        let response = h
            .svc
            .handle(
                &Method::PUT,
                "/buckets/worm-versioning/versioning",
                &[],
                Some(&a),
                Bytes::from(serde_json::to_vec(&serde_json::json!({ "status": status })).unwrap()),
            )
            .await;
        assert_eq!(response.status, StatusCode::CONFLICT, "{status}");
    }

    let bucket = h
        .meta
        .get_bucket(&BucketName::parse("worm-versioning").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(bucket.versioning, VersioningState::Enabled);
}

#[tokio::test]
async fn set_quota_is_accepted() {
    let h = harness().await;
    let a = admin();
    make_bucket(&h, &a, "quota").await;

    let resp = h
        .svc
        .handle(
            &Method::PUT,
            "/buckets/quota/quota",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"quota_bytes":1048576}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NO_CONTENT);

    // Clearing the quota (null) is also accepted.
    let resp = h
        .svc
        .handle(
            &Method::PUT,
            "/buckets/quota/quota",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"quota_bytes":null}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NO_CONTENT);

    // Bad body -> 400.
    let resp = h
        .svc
        .handle(
            &Method::PUT,
            "/buckets/quota/quota",
            &[],
            Some(&a),
            Bytes::from_static(b"not json"),
        )
        .await;
    assert_eq!(resp.status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn policy_put_validates_and_get_round_trips() {
    let h = harness().await;
    let a = admin();
    make_bucket(&h, &a, "pol").await;

    let policy = br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::pol/*"}]}"#;
    let resp = h
        .svc
        .handle(
            &Method::PUT,
            "/buckets/pol/policy",
            &[],
            Some(&a),
            Bytes::from_static(policy),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NO_CONTENT);

    // The stored policy is surfaced as structured JSON by the config view.
    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/pol/config",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    let v = json(&resp);
    assert_eq!(v["policy"]["Version"], "2012-10-17");

    // A malformed policy is rejected at the edge -> 400, and is not stored.
    let resp = h
        .svc
        .handle(
            &Method::PUT,
            "/buckets/pol/policy",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"not":"a policy"}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::BAD_REQUEST);
    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/pol/config",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    // The earlier valid policy still stands.
    assert_eq!(json(&resp)["policy"]["Version"], "2012-10-17");

    // Delete clears it.
    let resp = h
        .svc
        .handle(
            &Method::DELETE,
            "/buckets/pol/policy",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NO_CONTENT);
    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/pol/config",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert!(json(&resp)["policy"].is_null());

    // Non-admin cannot set a policy.
    let m = member();
    let resp = h
        .svc
        .handle(
            &Method::PUT,
            "/buckets/pol/policy",
            &[],
            Some(&m),
            Bytes::from_static(policy),
        )
        .await;
    assert_eq!(resp.status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn control_policy_write_rejects_public_policy_when_block_public_policy_is_enabled() {
    let h = harness().await;
    let a = admin();
    make_bucket(&h, &a, "polbpa").await;
    h.meta
        .submit(Mutation::SetBucketConfig {
            bucket: BucketName::parse("polbpa").unwrap(),
            aspect: cairn_types::bucket::ConfigAspect::PublicAccessBlock,
            doc: Some(cairn_types::bucket::ConfigDoc(
                r#"{"block_public_acls":false,"ignore_public_acls":false,"block_public_policy":true,"restrict_public_buckets":false}"#.to_owned(),
            )),
        })
        .await
        .unwrap();
    let public = br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::polbpa/*"}]}"#;
    let resp = h
        .svc
        .handle(
            &Method::PUT,
            "/buckets/polbpa/policy",
            &[],
            Some(&a),
            Bytes::from_static(public),
        )
        .await;
    assert_eq!(resp.status, StatusCode::FORBIDDEN);
    // The rejected public policy was not stored.
    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/polbpa/config",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert!(json(&resp)["policy"].is_null());

    // A non-public policy remains allowed under BlockPublicPolicy.
    let scoped = br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"bob"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::polbpa/*"}]}"#;
    let resp = h
        .svc
        .handle(
            &Method::PUT,
            "/buckets/polbpa/policy",
            &[],
            Some(&a),
            Bytes::from_static(scoped),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NO_CONTENT);
}

/// Create a user via the API and return (id, access_key_id).
async fn create_member(h: &Harness, a: &Principal) -> (String, String) {
    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/users",
            &[],
            Some(a),
            Bytes::from_static(br#"{"display_name":"Carol","role":"member"}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::CREATED);
    let v = json(&resp);
    (
        v["id"].as_str().unwrap().to_owned(),
        v["bearer_access_key_id"].as_str().unwrap().to_owned(),
    )
}

#[tokio::test]
async fn patch_user_changes_role_and_deactivates() {
    let h = harness().await;
    let a = admin();
    let (id, key_id) = create_member(&h, &a).await;

    // Promote to administrator.
    let resp = h
        .svc
        .handle(
            &Method::PATCH,
            &format!("/users/{id}"),
            &[],
            Some(&a),
            Bytes::from_static(br#"{"role":"administrator"}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::OK);
    let v = json(&resp);
    assert_eq!(v["role"], "administrator");
    assert_eq!(v["is_active"], true);

    // The change is durable and preserved the credential (bearer key unchanged).
    let stored = h.meta.user_by_bearer_key(&key_id).await.unwrap().unwrap();
    assert_eq!(stored.user.role, Role::Administrator);

    // Seed a second active administrator so deactivating `id` below isn't blocked by the
    // last-active-admin break-glass guard (which now also covers PATCH).
    let (id2, _) = create_member(&h, &a).await;
    let resp = h
        .svc
        .handle(
            &Method::PATCH,
            &format!("/users/{id2}"),
            &[],
            Some(&a),
            Bytes::from_static(br#"{"role":"administrator"}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::OK);

    // Deactivate.
    let resp = h
        .svc
        .handle(
            &Method::PATCH,
            &format!("/users/{id}"),
            &[],
            Some(&a),
            Bytes::from_static(br#"{"is_active":false}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::OK);
    assert_eq!(json(&resp)["is_active"], false);
    let stored = h.meta.user_by_bearer_key(&key_id).await.unwrap().unwrap();
    assert!(!stored.user.is_active);

    // Empty patch -> 400.
    let resp = h
        .svc
        .handle(
            &Method::PATCH,
            &format!("/users/{id}"),
            &[],
            Some(&a),
            Bytes::from_static(b"{}"),
        )
        .await;
    assert_eq!(resp.status, StatusCode::BAD_REQUEST);

    // Bad role -> 400.
    let resp = h
        .svc
        .handle(
            &Method::PATCH,
            &format!("/users/{id}"),
            &[],
            Some(&a),
            Bytes::from_static(br#"{"role":"root"}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::BAD_REQUEST);

    // Unknown user -> 404.
    let resp = h
        .svc
        .handle(
            &Method::PATCH,
            "/users/does-not-exist",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"is_active":false}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NOT_FOUND);

    // Non-admin -> 403.
    let m = member();
    let resp = h
        .svc
        .handle(
            &Method::PATCH,
            &format!("/users/{id}"),
            &[],
            Some(&m),
            Bytes::from_static(br#"{"is_active":true}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::FORBIDDEN);
}

/// Audit 2026-07: PATCH /users must enforce the same break-glass guards as DELETE — a deactivation
/// or demotion can strand the control plane exactly like a delete. Before the fix patch_user had
/// none of these guards.
#[tokio::test]
async fn patch_user_cannot_strand_the_control_plane() {
    let h = harness().await;
    let a = admin();

    // Promote a member so it is the only active administrator in the store.
    let (id, _) = create_member(&h, &a).await;
    let path = format!("/users/{id}");
    let patch = |body: &'static [u8]| {
        h.svc.handle(
            &Method::PATCH,
            &path,
            &[],
            Some(&a),
            Bytes::from_static(body),
        )
    };
    assert_eq!(
        patch(br#"{"role":"administrator"}"#).await.status,
        StatusCode::OK
    );

    // Deactivating the last active administrator is refused.
    assert_eq!(
        patch(br#"{"is_active":false}"#).await.status,
        StatusCode::BAD_REQUEST,
        "deactivating the last admin must be blocked"
    );
    // Demoting the last active administrator to member is refused.
    assert_eq!(
        patch(br#"{"role":"member"}"#).await.status,
        StatusCode::BAD_REQUEST,
        "demoting the last admin must be blocked"
    );

    // A self-patch that removes the caller's own admin access is refused (self-lockout). Build a
    // principal whose user_id matches the target and drive a self-deactivation.
    let self_principal = Principal {
        user_id: UserId(id.clone()),
        display_name: "self".to_owned(),
        access_key_id: "cairn_self".to_owned(),
        role: Role::Administrator,
        method: AuthMethod::Bearer,
        chunk_signing: None,
        user_policy: None,
        is_session: false,
    };
    let resp = h
        .svc
        .handle(
            &Method::PATCH,
            &format!("/users/{id}"),
            &[],
            Some(&self_principal),
            Bytes::from_static(br#"{"is_active":false}"#),
        )
        .await;
    assert_eq!(
        resp.status,
        StatusCode::BAD_REQUEST,
        "self-deactivation must be blocked"
    );

    // The target is still an active administrator — none of the rejected patches took effect.
    let users = h.meta.list_users().await.unwrap();
    let target = users
        .iter()
        .find(|u| u.id == UserId(id.clone()))
        .expect("target user still present");
    assert!(target.is_active && target.role == Role::Administrator);
}

#[tokio::test]
async fn rotate_credentials_mints_new_secret() {
    let h = harness().await;
    let a = admin();
    let (id, key_id) = create_member(&h, &a).await;
    let before = h.meta.user_by_bearer_key(&key_id).await.unwrap().unwrap();

    let resp = h
        .svc
        .handle(
            &Method::POST,
            &format!("/users/{id}/rotate-credentials"),
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::OK);
    let v = json(&resp);
    assert_eq!(v["bearer_access_key_id"], key_id.as_str());
    let new_secret = v["bearer_secret"].as_str().unwrap();
    assert!(!new_secret.is_empty());

    // The stored hash now matches the freshly returned secret, and differs from before.
    let after = h.meta.user_by_bearer_key(&key_id).await.unwrap().unwrap();
    assert_eq!(
        after.secret_hash,
        cairn_auth::hash_bearer_secret(new_secret)
    );
    assert_ne!(after.secret_hash, before.secret_hash);

    // Unknown user -> 404.
    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/users/nobody/rotate-credentials",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NOT_FOUND);

    // Non-admin -> 403.
    let m = member();
    let resp = h
        .svc
        .handle(
            &Method::POST,
            &format!("/users/{id}/rotate-credentials"),
            &[],
            Some(&m),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn failed_replication_lists_empty_and_is_gated() {
    let h = harness().await;
    let a = admin();

    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/replication/failed",
            &[("limit".to_owned(), "10".to_owned())],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::OK);
    let v = json(&resp);
    assert!(v["entries"].as_array().unwrap().is_empty());

    // Non-admin -> 403.
    let m = member();
    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/replication/failed",
            &[],
            Some(&m),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn failed_replication_reflects_a_planted_terminal_entry() {
    let mut replication_claims = cairn_types::testing::ReplicationClaims::default();
    let h = harness().await;
    let a = admin();
    make_bucket(&h, &a, "repl").await;

    // Plant a replication outbox entry by committing a version that carries it, then mark it
    // terminally failed the way the replication engine does (next_attempt_at = None).
    let bucket = BucketName::parse("repl").unwrap();
    let key = ObjectKey::parse("photo.jpg").unwrap();
    let version = VersionId::from_string("00000001".to_owned());
    let entry = cairn_types::meta::OutboxEntry {
        claim_token: None,
        enqueued_at: cairn_types::time::Timestamp(0),
        id: "outbox-1".to_owned(),
        bucket: bucket.clone(),
        key: key.clone(),
        version_id: version.clone(),
        operation: cairn_types::meta::ReplicationOp::ObjectCreate,
        rule_id: "rule-1".to_owned(),
        target_arn: None,
        attempts: 0,
        next_attempt_at: cairn_types::time::Timestamp(0),
        status: cairn_types::meta::ReplicationStatus::Pending,
        last_error: None,
        priority: 0,
        lease_until: None,
    };
    let now = h.clock.now();
    let row = ObjectVersionRow {
        id: uuid::Uuid::new_v4().simple().to_string(),
        bucket: bucket.clone(),
        key: key.clone(),
        version_id: version.clone(),
        is_latest: true,
        is_delete_marker: false,
        size_logical: 4,
        size_physical: 4,
        etag: ETag::from_md5_hex("deadbeef".to_owned()),
        content_type: "image/jpeg".to_owned(),
        content_encoding: None,
        cache_control: None,
        content_disposition: None,
        content_language: None,
        expires: None,
        expire_at: None,
        storage_path: Some(cairn_types::id::StoragePath::from_string(format!(
            "repl/{}",
            StorageToken::generate().as_str()
        ))),
        compression: CompressionDescriptor::Uncompressed,
        storage_class: StorageClass::Standard,
        cold_locator: None,
        owner_id: UserId("admin".to_owned()),
        user_metadata: Vec::new(),
        acl: None,
        checksums: Vec::new(),
        sse_descriptor: None,
        replication_status: Some(cairn_types::meta::ReplicationStatus::Pending),
        internal_blake3: None,
        internal_sha256: None,
        replicated_at: None,
        created_at: now,
        updated_at: now,
        multipart_parts: None,
    };
    h.meta
        .submit_fixture(
            &h.fixture,
            Mutation::PutObjectVersion {
                row: Box::new(row),
                precondition: Precondition::default(),
                initial_state: cairn_types::InitialObjectState::default(),
                replication: vec![entry],
            },
        )
        .await
        .unwrap();
    h.meta
        .submit(Mutation::MarkReplicationFailed {
            claim_token: replication_claims
                .take(&*h.meta, "outbox-1", cairn_types::Timestamp(1))
                .await,
            now: cairn_types::Timestamp(1),
            id: "outbox-1".to_owned(),
            error: "destination unreachable".to_owned(),
            next_attempt_at: None,
        })
        .await
        .unwrap();

    // The endpoint now reports the terminal entry with its real fields.
    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/replication/failed",
            &[("limit".to_owned(), "10".to_owned())],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::OK);
    let v = json(&resp);
    let entries = v["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["bucket"], "repl");
    assert_eq!(entries[0]["key"], "photo.jpg");
    assert_eq!(entries[0]["version_id"], "00000001");
    assert_eq!(entries[0]["error"], "destination unreachable");
    assert_eq!(entries[0]["attempts"], 1);
    assert!(entries[0]["next_attempt_at_ms"].is_i64());
}

#[tokio::test]
async fn config_reports_a_set_quota() {
    let h = harness().await;
    let a = admin();
    make_bucket(&h, &a, "limited").await;

    // Before any quota is set the config view reports null.
    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/limited/config",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert!(json(&resp)["quota_bytes"].is_null());

    // Set a quota through the management endpoint.
    let resp = h
        .svc
        .handle(
            &Method::PUT,
            "/buckets/limited/quota",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"quota_bytes":1048576}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NO_CONTENT);

    // The config view now reports the configured quota via get_bucket_quota.
    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/limited/config",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::OK);
    assert_eq!(json(&resp)["quota_bytes"], 1_048_576);

    // Clearing the quota returns the config view to null.
    h.svc
        .handle(
            &Method::PUT,
            "/buckets/limited/quota",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"quota_bytes":null}"#),
        )
        .await;
    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/limited/config",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert!(json(&resp)["quota_bytes"].is_null());
}

#[tokio::test]
async fn config_mutations_record_activity() {
    let h = harness().await;
    let a = admin();
    make_bucket(&h, &a, "audit").await;
    h.svc
        .handle(
            &Method::PUT,
            "/buckets/audit/versioning",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"status":"Enabled"}"#),
        )
        .await;

    let resp = h
        .svc
        .handle(&Method::GET, "/activity", &[], Some(&a), Bytes::new())
        .await;
    let v = json(&resp);
    let actions: Vec<&str> = v["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["action"].as_str().unwrap())
        .collect();
    assert!(actions.contains(&"SetVersioning"));
}

#[tokio::test]
async fn health_reflects_store_readiness() {
    let h = harness().await;
    // A working store probes ready.
    let resp = h
        .svc
        .handle(&Method::GET, "/health", &[], None, Bytes::new())
        .await;
    assert_eq!(resp.status, StatusCode::OK);
    let v = json(&resp);
    assert_eq!(v["status"], "ok");
    assert_eq!(v["ready"], true);

    // Every control response, including the unauthenticated health probe, carries a request id.
    assert!(!resp.request_id.is_empty());
}

#[tokio::test]
async fn error_envelope_and_response_carry_request_id() {
    let h = harness().await;
    let a = admin();

    // An error path: a 404 envelope carries a non-empty request_id that matches the response field.
    let resp = h
        .svc
        .handle(&Method::GET, "/nope/nowhere", &[], Some(&a), Bytes::new())
        .await;
    assert_eq!(resp.status, StatusCode::NOT_FOUND);
    assert!(!resp.request_id.is_empty());
    let v = json(&resp);
    assert_eq!(v["error"], "not found");
    assert_eq!(v["request_id"], resp.request_id.as_str());

    // A success path also carries a request id (on the response, for the header).
    let resp = h
        .svc
        .handle(&Method::GET, "/health", &[], Some(&a), Bytes::new())
        .await;
    assert!(!resp.request_id.is_empty());

    // Two requests get distinct ids.
    let r1 = h
        .svc
        .handle(&Method::GET, "/health", &[], None, Bytes::new())
        .await;
    let r2 = h
        .svc
        .handle(&Method::GET, "/health", &[], None, Bytes::new())
        .await;
    assert_ne!(r1.request_id, r2.request_id);
}

#[tokio::test]
async fn record_activity_populates_actor() {
    let h = harness().await;
    let a = admin();
    make_bucket(&h, &a, "audited").await;

    // The recorded activity entry names the acting administrator by access-key id.
    let entries = h.meta.list_activity(100).await.unwrap();
    let create = entries
        .iter()
        .find(|e| e.action == "CreateBucket")
        .expect("CreateBucket activity entry");
    assert_eq!(create.actor.as_deref(), Some("cairn_admin"));
}

#[tokio::test]
async fn set_user_quota_is_accepted_and_gated() {
    let h = harness().await;
    let a = admin();
    let (id, _key) = create_member(&h, &a).await;

    // Set a quota.
    let resp = h
        .svc
        .handle(
            &Method::PUT,
            &format!("/users/{id}/quota"),
            &[],
            Some(&a),
            Bytes::from_static(br#"{"quota_bytes":1048576}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NO_CONTENT);

    // Clear it (null).
    let resp = h
        .svc
        .handle(
            &Method::PUT,
            &format!("/users/{id}/quota"),
            &[],
            Some(&a),
            Bytes::from_static(br#"{"quota_bytes":null}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NO_CONTENT);

    // Unknown user -> 404.
    let resp = h
        .svc
        .handle(
            &Method::PUT,
            "/users/nobody/quota",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"quota_bytes":1}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NOT_FOUND);

    // Bad body -> 400.
    let resp = h
        .svc
        .handle(
            &Method::PUT,
            &format!("/users/{id}/quota"),
            &[],
            Some(&a),
            Bytes::from_static(b"not json"),
        )
        .await;
    assert_eq!(resp.status, StatusCode::BAD_REQUEST);

    // Non-admin -> 403.
    let m = member();
    let resp = h
        .svc
        .handle(
            &Method::PUT,
            &format!("/users/{id}/quota"),
            &[],
            Some(&m),
            Bytes::from_static(br#"{"quota_bytes":1}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn create_user_with_replication_policy_attaches_it() {
    let h = harness().await;
    let a = admin();
    make_bucket(&h, &a, "mirror").await;

    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/users",
            &[],
            Some(&a),
            Bytes::from_static(
                br#"{"display_name":"Replicator","role":"member","replication_policy_bucket":"mirror"}"#,
            ),
        )
        .await;
    assert_eq!(resp.status, StatusCode::CREATED);
    let id = json(&resp)["id"].as_str().unwrap().to_owned();

    // The canned policy grants the two inbound replication actions plus the exact object readback
    // action used by `replication audit --verify`, all on destination objects.
    let resp = h
        .svc
        .handle(
            &Method::GET,
            &format!("/users/{id}/policy"),
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::OK);
    let v = json(&resp);
    let actions: Vec<&str> = v["policy"]["Statement"][0]["Action"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x.as_str().unwrap())
        .collect();
    assert!(actions.contains(&"s3:ReplicateObject"));
    assert!(actions.contains(&"s3:ReplicateDelete"));
    assert!(actions.contains(&"s3:GetObject"));
    assert_eq!(
        actions.len(),
        3,
        "a destination credential must not receive ordinary write or bucket-wide authority"
    );
    assert!(!actions.contains(&"s3:PutObject"));
    assert!(!actions.contains(&"s3:DeleteObject"));
    assert_eq!(
        v["policy"]["Statement"][0]["Resource"].as_str(),
        Some("arn:aws:s3:::mirror/*")
    );

    // A bad destination bucket name -> 400 (and no user is half-provisioned).
    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/users",
            &[],
            Some(&a),
            Bytes::from_static(
                br#"{"display_name":"X","role":"member","replication_policy_bucket":"A"}"#,
            ),
        )
        .await;
    assert_eq!(resp.status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn import_job_lifecycle_and_secret_never_echoed() {
    let h = harness().await;
    let a = admin();

    // Create an import job — the source secret is sealed and must never appear in any response.
    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/imports",
            &[],
            Some(&a),
            Bytes::from_static(
                br#"{"source_endpoint":"https://minio.example:9000","source_region":"us-east-1","access_key":"AKSRC","secret":"super-secret-import","buckets":[{"source":"photos","dest":"gallery"}],"workers":8}"#,
            ),
        )
        .await;
    assert_eq!(resp.status, StatusCode::CREATED);
    let id = json(&resp)["id"].as_str().unwrap().to_owned();
    let leaked = |body: &[u8]| {
        body.windows(b"super-secret-import".len())
            .any(|w| w == b"super-secret-import")
    };
    assert!(!leaked(&resp.body), "create response leaked the secret");

    // List: secret-free, shows the source access key + pending state.
    let resp = h
        .svc
        .handle(&Method::GET, "/imports", &[], Some(&a), Bytes::new())
        .await;
    assert_eq!(resp.status, StatusCode::OK);
    let v = json(&resp);
    let jobs = v["jobs"].as_array().unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0]["id"], id.as_str());
    assert_eq!(jobs[0]["access_key_id"], "AKSRC");
    assert_eq!(jobs[0]["state"], "pending");
    assert!(!leaked(&resp.body), "list response leaked the secret");

    // Detail: per-bucket mapping present (dest override honoured).
    let resp = h
        .svc
        .handle(
            &Method::GET,
            &format!("/imports/{id}"),
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::OK);
    let v = json(&resp);
    let buckets = v["buckets"].as_array().unwrap();
    assert_eq!(buckets.len(), 1);
    assert_eq!(buckets[0]["source_bucket"], "photos");
    assert_eq!(buckets[0]["dest_bucket"], "gallery");

    // Cancel → the job moves to cancelled.
    let resp = h
        .svc
        .handle(
            &Method::DELETE,
            &format!("/imports/{id}"),
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NO_CONTENT);
    let resp = h
        .svc
        .handle(
            &Method::GET,
            &format!("/imports/{id}"),
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(json(&resp)["state"], "cancelled");

    // An internal source endpoint is refused up front (SSRF guard).
    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/imports",
            &[],
            Some(&a),
            Bytes::from_static(
                br#"{"source_endpoint":"http://169.254.169.254","source_region":"us-east-1","access_key":"AK","secret":"x","buckets":[]}"#,
            ),
        )
        .await;
    assert_eq!(resp.status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn import_history_is_large_safe_and_keyset_paginated() {
    let h = harness().await;
    let a = admin();
    // One shared millisecond deliberately forces the id tie-breaker to carry every page boundary.
    // More than the hard ceiling proves the default API response cannot grow with history.
    for i in 0..1_205 {
        h.meta
            .submit(Mutation::CreateImportJob(Box::new(ImportJobRecord {
                id: format!("job-{i:04}"),
                source_endpoint: "https://source.example".to_owned(),
                source_region: "us-east-1".to_owned(),
                access_key_id: "AKSRC".to_owned(),
                secret_ciphertext: vec![1, 2, 3],
                secret_nonce: None,
                ca_cert_pem: None,
                insecure_skip_verify: false,
                workers: 8,
                state: ImportState::Completed,
                buckets: Vec::new(),
                objects_done: i,
                objects_total: i,
                bytes_done: i,
                bytes_total: i,
                last_error: None,
                lease_until: None,
                created_at: cairn_types::Timestamp(1_000),
                updated_at: cairn_types::Timestamp(2_000),
            })))
            .await
            .unwrap();
    }

    let first = h
        .svc
        .handle(&Method::GET, "/imports", &[], Some(&a), Bytes::new())
        .await;
    assert_eq!(first.status, StatusCode::OK);
    let first = json(&first);
    assert_eq!(first["jobs"].as_array().unwrap().len(), 1_000);
    assert!(first["next_cursor"].as_str().is_some());

    let mut cursor: Option<String> = None;
    let mut ids = Vec::new();
    for _ in 0..10 {
        let mut query = vec![("limit".to_owned(), "137".to_owned())];
        if let Some(cursor) = cursor.take() {
            query.push(("cursor".to_owned(), cursor));
        }
        let response = h
            .svc
            .handle(&Method::GET, "/imports", &query, Some(&a), Bytes::new())
            .await;
        assert_eq!(response.status, StatusCode::OK);
        let page = json(&response);
        let jobs = page["jobs"].as_array().unwrap();
        assert!(jobs.len() <= 137);
        ids.extend(
            jobs.iter()
                .map(|job| job["id"].as_str().unwrap().to_owned()),
        );
        cursor = page["next_cursor"].as_str().map(str::to_owned);
        if cursor.is_none() {
            break;
        }
    }
    let expected: Vec<String> = (0..1_205).rev().map(|i| format!("job-{i:04}")).collect();
    assert_eq!(
        ids, expected,
        "keyset pages must neither skip nor repeat ties"
    );

    for query in [
        vec![("limit".to_owned(), "0".to_owned())],
        vec![("limit".to_owned(), "1001".to_owned())],
        vec![("limit".to_owned(), "not-a-number".to_owned())],
        vec![("cursor".to_owned(), "malformed".to_owned())],
    ] {
        let response = h
            .svc
            .handle(&Method::GET, "/imports", &query, Some(&a), Bytes::new())
            .await;
        assert_eq!(response.status, StatusCode::BAD_REQUEST);
    }

    assert_eq!(
        h.meta
            .submit(Mutation::PruneImportJobs {
                before_ms: 3_000,
                limit: 1_000,
            })
            .await
            .unwrap(),
        MutationOutcome::ImportJobsPruned(1_000)
    );
    let remaining = h
        .svc
        .handle(&Method::GET, "/imports", &[], Some(&a), Bytes::new())
        .await;
    let remaining = json(&remaining);
    assert_eq!(remaining["jobs"].as_array().unwrap().len(), 205);
    assert!(
        remaining["next_cursor"].is_null(),
        "one capped prune must leave the over-batch tail for a later heartbeat"
    );
}

#[tokio::test]
async fn probe_source_buckets_validates_and_guards() {
    // The "Fetch buckets" probe reuses the create-import connection validation: it rejects missing
    // fields, the CA-⊕-skip-verify conflict, and an internal endpoint (SSRF) — all before any
    // outbound dial — and never leaks the transient secret in the rejection body.
    let h = harness().await;
    let a = admin();
    let leaked = |body: &[u8]| body.windows(b"leak-me".len()).any(|w| w == b"leak-me");

    // Missing required fields → 400.
    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/imports/source/buckets",
            &[],
            Some(&a),
            Bytes::from_static(
                br#"{"source_endpoint":"","source_region":"us-east-1","access_key":"AK","secret":"leak-me"}"#,
            ),
        )
        .await;
    assert_eq!(resp.status, StatusCode::BAD_REQUEST);
    assert!(!leaked(&resp.body), "probe validation leaked the secret");

    // CA certificate and skip-verify are mutually exclusive → 400.
    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/imports/source/buckets",
            &[],
            Some(&a),
            Bytes::from_static(
                br#"{"source_endpoint":"https://s3.example:9000","source_region":"us-east-1","access_key":"AK","secret":"leak-me","ca_cert":"-----BEGIN CERTIFICATE-----\nx\n-----END CERTIFICATE-----","insecure_skip_verify":true}"#,
            ),
        )
        .await;
    assert_eq!(resp.status, StatusCode::BAD_REQUEST);
    assert!(
        !leaked(&resp.body),
        "probe conflict check leaked the secret"
    );

    // An internal endpoint literal is refused by the SSRF guard, before any dial.
    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/imports/source/buckets",
            &[],
            Some(&a),
            Bytes::from_static(
                br#"{"source_endpoint":"http://169.254.169.254","source_region":"us-east-1","access_key":"AK","secret":"leak-me"}"#,
            ),
        )
        .await;
    assert_eq!(resp.status, StatusCode::BAD_REQUEST);
    assert!(
        !leaked(&resp.body),
        "probe SSRF rejection leaked the secret"
    );

    // The probe is admin-gated for free: an anonymous caller is refused.
    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/imports/source/buckets",
            &[],
            None,
            Bytes::from_static(
                br#"{"source_endpoint":"https://s3.example:9000","source_region":"us-east-1","access_key":"AK","secret":"leak-me"}"#,
            ),
        )
        .await;
    assert_eq!(resp.status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn replication_target_rejects_internal_endpoint() {
    // The SSRF guard (enforcing by default) must refuse a target whose endpoint is an internal IP
    // literal — otherwise it could be pointed at the node's own loopback or the cloud-metadata
    // service (ARCH 27). The secret must not leak in the rejection.
    let h = harness().await;
    let a = admin();
    make_bucket(&h, &a, "src").await;
    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/buckets/src/replication/targets",
            &[],
            Some(&a),
            Bytes::from_static(
                br#"{"endpoint":"http://169.254.169.254","region":"us-east-1","dest_bucket":"mirror","access_key":"AK","secret":"sekret-cred"}"#,
            ),
        )
        .await;
    assert_eq!(resp.status, StatusCode::BAD_REQUEST);
    assert!(
        !resp
            .body
            .windows(b"sekret-cred".len())
            .any(|w| w == b"sekret-cred")
    );
}

#[tokio::test]
async fn replication_target_add_list_hides_secret_and_delete_round_trip() {
    let h = harness().await;
    let a = admin();
    make_bucket(&h, &a, "src").await;

    // Add a target.
    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/buckets/src/replication/targets",
            &[],
            Some(&a),
            Bytes::from_static(
                br#"{"endpoint":"https://peer.example.com:9000","region":"us-west-2","dest_bucket":"mirror","access_key":"AKIDPEER","secret":"super-secret-key"}"#,
            ),
        )
        .await;
    assert_eq!(resp.status, StatusCode::CREATED);
    let v = json(&resp);
    let arn = v["arn"].as_str().unwrap().to_owned();
    assert!(arn.starts_with("arn:cairn:replication:us-west-2:"));
    assert!(arn.ends_with(":mirror"));
    // The creation response must NOT echo the secret.
    assert!(
        !resp
            .body
            .windows(b"super-secret-key".len())
            .any(|w| w == b"super-secret-key")
    );

    // List shows the target WITHOUT any secret material.
    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/src/replication/targets",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::OK);
    let v = json(&resp);
    let targets = v["targets"].as_array().unwrap();
    assert_eq!(targets.len(), 1);
    assert_eq!(targets[0]["arn"], arn.as_str());
    assert_eq!(targets[0]["endpoint"], "https://peer.example.com:9000");
    assert_eq!(targets[0]["region"], "us-west-2");
    assert_eq!(targets[0]["dest_bucket"], "mirror");
    assert_eq!(targets[0]["access_key_id"], "AKIDPEER");
    // No secret field of any name leaks into the listing.
    assert!(targets[0].get("secret").is_none());
    assert!(targets[0].get("secret_ciphertext").is_none());
    assert!(
        !resp
            .body
            .windows(b"super-secret-key".len())
            .any(|w| w == b"super-secret-key")
    );

    // Delete by ARN -> 204, and the list is empty again.
    let resp = h
        .svc
        .handle(
            &Method::DELETE,
            &format!("/buckets/src/replication/targets/{arn}"),
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NO_CONTENT);

    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/src/replication/targets",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert!(json(&resp)["targets"].as_array().unwrap().is_empty());

    // Deleting an unknown ARN -> 404.
    let resp = h
        .svc
        .handle(
            &Method::DELETE,
            "/buckets/src/replication/targets/arn:cairn:replication:x:y:z",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NOT_FOUND);

    // Missing bucket -> 404; non-admin -> 403.
    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/nope/replication/targets",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NOT_FOUND);
    let m = member();
    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/buckets/src/replication/targets",
            &[],
            Some(&m),
            Bytes::from_static(
                br#"{"endpoint":"e","region":"r","dest_bucket":"d","access_key":"k","secret":"s"}"#,
            ),
        )
        .await;
    assert_eq!(resp.status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn replication_retry_endpoint_requeues_failed_for_bucket() {
    let mut replication_claims = cairn_types::testing::ReplicationClaims::default();
    let h = harness().await;
    let a = admin();
    make_bucket(&h, &a, "repl").await;

    // Plant a terminally-failed outbox entry for bucket "repl".
    let bucket = BucketName::parse("repl").unwrap();
    let key = ObjectKey::parse("photo.jpg").unwrap();
    let version = VersionId::from_string("00000001".to_owned());
    let entry = cairn_types::meta::OutboxEntry {
        claim_token: None,
        enqueued_at: cairn_types::time::Timestamp(0),
        id: "outbox-1".to_owned(),
        bucket: bucket.clone(),
        key: key.clone(),
        version_id: version.clone(),
        operation: cairn_types::meta::ReplicationOp::ObjectCreate,
        rule_id: "rule-1".to_owned(),
        target_arn: None,
        attempts: 0,
        next_attempt_at: cairn_types::time::Timestamp(0),
        status: cairn_types::meta::ReplicationStatus::Pending,
        last_error: None,
        priority: 0,
        lease_until: None,
    };
    let now = h.clock.now();
    let row = ObjectVersionRow {
        id: uuid::Uuid::new_v4().simple().to_string(),
        bucket: bucket.clone(),
        key: key.clone(),
        version_id: version.clone(),
        is_latest: true,
        is_delete_marker: false,
        size_logical: 4,
        size_physical: 4,
        etag: ETag::from_md5_hex("deadbeef".to_owned()),
        content_type: "image/jpeg".to_owned(),
        content_encoding: None,
        cache_control: None,
        content_disposition: None,
        content_language: None,
        expires: None,
        expire_at: None,
        storage_path: Some(cairn_types::id::StoragePath::from_string(format!(
            "repl/{}",
            StorageToken::generate().as_str()
        ))),
        compression: CompressionDescriptor::Uncompressed,
        storage_class: StorageClass::Standard,
        cold_locator: None,
        owner_id: UserId("admin".to_owned()),
        user_metadata: Vec::new(),
        acl: None,
        checksums: Vec::new(),
        sse_descriptor: None,
        replication_status: Some(cairn_types::meta::ReplicationStatus::Pending),
        internal_blake3: None,
        internal_sha256: None,
        replicated_at: None,
        created_at: now,
        updated_at: now,
        multipart_parts: None,
    };
    h.meta
        .submit_fixture(
            &h.fixture,
            Mutation::PutObjectVersion {
                row: Box::new(row),
                precondition: Precondition::default(),
                initial_state: cairn_types::InitialObjectState::default(),
                replication: vec![entry],
            },
        )
        .await
        .unwrap();
    let token = replication_claims
        .take(&*h.meta, "outbox-1", cairn_types::Timestamp(1))
        .await;
    for path in ["/buckets/repl/replication/status", "/replication/summary"] {
        let response = h
            .svc
            .handle(&Method::GET, path, &[], Some(&a), Bytes::new())
            .await;
        assert_eq!(response.status, StatusCode::OK);
        let payload = json(&response);
        assert_eq!(payload["pending"], 0);
        assert_eq!(payload["claimed"], 1);
        assert_eq!(payload["by_target"][0]["claimed"], 1);
        assert!(payload["by_target"][0]["target_arn"].is_null());
    }
    h.meta
        .submit(Mutation::MarkReplicationFailed {
            claim_token: token,
            now: cairn_types::Timestamp(1),
            id: "outbox-1".to_owned(),
            error: "destination unreachable".to_owned(),
            next_attempt_at: None,
        })
        .await
        .unwrap();
    // Status reflects the one failed entry with its error.
    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/repl/replication/status",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::OK);
    let v = json(&resp);
    assert_eq!(v["bucket"], "repl");
    assert_eq!(v["failed"], 1);
    assert_eq!(v["recent_errors"][0]["key"], "photo.jpg");
    assert_eq!(v["recent_errors"][0]["error"], "destination unreachable");

    let response = h
        .svc
        .handle(
            &Method::GET,
            "/replication/failed",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    let failure = json(&response);
    assert_eq!(failure["entries"][0]["id"], "outbox-1");
    assert!(failure["entries"][0]["target_arn"].is_null());
    assert!(failure["entries"][0]["next_attempt_at_ms"].is_number());

    // Retry requeues it and reports the observed failed count.
    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/buckets/repl/replication/retry",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::OK);
    let v = json(&resp);
    assert_eq!(v["requeued"], true);
    assert_eq!(v["failed_observed"], 1);

    // After the requeue, the failed list is empty (the entry is pending again).
    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/repl/replication/status",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(json(&resp)["failed"], 0);

    // Non-admin -> 403.
    let m = member();
    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/buckets/repl/replication/retry",
            &[],
            Some(&m),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::FORBIDDEN);
}

// Keep the versioning enum referenced so a future contract change is caught at compile time.
#[test]
fn versioning_variants_exist() {
    let _ = (
        VersioningState::Unversioned,
        VersioningState::Enabled,
        VersioningState::Suspended,
    );
}

#[tokio::test]
async fn user_policy_routes_validate_store_and_surface() {
    let h = harness().await;
    let a = admin();

    // Create a member, capture its id.
    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/users",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"display_name":"Bob","role":"member"}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::CREATED);
    let id = json(&resp)["id"].as_str().unwrap().to_owned();

    // No policy initially: detail surfaces null.
    let resp = h
        .svc
        .handle(
            &Method::GET,
            &format!("/users/{id}"),
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::OK);
    assert!(json(&resp)["policy"].is_null());

    // Malformed policy JSON is rejected at the edge.
    let resp = h
        .svc
        .handle(
            &Method::PUT,
            &format!("/users/{id}/policy"),
            &[],
            Some(&a),
            Bytes::from_static(b"{ not json"),
        )
        .await;
    assert_eq!(resp.status, StatusCode::BAD_REQUEST);

    // A valid Principal-less identity policy is stored and surfaced.
    let doc = br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}]}"#;
    let resp = h
        .svc
        .handle(
            &Method::PUT,
            &format!("/users/{id}/policy"),
            &[],
            Some(&a),
            Bytes::from_static(doc),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NO_CONTENT);

    let resp = h
        .svc
        .handle(
            &Method::GET,
            &format!("/users/{id}/policy"),
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(
        json(&resp)["policy"]["Statement"][0]["Action"],
        "s3:GetObject"
    );
    let resp = h
        .svc
        .handle(
            &Method::GET,
            &format!("/users/{id}"),
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(json(&resp)["policy"]["Statement"][0]["Effect"], "Allow");

    // Detaching clears it.
    let resp = h
        .svc
        .handle(
            &Method::DELETE,
            &format!("/users/{id}/policy"),
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NO_CONTENT);
    let resp = h
        .svc
        .handle(
            &Method::GET,
            &format!("/users/{id}/policy"),
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert!(json(&resp)["policy"].is_null());

    // A non-admin (member) is forbidden from the policy routes.
    let m = member();
    let resp = h
        .svc
        .handle(
            &Method::GET,
            &format!("/users/{id}/policy"),
            &[],
            Some(&m),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::FORBIDDEN);

    // An unknown user is a 404.
    let resp = h
        .svc
        .handle(
            &Method::PUT,
            "/users/nope/policy",
            &[],
            Some(&a),
            Bytes::from_static(doc),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn bucket_encryption_default_round_trips() {
    let h = harness().await;
    let a = admin();
    h.svc
        .handle(
            &Method::POST,
            "/buckets",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"name":"enc"}"#),
        )
        .await;

    // Turn the default on.
    let resp = h
        .svc
        .handle(
            &Method::PUT,
            "/buckets/enc/encryption",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"algorithm":"AES256"}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NO_CONTENT);

    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/enc/config",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    let v = json(&resp);
    assert_eq!(v["encryption"]["algorithm"], "AES256");

    // Unknown algorithm -> 400.
    let resp = h
        .svc
        .handle(
            &Method::PUT,
            "/buckets/enc/encryption",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"algorithm":"ROT13"}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::BAD_REQUEST);

    // Turn it off again.
    let resp = h
        .svc
        .handle(
            &Method::PUT,
            "/buckets/enc/encryption",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"algorithm":"none"}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NO_CONTENT);
    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/enc/config",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert!(json(&resp)["encryption"].is_null());
}

#[tokio::test]
async fn bucket_object_ttl_round_trips() {
    let h = harness().await;
    let a = admin();
    make_bucket(&h, &a, "ttl").await;

    // Off by default.
    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/ttl/config",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert!(json(&resp)["object_ttl"].is_null());

    // Enable with an explicit ceiling.
    let resp = h
        .svc
        .handle(
            &Method::PUT,
            "/buckets/ttl/object-ttl",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"enabled":true,"max_ttl_secs":86400}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NO_CONTENT);
    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/ttl/config",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    let v = json(&resp);
    assert_eq!(v["object_ttl"]["enabled"], true);
    assert_eq!(v["object_ttl"]["max_ttl_secs"], 86400);

    // The ceiling defaults to 365 days when omitted.
    let resp = h
        .svc
        .handle(
            &Method::PUT,
            "/buckets/ttl/object-ttl",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"enabled":true}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NO_CONTENT);
    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/ttl/config",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(json(&resp)["object_ttl"]["max_ttl_secs"], 31_536_000);

    // Below one hour and above ten years are rejected.
    for body in [
        br#"{"enabled":true,"max_ttl_secs":3599}"#.as_slice(),
        br#"{"enabled":true,"max_ttl_secs":315360001}"#.as_slice(),
    ] {
        let resp = h
            .svc
            .handle(
                &Method::PUT,
                "/buckets/ttl/object-ttl",
                &[],
                Some(&a),
                Bytes::copy_from_slice(body),
            )
            .await;
        assert_eq!(resp.status, StatusCode::BAD_REQUEST);
    }

    // Disabling clears the document.
    let resp = h
        .svc
        .handle(
            &Method::PUT,
            "/buckets/ttl/object-ttl",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"enabled":false}"#),
        )
        .await;
    assert_eq!(resp.status, StatusCode::NO_CONTENT);
    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/ttl/config",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert!(json(&resp)["object_ttl"].is_null());
}

#[tokio::test]
async fn list_objects_with_delimiter_folds_folders() {
    let h = harness().await;
    let a = admin();
    h.svc
        .handle(
            &Method::POST,
            "/buckets",
            &[],
            Some(&a),
            Bytes::from_static(br#"{"name":"tree"}"#),
        )
        .await;
    put_object(&h, "tree", "docs/a.txt", b"a").await;
    put_object(&h, "tree", "docs/b.txt", b"b").await;
    put_object(&h, "tree", "img/c.png", b"c").await;
    put_object(&h, "tree", "root.txt", b"r").await;

    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/tree/objects",
            &[("delimiter".to_owned(), "/".to_owned())],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::OK);
    let v = json(&resp);
    let prefixes: Vec<&str> = v["common_prefixes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p.as_str().unwrap())
        .collect();
    assert_eq!(prefixes, vec!["docs/", "img/"]);
    let keys: Vec<&str> = v["objects"]
        .as_array()
        .unwrap()
        .iter()
        .map(|o| o["key"].as_str().unwrap())
        .collect();
    assert_eq!(keys, vec!["root.txt"]);

    // Drilling into a folder: prefix + delimiter lists only that level.
    let resp = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/tree/objects",
            &[
                ("prefix".to_owned(), "docs/".to_owned()),
                ("delimiter".to_owned(), "/".to_owned()),
            ],
            Some(&a),
            Bytes::new(),
        )
        .await;
    let v = json(&resp);
    let keys: Vec<&str> = v["objects"]
        .as_array()
        .unwrap()
        .iter()
        .map(|o| o["key"].as_str().unwrap())
        .collect();
    assert_eq!(keys, vec!["docs/a.txt", "docs/b.txt"]);
    assert!(v["common_prefixes"].as_array().unwrap().is_empty());
}

/// STAGE-2 REPAIR (ARCH 20.5). A version that replicated *successfully but wrongly* — the
/// pre-release-X SSE plaintext seam — leaves a `completed` outbox row under the deterministic
/// backfill id. `EnqueueReplication` is `INSERT OR IGNORE`, so a plain resync inside the outbox
/// retention window silently repairs NOTHING; `?force=true` requeues the terminal rows first, which
/// is what makes the second pass real. This is the whole remediation, so it is gated here.
#[tokio::test]
async fn forced_resync_requeues_completed_work_while_an_unforced_resync_is_a_no_op() {
    let mut replication_claims = cairn_types::testing::ReplicationClaims::default();
    let h = harness().await;
    let a = admin();
    make_bucket(&h, &a, "repl").await;
    let bucket = BucketName::parse("repl").unwrap();
    // Replication requires versioning; resync refuses an unversioned bucket.
    h.meta
        .submit(Mutation::SetVersioning {
            bucket: bucket.clone(),
            state: VersioningState::Enabled,
        })
        .await
        .unwrap();
    // An enabled rule WITH existing-object replication (trap 1 satisfied).
    h.meta
        .submit(Mutation::SetBucketConfig {
            bucket: bucket.clone(),
            aspect: cairn_types::bucket::ConfigAspect::Replication,
            doc: Some(cairn_types::bucket::ConfigDoc(
                r#"<ReplicationConfiguration><Role>r</Role><Rule><ID>r1</ID><Status>Enabled</Status><Prefix></Prefix><Destination><Bucket>arn:aws:s3:::mirror</Bucket></Destination><ExistingObjectReplication><Status>Enabled</Status></ExistingObjectReplication></Rule></ReplicationConfiguration>"#
                    .to_owned(),
            )),
        })
        .await
        .unwrap();

    // An ENCRYPTED version whose backfill entry already reads `completed`.
    let key = ObjectKey::parse("photo.jpg").unwrap();
    let version = VersionId::from_string("00000001".to_owned());
    let id = "backfill:r1:photo.jpg:00000001";
    let entry = cairn_types::meta::OutboxEntry {
        claim_token: None,
        enqueued_at: cairn_types::time::Timestamp(0),
        id: id.to_owned(),
        bucket: bucket.clone(),
        key: key.clone(),
        version_id: version.clone(),
        operation: cairn_types::meta::ReplicationOp::ObjectCreate,
        rule_id: "r1".to_owned(),
        target_arn: None,
        attempts: 0,
        next_attempt_at: cairn_types::time::Timestamp(0),
        status: cairn_types::meta::ReplicationStatus::Pending,
        last_error: None,
        priority: 0,
        lease_until: None,
    };
    let now = h.clock.now();
    let row = ObjectVersionRow {
        id: uuid::Uuid::new_v4().simple().to_string(),
        bucket: bucket.clone(),
        key: key.clone(),
        version_id: version.clone(),
        is_latest: true,
        is_delete_marker: false,
        size_logical: 4,
        size_physical: 4,
        etag: ETag::from_md5_hex("deadbeef".to_owned()),
        content_type: "image/jpeg".to_owned(),
        content_encoding: None,
        cache_control: None,
        content_disposition: None,
        content_language: None,
        expires: None,
        expire_at: None,
        storage_path: Some(cairn_types::id::StoragePath::from_string(format!(
            "repl/{}",
            StorageToken::generate().as_str()
        ))),
        compression: CompressionDescriptor::Uncompressed,
        storage_class: StorageClass::Standard,
        cold_locator: None,
        owner_id: UserId("admin".to_owned()),
        user_metadata: Vec::new(),
        acl: None,
        checksums: Vec::new(),
        sse_descriptor: Some(
            r#"{"alg":"AES256-GCM","wrapped_dek_b64":"AAAA","nonce_b64":""}"#.to_owned(),
        ),
        replication_status: Some(cairn_types::meta::ReplicationStatus::Pending),
        internal_blake3: None,
        internal_sha256: None,
        replicated_at: None,
        created_at: now,
        updated_at: now,
        multipart_parts: None,
    };
    h.meta
        .submit_fixture(
            &h.fixture,
            Mutation::PutObjectVersion {
                row: Box::new(row),
                precondition: Precondition::default(),
                initial_state: cairn_types::InitialObjectState::default(),
                replication: vec![entry],
            },
        )
        .await
        .unwrap();
    replication_claims
        .claim(&*h.meta, 10, cairn_types::time::Timestamp(1))
        .await
        .unwrap();
    h.meta
        .submit(Mutation::MarkReplicationDone {
            claim_token: replication_claims
                .take(&*h.meta, id, cairn_types::time::Timestamp(0))
                .await,
            id: id.to_owned(),
            now: cairn_types::time::Timestamp(0),
        })
        .await
        .unwrap();

    // An UNFORCED resync: accepted, backfill runs, and nothing becomes claimable — the trap.
    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/buckets/repl/replication/resync",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::ACCEPTED);
    assert_eq!(json(&resp)["forced"], false);
    // Let the spawned backfill run to completion.
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
    assert!(
        replication_claims
            .claim(&*h.meta, 10, h.clock.now())
            .await
            .unwrap()
            .is_empty(),
        "INSERT OR IGNORE cannot resurrect a completed entry: an unforced resync repairs nothing"
    );

    // The FORCED resync requeues it, and the version ledger stops claiming it was replicated.
    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/buckets/repl/replication/resync",
            &[("force".to_owned(), "true".to_owned())],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::ACCEPTED);
    let v = json(&resp);
    assert_eq!(v["forced"], true);
    assert_eq!(v["only_encrypted"], true);
    assert_eq!(v["existing_object_replication"], true);
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        h.meta
            .object_replication_status(&bucket, &key, &version)
            .await
            .unwrap(),
        Some(cairn_types::meta::ReplicationStatus::Pending),
        "the durable ledger stops claiming this version is replicated"
    );
    // The requeue schedules at the service clock's `now`, so claim at that instant.
    let claimed = replication_claims
        .claim(&*h.meta, 10, h.clock.now())
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1, "the corrupt version is re-shipped");
    assert_eq!(claimed[0].id, id);
    assert_eq!(claimed[0].attempts, 0);
}

#[tokio::test]
async fn replication_resync_skips_cold_and_archiving_versions_and_enqueues_hot_versions() {
    use cairn_types::archive::{ArchiveState, RestoreState};
    use cairn_types::bucket::{ConfigAspect, ConfigDoc};

    let h = harness().await;
    let a = admin();
    make_bucket(&h, &a, "repl").await;
    let bucket = BucketName::parse("repl").unwrap();
    h.meta
        .submit(Mutation::SetVersioning {
            bucket: bucket.clone(),
            state: VersioningState::Enabled,
        })
        .await
        .unwrap();
    let lifecycle = "<LifecycleConfiguration><Rule><ID>archive</ID><Status>Enabled</Status><Filter><Prefix></Prefix></Filter><Transition><Days>1</Days><StorageClass>GLACIER</StorageClass></Transition></Rule></LifecycleConfiguration>";
    h.meta
        .submit(Mutation::SetBucketConfig {
            bucket: bucket.clone(),
            aspect: ConfigAspect::Lifecycle,
            doc: Some(ConfigDoc(lifecycle.to_owned())),
        })
        .await
        .unwrap();
    let bucket_row = h.meta.get_bucket(&bucket).await.unwrap().unwrap();
    for (name, verified) in [("archiving", false), ("cold", true)] {
        put_object(&h, "repl", name, b"source payload").await;
        let key = ObjectKey::parse(name).unwrap();
        let row = h
            .meta
            .current_version(&bucket, &key)
            .await
            .unwrap()
            .unwrap();
        let mut archive = ArchiveState {
            target: "test-target".to_owned(),
            remote_key: format!("cairn-archive/v1/{}", uuid::Uuid::new_v4().simple()),
            remote_version: None,
            restore: RestoreState::None,
        };
        let reserve = archive
            .update(&bucket_row, &row, Some(lifecycle.to_owned()))
            .unwrap();
        assert!(matches!(
            h.meta.submit(reserve).await.unwrap(),
            MutationOutcome::StorageUpdated { applied: true }
        ));
        if verified {
            let row = h
                .meta
                .current_version(&bucket, &key)
                .await
                .unwrap()
                .unwrap();
            archive.remote_version = Some("verified-remote-version".to_owned());
            let publish = archive
                .update(&bucket_row, &row, Some(lifecycle.to_owned()))
                .unwrap();
            assert!(matches!(
                h.meta.submit(publish).await.unwrap(),
                MutationOutcome::StorageUpdated { applied: true }
            ));
        }
    }
    put_object(&h, "repl", "hot", b"local payload").await;
    // An administrator may turn on replication after archive placement has already changed.
    h.meta
        .submit(Mutation::SetBucketConfig {
            bucket: bucket.clone(),
            aspect: ConfigAspect::Replication,
            doc: Some(ConfigDoc(
                r#"<ReplicationConfiguration><Role>r</Role><Rule><ID>r1</ID><Status>Enabled</Status><Prefix></Prefix><Destination><Bucket>arn:aws:s3:::mirror</Bucket></Destination><ExistingObjectReplication><Status>Enabled</Status></ExistingObjectReplication></Rule></ReplicationConfiguration>"#
                    .to_owned(),
            )),
        })
        .await
        .unwrap();

    let response = h
        .svc
        .handle(
            &Method::POST,
            "/buckets/repl/replication/resync",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    let report = h
        .svc
        .stop_background_tasks(std::time::Duration::from_secs(1))
        .await;
    assert_eq!(report.completed, 1);
    let due = h
        .meta
        .list_due_replication(10, h.clock.now())
        .await
        .unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].key.as_str(), "hot");
    let activity = h.meta.list_activity(10).await.unwrap();
    let skipped: Vec<_> = activity
        .iter()
        .filter(|entry| entry.action == "ResyncReplicationSkippedArchived")
        .collect();
    assert_eq!(skipped.len(), 1, "report skips once per resync");
    assert_eq!(skipped[0].bucket.as_deref(), Some("repl"));
    assert_eq!(skipped[0].actor.as_deref(), Some(a.access_key_id.as_str()));
}

/// Without `?force=true` a bucket whose rules lack `ExistingObjectReplication` is refused outright
/// (TRAP 1). WITH `force` the request is accepted — the requeue half is still worth doing — but the
/// response must say the backfill will enqueue nothing, or the operator reads a success that
/// repaired nothing.
#[tokio::test]
async fn resync_reports_the_existing_object_replication_trap() {
    let h = harness().await;
    let a = admin();
    make_bucket(&h, &a, "repl").await;
    let bucket = BucketName::parse("repl").unwrap();
    h.meta
        .submit(Mutation::SetVersioning {
            bucket: bucket.clone(),
            state: VersioningState::Enabled,
        })
        .await
        .unwrap();
    h.meta
        .submit(Mutation::SetBucketConfig {
            bucket: bucket.clone(),
            aspect: cairn_types::bucket::ConfigAspect::Replication,
            doc: Some(cairn_types::bucket::ConfigDoc(
                r#"<ReplicationConfiguration><Role>r</Role><Rule><ID>r1</ID><Status>Enabled</Status><Prefix></Prefix><Destination><Bucket>arn:aws:s3:::mirror</Bucket></Destination></Rule></ReplicationConfiguration>"#
                    .to_owned(),
            )),
        })
        .await
        .unwrap();

    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/buckets/repl/replication/resync",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::BAD_REQUEST);

    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/buckets/repl/replication/resync",
            &[("force".to_owned(), "true".to_owned())],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::ACCEPTED);
    assert_eq!(
        json(&resp)["existing_object_replication"],
        false,
        "the caller must be told the backfill half will enqueue nothing"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quota_change_waits_for_inflight_object_publication_fence() {
    let h = harness().await;
    let fence = Arc::new(cairn_types::WriteFence::new());
    let svc = h.svc.clone().with_write_fence(fence.clone());
    let admin = admin();
    let body = serde_json::json!({ "name": "quota-fence" });
    let created = svc
        .handle(
            &Method::POST,
            "/buckets",
            &[],
            Some(&admin),
            Bytes::from(serde_json::to_vec(&body).unwrap()),
        )
        .await;
    assert_eq!(created.status, StatusCode::CREATED, "{:?}", json(&created));

    let shared = fence.read_bucket("quota-fence").await;
    let svc_for_task = svc.clone();
    let admin_for_task = admin.clone();
    let set = tokio::spawn(async move {
        svc_for_task
            .handle(
                &Method::PUT,
                "/buckets/quota-fence/quota",
                &[],
                Some(&admin_for_task),
                Bytes::from_static(br#"{"quota_bytes":1}"#),
            )
            .await
    });
    std::thread::sleep(std::time::Duration::from_millis(30));
    assert!(
        !set.is_finished(),
        "quota configuration must wait for the shared publication fence"
    );
    drop(shared);
    let response = set.await.unwrap();
    assert_eq!(
        response.status,
        StatusCode::NO_CONTENT,
        "{:?}",
        json(&response)
    );
    assert_eq!(
        h.meta
            .get_bucket_quota(&BucketName::parse("quota-fence").unwrap())
            .await
            .unwrap(),
        Some(1)
    );
}

/// RUN-02 regression: cancel vs claim is a CAS, not an unconditional overwrite. Cancel reads
/// Pending, a concurrent claim moves the job to Running and installs a run token, cancel's stale
/// CAS misses and retries against Running, and the final state is Cancelled with no stale token;
/// resuming a Running job is refused and a stale progress write is fenced out.
#[tokio::test]
async fn import_cancel_claim_resume_races_are_conditional_and_fenced() {
    use cairn_types::meta::ImportBucketProgress;
    let h = harness().await;
    let a = admin();
    let resp = h
        .svc
        .handle(
            &Method::POST,
            "/imports",
            &[],
            Some(&a),
            Bytes::from_static(
                br#"{"source_endpoint":"https://minio.example:9000","source_region":"us-east-1","access_key":"AK","secret":"s","buckets":[{"source":"src","dest":"dst"}]}"#,
            ),
        )
        .await;
    assert_eq!(resp.status, StatusCode::CREATED);
    let id = json(&resp)["id"].as_str().unwrap().to_owned();

    // Pause the first cancel transition after control read the Pending state.
    h.meta.hang_next_import_cancel();
    let svc_cancel = h.svc.clone();
    let cancel_id = id.clone();
    let cancel_principal = a.clone();
    let cancel_task = tokio::spawn(async move {
        svc_cancel
            .handle(
                &Method::DELETE,
                &format!("/imports/{cancel_id}"),
                &[],
                Some(&cancel_principal),
                Bytes::new(),
            )
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !h.meta.import_cancel_is_hanging() {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("cancel transition should reach the barrier");

    // The worker claims Pending -> Running with a fresh token while cancel is parked.
    h.meta
        .submit(Mutation::SetImportJobState {
            id: id.clone(),
            state: ImportState::Running,
            last_error: None,
            lease_until: Some(cairn_types::time::Timestamp(60_000)),
            updated_at: cairn_types::time::Timestamp(1),
            allowed_from: vec![ImportState::Pending],
            expected_run_token: None,
            new_run_token: Some("run-1".to_owned()),
        })
        .await
        .unwrap();

    // Resuming a Running job must be refused, not spawn a second active run.
    let resp = h
        .svc
        .handle(
            &Method::POST,
            &format!("/imports/{id}/resume"),
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::CONFLICT);
    assert_eq!(
        h.meta.get_import_job(&id).await.unwrap().unwrap().state,
        ImportState::Running
    );

    h.meta.release_import_cancel();
    let resp = cancel_task.await.unwrap();
    assert_eq!(resp.status, StatusCode::NO_CONTENT);
    let job = h.meta.get_import_job(&id).await.unwrap().unwrap();
    assert_eq!(job.state, ImportState::Cancelled);

    // The stale worker token is fenced: progress and terminal completion cannot overwrite cancel.
    assert!(matches!(
        h.meta
            .submit(Mutation::UpdateImportJobProgress {
                id: id.clone(),
                run_token: "run-1".to_owned(),
                buckets: vec![ImportBucketProgress {
                    source_bucket: "src".to_owned(),
                    dest_bucket: "dst".to_owned(),
                    objects_done: 1,
                    objects_failed: 0,
                    objects_total: 1,
                    bytes_done: 1,
                    bytes_total: 1,
                    cursor: None,
                    state: ImportState::Running,
                    last_error: None,
                }],
                objects_done: 1,
                objects_total: 1,
                bytes_done: 1,
                bytes_total: 1,
                last_error: None,
                lease_until: Some(cairn_types::time::Timestamp(60_000)),
                updated_at: cairn_types::time::Timestamp(2),
            })
            .await,
        Err(cairn_types::MetaError::PreconditionFailed)
    ));
    assert!(
        h.meta
            .submit(Mutation::SetImportJobState {
                id: id.clone(),
                state: ImportState::Completed,
                last_error: None,
                lease_until: None,
                updated_at: cairn_types::time::Timestamp(3),
                allowed_from: vec![ImportState::Running],
                expected_run_token: Some("run-1".to_owned()),
                new_run_token: None,
            })
            .await
            .is_err()
    );
    assert_eq!(
        h.meta.get_import_job(&id).await.unwrap().unwrap().state,
        ImportState::Cancelled
    );

    // Explicit resume moves Cancelled -> Pending; a second resume is idempotent while Pending.
    let resp = h
        .svc
        .handle(
            &Method::POST,
            &format!("/imports/{id}/resume"),
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status, StatusCode::ACCEPTED);
    assert_eq!(
        h.meta.get_import_job(&id).await.unwrap().unwrap().state,
        ImportState::Pending
    );
    // A new claim installs a new token; the old token remains rejected.
    h.meta
        .submit(Mutation::SetImportJobState {
            id: id.clone(),
            state: ImportState::Running,
            last_error: None,
            lease_until: Some(cairn_types::time::Timestamp(90_000)),
            updated_at: cairn_types::time::Timestamp(4),
            allowed_from: vec![ImportState::Pending],
            expected_run_token: None,
            new_run_token: Some("run-2".to_owned()),
        })
        .await
        .unwrap();
    assert!(
        h.meta
            .submit(Mutation::SetImportJobState {
                id: id.clone(),
                state: ImportState::Completed,
                last_error: None,
                lease_until: None,
                updated_at: cairn_types::time::Timestamp(5),
                allowed_from: vec![ImportState::Running],
                expected_run_token: Some("run-1".to_owned()),
                new_run_token: None,
            })
            .await
            .is_err(),
        "stale run-1 token must not complete a run-2 job"
    );
    h.meta
        .submit(Mutation::SetImportJobState {
            id,
            state: ImportState::Completed,
            last_error: None,
            lease_until: None,
            updated_at: cairn_types::time::Timestamp(6),
            allowed_from: vec![ImportState::Running],
            expected_run_token: Some("run-2".to_owned()),
            new_run_token: None,
        })
        .await
        .unwrap();
}

/// STO-17 regression: two concurrent target additions are read-modify-write CAS loops. The
/// first CAS is paused while the second completes; releasing the first misses its stale witness,
/// re-reads the new document, and preserves both targets.
#[tokio::test]
async fn concurrent_replication_target_adds_do_not_lose_an_update() {
    let h = harness().await;
    let a = admin();
    make_bucket(&h, &a, "repl-cas-adds").await;
    let add = |dest: &'static str| {
        let h_svc = h.svc.clone();
        let principal = a.clone();
        async move {
            h_svc
                .handle(
                    &Method::POST,
                    "/buckets/repl-cas-adds/replication/targets",
                    &[],
                    Some(&principal),
                    Bytes::from(format!(
                        r#"{{"endpoint":"https://peer.example.com:9000","region":"us-east-1","dest_bucket":"{dest}","access_key":"AK","secret":"peer-secret"}}"#
                    )),
                )
                .await
        }
    };
    h.meta.hang_next_bucket_config_cas();
    let first = tokio::spawn(add("mirror-a"));
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !h.meta.bucket_config_cas_is_hanging() {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("first target CAS should reach the barrier");
    let second = add("mirror-b").await;
    assert_eq!(second.status, StatusCode::CREATED);
    h.meta.release_bucket_config_cas();
    let first = first.await.unwrap();
    assert_eq!(first.status, StatusCode::CREATED);
    let listed = h
        .svc
        .handle(
            &Method::GET,
            "/buckets/repl-cas-adds/replication/targets",
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(listed.status, StatusCode::OK);
    let targets = json(&listed)["targets"].as_array().unwrap().clone();
    assert_eq!(targets.len(), 2, "both concurrent target adds must survive");
    let dests: std::collections::HashSet<_> = targets
        .iter()
        .map(|t| t["dest_bucket"].as_str().unwrap().to_owned())
        .collect();
    assert!(dests.contains("mirror-a") && dests.contains("mirror-b"));
}

/// STO-17 regression: a key rewrap advances the stored target document while a control add is
/// between its read and CAS. The control CAS must miss, re-read, and preserve the rewrap change.
#[tokio::test]
async fn control_target_edit_cas_preserves_concurrent_rewrap_document() {
    let h = harness().await;
    let a = admin();
    make_bucket(&h, &a, "repl-cas-rewrap").await;
    let seeded = h
        .svc
        .handle(
            &Method::POST,
            "/buckets/repl-cas-rewrap/replication/targets",
            &[],
            Some(&a),
            Bytes::from_static(
                br#"{"endpoint":"https://old.example.com:9000","region":"us-east-1","dest_bucket":"old","access_key":"AK","secret":"old-secret"}"#,
            ),
        )
        .await;
    assert_eq!(seeded.status, StatusCode::CREATED);

    h.meta.hang_next_bucket_config_cas();
    let principal = a.clone();
    let svc = h.svc.clone();
    let add_task = tokio::spawn(async move {
        svc.handle(
            &Method::POST,
            "/buckets/repl-cas-rewrap/replication/targets",
            &[],
            Some(&principal),
            Bytes::from_static(
                br#"{"endpoint":"https://new.example.com:9000","region":"us-east-1","dest_bucket":"new","access_key":"AK","secret":"new-secret"}"#,
            ),
        )
        .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !h.meta.bucket_config_cas_is_hanging() {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("control target CAS should reach the barrier");

    // Simulate the raw rewrap CAS winning while control's CAS is paused: it replaces the stored
    // document and marks the first target's region as re-sealed.
    let bucket = BucketName::parse("repl-cas-rewrap").unwrap();
    let original = h
        .meta
        .get_bucket_config(
            &bucket,
            cairn_types::bucket::ConfigAspect::ReplicationTargets,
        )
        .await
        .unwrap()
        .unwrap();
    let mut value: serde_json::Value = serde_json::from_str(&original.0).unwrap();
    value[0]["region"] = serde_json::Value::String("rewrapped-by-active-key".to_owned());
    let rewrapped = serde_json::to_string_pretty(&value).unwrap();
    h.meta
        .submit(Mutation::SetBucketConfig {
            bucket: bucket.clone(),
            aspect: cairn_types::bucket::ConfigAspect::ReplicationTargets,
            doc: Some(cairn_types::bucket::ConfigDoc(rewrapped)),
        })
        .await
        .unwrap();

    h.meta.release_bucket_config_cas();
    let added = add_task.await.unwrap();
    assert_eq!(added.status, StatusCode::CREATED);
    let final_doc = h
        .meta
        .get_bucket_config(
            &bucket,
            cairn_types::bucket::ConfigAspect::ReplicationTargets,
        )
        .await
        .unwrap()
        .unwrap();
    let final_value: serde_json::Value = serde_json::from_str(&final_doc.0).unwrap();
    let targets = final_value.as_array().unwrap();
    assert_eq!(
        targets.len(),
        2,
        "the concurrent add must not clobber the rewrap"
    );
    assert_eq!(
        targets[0]["region"], "rewrapped-by-active-key",
        "the rewrap's document change must survive the control CAS retry"
    );
    assert!(
        targets
            .iter()
            .any(|t| t["dest_bucket"].as_str() == Some("new"))
    );
}

async fn seed_member(h: &Harness, id: &str) -> UserId {
    let user_id = UserId(id.to_owned());
    let ts = h.clock.now();
    h.meta
        .submit(Mutation::CreateUser(Box::new(UserRecord {
            user: User {
                id: user_id.clone(),
                display_name: id.to_owned(),
                access_key_id: format!("{id}-key"),
                sigv4_access_key_id: None,
                role: Role::Member,
                is_active: true,
                quota_bytes: None,
                created_at: ts,
                updated_at: ts,
            },
            bearer_secret_hash: "initial-hash".to_owned(),
            sigv4_secret_ciphertext: None,
            sigv4_secret_nonce: None,
        })))
        .await
        .unwrap();
    user_id
}

/// STO-18 regression: two concurrent credential rotations cannot both return a secret while one
/// hash is silently lost. The first rotation is paused after load; the second wins; releasing the
/// first misses the hash/updated_at CAS and returns 409, leaving the second secret authoritative.
#[tokio::test]
async fn concurrent_credential_rotations_keep_the_winning_hash_and_reject_the_loser() {
    let h = harness().await;
    let a = admin();
    let id = "rot-race";
    seed_member(&h, id).await;
    h.meta.hang_next_user_rotate();
    let svc = h.svc.clone();
    let principal = a.clone();
    let id_owned = id.to_owned();
    let first = tokio::spawn(async move {
        svc.handle(
            &Method::POST,
            &format!("/users/{id_owned}/rotate-credentials"),
            &[],
            Some(&principal),
            Bytes::new(),
        )
        .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !h.meta.user_rotate_is_hanging() {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("first rotation should reach the barrier");

    let second = h
        .svc
        .handle(
            &Method::POST,
            &format!("/users/{id}/rotate-credentials"),
            &[],
            Some(&a),
            Bytes::new(),
        )
        .await;
    assert_eq!(second.status, StatusCode::OK);
    let second_secret = json(&second)["bearer_secret"].as_str().unwrap().to_owned();

    h.meta.release_user_rotate();
    let first = first.await.unwrap();
    assert_eq!(
        first.status,
        StatusCode::CONFLICT,
        "stale rotation must not return a secret that lost the hash race"
    );
    let creds = h
        .meta
        .user_by_bearer_key(&format!("{id}-key"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        creds.secret_hash,
        cairn_auth::hash_bearer_secret(&second_secret),
        "the winning rotation's returned secret must remain the stored credential"
    );
}

/// STO-18 regression: deactivation during a paused rotation is preserved; the stale full-row
/// update cannot resurrect the user or overwrite credentials.
#[tokio::test]
async fn deactivation_during_paused_rotation_stays_inactive_and_keeps_hash() {
    let h = harness().await;
    let a = admin();
    let id = "rot-deactivate";
    let user_id = seed_member(&h, id).await;
    h.meta.hang_next_user_rotate();
    let svc = h.svc.clone();
    let principal = a.clone();
    let id_owned = id.to_owned();
    let rotate = tokio::spawn(async move {
        svc.handle(
            &Method::POST,
            &format!("/users/{id_owned}/rotate-credentials"),
            &[],
            Some(&principal),
            Bytes::new(),
        )
        .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !h.meta.user_rotate_is_hanging() {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("rotation should reach the barrier");

    let deactivate = h
        .svc
        .handle(
            &Method::PATCH,
            &format!("/users/{id}"),
            &[],
            Some(&a),
            Bytes::from_static(br#"{"is_active":false}"#),
        )
        .await;
    assert_eq!(deactivate.status, StatusCode::OK);
    assert_eq!(json(&deactivate)["is_active"], false);

    h.meta.release_user_rotate();
    let rotate = rotate.await.unwrap();
    assert_eq!(
        rotate.status,
        StatusCode::CONFLICT,
        "the stale rotation must lose to the concurrent deactivation"
    );
    let user = h
        .meta
        .list_users()
        .await
        .unwrap()
        .into_iter()
        .find(|u| u.id == user_id)
        .expect("user remains present");
    assert!(!user.is_active, "deactivation must not be resurrected");
    let creds = h
        .meta
        .user_by_bearer_key(&format!("{id}-key"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        creds.secret_hash, "initial-hash",
        "the losing rotation must not overwrite the stored credential hash"
    );
}
