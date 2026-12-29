//! End-to-end tests of the S3 service against the REAL backends (SQLite metadata + filesystem
//! blob), exercising the core bucket/object lifecycle including a SigV4-streaming (chunked) PUT.

use bytes::Bytes;
use cairn_protocol::{
    Overlay, PutStage, S3Body, S3Request, S3Response, S3Service, StorageRecoveryPermit,
    StorageWriteRecovery, StorageWriteRuntime,
};
use cairn_types::auth::{AuthMethod, ClientSource, Principal, Role};
use cairn_types::id::{BucketName, ObjectKey, StoragePath, UploadId, UserId, VersionId};
use cairn_types::storage::io::StorageIoWatch;
use cairn_types::storage::{
    StorageCreationPermit, StorageMutation, StorageToken, StorageWriteTarget,
};
use cairn_types::traits::{BlobStore, Clock, MetadataStore};
use http::{Method, StatusCode};
use std::net::{IpAddr, Ipv4Addr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

mod archive_restore;

/// Real Writer admission and a bounded retained recovery consumer, like the server runtime.
async fn storage_runtime(
    meta: Arc<dyn MetadataStore>,
    blob: Arc<dyn BlobStore>,
    recover: Option<Arc<dyn Fn(StorageWriteRecovery) -> bool + Send + Sync>>,
) -> StorageWriteRuntime {
    let generation = StorageToken::generate();
    meta.submit(cairn_types::Mutation::BeginStorageGeneration {
        generation: generation.clone(),
    })
    .await
    .unwrap();
    runtime_in_generation(meta, blob, generation, recover)
}

async fn storage_runtime_with_slots(
    meta: Arc<dyn MetadataStore>,
    blob: Arc<dyn BlobStore>,
) -> (StorageWriteRuntime, Arc<tokio::sync::Semaphore>) {
    let generation = StorageToken::generate();
    meta.submit(cairn_types::Mutation::BeginStorageGeneration {
        generation: generation.clone(),
    })
    .await
    .unwrap();
    let slots = Arc::new(tokio::sync::Semaphore::new(64));
    let runtime = runtime_with_slots(meta, blob, generation, None, slots.clone());
    (runtime, slots)
}

fn runtime_in_generation(
    meta: Arc<dyn MetadataStore>,
    blob: Arc<dyn BlobStore>,
    generation: StorageToken,
    recover: Option<Arc<dyn Fn(StorageWriteRecovery) -> bool + Send + Sync>>,
) -> StorageWriteRuntime {
    runtime_with_slots(
        meta,
        blob,
        generation,
        recover,
        Arc::new(tokio::sync::Semaphore::new(64)),
    )
}

fn runtime_with_slots(
    meta: Arc<dyn MetadataStore>,
    blob: Arc<dyn BlobStore>,
    generation: StorageToken,
    recover: Option<Arc<dyn Fn(StorageWriteRecovery) -> bool + Send + Sync>>,
    slots: Arc<tokio::sync::Semaphore>,
) -> StorageWriteRuntime {
    let admission = Arc::new(move || {
        let slots = slots.clone();
        Box::pin(async move {
            slots
                .acquire_owned()
                .await
                .ok()
                .map(StorageRecoveryPermit::new)
        })
            as std::pin::Pin<
                Box<dyn std::future::Future<Output = Option<StorageRecoveryPermit>> + Send>,
            >
    });
    let recover = recover.unwrap_or_else(|| {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Some(record) = rx.recv().await {
                resolve_storage(&*meta, &*blob, &record).await;
            }
        });
        Arc::new(move |record| tx.send(record).is_ok())
    });
    StorageWriteRuntime::new(generation, Arc::new(()), admission, recover)
}

async fn resolve_storage(
    meta: &dyn MetadataStore,
    blob: &dyn BlobStore,
    record: &StorageWriteRecovery,
) -> cairn_types::MutationOutcome {
    use cairn_types::{Mutation, MutationOutcome};
    meta.submit(Mutation::Storage {
        bucket: record.plan.bucket.clone(),
        operation: StorageMutation::Cancel {
            attempt: record.plan.attempt.clone(),
            generation: record.plan.generation.clone(),
        },
    })
    .await
    .unwrap();
    let mut io = record.io.clone();
    let proof = io.quiescent().await;
    let (_, lease) = StorageIoWatch::new(
        record.plan.attempt.clone(),
        record.plan.generation.clone(),
        Arc::new(record.lifetime.clone()),
    );
    blob.confirm_storage_quiescence(&record.plan, lease)
        .await
        .unwrap();
    if let StorageWriteTarget::Completion {
        upload_id,
        claim_token,
        ..
    } = &record.plan.target
    {
        meta.submit(Mutation::ReleaseMultipartClaim {
            upload_id: upload_id.clone(),
            claim_token: cairn_types::MultipartClaimToken::from_string(claim_token.clone()),
        })
        .await
        .unwrap();
    }
    // Ordinary object plans have no intent: their abandonment is reference-checked directly.
    let outcome = if matches!(record.plan.target, StorageWriteTarget::Object { .. }) {
        meta.submit(Mutation::AbandonObjectWrite {
            plan: Box::new(record.plan.clone()),
            quiescence: proof,
        })
        .await
        .unwrap()
    } else {
        meta.submit(Mutation::Storage {
            bucket: record.plan.bucket.clone(),
            operation: StorageMutation::Resolve { quiescence: proof },
        })
        .await
        .unwrap()
    };
    loop {
        let MutationOutcome::StorageCleanupBatch(batch) = meta
            .submit(Mutation::ClaimStorageCleanup {
                generation: record.plan.generation.clone(),
                limit: 64,
                now: cairn_types::Timestamp(1),
                lease_secs: 60,
            })
            .await
            .unwrap()
        else {
            panic!("cleanup batch expected")
        };
        if batch.is_empty() {
            break;
        }
        for cleanup in batch {
            let (_, lease) = StorageIoWatch::new(
                cleanup.id.clone(),
                cleanup.generation.clone(),
                Arc::new(record.lifetime.clone()),
            );
            blob.cleanup_storage(&cleanup, lease).await.unwrap();
            assert!(matches!(
                meta.submit(Mutation::Storage {
                    bucket: cleanup.bucket.clone(),
                    operation: StorageMutation::FinishCleanup {
                        cleanup,
                        now: cairn_types::Timestamp(1)
                    },
                })
                .await
                .unwrap(),
                MutationOutcome::StorageUpdated { applied: true }
            ));
        }
    }
    outcome
}

fn recovery_upload_id(record: &StorageWriteRecovery) -> UploadId {
    match &record.plan.target {
        StorageWriteTarget::Part { upload_id, .. }
        | StorageWriteTarget::Completion { upload_id, .. } => upload_id.clone(),
        StorageWriteTarget::Object { .. } => panic!("multipart recovery expected"),
    }
}

fn recovery_key(record: &StorageWriteRecovery) -> ObjectKey {
    match &record.plan.target {
        StorageWriteTarget::Object { key, .. } | StorageWriteTarget::Completion { key, .. } => {
            key.clone()
        }
        StorageWriteTarget::Part { .. } => panic!("object recovery expected"),
    }
}

fn recovery_row_id(record: &StorageWriteRecovery) -> String {
    match &record.plan.target {
        StorageWriteTarget::Object { row_id, .. }
        | StorageWriteTarget::Completion { row_id, .. } => row_id.clone(),
        StorageWriteTarget::Part { .. } => panic!("object recovery expected"),
    }
}

async fn seed_plaintext_part(
    meta: &dyn MetadataStore,
    blob: &dyn BlobStore,
    generation: &StorageToken,
    upload: &UploadId,
    part_number: u16,
    body: Vec<u8>,
) -> cairn_types::blob::StagedPart {
    use cairn_types::{Mutation, MutationOutcome};
    let session = meta.get_multipart(upload).await.unwrap().unwrap();
    let attempt_id = StorageToken::generate().as_str().to_owned();
    let planned = blob
        .plan_write(
            session.bucket,
            generation.clone(),
            StorageWriteTarget::Part {
                upload_id: upload.clone(),
                part_number,
                reservation_id: attempt_id.clone(),
            },
        )
        .unwrap();
    let plan = planned.plan().clone();
    let MutationOutcome::StorageAdmission(receipt) = meta
        .submit(Mutation::AdmitStorageWrite {
            plan: Box::new(plan.clone()),
            operation: Box::new(Mutation::ReserveMultipartPart {
                upload_id: upload.clone(),
                part_number,
                attempt_id: attempt_id.clone(),
                reserved_bytes: body.len() as u64,
                max_parts_per_upload: 10_000,
                now: cairn_types::Timestamp(1),
            }),
            now: cairn_types::Timestamp(1),
        })
        .await
        .unwrap()
    else {
        panic!("part admission expected")
    };
    let (_, lease) =
        StorageIoWatch::new(plan.attempt.clone(), plan.generation.clone(), Arc::new(()));
    let permit = planned.admit(receipt, lease).unwrap();
    let staged = blob
        .stage_part(
            permit,
            once_body(body),
            cairn_types::ChecksumSet::none(),
            1 << 30,
            None,
        )
        .await
        .unwrap();
    meta.submit(Mutation::PublishStorageWrite {
        plan: Box::new(plan),
        operation: Box::new(Mutation::RecordPart {
            upload_id: upload.clone(),
            attempt_id,
            part: cairn_types::PartRecord {
                part_number,
                size: staged.size,
                etag: staged.md5_hex.clone(),
                storage_path: staged.storage_path.clone(),
                checksum: None,
                part_dek: None,
            },
        }),
        index_spool: cairn_types::blob::IndexSpoolState::Materialized,
        activity: None,
        webhooks: Vec::new(),
    })
    .await
    .unwrap();
    staged
}

fn admin() -> Principal {
    Principal {
        user_id: UserId("admin".to_owned()),
        display_name: "admin".to_owned(),
        access_key_id: "k".to_owned(),
        role: Role::Administrator,
        method: AuthMethod::Bearer,
        chunk_signing: None,
        user_policy: None,
        is_session: false,
    }
}

/// A non-admin member principal identified by `user`; buckets it creates are owned by it.
fn member(user: &str) -> Principal {
    Principal {
        user_id: UserId(user.to_owned()),
        display_name: user.to_owned(),
        access_key_id: format!("{user}-key"),
        role: Role::Member,
        method: AuthMethod::Bearer,
        chunk_signing: None,
        user_policy: None,
        is_session: false,
    }
}

fn member_with_policy(user: &str, policy: &str) -> Principal {
    let mut principal = member(user);
    principal.user_policy = Some(std::sync::Arc::new(
        cairn_authz::parse_user_policy(policy).unwrap(),
    ));
    principal
}

struct Harness {
    svc: S3Service,
    runtime: StorageWriteRuntime,
    recovery_slots: Arc<tokio::sync::Semaphore>,
    meta: Arc<dyn MetadataStore>,
    blob: Arc<dyn BlobStore>,
    _dir: tempfile::TempDir,
}

impl Harness {
    async fn settle_recovery(&self) {
        let idle = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            self.recovery_slots.clone().acquire_many_owned(64),
        )
        .await
        .expect("retained storage recovery must drain")
        .unwrap();
        drop(idle);
    }
}

async fn harness() -> Harness {
    harness_with_authz(Arc::new(cairn_types::testing::AllowAll)).await
}

async fn harness_with_authz(authz: Arc<dyn cairn_types::traits::AuthorizationEngine>) -> Harness {
    harness_with_clock(authz, Arc::new(cairn_types::testing::TestClock::default())).await
}

async fn harness_with_clock(
    authz: Arc<dyn cairn_types::traits::AuthorizationEngine>,
    clock: Arc<dyn Clock>,
) -> Harness {
    let dir = tempfile::tempdir().unwrap();
    let meta: Arc<dyn MetadataStore> = Arc::new(cairn_meta::open_in_memory().unwrap());
    let blob: Arc<dyn BlobStore> = Arc::new(
        cairn_blob::LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
            .await
            .unwrap(),
    );
    let crypto: Arc<dyn cairn_types::traits::Crypto> =
        Arc::new(cairn_crypto::SystemCrypto::new([7u8; 32].into()));
    let (runtime, recovery_slots) = storage_runtime_with_slots(meta.clone(), blob.clone()).await;
    let svc = S3Service::new(
        meta.clone(),
        blob.clone(),
        authz,
        clock,
        crypto,
        "us-east-1".to_owned(),
        5 * 1024 * 1024 * 1024,
    )
    .with_storage_runtime(runtime.clone());
    Harness {
        svc,
        runtime,
        recovery_slots,
        meta,
        blob,
        _dir: dir,
    }
}

/// Harness wired with the acknowledged-write overlay over the in-memory metadata double.
async fn overlay_harness_with_authz(
    authz: Arc<dyn cairn_types::traits::AuthorizationEngine>,
) -> (Harness, Arc<cairn_types::testing::InMemoryMetadataStore>) {
    let dir = tempfile::tempdir().unwrap();
    let meta = Arc::new(cairn_types::testing::InMemoryMetadataStore::new());
    let dyn_meta: Arc<dyn MetadataStore> = meta.clone();
    let blob: Arc<dyn BlobStore> = Arc::new(
        cairn_blob::LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
            .await
            .unwrap(),
    );
    let (runtime, recovery_slots) =
        storage_runtime_with_slots(dyn_meta.clone(), blob.clone()).await;
    let overlay = Overlay::start(dyn_meta.clone(), 64);
    let svc = S3Service::new(
        dyn_meta.clone(),
        blob.clone(),
        authz,
        Arc::new(cairn_types::testing::TestClock::default()),
        Arc::new(cairn_crypto::SystemCrypto::new([7u8; 32].into())),
        "us-east-1".to_owned(),
        5 * 1024 * 1024 * 1024,
    )
    .with_storage_runtime(runtime.clone())
    .with_overlay(overlay);
    (
        Harness {
            svc,
            runtime,
            recovery_slots,
            meta: dyn_meta,
            blob,
            _dir: dir,
        },
        meta,
    )
}

/// Harness with the in-memory metadata double and a known storage generation, for driving exact
/// cleanup claims alongside protocol operations.
async fn claim_race_harness() -> (
    Harness,
    Arc<cairn_types::testing::InMemoryMetadataStore>,
    StorageToken,
) {
    let dir = tempfile::tempdir().unwrap();
    let meta = Arc::new(cairn_types::testing::InMemoryMetadataStore::new());
    let dyn_meta: Arc<dyn MetadataStore> = meta.clone();
    let blob: Arc<dyn BlobStore> = Arc::new(
        cairn_blob::LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
            .await
            .unwrap(),
    );
    let generation = StorageToken::generate();
    dyn_meta
        .submit(cairn_types::Mutation::BeginStorageGeneration {
            generation: generation.clone(),
        })
        .await
        .unwrap();
    let recovery_slots = Arc::new(tokio::sync::Semaphore::new(64));
    let runtime = runtime_with_slots(
        dyn_meta.clone(),
        blob.clone(),
        generation.clone(),
        None,
        recovery_slots.clone(),
    );
    let svc = S3Service::new(
        dyn_meta.clone(),
        blob.clone(),
        Arc::new(cairn_types::testing::AllowAll),
        Arc::new(cairn_types::testing::TestClock::default()),
        Arc::new(cairn_crypto::SystemCrypto::new([7u8; 32].into())),
        "us-east-1".to_owned(),
        5 * 1024 * 1024 * 1024,
    )
    .with_storage_runtime(runtime.clone());
    (
        Harness {
            svc,
            runtime,
            recovery_slots,
            meta: dyn_meta,
            blob,
            _dir: dir,
        },
        meta,
        generation,
    )
}

async fn wait_multipart_claim_admit_hanging(meta: &cairn_types::testing::InMemoryMetadataStore) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !meta.multipart_claim_admit_is_hanging() {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("the completion claim must reach the admission gate");
}

async fn wait_publish_object_write_hanging(meta: &cairn_types::testing::InMemoryMetadataStore) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !meta.publish_object_write_is_hanging() {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("the acknowledged write's index fold must reach the publication gate");
}

#[tokio::test]
async fn overlay_aware_copy_tagging_acl_and_tag_conditioned_authorization() {
    let (h, meta) = overlay_harness_with_authz(Arc::new(cairn_authz::PolicyEngine)).await;
    acl_enabled_bucket(&h, "ovb").await;
    let policy = br#"{"Version":"2012-10-17","Statement":[
        {"Effect":"Allow","Principal":"*","Action":"s3:*","Resource":["arn:aws:s3:::ovb","arn:aws:s3:::ovb/*"]},
        {"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::ovb/protected","Condition":{"StringEquals":{"s3:ExistingObjectTag/protected":"true"}}}]}"#.to_vec();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("ovb"),
                None,
                &[("policy", "")],
                &[],
                policy,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    // Acknowledge a tagged, ACL-bearing PUT while its index fold is held at the Writer gate.
    meta.hang_next_publish_object_write();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("ovb"),
                Some("fresh"),
                &[],
                &[("x-amz-tagging", "env=staging"), ("x-amz-acl", "private")],
                b"v1".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    wait_publish_object_write_hanging(&meta).await;

    // The acknowledged row, its tags, and its bytes are visible through the overlay.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("ovb"), Some("fresh"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body, b"v1");

    let (st, _, tagging) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("ovb"),
                Some("fresh"),
                &[("tagging", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let tagging = String::from_utf8(tagging).unwrap();
    assert!(
        tagging.contains("<Key>env</Key><Value>staging</Value>"),
        "{tagging}"
    );

    // Server-side copy and UploadPartCopy resolve the overlay source row and carried tags.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("ovb"),
                Some("copied"),
                &[],
                &[("x-amz-copy-source", "/ovb/fresh")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("ovb"), Some("copied"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body, b"v1");

    let upload_id = init_mpu(&h, "ovb", "multi").await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("ovb"),
                Some("multi"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[("x-amz-copy-source", "/ovb/fresh")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::OK,
        "UploadPartCopy must resolve the overlay source"
    );

    // Tag and ACL mutations serialize behind the pending fold, then target the exact new row.
    let svc_tag = h.svc.clone();
    let tag_task = tokio::spawn(async move {
        send(
            &svc_tag,
            req(
                Method::PUT,
                Some("ovb"),
                Some("fresh"),
                &[("tagging", "")],
                &[],
                b"<Tagging><TagSet><Tag><Key>env</Key><Value>prod</Value></Tag></TagSet></Tagging>"
                    .to_vec(),
            ),
        )
        .await
        .status
    });
    let svc_acl = h.svc.clone();
    let acl_task = tokio::spawn(async move {
        send(
            &svc_acl,
            req(
                Method::PUT,
                Some("ovb"),
                Some("fresh"),
                &[("acl", "")],
                &[("x-amz-acl", "public-read")],
                vec![],
            ),
        )
        .await
        .status
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(
        !tag_task.is_finished(),
        "tagging must wait for the pending fold"
    );
    assert!(
        !acl_task.is_finished(),
        "ACL mutation must wait for the pending fold"
    );
    meta.release_publish_object_write();
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(5), tag_task)
            .await
            .expect("tagging finishes after release")
            .unwrap(),
        StatusCode::OK
    );
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(5), acl_task)
            .await
            .expect("ACL finishes after release")
            .unwrap(),
        StatusCode::OK
    );
    let row = meta
        .current_version(
            &BucketName::parse("ovb").unwrap(),
            &ObjectKey::parse("fresh").unwrap(),
        )
        .await
        .unwrap()
        .expect("the PUT row is now folded");
    assert_eq!(
        row.acl,
        Some(cairn_authz::expand_canned_acl("public-read", &UserId("admin".to_owned())).unwrap()),
        "PutObjectAcl must update the exact acknowledged row"
    );
    let (_, _, tagging) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("ovb"),
                Some("fresh"),
                &[("tagging", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    let tagging = String::from_utf8(tagging).unwrap();
    assert!(
        tagging.contains("<Key>env</Key><Value>prod</Value>"),
        "{tagging}"
    );

    // Deleting tags also serializes behind a pending overwrite.
    meta.hang_next_publish_object_write();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("ovb"),
                Some("deltag"),
                &[],
                &[("x-amz-tagging", "drop=yes")],
                b"d".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    wait_publish_object_write_hanging(&meta).await;
    let svc_del = h.svc.clone();
    let del_task = tokio::spawn(async move {
        send(
            &svc_del,
            req(
                Method::DELETE,
                Some("ovb"),
                Some("deltag"),
                &[("tagging", "")],
                &[],
                vec![],
            ),
        )
        .await
        .status
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(
        !del_task.is_finished(),
        "tag deletion must wait for the pending fold"
    );
    meta.release_publish_object_write();
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(5), del_task)
            .await
            .expect("tag deletion finishes after release")
            .unwrap(),
        StatusCode::NO_CONTENT
    );
    let (_, _, tagging) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("ovb"),
                Some("deltag"),
                &[("tagging", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert!(!String::from_utf8(tagging).unwrap().contains("<Tag>"));

    // A tag-conditioned Deny observes the tag carried by a still-pending overlay row.
    meta.hang_next_publish_object_write();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("ovb"),
                Some("protected"),
                &[],
                &[("x-amz-tagging", "protected=true")],
                b"locked".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    wait_publish_object_write_hanging(&meta).await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("ovb"),
                Some("protected"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::FORBIDDEN,
        "authorization must see the pending row's carried tag"
    );
    meta.release_publish_object_write();
}

async fn in_memory_harness() -> (Harness, Arc<cairn_types::testing::InMemoryMetadataStore>) {
    let (harness, meta, _) = in_memory_harness_with_clock().await;
    (harness, meta)
}

/// Admission can hit a full metadata filesystem before staging ever observes blob ENOSPC.
/// Preserve the storage-capacity response and leave the body/files untouched until a later retry.
#[tokio::test]
async fn publication_out_of_space_is_507_after_durable_stage_and_leaks_no_object() {
    let (h, meta) = in_memory_harness().await;
    let bucket = "full-publication";
    assert_eq!(
        send(
            &h.svc,
            req(Method::PUT, Some(bucket), None, &[], &[], vec![])
        )
        .await
        .status,
        StatusCode::OK
    );
    meta.reject_next_storage_admission_out_of_space();
    let (status, _, response) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some(bucket),
                Some("object"),
                &[],
                &[],
                b"durable but unpublishable".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::INSUFFICIENT_STORAGE);
    assert!(
        String::from_utf8(response)
            .unwrap()
            .contains("InsufficientStorage")
    );
    assert!(
        meta.current_version(
            &BucketName::parse(bucket).unwrap(),
            &ObjectKey::parse("object").unwrap()
        )
        .await
        .unwrap()
        .is_none(),
        "a refused publication must install no row"
    );
    h.settle_recovery().await;
    assert_eq!(
        blob_file_count(h._dir.path()),
        0,
        "the staged data and sidecar must be reclaimed"
    );

    let expected = b"capacity restored".to_vec();
    assert_eq!(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some(bucket),
                Some("object"),
                &[],
                &[],
                expected.clone()
            )
        )
        .await
        .status,
        StatusCode::OK
    );
    let (status, _, bytes) = drain(
        send(
            &h.svc,
            req(Method::GET, Some(bucket), Some("object"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bytes, expected);
}

async fn in_memory_harness_with_clock() -> (
    Harness,
    Arc<cairn_types::testing::InMemoryMetadataStore>,
    Arc<cairn_types::testing::TestClock>,
) {
    let dir = tempfile::tempdir().unwrap();
    let concrete = Arc::new(cairn_types::testing::InMemoryMetadataStore::new());
    let meta: Arc<dyn MetadataStore> = concrete.clone();
    let blob: Arc<dyn BlobStore> = Arc::new(
        cairn_blob::LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
            .await
            .unwrap(),
    );
    let clock = Arc::new(cairn_types::testing::TestClock::default());
    let crypto: Arc<dyn cairn_types::traits::Crypto> =
        Arc::new(cairn_crypto::SystemCrypto::new([7u8; 32].into()));
    let (runtime, recovery_slots) = storage_runtime_with_slots(meta.clone(), blob.clone()).await;
    let svc = S3Service::new(
        meta.clone(),
        blob.clone(),
        Arc::new(cairn_types::testing::AllowAll),
        clock.clone(),
        crypto,
        "us-east-1".to_owned(),
        5 * 1024 * 1024 * 1024,
    )
    .with_storage_runtime(runtime.clone());
    (
        Harness {
            svc,
            runtime,
            recovery_slots,
            meta,
            blob,
            _dir: dir,
        },
        concrete,
        clock,
    )
}

/// A deterministic model of the AbortMultipart/UploadPart race: bytes become durable, then the
/// upload row is removed before `S3Service` can submit `RecordPart`. The metadata writer
/// consequently rejects the mutation as `MultipartNotActive`. The wrapper records the staged path
/// so the test can prove the protocol reclaimed it on that post-stage failure.
struct AbortAfterStagePartBlob {
    inner: Arc<dyn BlobStore>,
    meta: Arc<dyn MetadataStore>,
    last_staged: Mutex<Option<StoragePath>>,
}

impl AbortAfterStagePartBlob {
    fn new(inner: Arc<dyn BlobStore>, meta: Arc<dyn MetadataStore>) -> Self {
        Self {
            inner,
            meta,
            last_staged: Mutex::new(None),
        }
    }

    fn last_staged(&self) -> StoragePath {
        self.last_staged
            .lock()
            .unwrap()
            .clone()
            .expect("stage_part was called")
    }
}

#[async_trait::async_trait]
impl BlobStore for AbortAfterStagePartBlob {
    fn read_memory_bound(
        &self,
        compression: &cairn_types::CompressionDescriptor,
        encrypted: bool,
        logical_len: u64,
    ) -> Result<cairn_types::blob::ReadMemoryBound, cairn_types::BlobError> {
        self.inner
            .read_memory_bound(compression, encrypted, logical_len)
    }

    async fn stage(
        &self,
        permit: cairn_types::storage::ObjectCreationPermit,
        body: cairn_types::BodyStream,
        opts: cairn_types::blob::StageOptions,
    ) -> Result<cairn_types::blob::StagedBlob, cairn_types::error::BlobError> {
        self.inner.stage(permit, body, opts).await
    }

    async fn open_raw(
        &self,
        path: &StoragePath,
        range: Option<cairn_types::blob::ByteRange>,
        cipher: cairn_types::blob::BlobCipher,
        compression: &cairn_types::object::CompressionDescriptor,
        expected_logical_len: u64,
    ) -> Result<cairn_types::blob::BlobReadHandle, cairn_types::error::BlobError> {
        self.inner
            .open_raw(path, range, cipher, compression, expected_logical_len)
            .await
    }

    async fn open_raw_guarded(
        &self,
        path: &StoragePath,
        range: Option<cairn_types::blob::ByteRange>,
        cipher: cairn_types::blob::BlobCipher,
        compression: &cairn_types::CompressionDescriptor,
        expected_logical_len: u64,
        lease: cairn_types::blob::ReadBufferLease,
    ) -> Result<cairn_types::blob::BlobReadHandle, cairn_types::BlobError> {
        self.inner
            .open_raw_guarded(
                path,
                range,
                cipher,
                compression,
                expected_logical_len,
                lease,
            )
            .await
    }

    async fn probe(
        &self,
        path: &StoragePath,
    ) -> Result<cairn_types::blob::BlobProbe, cairn_types::error::BlobError> {
        self.inner.probe(path).await
    }

    async fn confirm_storage_quiescence(
        &self,
        plan: &cairn_types::storage::StorageWritePlan,
        lease: cairn_types::storage::io::StorageIoLease,
    ) -> Result<(), cairn_types::BlobError> {
        self.inner.confirm_storage_quiescence(plan, lease).await
    }

    async fn cleanup_storage(
        &self,
        cleanup: &cairn_types::storage::StorageCleanup,
        lease: cairn_types::storage::io::StorageIoLease,
    ) -> Result<(), cairn_types::BlobError> {
        self.inner.cleanup_storage(cleanup, lease).await
    }

    async fn stage_part(
        &self,
        permit: StorageCreationPermit,
        body: cairn_types::BodyStream,
        checksums: cairn_types::object::ChecksumSet,
        size_ceiling: u64,
        encryption: Option<cairn_types::SecretKey32>,
    ) -> Result<cairn_types::blob::StagedPart, cairn_types::error::BlobError> {
        let StorageWriteTarget::Part {
            upload_id: upload, ..
        } = &permit.plan().target
        else {
            panic!("part permit expected")
        };
        let upload = upload.clone();
        let staged = self
            .inner
            .stage_part(permit, body, checksums, size_ceiling, encryption)
            .await?;
        *self.last_staged.lock().unwrap() = Some(staged.storage_path.clone());
        self.meta
            .submit(cairn_types::Mutation::AbortMultipart(upload.clone()))
            .await
            .map_err(|error| {
                cairn_types::error::BlobError::Io(format!(
                    "failed to arm post-stage metadata race: {error}"
                ))
            })?;
        Ok(staged)
    }

    async fn assemble(
        &self,
        permit: StorageCreationPermit,
        parts: &[cairn_types::blob::PartRef],
        opts: cairn_types::blob::StageOptions,
    ) -> Result<cairn_types::blob::StagedBlob, cairn_types::error::BlobError> {
        self.inner.assemble(permit, parts, opts).await
    }

    async fn reconcile(
        &self,
        oracle: &dyn cairn_types::traits::ReconcileOracle,
        opts: cairn_types::blob::ReconcileOpts,
        lease: cairn_types::storage::io::StorageIoLease,
    ) -> Result<cairn_types::blob::ReconcileReport, cairn_types::error::BlobError> {
        self.inner.reconcile(oracle, opts, lease).await
    }
}

async fn harness_abort_after_stage_part() -> (Harness, Arc<AbortAfterStagePartBlob>) {
    let dir = tempfile::tempdir().unwrap();
    let meta: Arc<dyn MetadataStore> = Arc::new(cairn_meta::open_in_memory().unwrap());
    let inner: Arc<dyn BlobStore> = Arc::new(
        cairn_blob::LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
            .await
            .unwrap(),
    );
    let fault = Arc::new(AbortAfterStagePartBlob::new(inner, meta.clone()));
    let blob: Arc<dyn BlobStore> = fault.clone();
    let (runtime, recovery_slots) = storage_runtime_with_slots(meta.clone(), blob.clone()).await;
    let svc = S3Service::new(
        meta.clone(),
        blob.clone(),
        Arc::new(cairn_types::testing::AllowAll),
        Arc::new(cairn_types::testing::TestClock::default()),
        Arc::new(cairn_crypto::SystemCrypto::new([7u8; 32].into())),
        "us-east-1".to_owned(),
        5 * 1024 * 1024 * 1024,
    )
    .with_storage_runtime(runtime.clone());
    (
        Harness {
            svc,
            runtime,
            recovery_slots,
            meta,
            blob,
            _dir: dir,
        },
        fault,
    )
}

/// Pauses the first multipart assembly after Complete has atomically claimed the session but before
/// the part files are read. The test can run Abort in that exact window and prove a losing abort
/// neither returns success nor deletes bytes that the completion owner needs.
struct AssembleGateBlob {
    inner: Arc<dyn BlobStore>,
    pause_at: BlobGatePoint,
    pause_next: AtomicBool,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BlobGatePoint {
    BeforeAssemble,
    AfterAssemble,
}

impl AssembleGateBlob {
    fn new(inner: Arc<dyn BlobStore>) -> Self {
        Self::new_at(inner, BlobGatePoint::BeforeAssemble)
    }

    fn new_after_assemble(inner: Arc<dyn BlobStore>) -> Self {
        Self::new_at(inner, BlobGatePoint::AfterAssemble)
    }

    fn new_at(inner: Arc<dyn BlobStore>, pause_at: BlobGatePoint) -> Self {
        Self {
            inner,
            pause_at,
            pause_next: AtomicBool::new(true),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        }
    }

    async fn wait_until_entered(&self) {
        self.entered.notified().await;
    }

    fn release(&self) {
        self.release.notify_one();
    }
}

#[async_trait::async_trait]
impl BlobStore for AssembleGateBlob {
    fn read_memory_bound(
        &self,
        compression: &cairn_types::CompressionDescriptor,
        encrypted: bool,
        logical_len: u64,
    ) -> Result<cairn_types::blob::ReadMemoryBound, cairn_types::BlobError> {
        self.inner
            .read_memory_bound(compression, encrypted, logical_len)
    }

    async fn stage(
        &self,
        permit: cairn_types::storage::ObjectCreationPermit,
        body: cairn_types::BodyStream,
        opts: cairn_types::blob::StageOptions,
    ) -> Result<cairn_types::blob::StagedBlob, cairn_types::error::BlobError> {
        self.inner.stage(permit, body, opts).await
    }

    async fn open_raw(
        &self,
        path: &StoragePath,
        range: Option<cairn_types::blob::ByteRange>,
        cipher: cairn_types::blob::BlobCipher,
        compression: &cairn_types::object::CompressionDescriptor,
        expected_logical_len: u64,
    ) -> Result<cairn_types::blob::BlobReadHandle, cairn_types::error::BlobError> {
        self.inner
            .open_raw(path, range, cipher, compression, expected_logical_len)
            .await
    }

    async fn open_raw_guarded(
        &self,
        path: &StoragePath,
        range: Option<cairn_types::blob::ByteRange>,
        cipher: cairn_types::blob::BlobCipher,
        compression: &cairn_types::CompressionDescriptor,
        expected_logical_len: u64,
        lease: cairn_types::blob::ReadBufferLease,
    ) -> Result<cairn_types::blob::BlobReadHandle, cairn_types::BlobError> {
        self.inner
            .open_raw_guarded(
                path,
                range,
                cipher,
                compression,
                expected_logical_len,
                lease,
            )
            .await
    }

    async fn probe(
        &self,
        path: &StoragePath,
    ) -> Result<cairn_types::blob::BlobProbe, cairn_types::error::BlobError> {
        self.inner.probe(path).await
    }

    async fn confirm_storage_quiescence(
        &self,
        plan: &cairn_types::storage::StorageWritePlan,
        lease: cairn_types::storage::io::StorageIoLease,
    ) -> Result<(), cairn_types::BlobError> {
        self.inner.confirm_storage_quiescence(plan, lease).await
    }

    async fn cleanup_storage(
        &self,
        cleanup: &cairn_types::storage::StorageCleanup,
        lease: cairn_types::storage::io::StorageIoLease,
    ) -> Result<(), cairn_types::BlobError> {
        self.inner.cleanup_storage(cleanup, lease).await
    }

    async fn stage_part(
        &self,
        permit: StorageCreationPermit,
        body: cairn_types::BodyStream,
        checksums: cairn_types::object::ChecksumSet,
        size_ceiling: u64,
        encryption: Option<cairn_types::SecretKey32>,
    ) -> Result<cairn_types::blob::StagedPart, cairn_types::error::BlobError> {
        self.inner
            .stage_part(permit, body, checksums, size_ceiling, encryption)
            .await
    }

    async fn assemble(
        &self,
        permit: StorageCreationPermit,
        parts: &[cairn_types::blob::PartRef],
        opts: cairn_types::blob::StageOptions,
    ) -> Result<cairn_types::blob::StagedBlob, cairn_types::error::BlobError> {
        if self.pause_at == BlobGatePoint::BeforeAssemble
            && self.pause_next.swap(false, Ordering::AcqRel)
        {
            self.entered.notify_one();
            self.release.notified().await;
        }
        let staged = self.inner.assemble(permit, parts, opts).await?;
        if self.pause_at == BlobGatePoint::AfterAssemble
            && self.pause_next.swap(false, Ordering::AcqRel)
        {
            self.entered.notify_one();
            self.release.notified().await;
        }
        Ok(staged)
    }

    async fn reconcile(
        &self,
        oracle: &dyn cairn_types::traits::ReconcileOracle,
        opts: cairn_types::blob::ReconcileOpts,
        lease: cairn_types::storage::io::StorageIoLease,
    ) -> Result<cairn_types::blob::ReconcileReport, cairn_types::error::BlobError> {
        self.inner.reconcile(oracle, opts, lease).await
    }
}

/// Blob-store wrapper that can pause or fail `finalize_object_metadata`, for STO-03 ordering and
/// post-publication failure tests. Every other operation forwards to the real local blob store.
struct FinalizeFaultBlob {
    inner: Arc<dyn BlobStore>,
    pause_next: AtomicBool,
    fail_next: AtomicBool,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl FinalizeFaultBlob {
    fn new(inner: Arc<dyn BlobStore>) -> Self {
        Self {
            inner,
            pause_next: AtomicBool::new(false),
            fail_next: AtomicBool::new(false),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        }
    }

    fn pause_next(&self) {
        self.pause_next.store(true, Ordering::Release);
    }

    fn fail_next(&self) {
        self.fail_next.store(true, Ordering::Release);
    }

    async fn wait_until_entered(&self) {
        self.entered.notified().await;
    }

    fn release(&self) {
        self.release.notify_one();
    }
}

#[async_trait::async_trait]
impl BlobStore for FinalizeFaultBlob {
    fn read_memory_bound(
        &self,
        compression: &cairn_types::CompressionDescriptor,
        encrypted: bool,
        logical_len: u64,
    ) -> Result<cairn_types::blob::ReadMemoryBound, cairn_types::BlobError> {
        self.inner
            .read_memory_bound(compression, encrypted, logical_len)
    }

    async fn stage(
        &self,
        permit: cairn_types::storage::ObjectCreationPermit,
        body: cairn_types::BodyStream,
        opts: cairn_types::blob::StageOptions,
    ) -> Result<cairn_types::blob::StagedBlob, cairn_types::BlobError> {
        self.inner.stage(permit, body, opts).await
    }

    async fn open_raw(
        &self,
        path: &StoragePath,
        range: Option<cairn_types::blob::ByteRange>,
        cipher: cairn_types::blob::BlobCipher,
        compression: &cairn_types::CompressionDescriptor,
        expected_logical_len: u64,
    ) -> Result<cairn_types::blob::BlobReadHandle, cairn_types::BlobError> {
        self.inner
            .open_raw(path, range, cipher, compression, expected_logical_len)
            .await
    }

    async fn open_raw_guarded(
        &self,
        path: &StoragePath,
        range: Option<cairn_types::blob::ByteRange>,
        cipher: cairn_types::blob::BlobCipher,
        compression: &cairn_types::CompressionDescriptor,
        expected_logical_len: u64,
        lease: cairn_types::blob::ReadBufferLease,
    ) -> Result<cairn_types::blob::BlobReadHandle, cairn_types::BlobError> {
        self.inner
            .open_raw_guarded(
                path,
                range,
                cipher,
                compression,
                expected_logical_len,
                lease,
            )
            .await
    }

    async fn probe(
        &self,
        path: &StoragePath,
    ) -> Result<cairn_types::blob::BlobProbe, cairn_types::BlobError> {
        self.inner.probe(path).await
    }

    async fn confirm_storage_quiescence(
        &self,
        plan: &cairn_types::storage::StorageWritePlan,
        lease: cairn_types::storage::io::StorageIoLease,
    ) -> Result<(), cairn_types::BlobError> {
        self.inner.confirm_storage_quiescence(plan, lease).await
    }

    async fn cleanup_storage(
        &self,
        cleanup: &cairn_types::storage::StorageCleanup,
        lease: cairn_types::storage::io::StorageIoLease,
    ) -> Result<(), cairn_types::BlobError> {
        self.inner.cleanup_storage(cleanup, lease).await
    }

    async fn stage_part(
        &self,
        permit: StorageCreationPermit,
        body: cairn_types::BodyStream,
        checksums: cairn_types::object::ChecksumSet,
        size_ceiling: u64,
        encryption: Option<cairn_types::SecretKey32>,
    ) -> Result<cairn_types::blob::StagedPart, cairn_types::BlobError> {
        self.inner
            .stage_part(permit, body, checksums, size_ceiling, encryption)
            .await
    }

    async fn assemble(
        &self,
        permit: StorageCreationPermit,
        parts: &[cairn_types::blob::PartRef],
        opts: cairn_types::blob::StageOptions,
    ) -> Result<cairn_types::blob::StagedBlob, cairn_types::BlobError> {
        self.inner.assemble(permit, parts, opts).await
    }

    async fn finalize_object_metadata(
        &self,
        plan: &cairn_types::storage::StorageWritePlan,
        record: &cairn_types::storage::ObjectMetadataRecord,
        lease: cairn_types::storage::io::StorageIoLease,
    ) -> Result<(), cairn_types::BlobError> {
        if self.pause_next.swap(false, Ordering::AcqRel) {
            self.entered.notify_one();
            self.release.notified().await;
        }
        if self.fail_next.swap(false, Ordering::AcqRel) {
            return Err(cairn_types::BlobError::Io(
                "injected metadata finalization failure".into(),
            ));
        }
        self.inner
            .finalize_object_metadata(plan, record, lease)
            .await
    }

    async fn reconcile(
        &self,
        oracle: &dyn cairn_types::traits::ReconcileOracle,
        opts: cairn_types::blob::ReconcileOpts,
        lease: cairn_types::storage::io::StorageIoLease,
    ) -> Result<cairn_types::blob::ReconcileReport, cairn_types::BlobError> {
        self.inner.reconcile(oracle, opts, lease).await
    }
}

struct FinalizeHarness {
    harness: Harness,
    fault: Arc<FinalizeFaultBlob>,
    meta: Arc<cairn_types::testing::InMemoryMetadataStore>,
    overlay: Option<Arc<Overlay>>,
    recovery_rx: Option<tokio::sync::mpsc::UnboundedReceiver<StorageWriteRecovery>>,
}

impl FinalizeHarness {
    fn record(
        &self,
        row: &cairn_types::ObjectVersionRow,
    ) -> cairn_types::storage::ObjectMetadataRecord {
        published_record(&self.harness, row)
    }
}

async fn harness_with_finalize_fault(with_overlay: bool, pause_recovery: bool) -> FinalizeHarness {
    let dir = tempfile::tempdir().unwrap();
    let meta = Arc::new(cairn_types::testing::InMemoryMetadataStore::new());
    let dyn_meta: Arc<dyn MetadataStore> = meta.clone();
    let inner: Arc<dyn BlobStore> = Arc::new(
        cairn_blob::LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
            .await
            .unwrap(),
    );
    let fault = Arc::new(FinalizeFaultBlob::new(inner));
    let blob: Arc<dyn BlobStore> = fault.clone();
    let generation = StorageToken::generate();
    dyn_meta
        .submit(cairn_types::Mutation::BeginStorageGeneration {
            generation: generation.clone(),
        })
        .await
        .unwrap();
    let slots = Arc::new(tokio::sync::Semaphore::new(64));
    let (recovery_tx, recovery_rx) = tokio::sync::mpsc::unbounded_channel();
    let recover = pause_recovery.then(|| {
        Arc::new(move |record: StorageWriteRecovery| recovery_tx.send(record).is_ok())
            as Arc<dyn Fn(StorageWriteRecovery) -> bool + Send + Sync>
    });
    let runtime = runtime_with_slots(
        dyn_meta.clone(),
        blob.clone(),
        generation,
        recover,
        slots.clone(),
    );
    let overlay = with_overlay.then(|| Overlay::start(dyn_meta.clone(), 64));
    let mut svc = S3Service::new(
        dyn_meta.clone(),
        blob.clone(),
        Arc::new(cairn_types::testing::AllowAll),
        Arc::new(cairn_types::testing::TestClock::default()),
        Arc::new(cairn_crypto::SystemCrypto::new([7u8; 32].into())),
        "us-east-1".to_owned(),
        5 * 1024 * 1024 * 1024,
    )
    .with_storage_runtime(runtime.clone());
    if let Some(overlay) = &overlay {
        svc = svc.with_overlay(Arc::clone(overlay));
    }
    FinalizeHarness {
        harness: Harness {
            svc,
            runtime,
            recovery_slots: slots,
            meta: dyn_meta,
            blob,
            _dir: dir,
        },
        fault,
        meta,
        overlay,
        recovery_rx: pause_recovery.then_some(recovery_rx),
    }
}

async fn harness_with_assemble_gate() -> (Harness, Arc<AssembleGateBlob>) {
    harness_with_assemble_gate_and_recovery(None).await
}

async fn harness_with_assemble_gate_and_recovery(
    recovery: Option<Arc<dyn Fn(StorageWriteRecovery) -> bool + Send + Sync>>,
) -> (Harness, Arc<AssembleGateBlob>) {
    harness_with_blob_gate_and_recovery(BlobGatePoint::BeforeAssemble, recovery).await
}

async fn harness_with_post_assemble_gate_and_recovery(
    recovery: Arc<dyn Fn(StorageWriteRecovery) -> bool + Send + Sync>,
) -> (Harness, Arc<AssembleGateBlob>) {
    harness_with_blob_gate_and_recovery(BlobGatePoint::AfterAssemble, Some(recovery)).await
}

async fn harness_with_blob_gate_and_recovery(
    gate_point: BlobGatePoint,
    recovery: Option<Arc<dyn Fn(StorageWriteRecovery) -> bool + Send + Sync>>,
) -> (Harness, Arc<AssembleGateBlob>) {
    let dir = tempfile::tempdir().unwrap();
    let meta: Arc<dyn MetadataStore> = Arc::new(cairn_meta::open_in_memory().unwrap());
    let inner: Arc<dyn BlobStore> = Arc::new(
        cairn_blob::LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
            .await
            .unwrap(),
    );
    let gate = Arc::new(match gate_point {
        BlobGatePoint::BeforeAssemble => AssembleGateBlob::new(inner),
        BlobGatePoint::AfterAssemble => AssembleGateBlob::new_after_assemble(inner),
    });
    let blob: Arc<dyn BlobStore> = gate.clone();
    let (runtime, recovery_slots) = storage_runtime_with_slots(meta.clone(), blob.clone()).await;
    let svc = S3Service::new(
        meta.clone(),
        blob.clone(),
        Arc::new(cairn_types::testing::AllowAll),
        Arc::new(cairn_types::testing::TestClock::default()),
        Arc::new(cairn_crypto::SystemCrypto::new([7u8; 32].into())),
        "us-east-1".to_owned(),
        5 * 1024 * 1024 * 1024,
    )
    .with_storage_runtime(runtime.clone());
    let svc = match recovery {
        Some(recover) => svc
            .with_storage_runtime(storage_runtime(meta.clone(), blob.clone(), Some(recover)).await),
        None => svc,
    };
    (
        Harness {
            svc,
            runtime,
            recovery_slots,
            meta,
            blob,
            _dir: dir,
        },
        gate,
    )
}

/// A harness whose metadata store is a [`ShardedMetadataStore`] over `shards` in-memory shards, to
/// exercise the protocol layer end-to-end under metadata sharding.
async fn harness_sharded(shards: usize) -> Harness {
    let dir = tempfile::tempdir().unwrap();
    let inner: Vec<Arc<dyn MetadataStore>> = (0..shards)
        .map(|_| Arc::new(cairn_meta::open_in_memory().unwrap()) as Arc<dyn MetadataStore>)
        .collect();
    let meta: Arc<dyn MetadataStore> = Arc::new(cairn_meta::ShardedMetadataStore::new(inner));
    let blob: Arc<dyn BlobStore> = Arc::new(
        cairn_blob::LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
            .await
            .unwrap(),
    );
    let clock = Arc::new(cairn_types::testing::TestClock::default());
    let crypto: Arc<dyn cairn_types::traits::Crypto> =
        Arc::new(cairn_crypto::SystemCrypto::new([7u8; 32].into()));
    let (runtime, recovery_slots) = storage_runtime_with_slots(meta.clone(), blob.clone()).await;
    let svc = S3Service::new(
        meta.clone(),
        blob.clone(),
        Arc::new(cairn_types::testing::AllowAll),
        clock,
        crypto,
        "us-east-1".to_owned(),
        5 * 1024 * 1024 * 1024,
    )
    .with_storage_runtime(runtime.clone());
    Harness {
        svc,
        runtime,
        recovery_slots,
        meta,
        blob,
        _dir: dir,
    }
}

/// A harness whose service has transparent at-rest encryption (`CAIRN_ENCRYPT_AT_REST`) enabled, so
/// every committed object with no SSE header / bucket default is still stored encrypted (`AtRest`).
async fn harness_encrypt_at_rest() -> Harness {
    let dir = tempfile::tempdir().unwrap();
    let meta: Arc<dyn MetadataStore> = Arc::new(cairn_meta::open_in_memory().unwrap());
    let blob: Arc<dyn BlobStore> = Arc::new(
        cairn_blob::LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
            .await
            .unwrap(),
    );
    let clock = Arc::new(cairn_types::testing::TestClock::default());
    let crypto: Arc<dyn cairn_types::traits::Crypto> =
        Arc::new(cairn_crypto::SystemCrypto::new([7u8; 32].into()));
    let (runtime, recovery_slots) = storage_runtime_with_slots(meta.clone(), blob.clone()).await;
    let svc = S3Service::new(
        meta.clone(),
        blob.clone(),
        Arc::new(cairn_types::testing::AllowAll),
        clock,
        crypto,
        "us-east-1".to_owned(),
        5 * 1024 * 1024 * 1024,
    )
    .with_storage_runtime(runtime.clone())
    .with_encrypt_at_rest(true);
    Harness {
        svc,
        runtime,
        recovery_slots,
        meta,
        blob,
        _dir: dir,
    }
}

fn req(
    method: Method,
    bucket: Option<&str>,
    key: Option<&str>,
    query: &[(&str, &str)],
    headers: &[(&str, &str)],
    body: Vec<u8>,
) -> (S3Request, cairn_types::BodyStream) {
    req_with_principal(method, bucket, key, query, headers, body, admin())
}

fn req_with_principal(
    method: Method,
    bucket: Option<&str>,
    key: Option<&str>,
    query: &[(&str, &str)],
    headers: &[(&str, &str)],
    body: Vec<u8>,
    principal: Principal,
) -> (S3Request, cairn_types::BodyStream) {
    let mut request_headers: Vec<(String, String)> = headers
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    if method == Method::PUT
        && query.iter().any(|(name, _)| *name == "partNumber")
        && !request_headers
            .iter()
            .any(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        && !request_headers
            .iter()
            .any(|(name, _)| name.eq_ignore_ascii_case("x-amz-decoded-content-length"))
    {
        request_headers.push(("content-length".to_owned(), body.len().to_string()));
    }
    let request = S3Request {
        method,
        bucket: bucket.map(|b| BucketName::parse(b).unwrap()),
        key: key.map(|k| ObjectKey::parse(k).unwrap()),
        query: query
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect(),
        headers: request_headers,
        principal: Some(principal),
        source: ClientSource::Direct(IpAddr::V4(Ipv4Addr::LOCALHOST)),
        secure: false,
        request_id: "req-1".to_owned(),
    };
    let body: cairn_types::BodyStream =
        Box::pin(futures_util::stream::once(
            async move { Ok(Bytes::from(body)) },
        ));
    (request, body)
}

async fn send(svc: &S3Service, parts: (S3Request, cairn_types::BodyStream)) -> S3Response {
    svc.handle(parts.0, parts.1).await
}

async fn drain(resp: S3Response) -> (StatusCode, Vec<(String, String)>, Vec<u8>) {
    use futures_util::StreamExt;
    let body = match resp.body {
        S3Body::Empty => Vec::new(),
        S3Body::Bytes(b) => b.to_vec(),
        S3Body::Stream { mut stream, .. } | S3Body::ZeroCopy { mut stream, .. } => {
            let mut out = Vec::new();
            while let Some(c) = stream.next().await {
                out.extend_from_slice(&c.unwrap());
            }
            out
        }
    };
    (resp.status, resp.headers, body)
}

fn header<'a>(h: &'a [(String, String)], name: &str) -> Option<&'a str> {
    h.iter().find(|(k, _)| k == name).map(|(_, v)| v.as_str())
}

/// An authorization engine that denies `s3:PutObject` on ONE bucket and allows everything else — used
/// to prove the authorize chokepoint classifies a copy-source / part PUT by the write it performs.
struct DenyPutObjectOn(&'static str);
impl cairn_types::traits::AuthorizationEngine for DenyPutObjectOn {
    fn evaluate(&self, input: &cairn_types::authz::AuthzInput) -> cairn_types::authz::Decision {
        use cairn_types::authz::{Action, Decision, DenyReason, Resource};
        let on_target = match &input.resource {
            Resource::Service => false,
            Resource::Object { bucket, .. } => bucket.as_str() == self.0,
            Resource::Bucket(b) => b.as_str() == self.0,
        };
        if input.action == Action::PutObject && on_target {
            Decision::Deny(DenyReason::DefaultDeny)
        } else {
            Decision::Allow
        }
    }
}

/// Denies `s3:GetObject`/`GetObjectVersion` on ONE bucket, allows everything else — to prove the
/// copy source-read authorization runs BEFORE any existence/precondition check.
struct DenyGetObjectOn(&'static str);
impl cairn_types::traits::AuthorizationEngine for DenyGetObjectOn {
    fn evaluate(&self, input: &cairn_types::authz::AuthzInput) -> cairn_types::authz::Decision {
        use cairn_types::authz::{Action, Decision, DenyReason, Resource};
        let on_target =
            matches!(&input.resource, Resource::Object { bucket, .. } if bucket.as_str() == self.0);
        if on_target && matches!(input.action, Action::GetObject | Action::GetObjectVersion) {
            Decision::Deny(DenyReason::DefaultDeny)
        } else {
            Decision::Allow
        }
    }
}

struct DenyGovernanceBypass;
impl cairn_types::traits::AuthorizationEngine for DenyGovernanceBypass {
    fn evaluate(&self, input: &cairn_types::authz::AuthzInput) -> cairn_types::authz::Decision {
        use cairn_types::authz::{Action, Decision, DenyReason};
        if input.action == Action::BypassGovernanceRetention {
            Decision::Deny(DenyReason::DefaultDeny)
        } else {
            Decision::Allow
        }
    }
}

/// Allows object reads only when the protocol propagated the expected typed source provenance into
/// the authorization context. Setup writes remain allowed.
struct RequireGetSource(ClientSource);
impl cairn_types::traits::AuthorizationEngine for RequireGetSource {
    fn evaluate(&self, input: &cairn_types::authz::AuthzInput) -> cairn_types::authz::Decision {
        use cairn_types::authz::{Action, Decision, DenyReason};
        if matches!(input.action, Action::GetObject | Action::GetObjectVersion)
            && input.context.source != self.0
        {
            Decision::Deny(DenyReason::DefaultDeny)
        } else {
            Decision::Allow
        }
    }
}

#[tokio::test]
async fn typed_client_source_reaches_the_authorization_context() {
    let expected = ClientSource::Forwarded("203.0.113.7".parse().unwrap());
    let h = harness_with_authz(Arc::new(RequireGetSource(expected))).await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("source-bucket"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("source-bucket"),
                Some("object"),
                &[],
                &[],
                b"body".to_vec(),
            ),
        )
        .await,
    )
    .await;

    let (mut forwarded, body) = req(
        Method::GET,
        Some("source-bucket"),
        Some("object"),
        &[],
        &[],
        vec![],
    );
    forwarded.source = expected;
    assert_eq!(
        drain(send(&h.svc, (forwarded, body)).await).await.0,
        StatusCode::OK
    );

    let (mut unavailable, body) = req(
        Method::GET,
        Some("source-bucket"),
        Some("object"),
        &[],
        &[],
        vec![],
    );
    unavailable.source = ClientSource::Unavailable;
    assert_eq!(
        drain(send(&h.svc, (unavailable, body)).await).await.0,
        StatusCode::FORBIDDEN
    );
}

/// SECURITY regression (Phase-4 tenancy audit): a CopyObject whose source read the requester is NOT
/// authorized for must be denied with a UNIFORM AccessDenied — BEFORE the source version is resolved
/// or any `x-amz-copy-source-if-*` precondition is evaluated. Otherwise a member who owns the
/// destination bucket learns cross-tenant metadata: existence (404 NoSuchKey vs 403 AccessDenied),
/// exact ETag (`if-match` -> 412 vs 403), and last-modified. This test fails without the reorder:
/// pre-fix, a non-existent denied source returns 404 and a mismatching `if-match` returns 412.
#[tokio::test]
async fn copy_source_read_is_authorized_before_existence_and_preconditions() {
    let h = harness_with_authz(Arc::new(DenyGetObjectOn("srcb"))).await;
    for b in ["srcb", "destb"] {
        drain(send(&h.svc, req(Method::PUT, Some(b), None, &[], &[], vec![])).await).await;
    }
    // Source object exists (PUT allowed; only GET is denied on srcb).
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("srcb"),
                Some("obj"),
                &[],
                &[],
                b"secret".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    async fn copy_status(h: &Harness, hs: &[(&str, &str)]) -> StatusCode {
        drain(
            send(
                &h.svc,
                req(Method::PUT, Some("destb"), Some("dst"), &[], hs, vec![]),
            )
            .await,
        )
        .await
        .0
    }
    // (1) EXISTENCE oracle closed: an existing and a non-existent denied source both return 403.
    let existing = copy_status(&h, &[("x-amz-copy-source", "/srcb/obj")]).await;
    let missing = copy_status(&h, &[("x-amz-copy-source", "/srcb/does-not-exist")]).await;
    assert_eq!(
        existing,
        StatusCode::FORBIDDEN,
        "a denied source read must be 403"
    );
    assert_eq!(
        missing,
        StatusCode::FORBIDDEN,
        "a NON-existent denied source must ALSO be 403, not 404 — no cross-tenant existence oracle"
    );
    // (2) PRECONDITION oracle closed: a mismatching if-match on a denied source is 403, not 412.
    let mismatch = copy_status(
        &h,
        &[
            ("x-amz-copy-source", "/srcb/obj"),
            (
                "x-amz-copy-source-if-match",
                "\"00000000000000000000000000000000\"",
            ),
        ],
    )
    .await;
    assert_eq!(
        mismatch,
        StatusCode::FORBIDDEN,
        "a mismatching precondition on a denied source must be 403, not 412 — no ETag oracle"
    );
}

/// SECURITY regression (Phase-1 authn/authz audit): `object_op` dispatches a copy-source PUT to
/// `copy_object` AHEAD of the `?tagging` arm, so the authorize chokepoint must classify it as the
/// write it performs — `PutObject` — not as the metadata-only `PutObjectTagging` the coexisting
/// `?tagging` query would otherwise select. Before the fix, a principal holding only PutObjectTagging
/// on the destination could OVERWRITE arbitrary objects there via `PUT /dest/key?tagging` carrying
/// `x-amz-copy-source`. This test denies PutObject on the destination and proves the exploit is now
/// refused (it fails without the fix: the copy would authorize as tagging, run, and return 200).
#[tokio::test]
async fn copy_source_put_behind_a_tagging_query_authorizes_as_putobject() {
    let h = harness_with_authz(Arc::new(DenyPutObjectOn("destb"))).await;
    // Seed a readable source object (PutObject on the SOURCE bucket is allowed).
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("srcbkt"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("srcbkt"),
                Some("srckey"),
                &[],
                &[],
                b"source".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("destb"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    // The exploit: a copy that overwrites destb/victim, disguised behind a `?tagging` query.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("destb"),
                Some("victim"),
                &[("tagging", "")],
                &[("x-amz-copy-source", "/srcbkt/srckey")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    let xml = String::from_utf8(body).unwrap();
    assert_eq!(
        st,
        StatusCode::FORBIDDEN,
        "a copy-source PUT?tagging must authorize as PutObject (denied), not tagging; got {st}: {xml}"
    );
    assert!(
        xml.contains("AccessDenied"),
        "expected AccessDenied, got: {xml}"
    );
    // ...and nothing was written to the destination.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("destb"), Some("victim"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_ne!(
        st,
        StatusCode::OK,
        "no object should have been created at destb/victim"
    );
}

#[tokio::test]
async fn full_object_lifecycle() {
    let h = harness().await;

    // Create bucket.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("my-bucket"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Duplicate create -> 409.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("my-bucket"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);

    // PUT object (plain body).
    let put = req(
        Method::PUT,
        Some("my-bucket"),
        Some("docs/a.txt"),
        &[],
        &[("content-type", "text/plain")],
        b"hello world".to_vec(),
    );
    let (st, hdrs, _) = drain(send(&h.svc, put).await).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs, "etag"),
        Some("\"5eb63bbbe01eeed093cb22bb8f5acdc3\"")
    );

    // GET it back.
    let (st, hdrs, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("my-bucket"),
                Some("docs/a.txt"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body, b"hello world");
    assert_eq!(header(&hdrs, "content-type"), Some("text/plain"));
    assert_eq!(header(&hdrs, "content-length"), Some("11"));

    // HEAD.
    let (st, hdrs, body) = drain(
        send(
            &h.svc,
            req(
                Method::HEAD,
                Some("my-bucket"),
                Some("docs/a.txt"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(body.is_empty());
    assert_eq!(header(&hdrs, "content-length"), Some("11"));

    // Ranged GET -> 206.
    let (st, hdrs, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("my-bucket"),
                Some("docs/a.txt"),
                &[],
                &[("range", "bytes=0-4")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::PARTIAL_CONTENT);
    assert_eq!(body, b"hello");
    assert_eq!(header(&hdrs, "content-range"), Some("bytes 0-4/11"));

    // A single-part object has no multipart layout: part 1 is the whole object, part 2 is invalid.
    let (st, hdrs, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("my-bucket"),
                Some("docs/a.txt"),
                &[("partNumber", "1")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body, b"hello world");
    assert_eq!(header(&hdrs, "content-length"), Some("11"));
    assert_eq!(header(&hdrs, "x-amz-mp-parts-count"), None);

    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("my-bucket"),
                Some("docs/a.txt"),
                &[("partNumber", "2")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert!(String::from_utf8_lossy(&body).contains("InvalidPart"));

    // Conditional If-None-Match with the current ETag -> 304.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("my-bucket"),
                Some("docs/a.txt"),
                &[],
                &[("if-none-match", "\"5eb63bbbe01eeed093cb22bb8f5acdc3\"")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_MODIFIED);

    // LIST objects (v2).
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("my-bucket"),
                None,
                &[("list-type", "2")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let xml = String::from_utf8(body).unwrap();
    assert!(xml.contains("<Key>docs/a.txt</Key>"), "listing: {xml}");

    // DELETE.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("my-bucket"),
                Some("docs/a.txt"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    // GET after delete -> 404.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("my-bucket"),
                Some("docs/a.txt"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn streaming_chunked_put_is_deframed() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("strm"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;

    // Build an aws-chunked body carrying "the quick brown fox" across two chunks.
    let payload = b"the quick brown fox";
    let mut chunked = Vec::new();
    chunked.extend_from_slice(format!("{:x}\r\n", 9).as_bytes());
    chunked.extend_from_slice(&payload[..9]);
    chunked.extend_from_slice(b"\r\n");
    chunked.extend_from_slice(format!("{:x}\r\n", payload.len() - 9).as_bytes());
    chunked.extend_from_slice(&payload[9..]);
    chunked.extend_from_slice(b"\r\n0\r\n\r\n");

    let put = req(
        Method::PUT,
        Some("strm"),
        Some("obj"),
        &[],
        &[
            // Unsigned streaming: de-frame without verifying a per-chunk signature chain.
            ("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD"),
            ("content-type", "text/plain"),
        ],
        chunked,
    );
    let (st, hdrs, _) = drain(send(&h.svc, put).await).await;
    assert_eq!(st, StatusCode::OK);
    // ETag is the MD5 of the DE-FRAMED plaintext, not the framed body.
    let want_etag = format!("\"{}\"", md5_hex(payload));
    assert_eq!(header(&hdrs, "etag"), Some(want_etag.as_str()));

    let (st, _, body) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("strm"), Some("obj"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        body, payload,
        "streaming body must be de-framed to the original payload"
    );
}

/// `aws-chunked` is a TRANSFER coding describing the request-body framing, not a content coding of
/// the stored object. AWS strips it before storing; Cairn used to persist it verbatim, so every
/// GET advertised a framing the response body does not use — and the replication sink forwarded
/// the lie downstream (audit 2026-07).
#[tokio::test]
async fn aws_chunked_is_stripped_from_stored_content_encoding() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("cencode"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;

    // A one-chunk aws-chunked framing of `payload`, reused by every streaming case below.
    let payload = b"the quick brown fox";
    let framed = || {
        let mut c = Vec::new();
        c.extend_from_slice(format!("{:x}\r\n", payload.len()).as_bytes());
        c.extend_from_slice(payload);
        c.extend_from_slice(b"\r\n0\r\n\r\n");
        c
    };

    // (key, sent content-encoding, expected stored/echoed value, streaming?)
    let cases: [(&str, &str, Option<&str>, bool); 4] = [
        // The exact boto3 flexible-checksum shape: the real coding survives, the token does not.
        ("mixed", "gzip,aws-chunked", Some("gzip"), true),
        // aws-chunked alone leaves NOTHING to store: the header must be absent, not empty.
        ("only", "aws-chunked", None, true),
        // Case-insensitive token match; the other codings keep their order.
        ("multi", "gzip, AWS-Chunked, br", Some("gzip, br"), true),
        // The verbatim fast path must not regress.
        ("plain", "gzip", Some("gzip"), false),
    ];
    for (key, sent, want, streaming) in cases {
        let mut headers: Vec<(&str, &str)> = vec![("content-encoding", sent)];
        let body = if streaming {
            headers.push(("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD"));
            framed()
        } else {
            payload.to_vec()
        };
        let (st, _, _) = drain(
            send(
                &h.svc,
                req(Method::PUT, Some("cencode"), Some(key), &[], &headers, body),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::OK, "PUT {key} must still succeed");
        let (st, hdrs, got) = drain(
            send(
                &h.svc,
                req(Method::GET, Some("cencode"), Some(key), &[], &[], vec![]),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(
            header(&hdrs, "content-encoding"),
            want,
            "stored content-encoding for {key} (sent {sent:?})"
        );
        // Normalizing the header must not disturb the F-5 de-framing of the body.
        assert_eq!(got, payload, "body round-trip for {key}");
    }
}

/// Build a SigV4 signed `aws-chunked` body for `payloads` and the matching signed-streaming
/// context, using cairn-auth's signing primitives the way a real client would. The returned
/// context seeds the decoder's per-chunk chain; `tamper` flips a payload byte AFTER signing so
/// the chain no longer verifies.
fn signed_streaming(
    payloads: &[&[u8]],
    tamper: bool,
) -> (Vec<u8>, cairn_types::ChunkSigningContext) {
    use sha2::Digest;
    let secret = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY";
    let amzdate = "20260101T000000Z";
    let scope = "20260101/us-east-1/s3/aws4_request";
    let seed = "0000000000000000000000000000000000000000000000000000000000000000";
    let key = cairn_auth::streaming_signing_key(secret, "20260101", "us-east-1");

    let mut prev = seed.to_owned();
    let mut body = Vec::new();
    // The wire stream carries each payload chunk then a terminating zero-size chunk.
    let mut chunks: Vec<&[u8]> = payloads.to_vec();
    chunks.push(b"");
    for p in &chunks {
        let hash = hex::encode(sha2::Sha256::digest(p));
        let sts = cairn_auth::chunk_string_to_sign(amzdate, scope, &prev, &hash);
        let sig = cairn_auth::compute_signature(&key, &sts);
        body.extend_from_slice(format!("{:x};chunk-signature={}\r\n", p.len(), sig).as_bytes());
        body.extend_from_slice(p);
        body.extend_from_slice(b"\r\n");
        prev = sig;
    }
    // The empty final chunk already emitted the blank trailer terminator.

    if tamper {
        // Corrupt the first payload byte: signed, but the chunk hash no longer matches.
        let first = payloads.first().copied().unwrap_or(b"");
        if let Some(pos) = body.windows(first.len()).position(|w| w == first) {
            body[pos] ^= 0xff;
        }
    }

    let ctx = cairn_types::ChunkSigningContext {
        seed_signature: seed.to_owned(),
        signing_key: key,
        amz_date: amzdate.to_owned(),
        scope: scope.to_owned(),
    };
    (body, ctx)
}

fn signed_streaming_principal(ctx: cairn_types::ChunkSigningContext) -> Principal {
    let mut p = admin();
    p.chunk_signing = Some(ctx);
    p
}

#[tokio::test]
async fn signed_streaming_put_with_valid_chain_succeeds() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("sgn"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;

    let payload: &[u8] = b"the quick brown fox jumps over the lazy dog";
    let (body, ctx) = signed_streaming(&[payload], false);
    let put = req_with_principal(
        Method::PUT,
        Some("sgn"),
        Some("ok"),
        &[],
        &[
            ("x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"),
            ("content-type", "application/octet-stream"),
        ],
        body,
        signed_streaming_principal(ctx),
    );
    let (st, hdrs, _) = drain(send(&h.svc, put).await).await;
    assert_eq!(st, StatusCode::OK, "valid signed chain must be accepted");
    assert_eq!(
        header(&hdrs, "etag"),
        Some(format!("\"{}\"", md5_hex(payload)).as_str())
    );

    // And the de-framed plaintext round-trips.
    let (st, _, got) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("sgn"), Some("ok"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(got, payload);
}

#[tokio::test]
async fn signed_streaming_put_with_wrong_chunk_signature_is_rejected() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("bad"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;

    let payload: &[u8] = b"the quick brown fox jumps over the lazy dog";
    let (body, ctx) = signed_streaming(&[payload], true);
    let put = req_with_principal(
        Method::PUT,
        Some("bad"),
        Some("tampered"),
        &[],
        &[
            ("x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"),
            ("content-type", "application/octet-stream"),
        ],
        body,
        signed_streaming_principal(ctx),
    );
    let (st, _, _) = drain(send(&h.svc, put).await).await;
    assert_eq!(
        st,
        StatusCode::FORBIDDEN,
        "a tampered signed-streaming chunk must be rejected"
    );

    // The object must NOT have been stored.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("bad"), Some("tampered"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::NOT_FOUND,
        "tampered upload must not be stored"
    );
}

const SIGNED_TRAILER_SENTINEL: &str = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER";

/// Turn a `signed_streaming` body into its `-TRAILER` form: replace the empty trailer section
/// after the signed zero-size chunk with a checksum trailer line and a trailer signature line.
fn with_signed_trailer(mut body: Vec<u8>) -> Vec<u8> {
    assert!(body.ends_with(b"\r\n\r\n"));
    body.truncate(body.len() - 4);
    body.extend_from_slice(b"\r\n");
    body.extend_from_slice(b"x-amz-checksum-crc32:AAAAAA==\r\n");
    body.extend_from_slice(
        b"x-amz-trailer-signature:0000000000000000000000000000000000000000000000000000000000000000\r\n\r\n",
    );
    body
}

async fn put_signed_trailer(
    h: &Harness,
    bucket: &str,
    key: &str,
    body: Vec<u8>,
    ctx: cairn_types::ChunkSigningContext,
    sentinel: &str,
) -> StatusCode {
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some(bucket), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let put = req_with_principal(
        Method::PUT,
        Some(bucket),
        Some(key),
        &[],
        &[
            ("x-amz-content-sha256", sentinel),
            ("content-type", "application/octet-stream"),
        ],
        body,
        signed_streaming_principal(ctx),
    );
    drain(send(&h.svc, put).await).await.0
}

async fn get_status(h: &Harness, bucket: &str, key: &str) -> (StatusCode, Vec<u8>) {
    let (st, _, got) = drain(
        send(
            &h.svc,
            req(Method::GET, Some(bucket), Some(key), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    (st, got)
}

#[tokio::test]
async fn signed_trailer_streaming_put_with_valid_chain_succeeds() {
    let h = harness().await;
    let payload: &[u8] = b"the quick brown fox jumps over the lazy dog";
    let (body, ctx) = signed_streaming(&[payload], false);
    let st = put_signed_trailer(
        &h,
        "sgt",
        "ok",
        with_signed_trailer(body),
        ctx,
        SIGNED_TRAILER_SENTINEL,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "valid signed-trailer chain accepted");
    let (st, got) = get_status(&h, "sgt", "ok").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        got, payload,
        "exact payload stored, framing and trailer gone"
    );
}

#[tokio::test]
async fn signed_trailer_streaming_put_with_tampered_payload_is_rejected() {
    let h = harness().await;
    let payload: &[u8] = b"the quick brown fox jumps over the lazy dog";
    let (body, ctx) = signed_streaming(&[payload], true);
    let st = put_signed_trailer(
        &h,
        "sgtp",
        "bad",
        with_signed_trailer(body),
        ctx,
        SIGNED_TRAILER_SENTINEL,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::FORBIDDEN,
        "tampered payload must be rejected"
    );
    assert_eq!(get_status(&h, "sgtp", "bad").await.0, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn signed_trailer_streaming_put_with_tampered_chunk_signature_is_rejected() {
    let h = harness().await;
    let payload: &[u8] = b"the quick brown fox jumps over the lazy dog";
    let (mut body, ctx) = signed_streaming(&[payload], false);
    // Corrupt the first hex digit of the first chunk's signature, leaving the payload intact.
    let pos = body
        .windows(b";chunk-signature=".len())
        .position(|w| w == b";chunk-signature=")
        .map(|p| p + b";chunk-signature=".len())
        .unwrap();
    body[pos] = if body[pos] == b'0' { b'1' } else { b'0' };
    let st = put_signed_trailer(
        &h,
        "sgts",
        "bad",
        with_signed_trailer(body),
        ctx,
        SIGNED_TRAILER_SENTINEL,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "bad chunk signature rejected");
    assert_eq!(get_status(&h, "sgts", "bad").await.0, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn unknown_streaming_sentinel_is_rejected_before_staging() {
    let h = harness().await;
    let payload: &[u8] = b"the quick brown fox jumps over the lazy dog";
    for (i, sentinel) in [
        "STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD",
        "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-BOGUS",
        "STREAMING-FOO",
    ]
    .into_iter()
    .enumerate()
    {
        let bucket = format!("unk{i}");
        let (body, ctx) = signed_streaming(&[payload], false);
        let st = put_signed_trailer(&h, &bucket, "obj", body, ctx, sentinel).await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{sentinel} must fail closed");
        assert_eq!(
            get_status(&h, &bucket, "obj").await.0,
            StatusCode::NOT_FOUND,
            "{sentinel} must not store anything"
        );
    }
}

#[tokio::test]
async fn signed_streaming_sentinel_without_context_is_rejected() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("noctx"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;

    // A signed sentinel but no SigV4 streaming context on the principal (e.g. it never went
    // through the header path) is invalid and must be refused before any bytes are stored.
    let (body, _ctx) = signed_streaming(&[b"data"], false);
    let put = req_with_principal(
        Method::PUT,
        Some("noctx"),
        Some("k"),
        &[],
        &[("x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD")],
        body,
        admin(), // chunk_signing is None
    );
    let (st, _, _) = drain(send(&h.svc, put).await).await;
    assert_eq!(st, StatusCode::FORBIDDEN);
}

// The test harness clock is fixed at 1_700_000_000s = Tue, 14 Nov 2023 22:13:20 GMT, so an
// object PUT through it has that last-modified. These bracket it for time-based conditionals.
const BEFORE_LM: &str = "Sat, 01 Jan 2022 00:00:00 GMT";
const AFTER_LM: &str = "Wed, 01 Jan 2025 00:00:00 GMT";

/// PUT a small object into a fresh bucket, returning its quoted ETag.
async fn put_simple(h: &Harness, bucket: &str, key: &str) -> String {
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some(bucket), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some(bucket),
                Some(key),
                &[],
                &[],
                b"conditional".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    header(&hdrs, "etag").unwrap().to_owned()
}

#[tokio::test]
async fn sampled_put_timing_covers_one_successful_response_path() {
    let h = harness().await;
    put_simple(&h, "timed", "obj").await;
    let samples = h.svc.drain_put_timings();
    assert_eq!(samples.len(), 7);
    assert!(samples.iter().all(|sample| sample.completed));
    for stage in [
        PutStage::Total,
        PutStage::Preflight,
        PutStage::StorageAdmission,
        PutStage::BlobStage,
        PutStage::PublicationPrep,
        PutStage::Publication,
        PutStage::Notification,
    ] {
        assert_eq!(
            samples
                .iter()
                .filter(|sample| sample.stage == stage)
                .count(),
            1
        );
    }
    assert_eq!(h.svc.put_timings_dropped_total(), 0);
}

#[tokio::test]
async fn sampled_put_timing_marks_failed_publication_after_stage() {
    let (h, meta) = in_memory_harness().await;
    let (status, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("timed-fail"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    h.svc.drain_put_timings();
    meta.reject_next_storage_admission_out_of_space();
    let (status, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("timed-fail"),
                Some("obj"),
                &[],
                &[],
                b"data".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::INSUFFICIENT_STORAGE);
    let samples = h.svc.drain_put_timings();
    assert!(
        samples
            .iter()
            .any(|sample| sample.stage == PutStage::Preflight && sample.completed)
    );
    assert!(
        samples
            .iter()
            .any(|sample| sample.stage == PutStage::StorageAdmission && sample.completed),
        "planning is in-memory and completes before the body"
    );
    assert!(
        samples
            .iter()
            .any(|sample| sample.stage == PutStage::BlobStage && sample.completed),
        "the body was durably staged before the publication failed"
    );
    assert!(
        samples
            .iter()
            .any(|sample| sample.stage == PutStage::Publication && !sample.completed)
    );
    assert!(
        samples
            .iter()
            .any(|sample| sample.stage == PutStage::Total && !sample.completed)
    );
}

#[tokio::test]
async fn conditional_get_modified_since_returns_304() {
    let h = harness().await;
    put_simple(&h, "cond", "obj").await;

    // Not modified since a date AFTER last-modified => 304.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("cond"),
                Some("obj"),
                &[],
                &[("if-modified-since", AFTER_LM)],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_MODIFIED);

    // Modified since a date BEFORE last-modified => normal 200.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("cond"),
                Some("obj"),
                &[],
                &[("if-modified-since", BEFORE_LM)],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body, b"conditional");
}

#[tokio::test]
async fn conditional_get_unmodified_since_returns_412() {
    let h = harness().await;
    put_simple(&h, "cond2", "obj").await;

    // The object WAS modified after this date => If-Unmodified-Since fails => 412.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("cond2"),
                Some("obj"),
                &[],
                &[("if-unmodified-since", BEFORE_LM)],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::PRECONDITION_FAILED);
}

#[tokio::test]
async fn conditional_head_returns_304_and_412() {
    let h = harness().await;
    let etag = put_simple(&h, "cond3", "obj").await;

    // HEAD with If-None-Match matching the ETag => 304.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::HEAD,
                Some("cond3"),
                Some("obj"),
                &[],
                &[("if-none-match", etag.as_str())],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_MODIFIED, "conditional HEAD must 304");

    // HEAD with If-Match not matching => 412.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::HEAD,
                Some("cond3"),
                Some("obj"),
                &[],
                &[("if-match", "\"deadbeefdeadbeefdeadbeefdeadbeef\"")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::PRECONDITION_FAILED,
        "conditional HEAD must 412"
    );

    // HEAD with If-Modified-Since after last-modified => 304.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::HEAD,
                Some("cond3"),
                Some("obj"),
                &[],
                &[("if-modified-since", AFTER_LM)],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_MODIFIED);
}

#[tokio::test]
async fn copy_source_if_match_and_modified_since_preconditions() {
    let h = harness().await;
    let etag = put_simple(&h, "src", "k").await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("dst"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;

    // Copy with a non-matching x-amz-copy-source-if-match => 412.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("dst"),
                Some("c1"),
                &[],
                &[
                    ("x-amz-copy-source", "/src/k"),
                    (
                        "x-amz-copy-source-if-match",
                        "\"00000000000000000000000000000000\"",
                    ),
                ],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::PRECONDITION_FAILED);

    // Copy with a matching if-match and a satisfied if-unmodified-since => succeeds.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("dst"),
                Some("c2"),
                &[],
                &[
                    ("x-amz-copy-source", "/src/k"),
                    ("x-amz-copy-source-if-match", etag.as_str()),
                    ("x-amz-copy-source-if-unmodified-since", AFTER_LM),
                ],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Copy with x-amz-copy-source-if-modified-since AFTER last-modified (not modified) => 412.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("dst"),
                Some("c3"),
                &[],
                &[
                    ("x-amz-copy-source", "/src/k"),
                    ("x-amz-copy-source-if-modified-since", AFTER_LM),
                ],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::PRECONDITION_FAILED);
}

fn sha256_b64(data: &[u8]) -> String {
    use base64::Engine;
    use sha2::Digest;
    base64::engine::general_purpose::STANDARD.encode(sha2::Sha256::digest(data))
}

#[tokio::test]
async fn put_with_matching_checksum_succeeds() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("cks"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;

    let payload = b"checksum me please".to_vec();
    let want = sha256_b64(&payload);
    let put = req(
        Method::PUT,
        Some("cks"),
        Some("good"),
        &[],
        &[("x-amz-checksum-sha256", want.as_str())],
        payload,
    );
    let (st, _, _) = drain(send(&h.svc, put).await).await;
    assert_eq!(st, StatusCode::OK, "matching checksum must be accepted");
}

#[tokio::test]
async fn put_with_mismatching_checksum_is_bad_digest_and_not_stored() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("cks2"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;

    let payload = b"checksum me please".to_vec();
    // A checksum computed over different bytes -> mismatch.
    let wrong = sha256_b64(b"some other content entirely");
    let put = req(
        Method::PUT,
        Some("cks2"),
        Some("bad"),
        &[],
        &[("x-amz-checksum-sha256", wrong.as_str())],
        payload,
    );
    let (st, _, _) = drain(send(&h.svc, put).await).await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "mismatching checksum must be BadDigest"
    );

    // The object must not have been stored.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("cks2"), Some("bad"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
}

// A modern SDK (boto3 >=1.36, aws-cli v2, JS/Go/Java v2) sends a checksum by default and validates
// the round-trip by reading `x-amz-checksum-{algo}` off the response. Cairn must echo the stored
// checksum on the PUT response, and on GET/HEAD when the client opts in with
// `x-amz-checksum-mode: ENABLED` — but never on a partial (Range/206) GET, and never unprompted.
#[tokio::test]
async fn stored_checksum_is_echoed_on_put_get_head_but_not_on_range_or_unprompted() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("ckecho"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;

    let payload = b"the quick brown fox jumps over the lazy dog".to_vec();
    let want_sha = sha256_b64(&payload);

    // PUT carrying a SHA-256 checksum: the response echoes it + the checksum type.
    let put = req(
        Method::PUT,
        Some("ckecho"),
        Some("obj"),
        &[],
        &[("x-amz-checksum-sha256", want_sha.as_str())],
        payload.clone(),
    );
    let (st, hdrs, _) = drain(send(&h.svc, put).await).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs, "x-amz-checksum-sha256"),
        Some(want_sha.as_str()),
        "PUT response must echo the computed checksum"
    );
    assert_eq!(header(&hdrs, "x-amz-checksum-type"), Some("FULL_OBJECT"));

    // GET with checksum mode enabled echoes the stored checksum.
    let get = req(
        Method::GET,
        Some("ckecho"),
        Some("obj"),
        &[],
        &[("x-amz-checksum-mode", "ENABLED")],
        vec![],
    );
    let (st, hdrs, body) = drain(send(&h.svc, get).await).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body, payload);
    assert_eq!(
        header(&hdrs, "x-amz-checksum-sha256"),
        Some(want_sha.as_str())
    );
    assert_eq!(header(&hdrs, "x-amz-checksum-type"), Some("FULL_OBJECT"));

    // GET without the mode header must NOT leak the checksum (S3 only echoes on opt-in).
    let get_plain = req(Method::GET, Some("ckecho"), Some("obj"), &[], &[], vec![]);
    let (_, hdrs, _) = drain(send(&h.svc, get_plain).await).await;
    assert_eq!(header(&hdrs, "x-amz-checksum-sha256"), None);

    // HEAD with the mode header echoes it.
    let head = req(
        Method::HEAD,
        Some("ckecho"),
        Some("obj"),
        &[],
        &[("x-amz-checksum-mode", "ENABLED")],
        vec![],
    );
    let (st, hdrs, _) = drain(send(&h.svc, head).await).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs, "x-amz-checksum-sha256"),
        Some(want_sha.as_str())
    );

    // A Range GET (206) must NOT echo a whole-object checksum — it would not match the slice.
    let ranged = req(
        Method::GET,
        Some("ckecho"),
        Some("obj"),
        &[],
        &[("x-amz-checksum-mode", "ENABLED"), ("range", "bytes=0-3")],
        vec![],
    );
    let (st, hdrs, _) = drain(send(&h.svc, ranged).await).await;
    assert_eq!(st, StatusCode::PARTIAL_CONTENT);
    assert_eq!(header(&hdrs, "x-amz-checksum-sha256"), None);
}

// CRC-64/NVME is the AWS CLI v2 / CRT default flexible checksum. Cairn must recognize it, compute it
// server-side when requested, and echo it consistently across PUT and GET.
#[tokio::test]
async fn crc64nvme_checksum_is_computed_and_echoed() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("ck64"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;

    let payload = b"123456789".to_vec(); // canonical CRC-64/NVME check-vector input
    // The SDK asks the server to compute the checksum via the selector header (no value to verify).
    let put = req(
        Method::PUT,
        Some("ck64"),
        Some("obj"),
        &[],
        &[("x-amz-sdk-checksum-algorithm", "CRC64NVME")],
        payload.clone(),
    );
    let (st, hdrs, _) = drain(send(&h.svc, put).await).await;
    assert_eq!(st, StatusCode::OK);
    // 0xAE8B14860A799888 big-endian, base64-encoded.
    let put_crc = header(&hdrs, "x-amz-checksum-crc64nvme")
        .expect("CRC64NVME echoed on PUT")
        .to_owned();
    assert_eq!(put_crc, "rosUhgp5mIg=");

    let get = req(
        Method::GET,
        Some("ck64"),
        Some("obj"),
        &[],
        &[("x-amz-checksum-mode", "ENABLED")],
        vec![],
    );
    let (st, hdrs, body) = drain(send(&h.svc, get).await).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body, payload);
    assert_eq!(
        header(&hdrs, "x-amz-checksum-crc64nvme"),
        Some(put_crc.as_str())
    );
}

/// A physical write must have both explicit process ownership and bounded recovery admission
/// before the request body or filesystem can be touched.
#[tokio::test]
async fn put_without_storage_runtime_or_recovery_admission_never_reads_body() {
    for install_runtime in [false, true] {
        let h = harness().await;
        let (status, _, _) = drain(
            send(
                &h.svc,
                req(Method::PUT, Some("no-admission"), None, &[], &[], vec![]),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let mut svc = S3Service::new(
            h.meta.clone(),
            h.blob.clone(),
            Arc::new(cairn_types::testing::AllowAll),
            Arc::new(cairn_types::testing::TestClock::default()),
            Arc::new(cairn_crypto::SystemCrypto::new([7u8; 32].into())),
            "us-east-1".into(),
            1024,
        );
        if install_runtime {
            let generation = StorageToken::generate();
            h.meta
                .submit(cairn_types::Mutation::BeginStorageGeneration {
                    generation: generation.clone(),
                })
                .await
                .unwrap();
            svc = svc.with_storage_runtime(StorageWriteRuntime::new(
                generation,
                Arc::new(()),
                Arc::new(|| Box::pin(async { None })),
                Arc::new(|_| panic!("rejected recovery admission has no plan to recover")),
            ));
        }
        let read = Arc::new(AtomicBool::new(false));
        let observed = read.clone();
        let body = Box::pin(futures_util::stream::once(async move {
            observed.store(true, Ordering::Release);
            Ok(Bytes::from_static(b"must not read"))
        }));
        let (request, _) = req(
            Method::PUT,
            Some("no-admission"),
            Some("object"),
            &[],
            &[("content-length", "13")],
            vec![],
        );
        let (status, _, _) = drain(svc.handle(request, body).await).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(!read.load(Ordering::Acquire));
        assert_eq!(blob_file_count(h._dir.path()), 0);
        assert!(
            h.meta
                .current_version(
                    &BucketName::parse("no-admission").unwrap(),
                    &ObjectKey::parse("object").unwrap()
                )
                .await
                .unwrap()
                .is_none()
        );
    }
}

// Count regular files under the blob-store root, skipping the `.staging` area. Metadata is
// in-memory in these tests, so every remaining file is an object blob — used to prove a rejected
// PUT leaves no orphan.
fn blob_file_count(root: &std::path::Path) -> usize {
    fn walk(dir: &std::path::Path, n: &mut usize) {
        for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            let p = e.path();
            if p.is_dir() {
                if e.file_name() != ".staging" {
                    walk(&p, n);
                }
            } else {
                *n += 1;
            }
        }
    }
    let mut n = 0;
    walk(root, &mut n);
    n
}

// H1: a syntactically invalid Content-MD5 must be rejected (InvalidDigest / 400) BEFORE anything is
// staged, so it can never leave an orphaned durable blob. The status is 400 even with the bug; the
// discriminating assertion is that no blob file remains on disk.
#[tokio::test]
async fn put_with_invalid_content_md5_is_invalid_digest_and_leaks_no_blob() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("md5b"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;

    // "!!not-valid-base64!!" contains characters outside the standard base64 alphabet.
    let put = req(
        Method::PUT,
        Some("md5b"),
        Some("obj"),
        &[],
        &[("content-md5", "!!not-valid-base64!!")],
        b"some payload".to_vec(),
    );
    let (st, _, _) = drain(send(&h.svc, put).await).await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "invalid Content-MD5 must be InvalidDigest (400)"
    );
    assert_eq!(
        blob_file_count(h._dir.path()),
        0,
        "invalid Content-MD5 leaked a staged blob (H1)"
    );

    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("md5b"), Some("obj"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
}

fn md5_hex(data: &[u8]) -> String {
    use md5::{Digest, Md5};
    let mut h = Md5::new();
    h.update(data);
    hex::encode(h.finalize())
}

fn between(s: &str, start: &str, end: &str) -> String {
    let i = s.find(start).expect("start tag") + start.len();
    let j = s[i..].find(end).expect("end tag") + i;
    s[i..j].to_owned()
}

#[tokio::test]
async fn multipart_lifecycle() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("mpb"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;

    // Initiate.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("mpb"),
                Some("big.bin"),
                &[("uploads", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let upload_id = between(
        &String::from_utf8(body).unwrap(),
        "<UploadId>",
        "</UploadId>",
    );

    // Part 1 must be >= 5 MiB; part 2 is the small tail.
    let part1 = vec![b'a'; 5 * 1024 * 1024];
    let part2 = b"the-tail".to_vec();
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mpb"),
                Some("big.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[],
                part1.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let etag1 = header(&hdrs, "etag").unwrap().to_owned();
    let (_, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mpb"),
                Some("big.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "3")],
                &[],
                part2.clone(),
            ),
        )
        .await,
    )
    .await;
    let etag3 = header(&hdrs, "etag").unwrap().to_owned();

    // Complete. Part numbers are deliberately non-contiguous (1 and 3), which S3 permits.
    let complete = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag1}</ETag></Part>\
         <Part><PartNumber>3</PartNumber><ETag>{etag3}</ETag></Part></CompleteMultipartUpload>"
    );
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("mpb"),
                Some("big.bin"),
                &[("uploadId", upload_id.as_str())],
                &[],
                complete.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        String::from_utf8(body).unwrap().contains("-2"),
        "multipart ETag has part-count suffix"
    );

    // The assembled object is the concatenation of the parts.
    let (st, _, got) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("mpb"), Some("big.bin"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let mut expected = part1.clone();
    expected.extend_from_slice(&part2);
    assert_eq!(got.len(), expected.len());
    assert_eq!(got, expected);

    // A completed multipart object retains its part layout and serves GET/HEAD ?partNumber.
    let (st, hdrs, got_part) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("mpb"),
                Some("big.bin"),
                &[("partNumber", "1")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::PARTIAL_CONTENT);
    assert_eq!(got_part, part1);
    assert_eq!(header(&hdrs, "content-length"), Some("5242880"));
    assert_eq!(
        header(&hdrs, "content-range"),
        Some("bytes 0-5242879/5242888")
    );
    assert_eq!(header(&hdrs, "x-amz-mp-parts-count"), Some("2"));

    let (st, hdrs, got_part) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("mpb"),
                Some("big.bin"),
                &[("partNumber", "3")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::PARTIAL_CONTENT);
    assert_eq!(got_part, part2);
    assert_eq!(header(&hdrs, "content-length"), Some("8"));
    assert_eq!(
        header(&hdrs, "content-range"),
        Some("bytes 5242880-5242887/5242888")
    );
    assert_eq!(header(&hdrs, "x-amz-mp-parts-count"), Some("2"));

    let (st, hdrs, got_part) = drain(
        send(
            &h.svc,
            req(
                Method::HEAD,
                Some("mpb"),
                Some("big.bin"),
                &[("partNumber", "3")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::PARTIAL_CONTENT);
    assert!(got_part.is_empty());
    assert_eq!(header(&hdrs, "content-length"), Some("8"));
    assert_eq!(
        header(&hdrs, "content-range"),
        Some("bytes 5242880-5242887/5242888")
    );
    assert_eq!(header(&hdrs, "x-amz-mp-parts-count"), Some("2"));

    for (query, headers, expected_code) in [
        (&[("partNumber", "2")][..], &[][..], "InvalidPart"),
        (&[("partNumber", "4")][..], &[][..], "InvalidPart"),
        (&[("partNumber", "0")][..], &[][..], "InvalidArgument"),
        (
            &[("partNumber", "3")][..],
            &[("range", "bytes=0-99")][..],
            "InvalidArgument",
        ),
    ] {
        let (st, _, body) = drain(
            send(
                &h.svc,
                req(
                    Method::GET,
                    Some("mpb"),
                    Some("big.bin"),
                    query,
                    headers,
                    vec![],
                ),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{expected_code}");
        assert!(
            String::from_utf8_lossy(&body).contains(expected_code),
            "expected {expected_code} in {}",
            String::from_utf8_lossy(&body)
        );
    }

    // GetObjectAttributes can enumerate the completed layout, one page at a time.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("mpb"),
                Some("big.bin"),
                &[("attributes", ""), ("max-parts", "1")],
                &[("x-amz-object-attributes", "ObjectParts")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let xml = String::from_utf8(body).unwrap();
    assert!(xml.contains("<ObjectParts>"), "{xml}");
    assert!(
        xml.contains("<TotalPartsCount>2</TotalPartsCount>"),
        "{xml}"
    );
    assert!(xml.contains("<PartsCount>1</PartsCount>"), "{xml}");
    assert!(xml.contains("<IsTruncated>true</IsTruncated>"), "{xml}");
    assert!(
        xml.contains("<NextPartNumberMarker>1</NextPartNumberMarker>"),
        "{xml}"
    );
    assert!(
        xml.contains("<Part><PartNumber>1</PartNumber><Size>5242880</Size></Part>"),
        "{xml}"
    );
    assert!(!xml.contains("<Part><PartNumber>3</PartNumber>"), "{xml}");

    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("mpb"),
                Some("big.bin"),
                &[
                    ("attributes", ""),
                    ("max-parts", "1"),
                    ("part-number-marker", "1"),
                ],
                &[("x-amz-object-attributes", "ObjectParts")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let xml = String::from_utf8(body).unwrap();
    assert!(xml.contains("<IsTruncated>false</IsTruncated>"), "{xml}");
    assert!(
        xml.contains("<Part><PartNumber>3</PartNumber><Size>8</Size></Part>"),
        "{xml}"
    );
    assert!(!xml.contains("<NextPartNumberMarker>"), "{xml}");
    let row = h
        .meta
        .current_version(
            &BucketName::parse("mpb").unwrap(),
            &ObjectKey::parse("big.bin").unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row.multipart_parts,
        Some(vec![
            cairn_types::object::MultipartPartRecord {
                part_number: 1,
                size: part1.len() as u64,
            },
            cairn_types::object::MultipartPartRecord {
                part_number: 3,
                size: part2.len() as u64,
            },
        ])
    );
    assert_eq!(
        row.internal_blake3,
        Some(blake3::hash(&expected).to_hex().to_string())
    );
    assert_eq!(row.internal_sha256, None);
    assert!(
        row.checksums.is_empty(),
        "internal digest must not become an S3 checksum"
    );

    // The same concatenated plaintext staged in one PUT must produce the identical BLAKE3
    // baseline: the digest is path-independent, not an artifact of multipart assembly.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mpb"),
                Some("single-equivalent.bin"),
                &[],
                &[],
                expected.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let single = h
        .meta
        .current_version(
            &BucketName::parse("mpb").unwrap(),
            &ObjectKey::parse("single-equivalent.bin").unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(single.internal_blake3, row.internal_blake3);
    assert_eq!(single.internal_sha256, None);
    assert_ne!(
        single.etag, row.etag,
        "single PUT and multipart ETags differ"
    );

    // A completed multipart object carries the same per-object metadata sidecar as an ordinary
    // object, so a lost index can rebuild the row from the durable file.
    let sidecar_path = h._dir.path().join(format!(
        "{}.meta",
        row.storage_path.as_ref().expect("assembled path").as_str()
    ));
    let sidecar = tokio::fs::read(&sidecar_path).await.unwrap();
    let record = cairn_types::storage::ObjectMetadataRecord::decode(&sidecar).unwrap();
    assert_eq!(record.row_id, row.id);
    assert_eq!(record.etag, row.etag);
    assert_eq!(record.size_logical, row.size_logical);
    assert_eq!(
        record.multipart_parts, row.multipart_parts,
        "the v2 sidecar must keep the part layout that ?partNumber relies on"
    );
}

/// Audit 2026-07: an uploadId is scoped to its (bucket, key). Completing it against a different key
/// must be NoSuchUpload — never a silent write to the wrong path — and must not brick the upload.
#[tokio::test]
async fn complete_multipart_against_wrong_key_is_no_such_upload() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("mpb"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    // Initiate for key "right.bin".
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("mpb"),
                Some("right.bin"),
                &[("uploads", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let upload_id = between(
        &String::from_utf8(body).unwrap(),
        "<UploadId>",
        "</UploadId>",
    );
    // Upload a single part (the last part may be under 5 MiB).
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mpb"),
                Some("right.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[],
                b"hello".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let etag1 = header(&hdrs, "etag").unwrap().to_owned();
    let complete = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag1}</ETag></Part></CompleteMultipartUpload>"
    );

    // Complete against a DIFFERENT key with the same uploadId -> NoSuchUpload (404).
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("mpb"),
                Some("wrong.bin"),
                &[("uploadId", upload_id.as_str())],
                &[],
                complete.clone().into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::NOT_FOUND,
        "completing against the wrong key must be NoSuchUpload"
    );

    // The upload is NOT bricked: completing against the RIGHT key still succeeds.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("mpb"),
                Some("right.bin"),
                &[("uploadId", upload_id.as_str())],
                &[],
                complete.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::OK,
        "the upload stays completable against its real key"
    );
}

/// Initiate a multipart upload on `bucket`/`key` with one 1-part body, returning
/// `(upload_id, part_etag)`. Shared by the uploadId-scoping regressions below.
async fn start_upload_with_part(h: &Harness, bucket: &str, key: &str) -> (String, String) {
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some(bucket), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some(bucket),
                Some(key),
                &[("uploads", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let upload_id = between(
        &String::from_utf8(body).unwrap(),
        "<UploadId>",
        "</UploadId>",
    );
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some(bucket),
                Some(key),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[],
                b"hello".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let etag = header(&hdrs, "etag").unwrap().to_owned();
    (upload_id, etag)
}

/// AUD-026, Complete-first ordering: once Complete has claimed `completing`, an Abort racing while
/// assembly is paused must lose with NoSuchUpload and, critically, must not remove the staged part
/// bytes. Releasing the barrier then lets the owning completion commit and the object round-trip.
#[tokio::test]
async fn complete_claim_wins_over_abort_without_losing_part_bytes() {
    let (h, gate) = harness_with_assemble_gate().await;
    let (upload_id, etag) = start_upload_with_part(&h, "terminal-complete", "obj").await;
    let complete_xml = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
    );
    let complete_svc = h.svc.clone();
    let complete_upload = upload_id.clone();
    let complete_task = tokio::spawn(async move {
        drain(
            send(
                &complete_svc,
                req(
                    Method::POST,
                    Some("terminal-complete"),
                    Some("obj"),
                    &[("uploadId", complete_upload.as_str())],
                    &[],
                    complete_xml.into_bytes(),
                ),
            )
            .await,
        )
        .await
    });

    gate.wait_until_entered().await;
    let (abort_status, _, abort_body) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("terminal-complete"),
                Some("obj"),
                &[("uploadId", upload_id.as_str())],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(abort_status, StatusCode::NOT_FOUND);
    assert!(
        String::from_utf8(abort_body)
            .unwrap()
            .contains("NoSuchUpload")
    );

    gate.release();
    let (complete_status, _, complete_body) = complete_task.await.unwrap();
    assert_eq!(
        complete_status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&complete_body)
    );
    let (get_status, _, bytes) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("terminal-complete"),
                Some("obj"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(get_status, StatusCode::OK);
    assert_eq!(bytes, b"hello");
}

/// A request timeout drops the Complete future rather than returning through one of its explicit
/// error arms. Once the writer's claim has succeeded, that drop must synchronously enqueue the
/// conditional release so the retained server worker can restore the session to `active`.
#[tokio::test]
async fn cancelled_complete_queues_claim_recovery_and_is_retryable() {
    let (recovery_tx, mut recovery_rx) = tokio::sync::mpsc::unbounded_channel();
    let recover = Arc::new(move |recovery| {
        recovery_tx
            .send(recovery)
            .expect("test recovery receiver remains alive");
        true
    });
    let (h, gate) = harness_with_assemble_gate_and_recovery(Some(recover)).await;
    let (upload_id, etag) = start_upload_with_part(&h, "cancelled-complete", "obj").await;

    // An acknowledged ClaimMultipart miss disarms the pre-armed guard. In particular, a guessed
    // upload id cannot use request cancellation/drop to release another request's ownership.
    let no_claim_xml = "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber>\
        <ETag>00000000000000000000000000000000</ETag></Part></CompleteMultipartUpload>";
    let (no_claim_status, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("cancelled-complete"),
                Some("obj"),
                &[("uploadId", "not-a-session")],
                &[],
                no_claim_xml.as_bytes().to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(no_claim_status, StatusCode::NOT_FOUND);
    assert!(matches!(
        recovery_rx.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));

    let complete_xml = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
    );
    let complete_svc = h.svc.clone();
    let complete_upload = upload_id.clone();
    let complete_task = tokio::spawn(async move {
        drain(
            send(
                &complete_svc,
                req(
                    Method::POST,
                    Some("cancelled-complete"),
                    Some("obj"),
                    &[("uploadId", complete_upload.as_str())],
                    &[],
                    complete_xml.into_bytes(),
                ),
            )
            .await,
        )
        .await
    });

    // `assemble` is entered only after ClaimMultipart returned `Claimed`, so aborting here exactly
    // models the outer server request timeout dropping the handler at a post-claim await.
    gate.wait_until_entered().await;
    complete_task.abort();
    assert!(complete_task.await.unwrap_err().is_cancelled());
    let queued = tokio::time::timeout(std::time::Duration::from_secs(1), recovery_rx.recv())
        .await
        .expect("claim recovery must be queued synchronously on future drop")
        .expect("recovery queue remains open");
    assert_eq!(recovery_upload_id(&queued).as_str(), upload_id);
    assert_eq!(
        h.meta
            .get_multipart(&recovery_upload_id(&queued))
            .await
            .unwrap()
            .expect("claimed session survives cancellation")
            .status,
        cairn_types::MultipartStatus::Completing
    );

    // Drive the same conditional mutation as the retained server worker, then retry the original
    // completion. A missing drop guard leaves this receive empty; a missing worker transition
    // leaves the retry at NoSuchUpload.
    assert!(matches!(
        resolve_storage(&*h.meta, &*h.blob, &queued).await,
        cairn_types::MutationOutcome::StorageUpdated { applied: true }
    ));
    assert_eq!(
        h.meta
            .get_multipart(&recovery_upload_id(&queued))
            .await
            .unwrap()
            .expect("released session survives")
            .status,
        cairn_types::MultipartStatus::Active
    );

    let retry_xml = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
    );
    let (retry_status, _, retry_body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("cancelled-complete"),
                Some("obj"),
                &[("uploadId", upload_id.as_str())],
                &[],
                retry_xml.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        retry_status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&retry_body)
    );
    assert!(
        matches!(
            recovery_rx.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ),
        "terminal completion must disarm the cancellation guard"
    );
}

/// The metadata writer may commit ClaimMultipart and lose its acknowledgement before the service
/// observes `Claimed`. Recovery must already be armed at that await boundary.
#[tokio::test]
async fn cancelled_during_claim_ack_queues_exact_token_recovery() {
    let (recovery_tx, mut recovery_rx) = tokio::sync::mpsc::unbounded_channel();
    let recover = Arc::new(move |recovery| recovery_tx.send(recovery).is_ok());
    let (mut h, concrete) = in_memory_harness().await;
    h.svc = h
        .svc
        .clone()
        .with_storage_runtime(storage_runtime(h.meta.clone(), h.blob.clone(), Some(recover)).await);
    let (upload_id, etag) = start_upload_with_part(&h, "claim-ack-loss", "obj").await;
    let typed_id = UploadId::from_string(upload_id.clone());
    concrete.hang_next_multipart_claim_ack();

    let complete_xml = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
    );
    let svc = h.svc.clone();
    let complete_upload = upload_id.clone();
    let complete_task = tokio::spawn(async move {
        drain(
            send(
                &svc,
                req(
                    Method::POST,
                    Some("claim-ack-loss"),
                    Some("obj"),
                    &[("uploadId", complete_upload.as_str())],
                    &[],
                    complete_xml.into_bytes(),
                ),
            )
            .await,
        )
        .await
    });

    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        loop {
            if concrete
                .get_multipart(&typed_id)
                .await
                .unwrap()
                .is_some_and(|session| session.status == cairn_types::MultipartStatus::Completing)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("claim must be applied before its acknowledgement is withheld");

    complete_task.abort();
    assert!(complete_task.await.unwrap_err().is_cancelled());
    let recovery = tokio::time::timeout(std::time::Duration::from_secs(1), recovery_rx.recv())
        .await
        .expect("claim-ack cancellation must enqueue recovery")
        .expect("recovery queue remains open");
    assert_eq!(recovery_upload_id(&recovery), typed_id);
    assert!(matches!(
        resolve_storage(&*h.meta, &*h.blob, &recovery).await,
        cairn_types::MutationOutcome::StorageUpdated { applied: true }
    ));
    assert_eq!(
        concrete
            .get_multipart(&recovery_upload_id(&recovery))
            .await
            .unwrap()
            .expect("claim recovery preserves the upload")
            .status,
        cairn_types::MultipartStatus::Active
    );
}

/// A terminal CompleteMultipart transaction may commit even when its caller receives an engine
/// error. The request must preserve the newly live assembled blob; exact-token recovery then sees
/// `NotOwner` and cannot mistake the committed object for an orphan.
#[tokio::test]
async fn complete_ack_error_preserves_the_committed_object_blob() {
    let (recovery_tx, mut recovery_rx) = tokio::sync::mpsc::unbounded_channel();
    let recover = Arc::new(move |recovery| recovery_tx.send(recovery).is_ok());
    let (mut h, concrete) = in_memory_harness().await;
    h.svc = h
        .svc
        .clone()
        .with_storage_runtime(storage_runtime(h.meta.clone(), h.blob.clone(), Some(recover)).await);
    let (upload_id, etag) = start_upload_with_part(&h, "complete-ack-loss", "obj").await;
    concrete.fail_next_multipart_complete_ack();

    let complete_xml = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
    );
    let (status, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("complete-ack-loss"),
                Some("obj"),
                &[("uploadId", upload_id.as_str())],
                &[],
                complete_xml.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);

    let recovery = tokio::time::timeout(std::time::Duration::from_secs(1), recovery_rx.recv())
        .await
        .expect("ambiguous completion must enqueue exact-token recovery")
        .expect("recovery queue remains open");
    let assembled_path = recovery.plan.final_path().unwrap().clone();
    let bucket = BucketName::parse("complete-ack-loss").unwrap();
    let key = ObjectKey::parse("obj").unwrap();
    let committed = concrete
        .current_version(&bucket, &key)
        .await
        .unwrap()
        .expect("the completion transaction committed");
    assert_eq!(committed.storage_path.as_ref(), Some(&assembled_path));
    assert!(h.blob.probe(&assembled_path).await.is_ok());
    assert!(matches!(
        resolve_storage(&*h.meta, &*h.blob, &recovery).await,
        cairn_types::MutationOutcome::StorageUpdated { applied: false }
    ));

    let (get_status, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("complete-ack-loss"),
                Some("obj"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(get_status, StatusCode::OK);
    assert_eq!(body, b"hello");
    assert!(h.blob.probe(&assembled_path).await.is_ok());
}

/// Once real assembly is durable, cancellation before the wrapper returns still carries its
/// pre-admitted final path to recovery. Quiescence, exact claim release and Writer resolution
/// produce durable cleanup debt without losing ownership at that handoff.
#[tokio::test]
async fn cancelled_complete_after_real_assembly_recovers_claim_and_blob_path() {
    let (recovery_tx, mut recovery_rx) = tokio::sync::mpsc::unbounded_channel();
    let recover = Arc::new(move |recovery| recovery_tx.send(recovery).is_ok());
    let (h, delete_gate) = harness_with_post_assemble_gate_and_recovery(recover).await;
    let upload_id = init_mpu(&h, "cancel-after-assembly", "obj").await;
    let (status, headers, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("cancel-after-assembly"),
                Some("obj"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[("x-amz-sdk-checksum-algorithm", "CRC64NVME")],
                b"assembled bytes".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let etag = header(&headers, "etag").unwrap().to_owned();
    let complete_xml = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
    );
    let svc = h.svc.clone();
    let complete_upload = upload_id.clone();
    let complete_task = tokio::spawn(async move {
        drain(
            send(
                &svc,
                req(
                    Method::POST,
                    Some("cancel-after-assembly"),
                    Some("obj"),
                    &[("uploadId", complete_upload.as_str())],
                    &[
                        ("x-amz-checksum-type", "FULL_OBJECT"),
                        ("x-amz-checksum-crc64nvme", "AAAAAAAAAAA="),
                    ],
                    complete_xml.into_bytes(),
                ),
            )
            .await,
        )
        .await
    });

    // Pause after real durable assembly and before publication. The pre-admitted plan already
    // owns the final path even though the wrapper has not returned its result to the request.
    delete_gate.wait_until_entered().await;
    complete_task.abort();
    assert!(complete_task.await.unwrap_err().is_cancelled());
    let recovery = tokio::time::timeout(std::time::Duration::from_secs(1), recovery_rx.recv())
        .await
        .expect("post-assembly cancellation must enqueue recovery")
        .expect("recovery queue remains open");
    assert_eq!(recovery_upload_id(&recovery).as_str(), upload_id);
    let assembled_path = recovery.plan.final_path().unwrap().clone();
    assert!(
        h.blob.probe(&assembled_path).await.is_ok(),
        "the injected cancellation happened before retained cleanup"
    );

    assert!(matches!(
        resolve_storage(&*h.meta, &*h.blob, &recovery).await,
        cairn_types::MutationOutcome::StorageUpdated { applied: true }
    ));
    assert!(matches!(
        h.blob.probe(&assembled_path).await,
        Err(cairn_types::error::BlobError::NotFound)
    ));
    assert_eq!(
        h.meta
            .get_multipart(&recovery_upload_id(&recovery))
            .await
            .unwrap()
            .expect("released upload remains retryable")
            .status,
        cairn_types::MultipartStatus::Active
    );
}

/// AUD-026, Abort-first ordering: hold Complete on its request-body barrier, let Abort consume the
/// still-active session, then resume Complete. Exactly Abort succeeds and no object can appear.
#[tokio::test]
async fn abort_wins_before_complete_claim_and_no_object_is_committed() {
    let h = harness().await;
    let (upload_id, etag) = start_upload_with_part(&h, "terminal-abort", "obj").await;
    let complete_xml = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
    )
    .into_bytes();
    let (body_entered_tx, body_entered_rx) = tokio::sync::oneshot::channel();
    let (body_release_tx, body_release_rx) = tokio::sync::oneshot::channel();
    let blocked_body: cairn_types::BodyStream = Box::pin(futures_util::stream::once(async move {
        let _ = body_entered_tx.send(());
        body_release_rx
            .await
            .map_err(|_| cairn_types::error::BodyError::Transport("test gate closed".into()))?;
        Ok(Bytes::from(complete_xml))
    }));
    let (complete_request, _) = req(
        Method::POST,
        Some("terminal-abort"),
        Some("obj"),
        &[("uploadId", upload_id.as_str())],
        &[],
        vec![],
    );
    let complete_svc = h.svc.clone();
    let complete_task = tokio::spawn(async move {
        drain(complete_svc.handle(complete_request, blocked_body).await).await
    });

    body_entered_rx.await.unwrap();
    let (abort_status, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("terminal-abort"),
                Some("obj"),
                &[("uploadId", upload_id.as_str())],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(abort_status, StatusCode::NO_CONTENT);

    body_release_tx.send(()).unwrap();
    let (complete_status, _, complete_body) = complete_task.await.unwrap();
    assert_eq!(complete_status, StatusCode::NOT_FOUND);
    assert!(
        String::from_utf8(complete_body)
            .unwrap()
            .contains("NoSuchUpload")
    );
    let (get_status, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("terminal-abort"),
                Some("obj"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(get_status, StatusCode::NOT_FOUND);
}

/// Encoded-size preflight uses the same SizeExceeded path as configured limits. A post-claim
/// rejection must preserve the upload and parts and release exact ownership for a corrected retry.
#[tokio::test]
async fn assembly_size_rejection_preserves_parts_and_releases_completion_claim() {
    let h = harness().await;
    let (upload_id, etag) = start_upload_with_part(&h, "size-retry", "obj").await;
    let limited = S3Service::new(
        h.meta.clone(),
        h.blob.clone(),
        Arc::new(cairn_types::testing::AllowAll),
        Arc::new(cairn_types::testing::TestClock::default()),
        Arc::new(cairn_crypto::SystemCrypto::new(
            rand::random::<[u8; 32]>().into(),
        )),
        "us-east-1".into(),
        1,
    )
    .with_storage_runtime(h.runtime.clone());
    let complete = || {
        req(Method::POST, Some("size-retry"), Some("obj"),
        &[("uploadId", upload_id.as_str())], &[],
        format!("<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>").into_bytes())
    };
    let (status, _, body) = drain(send(&limited, complete()).await).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(String::from_utf8(body).unwrap().contains("EntityTooLarge"));
    let id = cairn_types::UploadId::from_string(upload_id.clone());
    let parts = h.meta.list_parts(&id, 0, 100).await.unwrap();
    assert_eq!(parts.items.len(), 1);
    assert!(h.blob.probe(&parts.items[0].storage_path).await.is_ok());
    assert!(
        h.meta
            .current_version(
                &cairn_types::BucketName::parse("size-retry").unwrap(),
                &cairn_types::ObjectKey::parse("obj").unwrap()
            )
            .await
            .unwrap()
            .is_none()
    );
    h.settle_recovery().await;
    let (status, _, _) = drain(send(&h.svc, complete()).await).await;
    assert_eq!(status, StatusCode::OK);
    assert!(h.meta.get_multipart(&id).await.unwrap().is_none());
}

/// A genuine post-claim assembly failure must surface its real error, release `completing` back to
/// `active`, and permit a corrected retry. Delete the staged part bytes without removing the
/// session row to inject that failure, then upload the replacement part and complete successfully.
#[tokio::test]
async fn assemble_failure_with_the_session_present_is_not_masked_as_no_such_upload() {
    let h = harness().await;
    let (upload_id, etag) = start_upload_with_part(&h, "mpbucket", "obj").await;
    // Pull the staged part artifacts out from under the soon-to-run assemble WITHOUT touching the
    // session row — this is a real assembly I/O failure, not an abort.
    let parts = h
        .meta
        .list_parts(&UploadId::from_string(upload_id.clone()), 0, 100)
        .await
        .unwrap();
    assert_eq!(parts.items.len(), 1);
    // Fault injection: remove the authoritative part's file without changing its metadata.
    std::fs::remove_file(h._dir.path().join(parts.items[0].storage_path.as_str())).unwrap();
    let body = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
    );
    let (st, _, resp) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("mpbucket"),
                Some("obj"),
                &[("uploadId", upload_id.as_str())],
                &[],
                body.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    let xml = String::from_utf8(resp).unwrap();
    assert_ne!(st, StatusCode::OK, "assemble should have failed: {xml}");
    assert!(
        !xml.contains("NoSuchUpload"),
        "a genuine assembly failure with the session present must not be masked as NoSuchUpload; \
         got {st} {xml}"
    );

    h.settle_recovery().await;
    // The post-claim failure released the session to active. Replace the missing part and retry;
    // without ReleaseMultipartClaim the second Complete sees `AlreadyClaimed` and returns 404.
    let (st, headers, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mpbucket"),
                Some("obj"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[],
                b"replacement".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let replacement_etag = header(&headers, "etag").unwrap();
    let retry = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{replacement_etag}</ETag></Part></CompleteMultipartUpload>"
    );
    let (st, _, response) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("mpbucket"),
                Some("obj"),
                &[("uploadId", upload_id.as_str())],
                &[],
                retry.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{}", String::from_utf8_lossy(&response));
}

/// An explicit post-claim error queues one exact-token release. Even if that recovery were delayed
/// or replayed, the token must prevent it from releasing a newer retry owner (the historical ABA).
#[tokio::test]
async fn explicit_complete_failure_queues_exactly_one_release_without_aba() {
    let (recovery_tx, mut recovery_rx) = tokio::sync::mpsc::unbounded_channel();
    let recover = Arc::new(move |recovery| recovery_tx.send(recovery).is_ok());
    let mut h = harness().await;
    h.svc = h
        .svc
        .clone()
        .with_storage_runtime(storage_runtime(h.meta.clone(), h.blob.clone(), Some(recover)).await);
    let (upload_id, etag) = start_upload_with_part(&h, "claim-aba", "obj").await;
    let typed_id = UploadId::from_string(upload_id.clone());
    let parts = h.meta.list_parts(&typed_id, 0, 100).await.unwrap();
    assert_eq!(parts.items.len(), 1);
    // Fault injection: exact file loss forces assembly failure while the session remains active.
    std::fs::remove_file(h._dir.path().join(parts.items[0].storage_path.as_str())).unwrap();

    let body = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
    );
    let (status, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("claim-aba"),
                Some("obj"),
                &[("uploadId", upload_id.as_str())],
                &[],
                body.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_ne!(status, StatusCode::OK);

    // Production explicit failures enqueue through the guard instead of first releasing directly.
    // Until the one queue item is consumed, a retry cannot take ownership.
    assert!(matches!(
        h.meta
            .submit(cairn_types::Mutation::ClaimMultipart {
                upload_id: typed_id.clone(),
                claim_token: cairn_types::MultipartClaimToken::generate(),
            })
            .await
            .unwrap(),
        cairn_types::MutationOutcome::MultipartClaim(
            cairn_types::meta::ClaimOutcome::AlreadyClaimed
        )
    ));
    let queued = tokio::time::timeout(std::time::Duration::from_secs(1), recovery_rx.recv())
        .await
        .expect("explicit failure queues recovery")
        .expect("recovery queue remains open");
    assert_eq!(recovery_upload_id(&queued), typed_id);
    assert!(matches!(
        resolve_storage(&*h.meta, &*h.blob, &queued).await,
        cairn_types::MutationOutcome::StorageUpdated { applied: true }
    ));

    // A retry now owns `completing`. There is no delayed second command from the failed request
    // that could release this newer owner.
    let retry_token = cairn_types::MultipartClaimToken::generate();
    assert!(matches!(
        h.meta
            .submit(cairn_types::Mutation::ClaimMultipart {
                upload_id: typed_id.clone(),
                claim_token: retry_token.clone(),
            })
            .await
            .unwrap(),
        cairn_types::MutationOutcome::MultipartClaim(cairn_types::meta::ClaimOutcome::Claimed(_))
    ));
    assert!(matches!(
        recovery_rx.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    assert_eq!(
        h.meta
            .get_multipart(&typed_id)
            .await
            .unwrap()
            .expect("retry-owned session remains")
            .status,
        cairn_types::MultipartStatus::Completing
    );
    assert!(matches!(
        resolve_storage(&*h.meta, &*h.blob, &queued).await,
        cairn_types::MutationOutcome::StorageUpdated { applied: false }
    ));

    // Leave the fixture retryable for normal test teardown.
    assert!(matches!(
        h.meta
            .submit(cairn_types::Mutation::ReleaseMultipartClaim {
                upload_id: typed_id,
                claim_token: retry_token,
            })
            .await
            .unwrap(),
        cairn_types::MutationOutcome::MultipartClaimRelease(
            cairn_types::meta::ClaimReleaseOutcome::Released
        )
    ));
}

/// Audit 2026-07 (critical): `abort_multipart` never checked that the uploadId belonged to the
/// request path. Any principal who could write SOME path of their own could destroy another
/// tenant's in-flight upload — session row AND staged part bytes — by id alone.
#[tokio::test]
async fn abort_multipart_against_wrong_key_is_no_such_upload() {
    let h = harness().await;
    let (upload_id, etag1) = start_upload_with_part(&h, "mpb2", "right.bin").await;

    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("mpb2"),
                Some("wrong.bin"),
                &[("uploadId", upload_id.as_str())],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::NOT_FOUND,
        "aborting against the wrong key must be NoSuchUpload"
    );

    // The victim's upload SURVIVED — the real security assertion. A fix that 404s but still
    // deletes the session and its staged bytes fails here.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("mpb2"),
                Some("right.bin"),
                &[("uploadId", upload_id.as_str())],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let body = String::from_utf8(body).unwrap();
    assert!(body.contains("<PartNumber>1</PartNumber>"), "{body}");
    let complete = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag1}</ETag></Part></CompleteMultipartUpload>"
    );
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("mpb2"),
                Some("right.bin"),
                &[("uploadId", upload_id.as_str())],
                &[],
                complete.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "the staged part must still be there");
}

/// Aborting an unknown uploadId used to return 204 because the writer could not distinguish
/// "removed" from "never existed". The typed terminal outcome must preserve AWS's NoSuchUpload.
#[tokio::test]
async fn abort_multipart_with_unknown_upload_id_is_no_such_upload() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("mpb3"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("mpb3"),
                Some("some.bin"),
                &[("uploadId", "does-not-exist")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::NOT_FOUND,
        "an unknown uploadId must be NoSuchUpload, not a silent 204"
    );
}

/// `list_parts` checked existence but not ownership, so an unscoped id rendered another key's part
/// numbers, sizes and ETags (= per-part content MD5s) under the caller's own path.
#[tokio::test]
async fn list_parts_against_wrong_key_is_no_such_upload() {
    let h = harness().await;
    let (upload_id, _) = start_upload_with_part(&h, "mpb4", "right.bin").await;

    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("mpb4"),
                Some("wrong.bin"),
                &[("uploadId", upload_id.as_str())],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let body = String::from_utf8(body).unwrap();
    assert!(
        !body.contains("<PartNumber>"),
        "no part metadata may leak even in the error body: {body}"
    );

    // Not over-tight: the real path still lists.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("mpb4"),
                Some("right.bin"),
                &[("uploadId", upload_id.as_str())],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        String::from_utf8(body)
            .unwrap()
            .contains("<PartNumber>1</PartNumber>")
    );
}

/// `upload_part` (and `upload_part_copy`) checked existence but not ownership, and
/// `Mutation::RecordPart` SUPERSEDES the part at that number — so an unscoped id let a caller
/// corrupt another key's in-flight upload with bytes of their choosing.
#[tokio::test]
async fn upload_part_against_wrong_key_is_no_such_upload() {
    let h = harness().await;
    let (upload_id, etag1) = start_upload_with_part(&h, "mpb5", "right.bin").await;

    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mpb5"),
                Some("wrong.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[],
                b"evil".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // The victim's part was NOT superseded — a 404-but-still-recorded fix fails here.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("mpb5"),
                Some("right.bin"),
                &[("uploadId", upload_id.as_str())],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let body = String::from_utf8(body).unwrap();
    // The listing renders the part ETag quoted (XML-escaped); compare the bare hex.
    let want = etag1.trim_matches('"').to_owned();
    assert!(
        body.contains(&want),
        "part 1 was overwritten by the cross-key upload (want {want}): {body}"
    );
}

/// `upload_part_copy` is a SECOND, distinct call site of the same `Mutation::RecordPart` supersede
/// — and the more dangerous one, because it needs no request body at all: the attacker names bytes
/// that already exist. The copy source below is real and readable, so the ONLY thing that can stop
/// this request is the uploadId scope check; without it the copy resolves, stages, and supersedes
/// the victim's part 1.
#[tokio::test]
async fn upload_part_copy_against_wrong_key_is_no_such_upload() {
    let h = harness().await;
    let (upload_id, etag1) = start_upload_with_part(&h, "mpb6", "right.bin").await;

    // The attacker's own object, used as the copy source — a legitimate read for them.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mpb6"),
                Some("evil-source.bin"),
                &[],
                &[],
                b"attacker-chosen-bytes".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mpb6"),
                Some("wrong.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[("x-amz-copy-source", "/mpb6/evil-source.bin")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::NOT_FOUND,
        "UploadPartCopy against the wrong key must be NoSuchUpload"
    );

    // The victim's part was NOT superseded — a 404-that-still-records fails here. The source bytes
    // differ from the staged `hello`, so a successful splice would change part 1's ETag.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("mpb6"),
                Some("right.bin"),
                &[("uploadId", upload_id.as_str())],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let body = String::from_utf8(body).unwrap();
    let want = etag1.trim_matches('"').to_owned();
    assert!(
        body.contains(&want),
        "part 1 was spliced by the cross-key UploadPartCopy (want {want}): {body}"
    );

    // Not over-tight: the same copy against the upload's REAL key still records.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mpb6"),
                Some("right.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "2")],
                &[("x-amz-copy-source", "/mpb6/evil-source.bin")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
}

/// Initiate a multipart upload and return its id (no parts).
async fn start_upload(h: &Harness, bucket: &str, key: &str) -> String {
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some(bucket),
                Some(key),
                &[("uploads", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    between(
        &String::from_utf8(body).unwrap(),
        "<UploadId>",
        "</UploadId>",
    )
}

async fn assert_no_multipart_accounting(h: &Harness, upload_id: &str) {
    h.settle_recovery().await;
    let upload_id = UploadId::from_string(upload_id.to_owned());
    assert!(
        h.meta
            .list_parts(&upload_id, 0, 100)
            .await
            .unwrap()
            .items
            .is_empty(),
        "a rejected part must not become authoritative metadata"
    );
    assert!(
        h.meta
            .enumerate_stale_multipart_reservations(cairn_types::Timestamp(i64::MAX), 100)
            .await
            .unwrap()
            .into_iter()
            .all(|reservation| reservation.upload_id != upload_id),
        "a rejected part must release its staging reservation"
    );
}

/// AUD-007: UploadPart must present an exact decoded length before Cairn reserves quota or creates
/// a staging file. This closes the unbounded chunked-upload path where the metadata layer had no
/// byte amount to reserve.
#[tokio::test]
async fn upload_part_without_exact_length_is_rejected_before_staging() {
    let h = harness().await;
    let (status, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("part-length"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let upload_id = start_upload(&h, "part-length", "target.bin").await;

    let (mut request, body) = req(
        Method::PUT,
        Some("part-length"),
        Some("target.bin"),
        &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
        &[],
        b"unbounded".to_vec(),
    );
    request.headers.retain(|(name, _)| {
        !name.eq_ignore_ascii_case("content-length")
            && !name.eq_ignore_ascii_case("x-amz-decoded-content-length")
    });
    let (status, _, xml) = drain(send(&h.svc, (request, body)).await).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        String::from_utf8(xml).unwrap().contains("InvalidRequest"),
        "missing exact length must be an S3 InvalidRequest"
    );
    assert_no_multipart_accounting(&h, &upload_id).await;
    assert!(
        tokio::fs::metadata(h._dir.path().join(".staging/multipart").join(&upload_id))
            .await
            .is_err(),
        "length validation must happen before the session staging directory is created"
    );
}

/// AUD-007: the decoded-length header belongs only to aws-chunked framing. On an ordinary body it
/// cannot override a larger Content-Length and create a zero-byte reservation for real disk use.
#[tokio::test]
async fn non_streaming_upload_part_cannot_under_reserve_with_decoded_length() {
    let h = harness().await;
    let (status, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("part-under-reserve"),
                None,
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let upload_id = start_upload(&h, "part-under-reserve", "target.bin").await;

    let body = b"must be fully charged".to_vec();
    let content_length = body.len().to_string();
    let (status, _, xml) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("part-under-reserve"),
                Some("target.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[
                    ("content-length", content_length.as_str()),
                    ("x-amz-decoded-content-length", "0"),
                ],
                body,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        String::from_utf8(xml).unwrap().contains("InvalidRequest"),
        "conflicting ordinary-body lengths must be rejected"
    );
    assert_no_multipart_accounting(&h, &upload_id).await;
    assert!(
        tokio::fs::metadata(h._dir.path().join(".staging/multipart").join(&upload_id))
            .await
            .is_err(),
        "conflicting decoded length must be rejected before staging"
    );
}

/// AUD-007: if the stream exceeds its declared length, the deterministic attempt filename and
/// reservation token must both be reclaimed. An attacker cannot accumulate one partial artifact
/// and one charged reservation per failed request.
#[tokio::test]
async fn upload_part_declared_length_mismatch_reclaims_attempt_and_reservation() {
    let h = harness().await;
    let (status, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("part-mismatch"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let upload_id = start_upload(&h, "part-mismatch", "target.bin").await;

    let (status, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("part-mismatch"),
                Some("target.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[("content-length", "2")],
                b"three".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_no_multipart_accounting(&h, &upload_id).await;

    match tokio::fs::read_dir(h._dir.path().join(".staging/multipart").join(&upload_id)).await {
        Ok(mut entries) => assert!(
            entries.next_entry().await.unwrap().is_none(),
            "failed attempt bytes must be removed after retained recovery drains"
        ),
        Err(error) => assert_eq!(error.kind(), std::io::ErrorKind::NotFound),
    }
}

/// AUD-007: bucket byte quota is reserved transactionally before `stage_part`, so a request that
/// cannot fit receives InsufficientStorage without creating a multipart artifact.
#[tokio::test]
async fn upload_part_quota_failure_happens_before_staging() {
    let h = harness().await;
    let (status, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("part-quota"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    h.meta
        .submit(cairn_types::Mutation::SetBucketQuota {
            bucket: BucketName::parse("part-quota").unwrap(),
            quota_bytes: Some(1),
        })
        .await
        .unwrap();
    let upload_id = start_upload(&h, "part-quota", "target.bin").await;

    let (status, _, xml) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("part-quota"),
                Some("target.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[],
                b"too large".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::INSUFFICIENT_STORAGE);
    assert!(
        String::from_utf8(xml)
            .unwrap()
            .contains("InsufficientStorage"),
        "quota rejection must use the established S3 storage error"
    );
    assert_no_multipart_accounting(&h, &upload_id).await;
    assert!(
        tokio::fs::metadata(h._dir.path().join(".staging/multipart").join(&upload_id))
            .await
            .is_err(),
        "quota rejection must happen before stage_part creates a directory"
    );
}

async fn assert_failed_part_was_reclaimed(h: &Harness, fault: &AbortAfterStagePartBlob) {
    h.settle_recovery().await;
    let staged = fault.last_staged();
    assert!(
        matches!(
            h.blob.probe(&staged).await,
            Err(cairn_types::error::BlobError::NotFound)
        ),
        "RecordPart failure left durable staged bytes at {}",
        staged.as_str()
    );
}

/// AUD-027: if AbortMultipart wins after the part is durable but before `RecordPart`, the writer's
/// typed `MultipartNotActive` rejection must surface as `NoSuchUpload` and reclaim the new part.
/// Retrying this race must not leak one file per request until startup reconciliation.
#[tokio::test]
async fn upload_part_record_failure_reclaims_staged_bytes() {
    let (h, fault) = harness_abort_after_stage_part().await;
    let (status, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("partfail"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let upload_id = start_upload(&h, "partfail", "target.bin").await;

    let (status, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("partfail"),
                Some("target.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[],
                b"durable-but-unowned".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(
        String::from_utf8(body).unwrap().contains("NoSuchUpload"),
        "an abort that wins the terminal race must retain the canonical S3 error"
    );
    assert_failed_part_was_reclaimed(&h, &fault).await;
}

/// UploadPartCopy has a distinct `RecordPart` call site and must apply the same post-stage cleanup
/// rule when the upload disappears between its initial scope check and the writer transaction.
#[tokio::test]
async fn upload_part_copy_record_failure_reclaims_staged_bytes() {
    let (h, fault) = harness_abort_after_stage_part().await;
    let (status, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("copyfail"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("copyfail"),
                Some("source.bin"),
                &[],
                &[],
                b"copy-source".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let upload_id = start_upload(&h, "copyfail", "target.bin").await;

    let (status, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("copyfail"),
                Some("target.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[("x-amz-copy-source", "/copyfail/source.bin")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(
        String::from_utf8(body).unwrap().contains("NoSuchUpload"),
        "an abort that wins the copy-part terminal race must retain the canonical S3 error"
    );
    assert_failed_part_was_reclaimed(&h, &fault).await;
}

/// `RecordPart` may commit while its acknowledgement is lost. Exact FIFO resolution must preserve
/// the now-authoritative attempt so the client can still complete the upload after retry/recovery.
#[tokio::test]
async fn upload_part_ack_loss_preserves_committed_attempt() {
    let (mut h, concrete) = in_memory_harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("part-ack-loss"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let upload_id = start_upload(&h, "part-ack-loss", "object").await;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    h.svc = h.svc.clone().with_storage_runtime(
        storage_runtime(
            h.meta.clone(),
            h.blob.clone(),
            Some(Arc::new(move |recovery: StorageWriteRecovery| {
                tx.send(recovery).is_ok()
            })),
        )
        .await,
    );
    concrete.fail_next_part_record_ack();

    let (status, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("part-ack-loss"),
                Some("object"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[],
                b"committed part".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    let recovery = rx.recv().await.expect("ambiguous part must queue recovery");
    assert!(matches!(
        resolve_storage(&*h.meta, &*h.blob, &recovery).await,
        cairn_types::MutationOutcome::StorageUpdated { applied: false }
    ));
    assert!(
        h.blob
            .probe(recovery.plan.final_path().unwrap())
            .await
            .is_ok()
    );
    let part = concrete
        .list_parts(&recovery_upload_id(&recovery), 0, 10)
        .await
        .unwrap()
        .items
        .into_iter()
        .next()
        .expect("RecordPart committed before acknowledgement loss");
    let (status, _, _) = complete(
        &h.svc,
        "part-ack-loss",
        "object",
        &upload_id,
        &[(1, &part.etag)],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
}

/// UploadPartCopy is a distinct `RecordPart` call site and must preserve the committed attempt on
/// the same lost-ack boundary.
#[tokio::test]
async fn upload_part_copy_ack_loss_preserves_committed_attempt() {
    let (mut h, concrete) = in_memory_harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("copy-ack-loss"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("copy-ack-loss"),
                Some("source"),
                &[],
                &[],
                b"copy source part".to_vec(),
            ),
        )
        .await,
    )
    .await;
    let upload_id = start_upload(&h, "copy-ack-loss", "object").await;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    h.svc = h.svc.clone().with_storage_runtime(
        storage_runtime(
            h.meta.clone(),
            h.blob.clone(),
            Some(Arc::new(move |recovery: StorageWriteRecovery| {
                tx.send(recovery).is_ok()
            })),
        )
        .await,
    );
    concrete.fail_next_part_record_ack();

    let (status, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("copy-ack-loss"),
                Some("object"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[("x-amz-copy-source", "/copy-ack-loss/source")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    let recovery = rx
        .recv()
        .await
        .expect("ambiguous copy-part must queue recovery");
    assert!(matches!(
        resolve_storage(&*h.meta, &*h.blob, &recovery).await,
        cairn_types::MutationOutcome::StorageUpdated { applied: false }
    ));
    assert!(
        h.blob
            .probe(recovery.plan.final_path().unwrap())
            .await
            .is_ok()
    );
    let part = concrete
        .list_parts(&recovery_upload_id(&recovery), 0, 10)
        .await
        .unwrap()
        .items
        .into_iter()
        .next()
        .expect("copy RecordPart committed before acknowledgement loss");
    let (status, _, _) = complete(
        &h.svc,
        "copy-ack-loss",
        "object",
        &upload_id,
        &[(1, &part.etag)],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
}

/// Dropping the request while the committed `RecordPart` acknowledgement is pending transfers the
/// exact attempt to the synchronous recovery callback before the future disappears.
#[tokio::test]
async fn cancelled_upload_part_ack_queues_exact_committed_attempt() {
    let (mut h, concrete) = in_memory_harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("part-cancel"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let upload_id = start_upload(&h, "part-cancel", "object").await;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    h.svc = h.svc.clone().with_storage_runtime(
        storage_runtime(
            h.meta.clone(),
            h.blob.clone(),
            Some(Arc::new(move |recovery: StorageWriteRecovery| {
                tx.send(recovery).is_ok()
            })),
        )
        .await,
    );
    concrete.hang_next_part_record_ack();

    let svc = h.svc.clone();
    let upload_for_task = upload_id.clone();
    let task = tokio::spawn(async move {
        send(
            &svc,
            req(
                Method::PUT,
                Some("part-cancel"),
                Some("object"),
                &[("uploadId", upload_for_task.as_str()), ("partNumber", "1")],
                &[],
                b"cancelled acknowledgement".to_vec(),
            ),
        )
        .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while !concrete.part_record_ack_is_hanging() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("RecordPart must commit and enter the lost-ack wait");
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let recovery = rx
        .recv()
        .await
        .expect("request Drop must enqueue exact part");
    assert!(matches!(
        resolve_storage(&*h.meta, &*h.blob, &recovery).await,
        cairn_types::MutationOutcome::StorageUpdated { applied: false }
    ));
}

/// UploadPartCopy has its own post-stage await boundary, so cancellation there must transfer the
/// exact committed attempt to recovery as well.
#[tokio::test]
async fn cancelled_upload_part_copy_ack_queues_exact_committed_attempt() {
    let (mut h, concrete) = in_memory_harness().await;
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("copy-part-cancel"),
                None,
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("copy-part-cancel"),
                Some("source"),
                &[],
                &[],
                b"copy cancellation source".to_vec(),
            ),
        )
        .await,
    )
    .await;
    let upload_id = start_upload(&h, "copy-part-cancel", "object").await;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    h.svc = h.svc.clone().with_storage_runtime(
        storage_runtime(
            h.meta.clone(),
            h.blob.clone(),
            Some(Arc::new(move |recovery: StorageWriteRecovery| {
                tx.send(recovery).is_ok()
            })),
        )
        .await,
    );
    concrete.hang_next_part_record_ack();

    let svc = h.svc.clone();
    let upload_for_task = upload_id.clone();
    let task = tokio::spawn(async move {
        send(
            &svc,
            req(
                Method::PUT,
                Some("copy-part-cancel"),
                Some("object"),
                &[("uploadId", upload_for_task.as_str()), ("partNumber", "1")],
                &[("x-amz-copy-source", "/copy-part-cancel/source")],
                vec![],
            ),
        )
        .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while !concrete.part_record_ack_is_hanging() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("copy RecordPart must commit and enter the lost-ack wait");
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let recovery = rx
        .recv()
        .await
        .expect("copy request Drop must enqueue exact part");
    assert!(matches!(
        resolve_storage(&*h.meta, &*h.blob, &recovery).await,
        cairn_types::MutationOutcome::StorageUpdated { applied: false }
    ));
}

/// Audit 2026-07: `list_multipart_uploads` advertised a NextKeyMarker on a truncated page but
/// never READ `key-marker`, so a paginating client (rclone's multipart cleanup) got page 1 back
/// forever.
#[tokio::test]
async fn list_multipart_uploads_honours_key_marker() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("lmub"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    for k in ["a.bin", "b.bin", "c.bin"] {
        start_upload(&h, "lmub", k).await;
    }

    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("lmub"),
                None,
                &[("uploads", ""), ("max-uploads", "2")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let body1 = String::from_utf8(body).unwrap();
    assert!(body1.contains("<IsTruncated>true</IsTruncated>"), "{body1}");
    assert!(body1.contains("<Key>a.bin</Key>"), "{body1}");
    assert!(body1.contains("<Key>b.bin</Key>"), "{body1}");
    assert!(!body1.contains("<Key>c.bin</Key>"), "{body1}");
    let next_key = between(&body1, "<NextKeyMarker>", "</NextKeyMarker>");
    assert_eq!(next_key, "b.bin", "{body1}");
    let next_upload = between(&body1, "<NextUploadIdMarker>", "</NextUploadIdMarker>");
    assert!(!next_upload.is_empty(), "{body1}");

    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("lmub"),
                None,
                &[
                    ("uploads", ""),
                    ("max-uploads", "2"),
                    ("key-marker", next_key.as_str()),
                    ("upload-id-marker", next_upload.as_str()),
                ],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let body2 = String::from_utf8(body).unwrap();
    assert!(body2.contains("<Key>c.bin</Key>"), "{body2}");
    assert!(
        !body2.contains("<Key>a.bin</Key>") && !body2.contains("<Key>b.bin</Key>"),
        "page 2 must advance, not re-serve page 1: {body2}"
    );
    assert!(
        body2.contains("<IsTruncated>false</IsTruncated>"),
        "{body2}"
    );
    // The markers we sent are echoed back.
    assert!(body2.contains("<KeyMarker>b.bin</KeyMarker>"), "{body2}");
    assert!(
        body2.contains(&format!("<UploadIdMarker>{next_upload}</UploadIdMarker>")),
        "{body2}"
    );
}

/// The upload-id half of the marker: one key can hold many concurrent uploads, and without a
/// `(key, upload id)` pair such a key can never be paged past — every page is that same key, so
/// the NextKeyMarker never advances.
#[tokio::test]
async fn list_multipart_uploads_pages_within_one_key() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("lmuk"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let mut initiated = Vec::new();
    for _ in 0..3 {
        initiated.push(start_upload(&h, "lmuk", "same.bin").await);
    }
    initiated.sort();

    let mut seen: Vec<String> = Vec::new();
    let mut key_marker = String::new();
    let mut upload_marker = String::new();
    for page in 0..3 {
        let mut query: Vec<(&str, &str)> = vec![("uploads", ""), ("max-uploads", "1")];
        if page > 0 {
            query.push(("key-marker", key_marker.as_str()));
            query.push(("upload-id-marker", upload_marker.as_str()));
        }
        let (st, _, body) = drain(
            send(
                &h.svc,
                req(Method::GET, Some("lmuk"), None, &query, &[], vec![]),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let body = String::from_utf8(body).unwrap();
        let id = between(&body, "<UploadId>", "</UploadId>");
        assert!(
            !seen.contains(&id),
            "page {page} repeated upload {id}: {body}"
        );
        seen.push(id);
        if page < 2 {
            assert!(
                body.contains("<IsTruncated>true</IsTruncated>"),
                "page {page}: {body}"
            );
            key_marker = between(&body, "<NextKeyMarker>", "</NextKeyMarker>");
            upload_marker = between(&body, "<NextUploadIdMarker>", "</NextUploadIdMarker>");
        } else {
            assert!(
                body.contains("<IsTruncated>false</IsTruncated>"),
                "the last page must terminate: {body}"
            );
        }
    }
    seen.sort();
    assert_eq!(
        seen, initiated,
        "every initiated upload listed exactly once"
    );
}

/// Issue #3: `max-uploads` was left on the lenient `.parse().ok().unwrap_or(1000)` when `max-keys`
/// was tightened. Both halves of that defect:
///   * `max-uploads=0` is legal S3 and means literally zero uploads, but the store's `limit.max(1)`
///     progress guard rounded it up to a one-upload page;
///   * an unparseable `max-uploads` silently became the 1000 default — a silent, unbounded response
///     where the client asked for something it believed was small.
#[tokio::test]
async fn list_multipart_uploads_max_uploads_zero_and_non_integer() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("lmumax"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    for k in ["a.bin", "b.bin", "c.bin"] {
        start_upload(&h, "lmumax", k).await;
    }

    // `max-uploads=0`: zero uploads, not one, and a terminal page.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("lmumax"),
                None,
                &[("uploads", ""), ("max-uploads", "0")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "max-uploads=0 is valid, not a 400");
    let body = String::from_utf8(body).unwrap();
    assert!(body.contains("<MaxUploads>0</MaxUploads>"), "{body}");
    assert!(body.contains("<IsTruncated>false</IsTruncated>"), "{body}");
    assert!(!body.contains("<Upload>"), "no uploads at all: {body}");
    assert!(!body.contains("<NextKeyMarker>"), "{body}");

    // A non-integer / negative `max-uploads` is a 400 InvalidArgument naming `max-uploads` — not a
    // full 1000-upload page, and not an error text about `max-keys`.
    for bad in ["abc", "-1", "1e3", "1.5"] {
        let (st, _, body) = drain(
            send(
                &h.svc,
                req(
                    Method::GET,
                    Some("lmumax"),
                    None,
                    &[("uploads", ""), ("max-uploads", bad)],
                    &[],
                    vec![],
                ),
            )
            .await,
        )
        .await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "max-uploads={bad} must be a 400"
        );
        let body = String::from_utf8(body).unwrap();
        assert!(body.contains("<Code>InvalidArgument</Code>"), "{body}");
        assert!(
            body.contains("max-uploads") && !body.contains("max-keys"),
            "the message must name the parameter the client sent: {body}"
        );
        assert!(
            !body.contains("<Upload>"),
            "must not fall through to a 1000-upload page: {body}"
        );
    }
}

/// Guard against over-correcting the strict parse: an ordinary `max-uploads` must still bound the
/// page and truncate, and one over the ceiling is silently CAPPED (AWS caps, it does not error).
#[tokio::test]
async fn list_multipart_uploads_max_uploads_still_paginates() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("lmupage"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    for k in ["a.bin", "b.bin", "c.bin"] {
        start_upload(&h, "lmupage", k).await;
    }

    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("lmupage"),
                None,
                &[("uploads", ""), ("max-uploads", "2")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let body = String::from_utf8(body).unwrap();
    assert_eq!(body.matches("<Upload>").count(), 2, "{body}");
    assert!(body.contains("<MaxUploads>2</MaxUploads>"), "{body}");
    assert!(body.contains("<IsTruncated>true</IsTruncated>"), "{body}");
    assert_eq!(
        between(&body, "<NextKeyMarker>", "</NextKeyMarker>"),
        "b.bin",
        "{body}"
    );

    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("lmupage"),
                None,
                &[("uploads", ""), ("max-uploads", "5000")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let body = String::from_utf8(body).unwrap();
    assert!(body.contains("<MaxUploads>1000</MaxUploads>"), "{body}");
    assert_eq!(body.matches("<Upload>").count(), 3, "{body}");
}

/// Audit 2026-07: a CompleteMultipartUpload naming a part that was never uploaded must be
/// 400 InvalidPart, not 404 NoSuchUpload (which falsely tells the client the whole upload vanished).
#[tokio::test]
async fn complete_multipart_missing_part_is_invalid_part() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("mpb"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let (_, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("mpb"),
                Some("k"),
                &[("uploads", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    let upload_id = between(
        &String::from_utf8(body).unwrap(),
        "<UploadId>",
        "</UploadId>",
    );
    let (_, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mpb"),
                Some("k"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[],
                b"hello".to_vec(),
            ),
        )
        .await,
    )
    .await;
    let etag1 = header(&hdrs, "etag").unwrap().to_owned();
    // Complete requesting part 2 (never uploaded).
    let complete = format!(
        "<CompleteMultipartUpload><Part><PartNumber>2</PartNumber><ETag>{etag1}</ETag></Part></CompleteMultipartUpload>"
    );
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("mpb"),
                Some("k"),
                &[("uploadId", upload_id.as_str())],
                &[],
                complete.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "missing part is 400, not 404");
    assert!(
        String::from_utf8(body).unwrap().contains("InvalidPart"),
        "error code is InvalidPart"
    );
}

/// Audit 2026-07: v1 ListObjects must emit a plain-key NextMarker that, echoed back as `marker`,
/// advances the listing. Pre-fix the NextMarker was base64-encoded but the incoming marker consumed
/// raw, so pagination looped (re-returned page 1) or skipped keys.
#[tokio::test]
async fn list_objects_v1_pagination_round_trips() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("listbkt"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    for k in ["file1", "file2", "file3", "file4"] {
        drain(
            send(
                &h.svc,
                req(
                    Method::PUT,
                    Some("listbkt"),
                    Some(k),
                    &[],
                    &[],
                    b"x".to_vec(),
                ),
            )
            .await,
        )
        .await;
    }

    // Page 1: v1 (no list-type), max-keys=2.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("listbkt"),
                None,
                &[("max-keys", "2")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let body1 = String::from_utf8(body).unwrap();
    assert!(
        body1.contains("<Key>file1</Key>") && body1.contains("<Key>file2</Key>"),
        "page 1 has the first two keys"
    );
    assert!(body1.contains("<IsTruncated>true</IsTruncated>"));
    let next = between(&body1, "<NextMarker>", "</NextMarker>");
    assert!(
        !next.is_empty(),
        "a truncated v1 listing emits a NextMarker"
    );

    // Page 2: resume with marker = the emitted NextMarker.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("listbkt"),
                None,
                &[("max-keys", "2"), ("marker", next.as_str())],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let body2 = String::from_utf8(body).unwrap();
    assert!(
        body2.contains("<Key>file3</Key>") && body2.contains("<Key>file4</Key>"),
        "page 2 advances to the next keys, got: {body2}"
    );
    assert!(
        !body2.contains("<Key>file1</Key>") && !body2.contains("<Key>file2</Key>"),
        "page 2 must not repeat page 1 (no loop)"
    );
}

/// Audit 2026-07: ListObjectVersions must emit a PLAIN-key NextKeyMarker (paired with a plain
/// NextVersionIdMarker) that, echoed back as `key-marker`/`version-id-marker`, advances the
/// listing. Pre-fix the NextKeyMarker was base64-encoded and the incoming key-marker
/// base64-decoded, so a client passing a literal key had it silently dropped — which also dropped
/// the paired version-id marker — and pagination looped on page 1 forever.
#[tokio::test]
async fn list_object_versions_pagination_round_trips() {
    let h = harness().await;
    versioned_bucket(&h, "verbkt").await;
    for k in ["vk1", "vk2"] {
        for _ in 0..2 {
            drain(
                send(
                    &h.svc,
                    req(
                        Method::PUT,
                        Some("verbkt"),
                        Some(k),
                        &[],
                        &[],
                        b"x".to_vec(),
                    ),
                )
                .await,
            )
            .await;
        }
    }

    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("verbkt"),
                None,
                &[("versions", ""), ("max-keys", "2")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let body1 = String::from_utf8(body).unwrap();
    assert!(body1.contains("<IsTruncated>true</IsTruncated>"), "{body1}");
    let next_key = between(&body1, "<NextKeyMarker>", "</NextKeyMarker>");
    assert_eq!(
        next_key, "vk1",
        "NextKeyMarker must be the plain object key, not a base64 token: {body1}"
    );
    let next_vid = between(&body1, "<NextVersionIdMarker>", "</NextVersionIdMarker>");
    assert!(!next_vid.is_empty(), "{body1}");
    // Collect page 1's version ids so page 2 can be checked for repeats.
    let page1_vids: Vec<String> = body1
        .match_indices("<VersionId>")
        .map(|(i, _)| {
            let s = &body1[i + "<VersionId>".len()..];
            s[..s.find("</VersionId>").unwrap()].to_owned()
        })
        .collect();
    assert_eq!(page1_vids.len(), 2, "{body1}");
    assert_eq!(
        page1_vids.last().unwrap(),
        &next_vid,
        "the version-id half must name page 1's last version"
    );

    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("verbkt"),
                None,
                &[
                    ("versions", ""),
                    ("max-keys", "2"),
                    ("key-marker", next_key.as_str()),
                    ("version-id-marker", next_vid.as_str()),
                ],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let body2 = String::from_utf8(body).unwrap();
    // Compare the RETURNED versions, not the raw body: page 2 legitimately echoes the
    // `<VersionIdMarker>` we sent, which is by definition page 1's last version id. A naive
    // `body2.contains(..)` therefore reports a pagination loop that isn't there.
    let page2_vids: Vec<String> = body2
        .match_indices("<Version><Key>")
        .map(|(i, _)| {
            let s = &body2[i..];
            let v = &s[s.find("<VersionId>").unwrap() + "<VersionId>".len()..];
            v[..v.find("</VersionId>").unwrap()].to_owned()
        })
        .collect();
    assert_eq!(page2_vids.len(), 2, "{body2}");
    assert!(
        !page1_vids.iter().any(|v| page2_vids.contains(v)),
        "page 2 must not repeat page 1 (no pagination loop), got: {body2}"
    );
    assert!(body2.contains("<Key>vk2</Key>"), "{body2}");
    assert!(
        body2.contains("<IsTruncated>false</IsTruncated>"),
        "{body2}"
    );

    // A marker the CLIENT synthesized (no version-id half) must be honored too, and a BARE
    // key-marker is EXCLUSIVE: S3 begins listing after that key, so naming vk1 skips ALL of vk1's
    // versions and lands on vk2. (This block previously sent "vk2" and asserted vk2 came back,
    // documenting the store's then-inclusive seek "by design" — that was bug B from
    // conformance/listing.py, not a design choice. The paired-marker case, which must still resume
    // *within* a key, is covered by list_object_versions_paired_marker_still_resumes_within_a_key.)
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("verbkt"),
                None,
                &[("versions", ""), ("key-marker", "vk1")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let body3 = String::from_utf8(body).unwrap();
    assert!(body3.contains("<Key>vk2</Key>"), "{body3}");
    assert!(
        !body3.contains("<Key>vk1</Key>"),
        "a bare key-marker is exclusive: naming vk1 must skip every vk1 version, got: {body3}"
    );
}

/// Audit 2026-07: `max-keys=0` is legal S3 and means literally zero keys. It used to reach the
/// store, whose `limit.max(1)` progress guard rounded it up, so a client asking for no keys got one
/// (KeyCount=1, IsTruncated=false).
#[tokio::test]
async fn list_objects_max_keys_zero_returns_no_keys() {
    let h = harness().await;
    versioned_bucket(&h, "maxkeys0").await;
    for k in ["a", "b", "c"] {
        drain(
            send(
                &h.svc,
                req(
                    Method::PUT,
                    Some("maxkeys0"),
                    Some(k),
                    &[],
                    &[],
                    b"x".to_vec(),
                ),
            )
            .await,
        )
        .await;
    }

    // v2.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("maxkeys0"),
                None,
                &[("list-type", "2"), ("max-keys", "0")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "max-keys=0 is valid, not a 400");
    let body = String::from_utf8(body).unwrap();
    assert!(body.contains("<KeyCount>0</KeyCount>"), "{body}");
    assert!(body.contains("<IsTruncated>false</IsTruncated>"), "{body}");
    assert!(body.contains("<MaxKeys>0</MaxKeys>"), "{body}");
    assert!(!body.contains("<Key>"), "no Contents at all: {body}");
    assert!(!body.contains("<NextContinuationToken>"), "{body}");

    // v1.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("maxkeys0"),
                None,
                &[("max-keys", "0")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let body = String::from_utf8(body).unwrap();
    assert!(body.contains("<IsTruncated>false</IsTruncated>"), "{body}");
    assert!(!body.contains("<Key>"), "{body}");
    assert!(!body.contains("<NextMarker>"), "{body}");

    // ListObjectVersions shares the parameter and the same store clamp.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("maxkeys0"),
                None,
                &[("versions", ""), ("max-keys", "0")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let body = String::from_utf8(body).unwrap();
    assert!(body.contains("<IsTruncated>false</IsTruncated>"), "{body}");
    assert!(!body.contains("<Version>"), "{body}");
    assert!(!body.contains("<Key>"), "{body}");
}

/// A non-integer or negative `max-keys` is a 400 InvalidArgument (AWS parity). Swallowing the parse
/// error into the 1000 default handed a client that asked for something small a full 1000-key page.
#[tokio::test]
async fn list_objects_rejects_non_integer_max_keys() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("maxkeysbad"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("maxkeysbad"),
                Some("only"),
                &[],
                &[],
                b"x".to_vec(),
            ),
        )
        .await,
    )
    .await;

    for bad in ["abc", "-1", "1e3", "1.5"] {
        let (st, _, body) = drain(
            send(
                &h.svc,
                req(
                    Method::GET,
                    Some("maxkeysbad"),
                    None,
                    &[("list-type", "2"), ("max-keys", bad)],
                    &[],
                    vec![],
                ),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "max-keys={bad} must be a 400");
        let body = String::from_utf8(body).unwrap();
        assert!(body.contains("<Code>InvalidArgument</Code>"), "{body}");
        assert!(
            !body.contains("<Key>"),
            "must not fall through to a 1000-key page: {body}"
        );
    }

    // Over the ceiling is silently CAPPED, not rejected.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("maxkeysbad"),
                None,
                &[("list-type", "2"), ("max-keys", "5000")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let body = String::from_utf8(body).unwrap();
    assert!(body.contains("<MaxKeys>1000</MaxKeys>"), "{body}");

    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("maxkeysbad"),
                None,
                &[("list-type", "2"), ("max-keys", "1")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let body = String::from_utf8(body).unwrap();
    assert_eq!(body.matches("<Key>").count(), 1, "{body}");
}

/// Regression: a ListObjectsV2 with an empty-but-present `delimiter=` (exactly what minio-go — and
/// therefore warp's recursive-list benchmark — sends on every request) must behave as "no
/// delimiter" and return the objects, not collapse them into a single CommonPrefix. Before the fix,
/// `str::find("")` matched at offset 0 for every key, so this returned zero `<Contents>` and warp
/// flagged every LIST op as an error.
#[tokio::test]
async fn list_objects_v2_empty_delimiter_lists_all() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("delimbkt"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    for k in ["a/1", "a/2", "c"] {
        drain(
            send(
                &h.svc,
                req(
                    Method::PUT,
                    Some("delimbkt"),
                    Some(k),
                    &[],
                    &[],
                    b"x".to_vec(),
                ),
            )
            .await,
        )
        .await;
    }

    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("delimbkt"),
                None,
                &[("list-type", "2"), ("delimiter", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let body = String::from_utf8(body).unwrap();
    assert!(
        body.contains("<Key>a/1</Key>")
            && body.contains("<Key>a/2</Key>")
            && body.contains("<Key>c</Key>"),
        "empty delimiter must list every object, got: {body}"
    );
    assert!(
        !body.contains("<CommonPrefixes>"),
        "empty delimiter must not synthesize a common prefix, got: {body}"
    );
}

/// A part-validation failure on CompleteMultipartUpload must leave the upload retryable rather than
/// bricking it in `completing` (audit #14): a first complete carrying a wrong ETag fails, and a
/// second complete with the correct ETags then succeeds.
#[tokio::test]
async fn complete_multipart_part_validation_failure_is_retryable() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("mpr"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;

    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("mpr"),
                Some("o"),
                &[("uploads", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let upload_id = between(
        &String::from_utf8(body).unwrap(),
        "<UploadId>",
        "</UploadId>",
    );

    let part1 = vec![b'a'; 5 * 1024 * 1024];
    let part2 = b"tail".to_vec();
    let (_, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mpr"),
                Some("o"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[],
                part1.clone(),
            ),
        )
        .await,
    )
    .await;
    let etag1 = header(&hdrs, "etag").unwrap().to_owned();
    let (_, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mpr"),
                Some("o"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "2")],
                &[],
                part2.clone(),
            ),
        )
        .await,
    )
    .await;
    let etag2 = header(&hdrs, "etag").unwrap().to_owned();

    // First complete carries a wrong ETag for part 2 — validation must fail.
    let bad = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag1}</ETag></Part>\
         <Part><PartNumber>2</PartNumber><ETag>\"deadbeefdeadbeefdeadbeefdeadbeef\"</ETag></Part></CompleteMultipartUpload>"
    );
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("mpr"),
                Some("o"),
                &[("uploadId", upload_id.as_str())],
                &[],
                bad.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_ne!(st, StatusCode::OK, "a bad-ETag complete must fail");

    // The upload is NOT bricked: a retry with the correct ETags succeeds.
    let good = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag1}</ETag></Part>\
         <Part><PartNumber>2</PartNumber><ETag>{etag2}</ETag></Part></CompleteMultipartUpload>"
    );
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("mpr"),
                Some("o"),
                &[("uploadId", upload_id.as_str())],
                &[],
                good.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::OK,
        "retry after a part-validation failure must succeed (upload not bricked)"
    );
}

/// Object GET/HEAD must carry `x-content-type-options: nosniff` so attacker-uploaded bytes served
/// inline same-origin cannot be MIME-sniffed into executable content (audit #13).
#[tokio::test]
async fn object_get_sets_nosniff() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("snb"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("snb"),
                Some("k"),
                &[],
                &[],
                b"hi".to_vec(),
            ),
        )
        .await,
    )
    .await;
    for method in [Method::GET, Method::HEAD] {
        let (st, hdrs, _) = drain(
            send(
                &h.svc,
                req(method.clone(), Some("snb"), Some("k"), &[], &[], vec![]),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(
            header(&hdrs, "x-content-type-options"),
            Some("nosniff"),
            "{method} must set nosniff"
        );
    }
}

/// A full multipart cycle must work under metadata sharding (audit #4): the upload id the client
/// receives from Initiate must carry the owning shard, so the later UploadPart / Complete route back
/// to the shard that holds the session. Before the fix the protocol returned the un-encoded local id
/// and UploadPart 404'd on the wrong shard.
#[tokio::test]
async fn multipart_cycle_works_under_sharding() {
    let h = harness_sharded(3).await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("mpshard"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;

    // Initiate → the returned upload id is shard-encoded.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("mpshard"),
                Some("big"),
                &[("uploads", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let upload_id = between(
        &String::from_utf8(body).unwrap(),
        "<UploadId>",
        "</UploadId>",
    );

    // A single part (last part may be small).
    let part = vec![b'z'; 4096];
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mpshard"),
                Some("big"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[],
                part.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::OK,
        "UploadPart must route to the upload's shard"
    );
    let etag = header(&hdrs, "etag").unwrap().to_owned();

    let complete = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
    );
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("mpshard"),
                Some("big"),
                &[("uploadId", upload_id.as_str())],
                &[],
                complete.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::OK,
        "CompleteMultipartUpload must route to the upload's shard"
    );

    let (st, _, got) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("mpshard"), Some("big"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(got, part);
}

#[tokio::test]
async fn copy_object_works() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("cpb"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("cpb"),
                Some("src.txt"),
                &[],
                &[("content-type", "text/plain")],
                b"original".to_vec(),
            ),
        )
        .await,
    )
    .await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("cpb"),
                Some("dst.txt"),
                &[],
                &[("x-amz-copy-source", "/cpb/src.txt")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("cpb"), Some("dst.txt"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body, b"original");
}

#[tokio::test]
async fn copy_object_reports_lifecycle_expiration_for_the_destination() {
    let h = harness().await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("cpb-ttl"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let lifecycle = br#"<LifecycleConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
        <Rule><ID>two-days</ID><Filter><Prefix></Prefix></Filter><Status>Enabled</Status>
            <Expiration><Days>2</Days></Expiration></Rule>
    </LifecycleConfiguration>"#;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("cpb-ttl"),
                None,
                &[("lifecycle", "")],
                &[("content-type", "application/xml")],
                lifecycle.to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("cpb-ttl"),
                Some("src.txt"),
                &[],
                &[],
                b"original".to_vec(),
            ),
        )
        .await,
    )
    .await;

    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("cpb-ttl"),
                Some("dst.txt"),
                &[],
                &[("x-amz-copy-source", "/cpb-ttl/src.txt")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        header(&hdrs, "x-amz-expiration")
            .is_some_and(|value| value.contains("rule-id=\"two-days\"")),
        "CopyObject should report the destination bucket's lifecycle expiration"
    );
}

/// The six system response headers of a copy source (ARCH 13.4 / 21.6). Under the default COPY
/// metadata directive they must all be carried onto the destination — audit 2026-07 found five of
/// them hard-coded `None` in `copy_object`'s row literal, so every copy silently lost them.
#[tokio::test]
async fn copy_object_preserves_system_headers_under_default_directive() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("cphdr"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let src_headers = [
        ("content-type", "text/plain"),
        ("content-encoding", "gzip"),
        ("cache-control", "max-age=99"),
        ("content-disposition", "attachment; filename=\"a.txt\""),
        ("content-language", "en-GB"),
        ("expires", "Thu, 01 Jan 2032 00:00:00 GMT"),
        ("x-amz-meta-foo", "bar"),
    ];
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("cphdr"),
                Some("src.txt"),
                &[],
                &src_headers,
                b"original".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("cphdr"),
                Some("dst.txt"),
                &[],
                &[("x-amz-copy-source", "/cphdr/src.txt")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::HEAD,
                Some("cphdr"),
                Some("dst.txt"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    for (name, want) in src_headers {
        assert_eq!(header(&hdrs, name), Some(want), "copy lost {name}");
    }
}

/// REPLACE takes every system header from the copy REQUEST and drops the source's — a header the
/// request omits must be ABSENT on the destination, not inherited.
#[tokio::test]
async fn copy_object_replace_directive_replaces_system_headers() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("cprep"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("cprep"),
                Some("src.txt"),
                &[],
                &[
                    ("content-type", "text/plain"),
                    ("content-encoding", "gzip"),
                    ("cache-control", "max-age=99"),
                    ("content-disposition", "attachment; filename=\"a.txt\""),
                    ("content-language", "en-GB"),
                    ("expires", "Thu, 01 Jan 2032 00:00:00 GMT"),
                    ("x-amz-meta-foo", "bar"),
                ],
                b"original".to_vec(),
            ),
        )
        .await,
    )
    .await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("cprep"),
                Some("dst.txt"),
                &[],
                &[
                    ("x-amz-copy-source", "/cprep/src.txt"),
                    ("x-amz-metadata-directive", "REPLACE"),
                    ("content-type", "application/json"),
                    ("cache-control", "no-store"),
                    ("x-amz-meta-new", "1"),
                ],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("cprep"),
                Some("dst.txt"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(header(&hdrs, "content-type"), Some("application/json"));
    assert_eq!(header(&hdrs, "cache-control"), Some("no-store"));
    for absent in [
        "content-encoding",
        "content-disposition",
        "content-language",
        "expires",
        "x-amz-meta-foo",
    ] {
        assert_eq!(
            header(&hdrs, absent),
            None,
            "{absent} must not be inherited"
        );
    }
    assert_eq!(header(&hdrs, "x-amz-meta-new"), Some("1"));
}

/// `x-amz-tagging-directive` is independent of the metadata directive: COPY (the default) carries
/// the SOURCE version's stored tags, REPLACE takes the inline `x-amz-tagging`. Before audit
/// 2026-07 a copy persisted NO tags under either directive.
#[tokio::test]
async fn copy_object_tagging_directive() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("cptag"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("cptag"),
                Some("src.txt"),
                &[],
                &[("x-amz-tagging", "a=1&b=2")],
                b"original".to_vec(),
            ),
        )
        .await,
    )
    .await;
    // (a) default directive: the source's tags come along.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("cptag"),
                Some("dst.txt"),
                &[],
                &[("x-amz-copy-source", "/cptag/src.txt")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("cptag"),
                Some("dst.txt"),
                &[("tagging", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let body = String::from_utf8(body).unwrap();
    assert!(
        body.contains("<Key>a</Key>") && body.contains("<Value>1</Value>"),
        "{body}"
    );
    assert!(
        body.contains("<Key>b</Key>") && body.contains("<Value>2</Value>"),
        "{body}"
    );

    // (b) REPLACE: exactly the inline tag set, and none of the source's.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("cptag"),
                Some("dst2.txt"),
                &[],
                &[
                    ("x-amz-copy-source", "/cptag/src.txt"),
                    ("x-amz-tagging-directive", "REPLACE"),
                    ("x-amz-tagging", "c=3"),
                ],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("cptag"),
                Some("dst2.txt"),
                &[("tagging", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let body = String::from_utf8(body).unwrap();
    assert!(
        body.contains("<Key>c</Key>") && body.contains("<Value>3</Value>"),
        "{body}"
    );
    assert!(
        !body.contains("<Key>a</Key>"),
        "source tags must not survive REPLACE: {body}"
    );
}

/// An unrecognized directive is `InvalidArgument`, not a silent degrade to COPY — the caller
/// believes a replace succeeded when it did not.
#[tokio::test]
async fn copy_object_rejects_unknown_directives() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("cpbad"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("cpbad"),
                Some("src.txt"),
                &[],
                &[],
                b"original".to_vec(),
            ),
        )
        .await,
    )
    .await;
    for (name, value) in [
        ("x-amz-metadata-directive", "BOGUS"),
        ("x-amz-tagging-directive", "BOGUS"),
    ] {
        let (st, _, body) = drain(
            send(
                &h.svc,
                req(
                    Method::PUT,
                    Some("cpbad"),
                    Some("dst.txt"),
                    &[],
                    &[("x-amz-copy-source", "/cpbad/src.txt"), (name, value)],
                    vec![],
                ),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{name} must be validated");
        let body = String::from_utf8(body).unwrap();
        assert!(body.contains("<Code>InvalidArgument</Code>"), "{body}");
    }
    // An invalid inline tag set on a REPLACE copy is rejected before the blob is staged.
    let dup = "d=1&d=2";
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("cpbad"),
                Some("dst.txt"),
                &[],
                &[
                    ("x-amz-copy-source", "/cpbad/src.txt"),
                    ("x-amz-tagging-directive", "REPLACE"),
                    ("x-amz-tagging", dup),
                ],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    let body = String::from_utf8(body).unwrap();
    assert!(body.contains("<Code>InvalidTag</Code>"), "{body}");
}

/// A non-admin who owns a destination bucket must NOT be able to copy another tenant's object via
/// `x-amz-copy-source`: the SOURCE read is now authorized against the source bucket. Under the real
/// policy engine, the attacker owns the destination (so the write is allowed) but has no grant on
/// the victim's bucket, so the source read is denied — exactly the hole this fixes (before the fix
/// the copy succeeded with no source check).
#[tokio::test]
async fn copy_source_read_is_authorized_cross_tenant_denied() {
    let h = harness_with_authz(Arc::new(cairn_authz::PolicyEngine)).await;
    let victim = member("victim");
    let attacker = member("attacker");

    // victim owns victimbkt and writes a secret object (owner short-circuit allows both).
    drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("victimbkt"),
                None,
                &[],
                &[],
                vec![],
                victim.clone(),
            ),
        )
        .await,
    )
    .await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("victimbkt"),
                Some("secret"),
                &[],
                &[("content-type", "text/plain")],
                b"top secret".to_vec(),
                victim.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    // attacker owns their own bucket.
    drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("attackerbkt"),
                None,
                &[],
                &[],
                vec![],
                attacker.clone(),
            ),
        )
        .await,
    )
    .await;

    // attacker copies victim's object into their own bucket → source read DENIED (403).
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("attackerbkt"),
                Some("stolen"),
                &[],
                &[("x-amz-copy-source", "/victimbkt/secret")],
                vec![],
                attacker.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::FORBIDDEN,
        "cross-tenant copy source must be denied"
    );

    // Sanity: the victim CAN copy their own object within their own bucket (owner short-circuit).
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("victimbkt"),
                Some("copy"),
                &[],
                &[("x-amz-copy-source", "/victimbkt/secret")],
                vec![],
                victim.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::OK,
        "owner copy within their own bucket must succeed"
    );
}

/// Regression for the write-side selector bypass: a tag-conditioned explicit Deny must not be
/// escaped by naming an absent version on a write that acts on the current object. The request is
/// rejected before authorization, and the tagged object is unchanged.
#[tokio::test]
async fn object_write_cannot_escape_tag_deny_with_version_selector() {
    let h = harness_with_authz(Arc::new(cairn_authz::PolicyEngine)).await;
    let owner = member("owner-w");
    drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("vwrite"),
                None,
                &[],
                &[],
                vec![],
                owner.clone(),
            ),
        )
        .await,
    )
    .await;
    let policy = br#"{"Version":"2012-10-17","Statement":[
        {"Effect":"Allow","Principal":"*","Action":["s3:PutObject"],"Resource":"arn:aws:s3:::vwrite/*"},
        {"Effect":"Deny","Principal":"*","Action":["s3:PutObject"],"Resource":"arn:aws:s3:::vwrite/*","Condition":{"StringEquals":{"s3:ExistingObjectTag/protected":"true"}}}]}"#.to_vec();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("vwrite"),
                None,
                &[("policy", "")],
                &[],
                policy,
                owner.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    // The current object carries the protected tag.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("vwrite"),
                Some("obj"),
                &[],
                &[("x-amz-tagging", "protected=true")],
                b"protected".to_vec(),
                owner.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Without the selector the tag-conditioned Deny applies.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("vwrite"),
                Some("obj"),
                &[],
                &[],
                b"denied".to_vec(),
                owner.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Naming an absent version must not change what the write is authorized against.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("vwrite"),
                Some("obj"),
                &[("versionId", "absent-version")],
                &[],
                b"bypass".to_vec(),
                owner.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    let (st, _, body) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::GET,
                Some("vwrite"),
                Some("obj"),
                &[],
                &[],
                vec![],
                owner,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        body, b"protected",
        "the rejected selector write must not change the object"
    );
}

/// Version-scoped authorization (audit #33): a policy condition on `s3:ExistingObjectTag` must be
/// evaluated against the version named by `?versionId`, not the current version. An attacker must
/// not read a restricted OLD version merely because the CURRENT version carries the tag the policy
/// allows.
#[tokio::test]
async fn versioned_read_evaluates_existing_tag_against_named_version() {
    let h = harness_with_authz(Arc::new(cairn_authz::PolicyEngine)).await;
    let owner = member("owner-v");
    let reader = member("reader-v");

    // Owner creates a versioned bucket whose policy allows any principal to read `obj` ONLY when
    // its `tier` tag is `public`.
    drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("vbkt"),
                None,
                &[],
                &[],
                vec![],
                owner.clone(),
            ),
        )
        .await,
    )
    .await;
    let vcfg =
        b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".to_vec();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("vbkt"),
                None,
                &[("versioning", "")],
                &[],
                vcfg,
                owner.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let policy = br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":["s3:GetObject","s3:GetObjectVersion"],"Resource":"arn:aws:s3:::vbkt/obj","Condition":{"StringEquals":{"s3:ExistingObjectTag/tier":"public"}}}]}"#.to_vec();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("vbkt"),
                None,
                &[("policy", "")],
                &[],
                policy,
                owner.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    // v1 = restricted (tier=secret); then v2 (current) = public (tier=public).
    let (_, hv1, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("vbkt"),
                Some("obj"),
                &[],
                &[],
                b"v1".to_vec(),
                owner.clone(),
            ),
        )
        .await,
    )
    .await;
    let v1 = header(&hv1, "x-amz-version-id").unwrap().to_owned();
    let tag_secret =
        b"<Tagging><TagSet><Tag><Key>tier</Key><Value>secret</Value></Tag></TagSet></Tagging>"
            .to_vec();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("vbkt"),
                Some("obj"),
                &[("tagging", ""), ("versionId", v1.as_str())],
                &[],
                tag_secret,
                owner.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (_, hv2, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("vbkt"),
                Some("obj"),
                &[],
                &[],
                b"v2".to_vec(),
                owner.clone(),
            ),
        )
        .await,
    )
    .await;
    let v2 = header(&hv2, "x-amz-version-id").unwrap().to_owned();
    assert_ne!(v1, v2);
    let tag_public =
        b"<Tagging><TagSet><Tag><Key>tier</Key><Value>public</Value></Tag></TagSet></Tagging>"
            .to_vec();
    drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("vbkt"),
                Some("obj"),
                &[("tagging", ""), ("versionId", v2.as_str())],
                &[],
                tag_public,
                owner.clone(),
            ),
        )
        .await,
    )
    .await;

    // reader CAN read the public current version (condition met on v2's tier=public).
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::GET,
                Some("vbkt"),
                Some("obj"),
                &[("versionId", v2.as_str())],
                &[],
                vec![],
                reader.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::OK,
        "the public version is readable (condition met)"
    );

    // reader must NOT read the restricted OLD version: the condition is evaluated against v1's
    // `tier=secret`, not the current v2's `tier=public`. Before #33 this leaked v1.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::GET,
                Some("vbkt"),
                Some("obj"),
                &[("versionId", v1.as_str())],
                &[],
                vec![],
                reader.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::FORBIDDEN,
        "the restricted version must be denied even though the current version is public (#33)"
    );
}

#[tokio::test]
async fn bulk_delete_works() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("bdb"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    for k in ["a.txt", "b.txt", "c.txt"] {
        drain(
            send(
                &h.svc,
                req(Method::PUT, Some("bdb"), Some(k), &[], &[], b"x".to_vec()),
            )
            .await,
        )
        .await;
    }
    let del = "<Delete><Object><Key>a.txt</Key></Object><Object><Key>b.txt</Key></Object></Delete>";
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("bdb"),
                None,
                &[("delete", "")],
                &[],
                del.as_bytes().to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let xml = String::from_utf8(body).unwrap();
    assert!(xml.contains("<Deleted>") && xml.contains("a.txt"));
    // a and b are gone, c remains.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("bdb"), Some("a.txt"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("bdb"), Some("c.txt"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
}

#[tokio::test]
async fn versioning_and_object_tagging() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("verb"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;

    // Enable versioning.
    let vcfg =
        b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".to_vec();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("verb"),
                None,
                &[("versioning", "")],
                &[],
                vcfg,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Two puts create two versions.
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("verb"),
                Some("k"),
                &[],
                &[],
                b"v1".to_vec(),
            ),
        )
        .await,
    )
    .await;
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("verb"),
                Some("k"),
                &[],
                &[],
                b"v2-newer".to_vec(),
            ),
        )
        .await,
    )
    .await;

    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("verb"),
                None,
                &[("versions", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let xml = String::from_utf8(body).unwrap();
    assert_eq!(
        xml.matches("<Version>").count(),
        2,
        "two versions listed: {xml}"
    );

    // Latest GET returns the newer object.
    let (_, _, body) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("verb"), Some("k"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(body, b"v2-newer");

    // Object tagging round-trip.
    let tags = b"<Tagging><TagSet><Tag><Key>env</Key><Value>prod</Value></Tag></TagSet></Tagging>"
        .to_vec();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("verb"),
                Some("k"),
                &[("tagging", "")],
                &[],
                tags,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (_, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("verb"),
                Some("k"),
                &[("tagging", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    let xml = String::from_utf8(body).unwrap();
    assert!(
        xml.contains("env") && xml.contains("prod"),
        "tags returned: {xml}"
    );
}

/// A write that ignores `?versionId` must reject the selector instead of authorizing against a
/// different version's tags/ACL. Otherwise a tag-conditioned Deny is evaluated against an absent or
/// untagged version while the write still replaces the current object.
#[tokio::test]
async fn object_write_rejects_version_id_selector() {
    let h = harness().await;
    put_simple(&h, "vguard", "k").await;

    let (status, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("vguard"),
                Some("k"),
                &[("versionId", "does-not-exist")],
                &[],
                b"overwrite".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "write must reject versionId"
    );
    assert!(String::from_utf8_lossy(&body).contains("InvalidArgument"));

    let (status, _, body) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("vguard"), Some("k"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body, b"conditional",
        "the rejected write must not change the object"
    );
}

/// Tag GET/PUT operate on the version named by `?versionId`, not always the current one (audit
/// #15): tagging an older version must not tag — nor be read from — the current version.
#[tokio::test]
async fn object_tagging_honors_version_id() {
    let h = harness().await;
    versioned_bucket(&h, "vtag").await;

    let (_, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("vtag"),
                Some("k"),
                &[],
                &[],
                b"one".to_vec(),
            ),
        )
        .await,
    )
    .await;
    let v1 = header(&hdrs, "x-amz-version-id").unwrap().to_owned();
    let (_, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("vtag"),
                Some("k"),
                &[],
                &[],
                b"two".to_vec(),
            ),
        )
        .await,
    )
    .await;
    let v2 = header(&hdrs, "x-amz-version-id").unwrap().to_owned();
    assert_ne!(v1, v2);

    // Tag the OLDER version (v1) explicitly via ?versionId.
    let tags = b"<Tagging><TagSet><Tag><Key>which</Key><Value>v1</Value></Tag></TagSet></Tagging>"
        .to_vec();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("vtag"),
                Some("k"),
                &[("tagging", ""), ("versionId", v1.as_str())],
                &[],
                tags,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Reading v1's tags returns them.
    let (_, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("vtag"),
                Some("k"),
                &[("tagging", ""), ("versionId", v1.as_str())],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    let xml_v1 = String::from_utf8(body).unwrap();
    assert!(
        xml_v1.contains("which") && xml_v1.contains("v1"),
        "v1 tags: {xml_v1}"
    );

    // The CURRENT version (v2) must have NO tags — the tag did not leak onto it.
    let (_, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("vtag"),
                Some("k"),
                &[("tagging", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    let xml_cur = String::from_utf8(body).unwrap();
    assert!(
        !xml_cur.contains("which"),
        "the current version must be untagged: {xml_cur}"
    );
}

/// A non-streaming PUT that signs a concrete payload hash must have its body verified against it
/// (audit #25): the correct sha256 succeeds, a wrong one is rejected.
#[tokio::test]
async fn put_verifies_signed_content_sha256() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("shab"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;

    // sha256("hi").
    let good = "8f434346648f6b96df89dda901c5176b10a6d83961dd3c1ac88b59b2dc327aa4";
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("shab"),
                Some("k"),
                &[],
                &[("x-amz-content-sha256", good)],
                b"hi".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::OK,
        "a body matching the signed sha256 is accepted"
    );

    // The same body with a wrong signed hash must be rejected.
    let bad = "0000000000000000000000000000000000000000000000000000000000000000";
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("shab"),
                Some("k2"),
                &[],
                &[("x-amz-content-sha256", bad)],
                b"hi".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "a body that does not match the signed sha256 is rejected"
    );
}

#[tokio::test]
async fn bucket_policy_roundtrip() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("polb"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;

    let policy = br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::polb/*"}]}"#.to_vec();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("polb"),
                None,
                &[("policy", "")],
                &[],
                policy,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("polb"),
                None,
                &[("policy", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(String::from_utf8(body).unwrap().contains("s3:GetObject"));

    // Malformed policy is rejected.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("polb"),
                None,
                &[("policy", "")],
                &[],
                b"not json".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // Delete then 404.
    drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("polb"),
                None,
                &[("policy", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("polb"),
                None,
                &[("policy", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
}

/// AUD-036: owner/admin privilege is a baseline allow, not an anonymous class. Their stable user id
/// must survive into the policy engine so named Principal and NotPrincipal explicit denies still
/// bind exactly the intended privileged identity.
#[tokio::test]
async fn named_policy_denies_bind_bucket_owner_and_administrator() {
    let h = harness_with_authz(Arc::new(cairn_authz::PolicyEngine)).await;
    let owner = member("named-owner");
    let administrator = admin();

    let (status, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("denyid"),
                None,
                &[],
                &[],
                vec![],
                owner.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    for key in ["owner-denied", "admin-denied", "not-owner"] {
        let (status, _, _) = drain(
            send(
                &h.svc,
                req_with_principal(
                    Method::PUT,
                    Some("denyid"),
                    Some(key),
                    &[],
                    &[],
                    key.as_bytes().to_vec(),
                    owner.clone(),
                ),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
    }

    let policy = br#"{
      "Version":"2012-10-17",
      "Statement":[
        {"Effect":"Deny","Principal":{"AWS":"named-owner"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::denyid/owner-denied"},
        {"Effect":"Deny","Principal":{"AWS":"admin"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::denyid/admin-denied"},
        {"Effect":"Deny","NotPrincipal":{"AWS":"named-owner"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::denyid/not-owner"}
      ]
    }"#
    .to_vec();
    let (status, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("denyid"),
                None,
                &[("policy", "")],
                &[],
                policy,
                owner.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    for (principal, key, expected) in [
        (owner.clone(), "owner-denied", StatusCode::FORBIDDEN),
        (administrator.clone(), "admin-denied", StatusCode::FORBIDDEN),
        (owner, "not-owner", StatusCode::OK),
        (administrator, "not-owner", StatusCode::FORBIDDEN),
    ] {
        let (status, _, _) = drain(
            send(
                &h.svc,
                req_with_principal(
                    Method::GET,
                    Some("denyid"),
                    Some(key),
                    &[],
                    &[],
                    vec![],
                    principal,
                ),
            )
            .await,
        )
        .await;
        assert_eq!(status, expected, "unexpected decision for {key}");
    }
}

#[tokio::test]
async fn put_object_acl_subresource_does_not_overwrite_body() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("aclb"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("aclb"),
                Some("k"),
                &[],
                &[],
                b"real-body".to_vec(),
            ),
        )
        .await,
    )
    .await;

    // PUT ?acl must NOT fall through to put_object and overwrite the object with the ACL body.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("aclb"),
                Some("k"),
                &[("acl", "")],
                &[],
                b"<AccessControlPolicy/>".to_vec(),
            ),
        )
        .await,
    )
    .await;
    // Under BucketOwnerEnforced ownership ACLs are unsupported (400); the key point is that
    // PUT key?acl is never a body write (the GET below still returns the original body).
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "PUT key?acl must not be a body write"
    );

    // The object body is unchanged.
    let (_, _, body) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("aclb"), Some("k"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(body, b"real-body");

    // GET ?acl returns an AccessControlPolicy document.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("aclb"),
                Some("k"),
                &[("acl", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        String::from_utf8(body)
            .unwrap()
            .contains("AccessControlPolicy")
    );
}

#[tokio::test]
async fn unknown_subresource_is_not_implemented_not_misrouted() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("subb"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    // An unrecognized bucket subresource must be 501, never a list/create fall-through.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("subb"),
                None,
                &[("website", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_IMPLEMENTED);
}

/// Audit 2026-07: a RECOGNIZED bucket subresource on a method we do not serve used to skip every
/// subresource arm and land on the bare verb — `DELETE /b?ownershipControls` ran `delete_bucket`
/// and destroyed the bucket. The guard's keyword list must cover partially-served keywords too.
#[tokio::test]
async fn unhandled_bucket_subresource_method_does_not_execute_bare_verb() {
    let h = harness().await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("subguard"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Every one of these reached `delete_bucket` before the fix.
    for kw in [
        "ownershipControls",
        "acl",
        "location",
        "uploads",
        "versions",
        "versioning",
    ] {
        let (st, _, _) = drain(
            send(
                &h.svc,
                req(
                    Method::DELETE,
                    Some("subguard"),
                    None,
                    &[(kw, "")],
                    &[],
                    vec![],
                ),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::NOT_IMPLEMENTED, "DELETE ?{kw} must be 501");
        // The load-bearing assertion: the bucket survived, i.e. `delete_bucket` did not run.
        let (st, _, _) = drain(
            send(
                &h.svc,
                req(Method::HEAD, Some("subguard"), None, &[], &[], vec![]),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::OK, "bucket destroyed by DELETE ?{kw}");
    }

    // The mutating half: a GET-only keyword on PUT must not reach `create_bucket`.
    for kw in ["location", "uploads", "versions"] {
        let (st, _, _) = drain(
            send(
                &h.svc,
                req(
                    Method::PUT,
                    Some("subguard"),
                    None,
                    &[(kw, "")],
                    &[],
                    vec![],
                ),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::NOT_IMPLEMENTED, "PUT ?{kw} must be 501");
    }

    // Guard against an over-broad list: every served method/selector pair still works.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("subguard"),
                None,
                &[("ownershipControls", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("subguard"),
                None,
                &[("acl", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("subguard"),
                None,
                &[("versioning", "")],
                &[],
                b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"
                    .to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("subguard"),
                None,
                &[("tagging", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    // `delete` IS in the guard list, so its one served pair (`POST ?delete`) has to be matched
    // ABOVE the guard — assert the arm move kept it routing.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("subguard"),
                None,
                &[("delete", "")],
                &[],
                b"<Delete><Object><Key>k</Key></Object></Delete>".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
}

/// Audit 2026-07: the object-side twin. `PUT key?attributes` used to fall through to `put_object`
/// and overwrite the object body; `DELETE key?uploads` fell through to `delete_object`.
#[tokio::test]
async fn unhandled_object_subresource_does_not_overwrite_or_delete() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("objguard"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("objguard"),
                Some("k"),
                &[],
                &[],
                b"original".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    for kw in ["attributes", "uploads"] {
        let (st, _, _) = drain(
            send(
                &h.svc,
                req(
                    Method::PUT,
                    Some("objguard"),
                    Some("k"),
                    &[(kw, "")],
                    &[],
                    b"clobbered".to_vec(),
                ),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::NOT_IMPLEMENTED, "PUT key?{kw} must be 501");
        let (st, _, body) = drain(
            send(
                &h.svc,
                req(Method::GET, Some("objguard"), Some("k"), &[], &[], vec![]),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::OK, "object deleted by PUT key?{kw}");
        assert_eq!(body, b"original", "object body clobbered by PUT key?{kw}");

        let (st, _, _) = drain(
            send(
                &h.svc,
                req(
                    Method::DELETE,
                    Some("objguard"),
                    Some("k"),
                    &[(kw, "")],
                    &[],
                    vec![],
                ),
            )
            .await,
        )
        .await;
        assert_eq!(
            st,
            StatusCode::NOT_IMPLEMENTED,
            "DELETE key?{kw} must be 501"
        );
        let (st, _, _) = drain(
            send(
                &h.svc,
                req(Method::GET, Some("objguard"), Some("k"), &[], &[], vec![]),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::OK, "object deleted by DELETE key?{kw}");
    }

    // The served multipart pairs must still route after the arm move.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("objguard"),
                Some("mk"),
                &[("uploads", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let upload_id = between(
        &String::from_utf8(body).unwrap(),
        "<UploadId>",
        "</UploadId>",
    );
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("objguard"),
                Some("mk"),
                &[("uploadId", upload_id.as_str())],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("objguard"),
                Some("mk"),
                &[("uploadId", upload_id.as_str())],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);
}

/// Audit 2026-07: `?delete` names the DeleteObjects POST body, not the bucket. Before the fix the
/// keyword was absent from the guard list, so `DELETE /b?delete` — a plausible client typo, and the
/// shape rclone/boto3 produce if the method is wrong — skipped every subresource arm and ran
/// `delete_bucket`, silently destroying an empty bucket the caller never asked to remove.
#[tokio::test]
async fn delete_verb_on_the_delete_subresource_does_not_destroy_the_bucket() {
    let h = harness().await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("delsub"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // The bucket is deliberately EMPTY here: `delete_bucket` refuses a non-empty bucket, so only an
    // empty one exposes the fall-through.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("delsub"),
                None,
                &[("delete", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::NOT_IMPLEMENTED,
        "DELETE ?delete must be 501"
    );

    // The load-bearing assertion: the bucket survived, i.e. `delete_bucket` did not run.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::HEAD, Some("delsub"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "bucket destroyed by DELETE ?delete");

    // The regression risk of the fix: listing `delete` in the guard forced the real DeleteObjects
    // arm to move ABOVE the guard. Prove it still routes AND still deletes.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("delsub"),
                Some("gone.txt"),
                &[],
                &[],
                b"bye".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("delsub"),
                None,
                &[("delete", "")],
                &[],
                b"<Delete><Object><Key>gone.txt</Key></Object></Delete>".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::OK,
        "POST ?delete must still be DeleteObjects"
    );
    let xml = String::from_utf8(body).unwrap();
    assert!(xml.contains("<Deleted>"), "DeleteResult body: {xml}");
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("delsub"),
                Some("gone.txt"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND, "the key was really deleted");
}

/// Audit 2026-07: HEAD sits ABOVE both subresource guards. Widening the keyword lists to cover
/// partially-served selectors would otherwise have 501'd `HEAD /b?versioning`, `HEAD /b?acl` and
/// `HEAD key?attributes` — a gratuitous deviation, since HEAD writes nothing and S3 answers
/// HeadBucket/HeadObject whatever `?subresource` rides along. The second half checks the exemption
/// did not punch a hole in the guard: the MUTATING verbs on those same keywords still 501.
#[tokio::test]
async fn head_is_exempt_from_the_subresource_guards() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("headsub"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("headsub"),
                Some("k"),
                &[],
                &[],
                b"original".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // HeadBucket answers regardless of the selector riding along.
    for kw in ["versioning", "acl"] {
        let (st, _, _) = drain(
            send(
                &h.svc,
                req(
                    Method::HEAD,
                    Some("headsub"),
                    None,
                    &[(kw, "")],
                    &[],
                    vec![],
                ),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::OK, "HEAD /b?{kw} must not be 501");
    }

    // HeadObject likewise — and it is a real HeadObject, not an empty 200: the content-length is
    // the object's.
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::HEAD,
                Some("headsub"),
                Some("k"),
                &[("attributes", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "HEAD key?attributes must not be 501");
    assert_eq!(
        header(&hdrs, "content-length"),
        Some("8"),
        "HEAD key?attributes must answer for the object itself"
    );

    // The guard still fires for the mutating verbs on the very same keywords.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("headsub"),
                None,
                &[("versioning", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::NOT_IMPLEMENTED,
        "DELETE ?versioning must be 501"
    );
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::HEAD, Some("headsub"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "bucket destroyed by DELETE ?versioning");

    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("headsub"),
                Some("k"),
                &[("attributes", "")],
                &[],
                b"clobbered".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::NOT_IMPLEMENTED,
        "PUT key?attributes must be 501"
    );
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("headsub"), Some("k"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        body, b"original",
        "object body clobbered by PUT key?attributes"
    );
}

#[tokio::test]
async fn public_access_block_roundtrip() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("bpab"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let cfg = b"<PublicAccessBlockConfiguration><BlockPublicAcls>true</BlockPublicAcls><IgnorePublicAcls>false</IgnorePublicAcls><BlockPublicPolicy>true</BlockPublicPolicy><RestrictPublicBuckets>false</RestrictPublicBuckets></PublicAccessBlockConfiguration>".to_vec();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("bpab"),
                None,
                &[("publicAccessBlock", "")],
                &[],
                cfg,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("bpab"),
                None,
                &[("publicAccessBlock", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let xml = String::from_utf8(body).unwrap();
    assert!(
        xml.contains("<BlockPublicAcls>true</BlockPublicAcls>"),
        "bpa: {xml}"
    );
    assert!(xml.contains("<BlockPublicPolicy>true</BlockPublicPolicy>"));
}

/// Create a bucket and enable versioning on it.
async fn versioned_bucket(h: &Harness, bucket: &str) {
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some(bucket), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let vcfg =
        b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".to_vec();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some(bucket),
                None,
                &[("versioning", "")],
                &[],
                vcfg,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
}

/// Wait until the injected replication-config read is pending. Reaching this point proves the
/// request returned from durable blob staging, armed its object-write guard, and crossed the next
/// await boundary.
async fn wait_for_replication_config_read(meta: &cairn_types::testing::InMemoryMetadataStore) {
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while !meta.replication_config_read_is_hanging() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("post-stage replication-config read must become pending");
}

/// Cancellation after ordinary PUT staging but before writer submission must synchronously queue
/// the exact intended row/path. The serialized resolver proves it unreferenced before deletion.
#[tokio::test]
async fn cancelled_put_before_metadata_submission_queues_exact_object_recovery() {
    let (mut h, concrete) = in_memory_harness().await;
    versioned_bucket(&h, "cancel-put").await;
    let (recovery_tx, mut recovery_rx) = tokio::sync::mpsc::unbounded_channel();
    let recover =
        Arc::new(move |recovery: StorageWriteRecovery| recovery_tx.send(recovery).is_ok());
    h.svc = h
        .svc
        .clone()
        .with_storage_runtime(storage_runtime(h.meta.clone(), h.blob.clone(), Some(recover)).await);
    concrete.hang_next_replication_config_read();

    let svc = h.svc.clone();
    let task = tokio::spawn(async move {
        send(
            &svc,
            req(
                Method::PUT,
                Some("cancel-put"),
                Some("object"),
                &[],
                &[],
                b"cancel after durable stage".to_vec(),
            ),
        )
        .await
    });
    wait_for_replication_config_read(&concrete).await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());

    let recovery = tokio::time::timeout(std::time::Duration::from_secs(1), recovery_rx.recv())
        .await
        .expect("PUT cancellation must synchronously enqueue recovery")
        .expect("recovery receiver remains open");
    assert_eq!(recovery.plan.bucket.as_str(), "cancel-put");
    assert_eq!(recovery_key(&recovery).as_str(), "object");
    assert!(
        h.blob
            .probe(recovery.plan.final_path().unwrap())
            .await
            .is_ok()
    );
    assert!(
        concrete
            .current_version(&recovery.plan.bucket, &recovery_key(&recovery))
            .await
            .unwrap()
            .is_none(),
        "cancellation occurred before metadata submission"
    );
    assert!(matches!(
        resolve_storage(&*h.meta, &*h.blob, &recovery).await,
        cairn_types::MutationOutcome::StorageUpdated { applied: true }
    ));
    assert!(
        h.blob
            .probe(recovery.plan.final_path().unwrap())
            .await
            .is_err()
    );
}

/// CopyObject has the same post-stage cancellation window as PUT. Its destination blob must carry
/// an exact recovery record and remain deletable only after writer-serialized non-reference proof.
#[tokio::test]
async fn cancelled_copy_before_metadata_submission_queues_exact_object_recovery() {
    let (mut h, concrete) = in_memory_harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("copy-source"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("copy-source"),
                Some("object"),
                &[],
                &[],
                b"copy source body".to_vec(),
            ),
        )
        .await,
    )
    .await;
    versioned_bucket(&h, "copy-destination").await;
    let (recovery_tx, mut recovery_rx) = tokio::sync::mpsc::unbounded_channel();
    let recover =
        Arc::new(move |recovery: StorageWriteRecovery| recovery_tx.send(recovery).is_ok());
    h.svc = h
        .svc
        .clone()
        .with_storage_runtime(storage_runtime(h.meta.clone(), h.blob.clone(), Some(recover)).await);
    concrete.hang_next_replication_config_read();

    let svc = h.svc.clone();
    let task = tokio::spawn(async move {
        send(
            &svc,
            req(
                Method::PUT,
                Some("copy-destination"),
                Some("copied"),
                &[],
                &[("x-amz-copy-source", "/copy-source/object")],
                vec![],
            ),
        )
        .await
    });
    wait_for_replication_config_read(&concrete).await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let recovery = tokio::time::timeout(std::time::Duration::from_secs(1), recovery_rx.recv())
        .await
        .expect("Copy cancellation must synchronously enqueue recovery")
        .expect("recovery receiver remains open");
    assert_eq!(recovery.plan.bucket.as_str(), "copy-destination");
    assert_eq!(recovery_key(&recovery).as_str(), "copied");
    assert!(
        h.blob
            .probe(recovery.plan.final_path().unwrap())
            .await
            .is_ok()
    );
    assert!(matches!(
        resolve_storage(&*h.meta, &*h.blob, &recovery).await,
        cairn_types::MutationOutcome::StorageUpdated { applied: true }
    ));
    assert!(
        h.blob
            .probe(recovery.plan.final_path().unwrap())
            .await
            .is_err()
    );
}

/// A PUT transaction can commit while its acknowledgement is lost. The error response must queue
/// exact resolution and preserve the now-live blob; a delayed resolver remains ABA-safe after a
/// subsequent unversioned overwrite because both immutable row id and path must match.
#[tokio::test]
async fn put_ack_loss_preserves_committed_blob_and_delayed_recovery_is_aba_safe() {
    let (mut h, concrete) = in_memory_harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("ack-loss"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let (recovery_tx, mut recovery_rx) = tokio::sync::mpsc::unbounded_channel();
    let recover =
        Arc::new(move |recovery: StorageWriteRecovery| recovery_tx.send(recovery).is_ok());
    h.svc = h
        .svc
        .clone()
        .with_storage_runtime(storage_runtime(h.meta.clone(), h.blob.clone(), Some(recover)).await);
    concrete.fail_next_object_put_ack();

    let (status, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("ack-loss"),
                Some("object"),
                &[],
                &[],
                b"committed despite lost ack".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    let recovery = tokio::time::timeout(std::time::Duration::from_secs(1), recovery_rx.recv())
        .await
        .expect("ambiguous PUT must enqueue exact recovery")
        .expect("recovery receiver remains open");
    let committed = concrete
        .current_version(&recovery.plan.bucket, &recovery_key(&recovery))
        .await
        .unwrap()
        .expect("PUT transaction committed before acknowledgement loss");
    assert_eq!(committed.id, recovery_row_id(&recovery));
    assert_eq!(
        committed.storage_path.as_ref(),
        Some(recovery.plan.final_path().unwrap())
    );
    assert!(
        h.blob
            .probe(recovery.plan.final_path().unwrap())
            .await
            .is_ok()
    );
    // An ordinary object plan has no intent to be consumed twice: abandonment is
    // reference-checked and applies, while the live row keeps the final path.
    assert!(matches!(
        resolve_storage(&*h.meta, &*h.blob, &recovery).await,
        cairn_types::MutationOutcome::StorageUpdated { applied: true }
    ));

    // A later null-version overwrite replaces the row. Delayed recovery now proves only the old
    // unique path unreferenced; it cannot delete the current object's different path.
    let (status, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("ack-loss"),
                Some("object"),
                &[],
                &[],
                b"new current object".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let current = concrete
        .current_version(&recovery.plan.bucket, &recovery_key(&recovery))
        .await
        .unwrap()
        .unwrap();
    assert_ne!(current.id, recovery_row_id(&recovery));
    assert_ne!(
        current.storage_path.as_ref(),
        Some(recovery.plan.final_path().unwrap())
    );
    assert!(matches!(
        resolve_storage(&*h.meta, &*h.blob, &recovery).await,
        cairn_types::MutationOutcome::StorageUpdated { applied: true }
    ));
    let (status, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("ack-loss"),
                Some("object"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, b"new current object");
}

#[tokio::test]
async fn versioning_delete_marker_signaling_and_405() {
    let h = harness().await;
    versioned_bucket(&h, "dmb").await;

    // PUT a version.
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("dmb"),
                Some("k"),
                &[],
                &[],
                b"v1".to_vec(),
            ),
        )
        .await,
    )
    .await;

    // Plain DELETE in an Enabled bucket inserts a delete marker and signals its identity.
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(Method::DELETE, Some("dmb"), Some("k"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    assert_eq!(header(&hdrs, "x-amz-delete-marker"), Some("true"));
    let marker_vid = header(&hdrs, "x-amz-version-id")
        .expect("delete response carries the new marker version id")
        .to_owned();

    // A plain GET of the now-deleted key returns 404 with the marker signaled.
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("dmb"), Some("k"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    assert_eq!(header(&hdrs, "x-amz-delete-marker"), Some("true"));
    assert_eq!(header(&hdrs, "x-amz-version-id"), Some(marker_vid.as_str()));

    // A plain HEAD behaves the same way.
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(Method::HEAD, Some("dmb"), Some("k"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    assert_eq!(header(&hdrs, "x-amz-delete-marker"), Some("true"));

    // GET/HEAD naming the delete marker's OWN version id is 405 MethodNotAllowed, not 404.
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("dmb"),
                Some("k"),
                &[("versionId", marker_vid.as_str())],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(header(&hdrs, "x-amz-delete-marker"), Some("true"));

    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::HEAD,
                Some("dmb"),
                Some("k"),
                &[("versionId", marker_vid.as_str())],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::METHOD_NOT_ALLOWED);

    // The original version is still retrievable by its own version id (not destroyed).
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("dmb"),
                None,
                &[("versions", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let xml = String::from_utf8(body).unwrap();
    assert_eq!(xml.matches("<Version>").count(), 1, "v1 retained: {xml}");
    assert_eq!(
        xml.matches("<DeleteMarker>").count(),
        1,
        "delete marker listed: {xml}"
    );
}

#[tokio::test]
async fn suspended_delete_inserts_null_marker_no_data_loss() {
    let h = harness().await;
    versioned_bucket(&h, "susb").await;

    // Write an identified version while Enabled.
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("susb"),
                Some("k"),
                &[],
                &[],
                b"keep-me".to_vec(),
            ),
        )
        .await,
    )
    .await;
    // Capture the surviving identified version id from the versions listing.
    let (_, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("susb"),
                None,
                &[("versions", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    let xml = String::from_utf8(body).unwrap();
    let kept_vid = between(&xml, "<VersionId>", "</VersionId>");

    // Suspend versioning.
    let vcfg =
        b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>".to_vec();
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("susb"),
                None,
                &[("versioning", "")],
                &[],
                vcfg,
            ),
        )
        .await,
    )
    .await;

    // A plain DELETE in a Suspended bucket inserts a NULL-version delete marker rather than
    // permanently removing data; the response signals a delete marker.
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(Method::DELETE, Some("susb"), Some("k"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    assert_eq!(header(&hdrs, "x-amz-delete-marker"), Some("true"));

    // The current key now reads as deleted (a delete marker hides it).
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("susb"), Some("k"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // But the earlier identified version is NOT lost: it is still retrievable by its version id.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("susb"),
                Some("k"),
                &[("versionId", kept_vid.as_str())],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "suspended delete must not destroy data");
    assert_eq!(body, b"keep-me");
}

#[tokio::test]
async fn put_object_inline_tagging_header_is_persisted() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("tagb"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;

    // PUT with an inline x-amz-tagging header (form-encoded tag set).
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("tagb"),
                Some("k"),
                &[],
                &[("x-amz-tagging", "team=storage&env=prod")],
                b"body".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // GET ?tagging returns the persisted tags.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("tagb"),
                Some("k"),
                &[("tagging", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let xml = String::from_utf8(body).unwrap();
    assert!(
        xml.contains("team") && xml.contains("storage"),
        "tags: {xml}"
    );
    assert!(xml.contains("env") && xml.contains("prod"), "tags: {xml}");
}

/// An authorization engine that denies DELETE of one specific object key and allows everything
/// else, used to exercise per-key authorization fidelity in bulk delete. (Reads of the key stay
/// allowed so the test can verify the key survived.)
#[derive(Debug)]
struct DenyKey(&'static str);

impl cairn_types::traits::AuthorizationEngine for DenyKey {
    fn evaluate(&self, input: &cairn_types::authz::AuthzInput) -> cairn_types::authz::Decision {
        use cairn_types::authz::{Action, Decision, DenyReason, Resource};
        let is_delete = matches!(
            input.action,
            Action::DeleteObject | Action::DeleteObjectVersion
        );
        if is_delete
            && let Resource::Object { key, .. } = &input.resource
            && key.as_str() == self.0
        {
            return Decision::Deny(DenyReason::DefaultDeny);
        }
        Decision::Allow
    }
}

#[tokio::test]
async fn bulk_delete_mixed_results_have_per_key_codes() {
    // Deny "denied.txt"; everything else is allowed.
    let h = harness_with_authz(Arc::new(DenyKey("denied.txt"))).await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("mxb"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    for k in ["allowed.txt", "denied.txt"] {
        drain(
            send(
                &h.svc,
                req(Method::PUT, Some("mxb"), Some(k), &[], &[], b"x".to_vec()),
            )
            .await,
        )
        .await;
    }

    let del = "<Delete>\
        <Object><Key>allowed.txt</Key></Object>\
        <Object><Key>denied.txt</Key></Object>\
        <Object><Key>missing.txt</Key></Object>\
        </Delete>";
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("mxb"),
                None,
                &[("delete", "")],
                &[],
                del.as_bytes().to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let xml = String::from_utf8(body).unwrap();

    // The denied key reports AccessDenied, NOT InternalError.
    assert!(
        xml.contains("<Key>denied.txt</Key>") && xml.contains("<Code>AccessDenied</Code>"),
        "denied key must surface its true code: {xml}"
    );
    assert!(
        !xml.contains("InternalError"),
        "no failure should collapse to InternalError: {xml}"
    );
    // The allowed key is deleted.
    assert!(xml.contains("<Deleted>") && xml.contains("allowed.txt"));

    // allowed.txt is gone; denied.txt remains (its delete was rejected).
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("mxb"),
                Some("allowed.txt"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("mxb"),
                Some("denied.txt"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "denied key must NOT be deleted");
}

#[tokio::test]
async fn cors_preflight_match_and_no_match() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("corsb"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;

    // Configure a CORS rule allowing https://app.example for GET/PUT with any header.
    let cors = b"<CORSConfiguration><CORSRule>\
        <AllowedOrigin>https://app.example</AllowedOrigin>\
        <AllowedMethod>GET</AllowedMethod>\
        <AllowedMethod>PUT</AllowedMethod>\
        <AllowedHeader>*</AllowedHeader>\
        <ExposeHeader>ETag</ExposeHeader>\
        <MaxAgeSeconds>3000</MaxAgeSeconds>\
        </CORSRule></CORSConfiguration>"
        .to_vec();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("corsb"), None, &[("cors", "")], &[], cors),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    // A matching preflight returns 200 with the Access-Control-Allow-* headers and Vary: Origin.
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::OPTIONS,
                Some("corsb"),
                None,
                &[],
                &[
                    ("origin", "https://app.example"),
                    ("access-control-request-method", "PUT"),
                    (
                        "access-control-request-headers",
                        "x-amz-meta-foo, content-type",
                    ),
                ],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs, "access-control-allow-origin"),
        Some("https://app.example")
    );
    let methods = header(&hdrs, "access-control-allow-methods").unwrap();
    assert!(methods.contains("PUT"), "methods echoed: {methods}");
    assert_eq!(
        header(&hdrs, "access-control-allow-headers"),
        Some("x-amz-meta-foo, content-type")
    );
    assert_eq!(header(&hdrs, "access-control-max-age"), Some("3000"));
    assert_eq!(header(&hdrs, "vary"), Some("Origin"));

    // A preflight from a disallowed origin is rejected with 403.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::OPTIONS,
                Some("corsb"),
                None,
                &[],
                &[
                    ("origin", "https://evil.example"),
                    ("access-control-request-method", "PUT"),
                ],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // A preflight for a disallowed METHOD is also rejected.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::OPTIONS,
                Some("corsb"),
                None,
                &[],
                &[
                    ("origin", "https://app.example"),
                    ("access-control-request-method", "DELETE"),
                ],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
}

/// Create a bucket and switch it out of `BucketOwnerEnforced` so ACLs are in force.
async fn acl_enabled_bucket(h: &Harness, bucket: &str) {
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some(bucket), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some(bucket),
                None,
                &[("ownershipControls", "")],
                &[],
                b"<OwnershipControls><Rule><ObjectOwnership>ObjectWriter</ObjectOwnership></Rule></OwnershipControls>".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "ownership controls set");
}

/// Regression: authorize()'s object-metadata fast path (crates/cairn-protocol/src/service.rs,
/// `needs_object_meta`) must still load the object ACL — and let it actually decide the request —
/// for an ACL-enabled bucket evaluated by the REAL policy engine. Every other ACL test in this file
/// runs under the default `AllowAll` double, so none of them exercise a real Allow/Deny decision
/// driven by an ACL grant; this is that missing case.
#[tokio::test]
async fn acl_grant_is_enforced_by_the_real_policy_engine_under_the_fastpath_guard() {
    let h = harness_with_authz(Arc::new(cairn_authz::PolicyEngine)).await;
    let stranger = member("stranger");

    acl_enabled_bucket(&h, "aclfp").await;
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("aclfp"),
                Some("k"),
                &[],
                &[],
                b"secret".to_vec(),
            ),
        )
        .await,
    )
    .await;

    // No ACL grant beyond the owner yet: a non-owner member is denied.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::GET,
                Some("aclfp"),
                Some("k"),
                &[],
                &[],
                vec![],
                stranger.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::FORBIDDEN,
        "no ACL grant yet: a non-owner must be denied"
    );

    // The owner grants public-read (AllUsers READ) via a canned ACL.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("aclfp"),
                Some("k"),
                &[("acl", "")],
                &[("x-amz-acl", "public-read")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "owner sets a public-read canned ACL");

    // The SAME non-owner request now succeeds — proving the object ACL genuinely flows from
    // authorize() into a real Allow decision, not merely that the ACL document round-trips.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::GET,
                Some("aclfp"),
                Some("k"),
                &[],
                &[],
                vec![],
                stranger.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::OK,
        "the AllUsers READ grant must let a non-owner through"
    );
    assert_eq!(body, b"secret");

    // Revert to a private ACL (owner-only) and confirm enforcement flips back — the grant is truly
    // load-bearing, not a one-way fallback.
    let private_acl = b"<AccessControlPolicy>\
        <Owner><ID>admin</ID></Owner>\
        <AccessControlList>\
            <Grant><Grantee xsi:type=\"CanonicalUser\"><ID>admin</ID></Grantee><Permission>FULL_CONTROL</Permission></Grant>\
        </AccessControlList>\
        </AccessControlPolicy>"
        .to_vec();
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("aclfp"),
                Some("k"),
                &[("acl", "")],
                &[],
                private_acl,
            ),
        )
        .await,
    )
    .await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::GET,
                Some("aclfp"),
                Some("k"),
                &[],
                &[],
                vec![],
                stranger,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::FORBIDDEN,
        "revoking the grant must deny the non-owner again"
    );
}

#[tokio::test]
async fn upload_part_copy_roundtrip() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("upcb"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;

    // A source object large enough that a copied range plus a tail still satisfy the 5 MiB part
    // floor. The first 5 MiB will be copied into part 1.
    let mut source = vec![b'a'; 5 * 1024 * 1024];
    source.extend_from_slice(&vec![b'b'; 1024]);
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("upcb"),
                Some("source.bin"),
                &[],
                &[],
                source.clone(),
            ),
        )
        .await,
    )
    .await;

    // Initiate a multipart upload for the destination.
    let (_, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("upcb"),
                Some("dest.bin"),
                &[("uploads", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    let upload_id = between(
        &String::from_utf8(body).unwrap(),
        "<UploadId>",
        "</UploadId>",
    );

    // Part 1: UploadPartCopy of the first 5 MiB of the source object (bytes 0..5MiB-1).
    let copy_range = format!("bytes=0-{}", 5 * 1024 * 1024 - 1);
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("upcb"),
                Some("dest.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[
                    ("x-amz-copy-source", "/upcb/source.bin"),
                    ("x-amz-copy-source-range", copy_range.as_str()),
                ],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "UploadPartCopy returns 200");
    let xml = String::from_utf8(body).unwrap();
    assert!(
        xml.contains("<CopyPartResult"),
        "CopyPartResult body: {xml}"
    );
    let etag1 = between(&xml, "<ETag>", "</ETag>");

    // Part 2: a small regular body part (the tail).
    let part2 = b"the-copied-tail".to_vec();
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("upcb"),
                Some("dest.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "2")],
                &[],
                part2.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let etag2 = header(&hdrs, "etag").unwrap().to_owned();

    // Complete: part 1's ETag came back quoted in the XML; part 2's came back quoted in a header.
    let complete = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag1}</ETag></Part>\
         <Part><PartNumber>2</PartNumber><ETag>{etag2}</ETag></Part></CompleteMultipartUpload>"
    );
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("upcb"),
                Some("dest.bin"),
                &[("uploadId", upload_id.as_str())],
                &[],
                complete.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "complete multipart");

    // Verify the assembled object is the copied range followed by the body tail.
    let (st, _, got) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("upcb"),
                Some("dest.bin"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let mut expected = vec![b'a'; 5 * 1024 * 1024];
    expected.extend_from_slice(&part2);
    assert_eq!(got.len(), expected.len());
    assert_eq!(got, expected, "UploadPartCopy bytes round-trip");
}

#[tokio::test]
async fn upload_part_copy_whole_object_no_range() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("upcw"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let part1 = vec![b'z'; 5 * 1024 * 1024];
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("upcw"),
                Some("whole.bin"),
                &[],
                &[],
                part1.clone(),
            ),
        )
        .await,
    )
    .await;
    let (_, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("upcw"),
                Some("out.bin"),
                &[("uploads", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    let upload_id = between(
        &String::from_utf8(body).unwrap(),
        "<UploadId>",
        "</UploadId>",
    );
    // No x-amz-copy-source-range: the whole source object is copied into the part.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("upcw"),
                Some("out.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[("x-amz-copy-source", "/upcw/whole.bin")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let etag1 = between(&String::from_utf8(body).unwrap(), "<ETag>", "</ETag>");
    let complete = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag1}</ETag></Part></CompleteMultipartUpload>"
    );
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("upcw"),
                Some("out.bin"),
                &[("uploadId", upload_id.as_str())],
                &[],
                complete.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, got) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("upcw"), Some("out.bin"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(got, part1);
}

#[tokio::test]
async fn get_object_attributes_returns_size_and_etag() {
    let h = harness().await;
    let etag = put_simple(&h, "attrb", "obj").await;
    let etag_bare = etag.trim_matches('"').to_owned();

    let (st, hdrs, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("attrb"),
                Some("obj"),
                &[("attributes", "")],
                &[("x-amz-object-attributes", "ETag,ObjectSize,StorageClass")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let xml = String::from_utf8(body).unwrap();
    assert!(
        xml.contains("<GetObjectAttributesResponse"),
        "attributes body: {xml}"
    );
    // "conditional" is 11 bytes.
    assert!(xml.contains("<ObjectSize>11</ObjectSize>"), "{xml}");
    // The ETag is rendered UNQUOTED in GetObjectAttributes.
    assert!(
        xml.contains(&format!("<ETag>{etag_bare}</ETag>")),
        "etag {etag_bare} in {xml}"
    );
    assert!(xml.contains("<StorageClass>STANDARD</StorageClass>"));
    assert!(header(&hdrs, "last-modified").is_some());
}

#[tokio::test]
async fn get_object_attributes_requires_attribute_selection() {
    let h = harness().await;
    put_simple(&h, "attrmissing", "obj").await;
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("attrmissing"),
                Some("obj"),
                &[("attributes", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert!(String::from_utf8_lossy(&body).contains("InvalidArgument"));
}

#[tokio::test]
async fn put_object_acl_canned_and_body_roundtrip() {
    let h = harness().await;
    acl_enabled_bucket(&h, "oaclb").await;
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("oaclb"),
                Some("k"),
                &[],
                &[],
                b"the-body".to_vec(),
            ),
        )
        .await,
    )
    .await;

    // PUT ?acl with a canned header must NOT overwrite the body and must persist the ACL.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("oaclb"),
                Some("k"),
                &[("acl", "")],
                &[("x-amz-acl", "public-read")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "canned put_object_acl");

    // The object body is unchanged.
    let (_, _, body) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("oaclb"), Some("k"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(body, b"the-body");

    // GET ?acl reflects the canned public-read grant (AllUsers READ).
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("oaclb"),
                Some("k"),
                &[("acl", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let xml = String::from_utf8(body).unwrap();
    assert!(
        xml.contains("AllUsers"),
        "public-read AllUsers grant: {xml}"
    );
    assert!(xml.contains("<Permission>READ</Permission>"), "{xml}");

    // Now PUT ?acl with an AccessControlPolicy BODY (private — only the owner has FULL_CONTROL).
    let acl_body = b"<AccessControlPolicy>\
        <Owner><ID>admin</ID></Owner>\
        <AccessControlList>\
            <Grant><Grantee xsi:type=\"CanonicalUser\"><ID>admin</ID></Grantee><Permission>FULL_CONTROL</Permission></Grant>\
        </AccessControlList>\
        </AccessControlPolicy>"
        .to_vec();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("oaclb"),
                Some("k"),
                &[("acl", "")],
                &[],
                acl_body,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "body put_object_acl");

    // GET ?acl now reflects the private ACL — no AllUsers grant remains.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("oaclb"),
                Some("k"),
                &[("acl", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let xml = String::from_utf8(body).unwrap();
    assert!(
        !xml.contains("AllUsers"),
        "private ACL has no AllUsers: {xml}"
    );
    assert!(
        xml.contains("<Permission>FULL_CONTROL</Permission>"),
        "{xml}"
    );
}

#[tokio::test]
async fn put_object_acl_rejected_under_enforced_ownership() {
    let h = harness().await;
    // A default bucket is BucketOwnerEnforced: ACLs are not supported.
    let _ = put_simple(&h, "enfb", "k").await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("enfb"),
                Some("k"),
                &[("acl", "")],
                &[("x-amz-acl", "public-read")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "ACLs disabled under BucketOwnerEnforced (AccessControlListNotSupported)"
    );
}

#[tokio::test]
async fn put_bucket_acl_accepts_body_document() {
    let h = harness().await;
    acl_enabled_bucket(&h, "baclb").await;
    let acl_body = b"<AccessControlPolicy>\
        <Owner><ID>admin</ID></Owner>\
        <AccessControlList>\
            <Grant><Grantee xsi:type=\"CanonicalUser\"><ID>admin</ID></Grantee><Permission>FULL_CONTROL</Permission></Grant>\
            <Grant><Grantee xsi:type=\"Group\"><URI>http://acs.amazonaws.com/groups/global/AllUsers</URI></Grantee><Permission>READ</Permission></Grant>\
        </AccessControlList>\
        </AccessControlPolicy>"
        .to_vec();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("baclb"),
                None,
                &[("acl", "")],
                &[],
                acl_body,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "PUT bucket?acl with a body document");

    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("baclb"),
                None,
                &[("acl", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let xml = String::from_utf8(body).unwrap();
    assert!(xml.contains("AllUsers"), "bucket ACL body persisted: {xml}");
    assert!(xml.contains("<Permission>READ</Permission>"));
}

/// SSE-S3 end to end against the real backends: a PUT carrying
/// `x-amz-server-side-encryption: AES256` stores the object encrypted, echoes the SSE header on the
/// PUT/GET/HEAD responses, returns byte-identical content on GET (including a ranged read), and the
/// ETag equals the plaintext MD5 — proving encryption is transparent to the entity tag (ARCH 27).
#[tokio::test]
async fn sse_s3_put_get_roundtrip_and_etag() {
    let h = harness().await;

    // Create the bucket.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("enc"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // A multi-block payload so the ranged read crosses encrypted block boundaries.
    let payload: Vec<u8> = (0..40_000u32).map(|i| (i % 256) as u8).collect();
    let want_etag = format!("\"{}\"", md5_hex(&payload));

    // PUT with the SSE-S3 header.
    let put = req(
        Method::PUT,
        Some("enc"),
        Some("secret.bin"),
        &[],
        &[
            ("content-type", "application/octet-stream"),
            ("x-amz-server-side-encryption", "AES256"),
        ],
        payload.clone(),
    );
    let (st, hdrs, _) = drain(send(&h.svc, put).await).await;
    assert_eq!(st, StatusCode::OK);
    // The ETag is the plaintext MD5 (byte-identical to the unencrypted case).
    assert_eq!(header(&hdrs, "etag"), Some(want_etag.as_str()));
    // The SSE algorithm is echoed on the PUT response.
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        Some("AES256")
    );

    // GET returns the identical bytes plus the SSE response header.
    let (st, hdrs, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("enc"),
                Some("secret.bin"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body, payload);
    assert_eq!(header(&hdrs, "etag"), Some(want_etag.as_str()));
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        Some("AES256")
    );

    // HEAD also echoes the SSE header and carries no body.
    let (st, hdrs, body) = drain(
        send(
            &h.svc,
            req(
                Method::HEAD,
                Some("enc"),
                Some("secret.bin"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(body.is_empty());
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        Some("AES256")
    );

    // A ranged GET decrypts only the overlapping blocks and returns the matching slice.
    let (st, hdrs, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("enc"),
                Some("secret.bin"),
                &[],
                &[("range", "bytes=10000-19999")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::PARTIAL_CONTENT);
    assert_eq!(body, &payload[10000..20000]);
    assert_eq!(
        header(&hdrs, "content-range"),
        Some("bytes 10000-19999/40000")
    );
}

/// An object PUT without the SSE header is stored unencrypted and never echoes the SSE response
/// header on GET, confirming the feature is opt-in.
#[tokio::test]
async fn put_without_sse_header_is_plaintext_and_no_header() {
    let h = harness().await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("pln"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("pln"),
                Some("a.txt"),
                &[],
                &[("content-type", "text/plain")],
                b"hello world".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(header(&hdrs, "x-amz-server-side-encryption").is_none());

    let (st, hdrs, body) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("pln"), Some("a.txt"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body, b"hello world");
    assert!(header(&hdrs, "x-amz-server-side-encryption").is_none());
}

/// An unrecognized server-side-encryption algorithm (neither `AES256` nor `aws:kms`) is rejected
/// rather than silently stored unencrypted.
#[tokio::test]
async fn put_with_unsupported_sse_mode_is_rejected() {
    let h = harness().await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("kms"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("kms"),
                Some("a.txt"),
                &[],
                &[("x-amz-server-side-encryption", "rot13")],
                b"data".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
}

/// SSE-KMS (ARCH 27, Increment 2): a PUT with `x-amz-server-side-encryption: aws:kms` +
/// `...-aws-kms-key-id` + `...-bucket-key-enabled` stores a `Kms`-mode descriptor, echoes `aws:kms`
/// + the key id + BucketKeyEnabled on PUT/GET/HEAD, and round-trips the bytes byte-identically.
#[tokio::test]
async fn sse_kms_put_get_head_advertises_algorithm_key_id_and_bucket_key() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("kmsb"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;

    let payload = b"kms-encrypted payload".to_vec();
    let put = req(
        Method::PUT,
        Some("kmsb"),
        Some("k.bin"),
        &[],
        &[
            ("x-amz-server-side-encryption", "aws:kms"),
            ("x-amz-server-side-encryption-aws-kms-key-id", "alias/app"),
            ("x-amz-server-side-encryption-bucket-key-enabled", "true"),
        ],
        payload.clone(),
    );
    let (st, hdrs, _) = drain(send(&h.svc, put).await).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        Some("aws:kms")
    );
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption-aws-kms-key-id"),
        Some("alias/app")
    );
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption-bucket-key-enabled"),
        Some("true")
    );

    // Stored with a `kms`-mode descriptor.
    let desc = stored_descriptor(&h, "kmsb", "k.bin").await.unwrap();
    assert_eq!(descriptor_mode(&desc).as_deref(), Some("kms"));

    // GET round-trips the bytes and re-advertises everything.
    let (st, hdrs, body) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("kmsb"), Some("k.bin"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body, payload, "aws:kms encryption is transparent on read");
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        Some("aws:kms")
    );
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption-aws-kms-key-id"),
        Some("alias/app")
    );
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption-bucket-key-enabled"),
        Some("true"),
        "BucketKeyEnabled must round-trip on GET"
    );

    // HEAD echoes the same SSE surface.
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(Method::HEAD, Some("kmsb"), Some("k.bin"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        Some("aws:kms")
    );
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption-aws-kms-key-id"),
        Some("alias/app")
    );
}

/// A KMS key-id header WITHOUT `x-amz-server-side-encryption: aws:kms` is a malformed request
/// (`InvalidArgument`), not a silent plaintext write.
#[tokio::test]
async fn sse_kms_key_id_without_algorithm_is_invalid_argument() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("kmsb2"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("kmsb2"),
                Some("k.bin"),
                &[],
                &[("x-amz-server-side-encryption-aws-kms-key-id", "alias/app")],
                b"data".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert!(
        String::from_utf8_lossy(&body).contains("InvalidArgument"),
        "expected InvalidArgument, got {}",
        String::from_utf8_lossy(&body)
    );
    // Nothing was stored.
    assert!(
        h.meta
            .current_version(
                &BucketName::parse("kmsb2").unwrap(),
                &ObjectKey::parse("k.bin").unwrap(),
            )
            .await
            .unwrap()
            .is_none(),
        "a rejected KMS request must not store an object"
    );
}

/// With a `CAIRN_KMS_KEY_IDS` allow-list configured, an `aws:kms` PUT naming a key id NOT on the list
/// is rejected (fail-closed) and stores nothing; a key id ON the list is accepted.
#[tokio::test]
async fn sse_kms_key_id_allow_list_is_enforced() {
    let dir = tempfile::tempdir().unwrap();
    let meta: Arc<dyn MetadataStore> = Arc::new(cairn_meta::open_in_memory().unwrap());
    let blob: Arc<dyn BlobStore> = Arc::new(
        cairn_blob::LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
            .await
            .unwrap(),
    );
    let clock = Arc::new(cairn_types::testing::TestClock::default());
    let crypto: Arc<dyn cairn_types::traits::Crypto> =
        Arc::new(cairn_crypto::SystemCrypto::new([7u8; 32].into()));
    let runtime = storage_runtime(meta.clone(), blob.clone(), None).await;
    let svc = S3Service::new(
        meta.clone(),
        blob,
        Arc::new(cairn_types::testing::AllowAll),
        clock,
        crypto.clone(),
        "us-east-1".to_owned(),
        5 * 1024 * 1024 * 1024,
    )
    .with_storage_runtime(runtime.clone())
    .with_key_provider(Arc::new(cairn_protocol::LocalRingProvider::new(
        crypto,
        Some(vec!["alias/allowed".to_owned()]),
    )));

    drain(
        send(
            &svc,
            req(Method::PUT, Some("albkt"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;

    // A key id NOT on the allow-list is rejected, and nothing is stored.
    let (st, _, _) = drain(
        send(
            &svc,
            req(
                Method::PUT,
                Some("albkt"),
                Some("denied.bin"),
                &[],
                &[
                    ("x-amz-server-side-encryption", "aws:kms"),
                    ("x-amz-server-side-encryption-aws-kms-key-id", "alias/nope"),
                ],
                b"data".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert!(
        meta.current_version(
            &BucketName::parse("albkt").unwrap(),
            &ObjectKey::parse("denied.bin").unwrap(),
        )
        .await
        .unwrap()
        .is_none(),
        "a KMS write with a disallowed key id must store nothing"
    );

    // A key id ON the allow-list is accepted.
    let (st, hdrs, _) = drain(
        send(
            &svc,
            req(
                Method::PUT,
                Some("albkt"),
                Some("ok.bin"),
                &[],
                &[
                    ("x-amz-server-side-encryption", "aws:kms"),
                    (
                        "x-amz-server-side-encryption-aws-kms-key-id",
                        "alias/allowed",
                    ),
                ],
                b"data".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        Some("aws:kms")
    );
}

/// A tampered `Kms` descriptor fails closed on GET (crypto rejects the corrupted DEK envelope): the
/// response is an error and never leaks the plaintext or zeros.
#[tokio::test]
async fn sse_kms_tampered_descriptor_fails_closed() {
    use base64::Engine;
    use cairn_types::meta::{Mutation, Precondition};

    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("tkms"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;

    const TOKEN: &[u8] = b"ZZKMSPLAINTEXTTOKENZZ";
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("tkms"),
                Some("obj.bin"),
                &[],
                &[
                    ("x-amz-server-side-encryption", "aws:kms"),
                    ("x-amz-server-side-encryption-aws-kms-key-id", "alias/app"),
                ],
                TOKEN.to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Corrupt the wrapped DEK in the stored `Kms` descriptor and rewrite the version row.
    let bucket = BucketName::parse("tkms").unwrap();
    let key = ObjectKey::parse("obj.bin").unwrap();
    let mut row = h
        .meta
        .current_version(&bucket, &key)
        .await
        .unwrap()
        .unwrap();
    let mut desc: serde_json::Value =
        serde_json::from_str(row.sse_descriptor.as_ref().unwrap()).unwrap();
    let wrapped = desc["wrapped_dek_b64"].as_str().unwrap();
    let mut raw = base64::engine::general_purpose::STANDARD
        .decode(wrapped.as_bytes())
        .unwrap();
    raw[0] ^= 0xff; // flip a byte so the GCM tag no longer verifies
    desc["wrapped_dek_b64"] =
        serde_json::json!(base64::engine::general_purpose::STANDARD.encode(&raw));
    // Confirm we kept the `kms` mode (still a Kms descriptor, just tampered).
    assert_eq!(desc["mode"], serde_json::json!("kms"));
    row.sse_descriptor = Some(desc.to_string());
    let generation = StorageToken::generate();
    h.meta
        .submit(Mutation::BeginStorageGeneration {
            generation: generation.clone(),
        })
        .await
        .unwrap();
    row.id = StorageToken::generate().as_str().to_owned();
    let planned = h
        .blob
        .plan_write(
            bucket.clone(),
            generation,
            StorageWriteTarget::Object {
                key: key.clone(),
                version_id: row.version_id.clone(),
                row_id: row.id.clone(),
            },
        )
        .unwrap();
    let plan = planned.plan().clone();
    let cairn_types::MutationOutcome::StorageAdmission(receipt) = h
        .meta
        .submit(Mutation::Storage {
            bucket: bucket.clone(),
            operation: StorageMutation::Reserve {
                plan: Box::new(plan.clone()),
                now: cairn_types::Timestamp(1),
            },
        })
        .await
        .unwrap()
    else {
        panic!("object admission expected")
    };
    let (_, lease) =
        StorageIoWatch::new(plan.attempt.clone(), plan.generation.clone(), Arc::new(()));
    let permit = planned.admit(receipt, lease).unwrap();
    let path = plan.final_path().unwrap().clone();
    let source = h
        ._dir
        .path()
        .join(row.storage_path.as_ref().unwrap().as_str());
    let destination = h._dir.path().join(path.as_str());
    let temporary = h._dir.path().join(
        plan.paths
            .iter()
            .find(|path| path.role == cairn_types::storage::StoragePathRole::Temporary)
            .unwrap()
            .path
            .as_str(),
    );
    std::fs::copy(&source, &temporary).unwrap();
    std::fs::File::open(&temporary).unwrap().sync_all().unwrap();
    std::fs::rename(temporary, &destination).unwrap();
    std::fs::File::open(destination.parent().unwrap())
        .unwrap()
        .sync_all()
        .unwrap();
    assert_eq!(
        std::fs::read(source).unwrap(),
        std::fs::read(&destination).unwrap()
    );
    row.storage_path = Some(path);
    h.meta
        .submit(Mutation::PublishStorageWrite {
            plan: Box::new(plan),
            operation: Box::new(Mutation::PutObjectVersion {
                row: Box::new(row),
                precondition: Precondition::default(),
                initial_state: cairn_types::InitialObjectState::default(),
                replication: Vec::new(),
            }),
            index_spool: cairn_types::blob::IndexSpoolState::Materialized,
            activity: None,
            webhooks: Vec::new(),
        })
        .await
        .unwrap();
    drop(permit);

    let (st, _, body) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("tkms"), Some("obj.bin"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_ne!(
        st,
        StatusCode::OK,
        "a tampered KMS descriptor must fail the GET"
    );
    assert!(
        !body.windows(TOKEN.len()).any(|w| w == TOKEN),
        "a fail-closed GET must never leak plaintext, got {body:?}"
    );
}

/// `?encryption` subresource round-trip (ARCH 27): PutBucketEncryption(aws:kms, key id) →
/// GetBucketEncryption returns it → a header-less PUT into that bucket is encrypted + advertised as
/// `aws:kms` with the default key id → DeleteBucketEncryption → GetBucketEncryption is 404 and the
/// bucket SURVIVES (the routing fall-through guard keeps `DELETE ?encryption` off the bucket-delete).
/// SEC-01: overlapping bucket subresources authorize the action the dispatcher actually executes.
/// A principal holding only a sibling bucket-config grant must not read, replace or clear default
/// encryption by appending `?encryption` to `?acl` or `?policy`.
#[tokio::test]
async fn overlapping_bucket_selectors_cannot_bypass_encryption_authorization() {
    let h = harness_with_authz(Arc::new(cairn_authz::PolicyEngine)).await;
    let create = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("sec-enc"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(create.0, StatusCode::OK);

    let acl_only = member_with_policy(
        "acl-only",
        r#"{"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":["s3:PutBucketAcl","s3:GetBucketAcl"],"Resource":"arn:aws:s3:::sec-enc"}
        ]}"#,
    );
    let encryption_xml =
        cairn_xml::server_side_encryption_configuration("AES256", None, false).into_bytes();

    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("sec-enc"),
                None,
                &[("acl", ""), ("encryption", "")],
                &[],
                encryption_xml.clone(),
                acl_only.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::GET,
                Some("sec-enc"),
                None,
                &[("acl", ""), ("encryption", "")],
                &[],
                vec![],
                acl_only,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Establish a real default as admin, then prove a policy-only member cannot clear it via
    // DELETE ?policy&encryption.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("sec-enc"),
                None,
                &[("encryption", "")],
                &[],
                encryption_xml,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let policy_only = member_with_policy(
        "policy-only",
        r#"{"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":["s3:PutBucketPolicy","s3:DeleteBucketPolicy"],"Resource":"arn:aws:s3:::sec-enc"}
        ]}"#,
    );
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::DELETE,
                Some("sec-enc"),
                None,
                &[("policy", ""), ("encryption", "")],
                &[],
                vec![],
                policy_only,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("sec-enc"),
                None,
                &[("encryption", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(String::from_utf8_lossy(&body).contains("<SSEAlgorithm>AES256</SSEAlgorithm>"));
}

#[tokio::test]
async fn bucket_encryption_subresource_round_trip_and_bucket_survives_delete() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("benc"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;

    // PUT ?encryption with an aws:kms default + key id.
    let put_xml =
        cairn_xml::server_side_encryption_configuration("aws:kms", Some("alias/def"), false);
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("benc"),
                None,
                &[("encryption", "")],
                &[],
                put_xml.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // GET ?encryption returns the stored configuration.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("benc"),
                None,
                &[("encryption", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let xml = String::from_utf8_lossy(&body);
    assert!(
        xml.contains("<SSEAlgorithm>aws:kms</SSEAlgorithm>"),
        "{xml}"
    );
    assert!(
        xml.contains("<KMSMasterKeyID>alias/def</KMSMasterKeyID>"),
        "{xml}"
    );

    // A header-less PUT into that bucket picks up the KMS default and advertises it + the key id.
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("benc"),
                Some("plain.bin"),
                &[],
                &[],
                b"default-kms bytes".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        Some("aws:kms")
    );
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption-aws-kms-key-id"),
        Some("alias/def"),
        "a bucket KMS default must supply the default key id"
    );

    // DELETE ?encryption clears the configuration.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("benc"),
                None,
                &[("encryption", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    // GetBucketEncryption is now a 404.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("benc"),
                None,
                &[("encryption", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // The bucket itself SURVIVED the `DELETE ?encryption` — a HEAD still finds it.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::HEAD, Some("benc"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::OK,
        "the bucket must survive DELETE ?encryption"
    );
}

/// Crypto-review F1 (downgrade): the S3 `?encryption` default-encryption surface shares the same
/// `Encryption` aspect doc as the management-plane mandatory `required` flag, so a `PutBucketEncryption`
/// or `DELETE ?encryption` from the data plane must NOT be able to silently clear that mandatory
/// control. This sets `required:true`, exercises both S3 verbs, and asserts a plaintext client PUT
/// stays refused throughout. Pre-fix, either verb overwrote/wiped the doc and a plaintext PUT then
/// succeeded — a security-control removal from the data plane.
/// SECURITY regression (Phase-2 crypto audit): a bucket marked mandatory-SSE (`required:true`, no
/// default algorithm) must refuse a header-less object on EVERY create path — not only a plain PUT.
/// Before the fix, a header-less multipart upload and a header-less CopyObject silently stored
/// PLAINTEXT in the bucket the operator mandated must be encrypted, defeating the control (each
/// returned 200 and the object landed unencrypted). This test fails without the enforce_mandatory_sse
/// calls in complete_multipart / copy_object.
#[tokio::test]
async fn mandatory_sse_is_enforced_on_multipart_complete_and_copy() {
    use cairn_types::bucket::{ConfigAspect, ConfigDoc};
    use cairn_types::meta::Mutation;
    let h = harness().await;
    for b in ["reqb", "srcb"] {
        drain(send(&h.svc, req(Method::PUT, Some(b), None, &[], &[], vec![])).await).await;
    }
    h.meta
        .submit(Mutation::SetBucketConfig {
            bucket: BucketName::parse("reqb").unwrap(),
            aspect: ConfigAspect::Encryption,
            doc: Some(ConfigDoc(r#"{"required":true}"#.to_owned())),
        })
        .await
        .unwrap();
    // A readable source object in the non-required bucket.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("srcb"),
                Some("src"),
                &[],
                &[],
                b"source".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // --- header-less MULTIPART complete into the required bucket must be REFUSED ---
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("reqb"),
                Some("mpk"),
                &[("uploads", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let uid = between(
        &String::from_utf8(body).unwrap(),
        "<UploadId>",
        "</UploadId>",
    );
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("reqb"),
                Some("mpk"),
                &[("uploadId", uid.as_str()), ("partNumber", "1")],
                &[],
                b"part".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let petag = header(&hdrs, "etag").unwrap().to_owned();
    let cbody = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{petag}</ETag></Part></CompleteMultipartUpload>"
    );
    let (st, _, xml) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("reqb"),
                Some("mpk"),
                &[("uploadId", uid.as_str())],
                &[],
                cbody.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    let xml = String::from_utf8(xml).unwrap();
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "mandatory-SSE bucket must refuse a header-less multipart complete; got {st}: {xml}"
    );
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("reqb"), Some("mpk"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_ne!(
        st,
        StatusCode::OK,
        "no plaintext multipart object may exist in the mandatory-SSE bucket"
    );

    // --- header-less COPY into the required bucket must be REFUSED ---
    let (st, _, xml) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("reqb"),
                Some("cpk"),
                &[],
                &[("x-amz-copy-source", "/srcb/src")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    let xml = String::from_utf8(xml).unwrap();
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "mandatory-SSE bucket must refuse a header-less copy; got {st}: {xml}"
    );
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("reqb"), Some("cpk"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_ne!(
        st,
        StatusCode::OK,
        "no plaintext copied object may exist in the mandatory-SSE bucket"
    );

    // --- POSITIVE: WITH an SSE header, multipart complete succeeds (compliant writes still work) ---
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("reqb"),
                Some("ok"),
                &[("uploads", "")],
                &[("x-amz-server-side-encryption", "AES256")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let uid2 = between(
        &String::from_utf8(body).unwrap(),
        "<UploadId>",
        "</UploadId>",
    );
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("reqb"),
                Some("ok"),
                &[("uploadId", uid2.as_str()), ("partNumber", "1")],
                &[],
                b"part".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let petag2 = header(&hdrs, "etag").unwrap().to_owned();
    let cbody2 = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{petag2}</ETag></Part></CompleteMultipartUpload>"
    );
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("reqb"),
                Some("ok"),
                &[("uploadId", uid2.as_str())],
                &[],
                cbody2.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::OK,
        "an SSE multipart complete must succeed on a mandatory-SSE bucket"
    );
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        Some("AES256")
    );
}

#[tokio::test]
async fn s3_encryption_surface_preserves_mandatory_required_flag() {
    use cairn_types::bucket::{ConfigAspect, ConfigDoc};
    use cairn_types::meta::Mutation;
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("menc"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    h.meta
        .submit(Mutation::SetBucketConfig {
            bucket: BucketName::parse("menc").unwrap(),
            aspect: ConfigAspect::Encryption,
            doc: Some(ConfigDoc(r#"{"required":true}"#.to_owned())),
        })
        .await
        .unwrap();

    macro_rules! plaintext_put_status {
        () => {{
            let (st, _, _) = drain(
                send(
                    &h.svc,
                    req(
                        Method::PUT,
                        Some("menc"),
                        Some("k"),
                        &[],
                        &[],
                        b"x".to_vec(),
                    ),
                )
                .await,
            )
            .await;
            st
        }};
    }
    macro_rules! s3_encryption {
        ($m:expr, $body:expr) => {{
            let (st, _, _) = drain(
                send(
                    &h.svc,
                    req($m, Some("menc"), None, &[("encryption", "")], &[], $body),
                )
                .await,
            )
            .await;
            st
        }};
    }
    // Baseline: `required` with no default algorithm refuses a plaintext client PUT.
    assert_eq!(plaintext_put_status!(), StatusCode::BAD_REQUEST);

    // DeleteBucketEncryption drops only the (absent) default algorithm and must PRESERVE `required`,
    // so a plaintext PUT stays refused. Pre-fix, DELETE wiped the whole aspect and the next plaintext
    // PUT would have been accepted (200) — the downgrade.
    assert_eq!(
        s3_encryption!(Method::DELETE, vec![]),
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        plaintext_put_status!(),
        StatusCode::BAD_REQUEST,
        "DeleteBucketEncryption must not clear the mandatory `required` flag"
    );

    // PutBucketEncryption(AES256) sets a default, so a header-less PUT is now ENCRYPTED (200), not
    // refused — the default applies, satisfying `required`. That the `required` flag survived the PUT
    // is proven by the NEXT DeleteBucketEncryption still refusing a plaintext PUT: if the PUT had
    // dropped `required`, this delete would preserve nothing and the plaintext PUT would be accepted.
    let put_xml = cairn_xml::server_side_encryption_configuration("AES256", None, false);
    assert_eq!(
        s3_encryption!(Method::PUT, put_xml.into_bytes()),
        StatusCode::OK
    );
    assert_eq!(
        plaintext_put_status!(),
        StatusCode::OK,
        "with a default algorithm a header-less PUT is encrypted, not refused"
    );
    assert_eq!(
        s3_encryption!(Method::DELETE, vec![]),
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        plaintext_put_status!(),
        StatusCode::BAD_REQUEST,
        "PutBucketEncryption must not clear the mandatory `required` flag"
    );
}

/// Bucket default encryption (the `encryption` config aspect): a plain PUT with NO SSE header into
/// a bucket whose default is AES256 stores the object encrypted — the SSE header is echoed on the
/// PUT and GET responses and the bytes round-trip. A sibling bucket without the default stays
/// unencrypted, proving the setting is per-bucket.
#[tokio::test]
async fn bucket_default_encryption_applies_to_plain_puts() {
    use cairn_types::bucket::{ConfigAspect, ConfigDoc};
    use cairn_types::meta::Mutation;

    let h = harness().await;
    for b in ["encdef", "plain"] {
        let (st, _, _) =
            drain(send(&h.svc, req(Method::PUT, Some(b), None, &[], &[], vec![])).await).await;
        assert_eq!(st, StatusCode::OK);
    }

    // Configure the default the way the management API stores it.
    h.meta
        .submit(Mutation::SetBucketConfig {
            bucket: BucketName::parse("encdef").unwrap(),
            aspect: ConfigAspect::Encryption,
            doc: Some(ConfigDoc(r#"{"algorithm":"AES256"}"#.to_owned())),
        })
        .await
        .unwrap();

    let payload = b"default-encrypted bytes".to_vec();

    // No SSE header on the PUT — the bucket default applies.
    let put = req(
        Method::PUT,
        Some("encdef"),
        Some("k"),
        &[],
        &[("content-type", "application/octet-stream")],
        payload.clone(),
    );
    let (st, hdrs, _) = drain(send(&h.svc, put).await).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        Some("AES256"),
        "bucket default encryption must apply to header-less PUTs"
    );

    let (st, hdrs, body) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("encdef"), Some("k"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body, payload);
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        Some("AES256")
    );

    // The sibling bucket without the default stays unencrypted.
    let put = req(
        Method::PUT,
        Some("plain"),
        Some("k"),
        &[],
        &[("content-type", "application/octet-stream")],
        payload.clone(),
    );
    let (st, hdrs, _) = drain(send(&h.svc, put).await).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(header(&hdrs, "x-amz-server-side-encryption"), None);
}

/// A replication configuration with one enabled rule scoped to `prefix`, optionally enabling
/// delete-marker replication. The destination is a fixed remote bucket ARN.
fn replication_config_xml(prefix: &str, delete_marker: bool) -> Vec<u8> {
    let dmr = if delete_marker {
        "<DeleteMarkerReplication><Status>Enabled</Status></DeleteMarkerReplication>"
    } else {
        ""
    };
    format!(
        "<ReplicationConfiguration><Role>arn:aws:iam::1:role/r</Role>\
         <Rule><ID>r1</ID><Status>Enabled</Status><Priority>1</Priority>\
         <Filter><Prefix>{prefix}</Prefix></Filter>{dmr}\
         <Destination><Bucket>arn:aws:s3:::dest</Bucket></Destination></Rule>\
         </ReplicationConfiguration>"
    )
    .into_bytes()
}

async fn set_replication(h: &Harness, bucket: &str, prefix: &str, delete_marker: bool) {
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some(bucket),
                None,
                &[("replication", "")],
                &[],
                replication_config_xml(prefix, delete_marker),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn system_headers_round_trip_and_response_overrides() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("syshdr"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    // PUT with the five system headers (ARCH 13.4).
    let put = req(
        Method::PUT,
        Some("syshdr"),
        Some("k"),
        &[],
        &[
            ("content-type", "text/plain"),
            ("content-encoding", "gzip"),
            ("cache-control", "max-age=99"),
            ("content-disposition", "attachment; filename=a.txt"),
            ("content-language", "en-US"),
            ("expires", "Wed, 21 Oct 2026 07:28:00 GMT"),
        ],
        b"hello".to_vec(),
    );
    let (st, _, _) = drain(send(&h.svc, put).await).await;
    assert_eq!(st, StatusCode::OK);

    // GET echoes each stored system header.
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("syshdr"), Some("k"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(header(&hdrs, "content-encoding"), Some("gzip"));
    assert_eq!(header(&hdrs, "cache-control"), Some("max-age=99"));
    assert_eq!(
        header(&hdrs, "content-disposition"),
        Some("attachment; filename=a.txt")
    );
    assert_eq!(header(&hdrs, "content-language"), Some("en-US"));
    assert_eq!(
        header(&hdrs, "expires"),
        Some("Wed, 21 Oct 2026 07:28:00 GMT")
    );

    // HEAD echoes them too.
    let (_, hdrs, _) = drain(
        send(
            &h.svc,
            req(Method::HEAD, Some("syshdr"), Some("k"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(header(&hdrs, "content-encoding"), Some("gzip"));

    // GET response-* overrides REPLACE the corresponding headers (ARCH 21.2), with no duplicate.
    let (_, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("syshdr"),
                Some("k"),
                &[
                    ("response-content-type", "application/xml"),
                    ("response-cache-control", "no-store"),
                    ("response-content-disposition", "inline"),
                ],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(header(&hdrs, "content-type"), Some("application/xml"));
    assert_eq!(header(&hdrs, "cache-control"), Some("no-store"));
    assert_eq!(header(&hdrs, "content-disposition"), Some("inline"));
    // Exactly one content-type header (override replaced, not appended).
    assert_eq!(
        hdrs.iter()
            .filter(|(k, _)| k.eq_ignore_ascii_case("content-type"))
            .count(),
        1
    );
}

#[tokio::test]
async fn inbound_replica_marks_status_and_skips_outbox() {
    let h = harness_with_authz(Arc::new(cairn_authz::PolicyEngine)).await;
    versioned_bucket(&h, "repl").await;
    set_replication(&h, "repl", "", false).await;

    // A normal PUT enqueues a replication outbox entry.
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("repl"),
                Some("a"),
                &[],
                &[],
                b"x".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let _ = hdrs;
    let now = cairn_types::Timestamp::from_secs(4_000_000_000);
    let due = h.meta.list_due_replication(100, now).await.unwrap();
    assert_eq!(due.len(), 1, "normal PUT enqueues replication");

    // A replica PUT (x-amz-meta-cairn-replica: true) does NOT enqueue, and is marked Replica.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("repl"),
                Some("b"),
                &[],
                &[("x-amz-meta-cairn-replica", "true")],
                b"y".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let due = h.meta.list_due_replication(100, now).await.unwrap();
    assert_eq!(due.len(), 1, "replica PUT must not enqueue replication");

    let key_b = ObjectKey::parse("b").unwrap();
    let row = h
        .meta
        .current_version(&BucketName::parse("repl").unwrap(), &key_b)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row.replication_status,
        Some(cairn_types::meta::ReplicationStatus::Replica)
    );

    // Audit #16: an ordinary writer cannot forge the replica marker. A marker-bearing body PUT is
    // classified as ReplicateObject, so a PutObject-only identity is denied rather than getting to
    // suppress its own outbox entry.
    let writer = member_with_policy(
        "writer",
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::repl/*"}]}"#,
    );
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("repl"),
                Some("c"),
                &[],
                &[("x-amz-meta-cairn-replica", "true")],
                b"z".to_vec(),
                writer,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let due = h.meta.list_due_replication(100, now).await.unwrap();
    assert_eq!(
        due.len(),
        1,
        "a forged marker must neither write an object nor alter the outbox"
    );
    let key_c = ObjectKey::parse("c").unwrap();
    assert!(
        h.meta
            .current_version(&BucketName::parse("repl").unwrap(), &key_c)
            .await
            .unwrap()
            .is_none(),
        "the forged replica PUT must not commit"
    );

    // A least-privilege Member credential carrying only ReplicateObject is the supported
    // destination identity. Its marker-bearing write is accepted and classified as a Replica.
    let replicator = member_with_policy(
        "replicator",
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ReplicateObject","Resource":"arn:aws:s3:::repl/*"}]}"#,
    );
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("repl"),
                Some("d"),
                &[],
                &[("x-amz-meta-cairn-replica", "true")],
                b"replica".to_vec(),
                replicator.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        h.meta.list_due_replication(100, now).await.unwrap().len(),
        1,
        "an authorized inbound replica must not enqueue another delivery"
    );
    let row_d = h
        .meta
        .current_version(
            &BucketName::parse("repl").unwrap(),
            &ObjectKey::parse("d").unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row_d.replication_status,
        Some(cairn_types::meta::ReplicationStatus::Replica),
        "the ReplicateObject-authorized write is a genuine inbound replica"
    );

    // The same dedicated credential cannot turn its replication action into an ordinary client
    // PUT by omitting the marker.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("repl"),
                Some("e"),
                &[],
                &[],
                b"ordinary".to_vec(),
                replicator,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn response_header_overrides_reject_injection_on_get_and_head() {
    let h = harness().await;
    let (status, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("download-headers"),
                None,
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("download-headers"),
                Some("file.txt"),
                &[],
                &[],
                b"data".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    for method in [Method::GET, Method::HEAD] {
        for value in ["attachment\r\nx-injected: true", "bad\0value", "bad\nvalue"] {
            for headers in [
                vec![],
                vec![("if-none-match", "*")],
                vec![("range", "bytes=0-1")],
            ] {
                let (status, response_headers, _) = drain(
                    send(
                        &h.svc,
                        req(
                            method.clone(),
                            Some("download-headers"),
                            Some("file.txt"),
                            &[("response-content-disposition", value)],
                            &headers,
                            vec![],
                        ),
                    )
                    .await,
                )
                .await;
                assert_eq!(status, StatusCode::BAD_REQUEST);
                assert!(header(&response_headers, "x-injected").is_none());
            }
        }
    }
}

#[tokio::test]
async fn inbound_replica_delete_requires_replication_action() {
    let h = harness_with_authz(Arc::new(cairn_authz::PolicyEngine)).await;
    versioned_bucket(&h, "repldel").await;
    set_replication(&h, "repldel", "", true).await;

    // Two ordinary source writes establish live keys and two owed outbox deliveries.
    for key in ["forged", "replica"] {
        let (status, _, _) = drain(
            send(
                &h.svc,
                req(
                    Method::PUT,
                    Some("repldel"),
                    Some(key),
                    &[],
                    &[],
                    b"value".to_vec(),
                ),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
    }
    let now = cairn_types::Timestamp::from_secs(4_000_000_000);
    assert_eq!(
        h.meta.list_due_replication(100, now).await.unwrap().len(),
        2
    );

    // DeleteObject permission cannot be upgraded to ReplicateDelete by forging the marker.
    let writer = member_with_policy(
        "deleter",
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:DeleteObject","Resource":"arn:aws:s3:::repldel/*"}]}"#,
    );
    let (status, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::DELETE,
                Some("repldel"),
                Some("forged"),
                &[],
                &[("x-amz-meta-cairn-replica", "true")],
                vec![],
                writer,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let bucket = BucketName::parse("repldel").unwrap();
    assert!(
        !h.meta
            .current_version(&bucket, &ObjectKey::parse("forged").unwrap())
            .await
            .unwrap()
            .unwrap()
            .is_delete_marker
    );

    // A dedicated Member carrying only ReplicateDelete can propagate the marker and preserve its
    // source version id without creating another outbox entry.
    let replicator = member_with_policy(
        "delete-replicator",
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ReplicateDelete","Resource":"arn:aws:s3:::repldel/*"}]}"#,
    );
    let marker_id = "00000000000000000000000000000def";
    let (status, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::DELETE,
                Some("repldel"),
                Some("replica"),
                &[],
                &[
                    ("x-amz-meta-cairn-replica", "true"),
                    ("x-amz-meta-cairn-replica-version-id", marker_id),
                ],
                vec![],
                replicator.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(
        h.meta.list_due_replication(100, now).await.unwrap().len(),
        2
    );
    let marker = h
        .meta
        .get_version(
            &bucket,
            &ObjectKey::parse("replica").unwrap(),
            &VersionId::from_string(marker_id.to_owned()),
        )
        .await
        .unwrap()
        .unwrap();
    assert!(marker.is_delete_marker);
    assert_eq!(marker.version_id.as_str(), marker_id);
    assert_eq!(
        marker.replication_status,
        Some(cairn_types::meta::ReplicationStatus::Replica)
    );

    // Without the wire marker the same credential has no ordinary DeleteObject authority.
    let (status, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::DELETE,
                Some("repldel"),
                Some("forged"),
                &[],
                &[],
                vec![],
                replicator,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

/// DeleteObjects is not a replication transport. A replica marker on the bulk request must never
/// suppress ordinary delete-marker fan-out, even for an administrator; otherwise dispatch would
/// bypass the per-key DeleteObject authorization and an explicit ReplicateDelete deny.
#[tokio::test]
async fn bulk_delete_replica_marker_cannot_bypass_replication_action_policy() {
    let h = harness_with_authz(Arc::new(cairn_authz::PolicyEngine)).await;
    versioned_bucket(&h, "replbulk").await;
    set_replication(&h, "replbulk", "", true).await;

    for key in ["single", "bulk"] {
        let (status, _, _) = drain(
            send(
                &h.svc,
                req(
                    Method::PUT,
                    Some("replbulk"),
                    Some(key),
                    &[],
                    &[],
                    b"value".to_vec(),
                ),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
    }
    let now = cairn_types::Timestamp::from_secs(4_000_000_000);
    assert_eq!(
        h.meta.list_due_replication(100, now).await.unwrap().len(),
        2
    );

    let mut denied_admin = admin();
    denied_admin.user_policy = Some(std::sync::Arc::new(
        cairn_authz::parse_user_policy(
            r#"{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:ReplicateDelete","Resource":"arn:aws:s3:::replbulk/*"}]}"#,
        )
        .unwrap(),
    ));

    // The single-object replication transport correctly selects ReplicateDelete, so the explicit
    // deny binds even this administrator.
    let (status, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::DELETE,
                Some("replbulk"),
                Some("single"),
                &[],
                &[("x-amz-meta-cairn-replica", "true")],
                vec![],
                denied_admin.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // The bulk API authorizes as ordinary DeleteObject. Its replica-looking header is ignored and
    // the resulting local delete marker is enqueued for the configured destination.
    let (status, _, body) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::POST,
                Some("replbulk"),
                None,
                &[("delete", "")],
                &[("x-amz-meta-cairn-replica", "true")],
                b"<Delete><Object><Key>bulk</Key></Object></Delete>".to_vec(),
                denied_admin,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert_eq!(
        h.meta.list_due_replication(100, now).await.unwrap().len(),
        3,
        "the ordinary bulk delete marker must enqueue instead of inheriting replica state"
    );
}

/// Mandatory bucket encryption (the `encryption` aspect's `required` flag, ARCH 27): a client PUT
/// whose resolved encryption is "none" is refused (400); an explicit SSE-S3 PUT is accepted; an
/// inbound replica is transparently force-encrypted rather than refused (so enabling the policy can
/// never break replication); and a bucket that pairs `required` with a default algorithm encrypts
/// header-less client uploads instead of refusing them.
#[tokio::test]
async fn mandatory_sse_denies_plaintext_but_exempts_replicas() {
    use cairn_types::bucket::{ConfigAspect, ConfigDoc};
    use cairn_types::meta::Mutation;
    let h = harness().await;

    // A bucket that REQUIRES encryption but sets no default algorithm.
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("must"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    h.meta
        .submit(Mutation::SetBucketConfig {
            bucket: BucketName::parse("must").unwrap(),
            aspect: ConfigAspect::Encryption,
            doc: Some(ConfigDoc(r#"{"required":true}"#.to_owned())),
        })
        .await
        .unwrap();

    // (1) A header-less client PUT would land plaintext → refused with 400.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("must"),
                Some("plain"),
                &[],
                &[],
                b"x".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "an unencrypted client PUT to a mandatory-SSE bucket must be refused"
    );

    // (2) An explicit SSE-S3 PUT is accepted and stored encrypted.
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("must"),
                Some("enc"),
                &[],
                &[("x-amz-server-side-encryption", "AES256")],
                b"x".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        Some("AES256")
    );

    // (3) SSE-KMS is now an advertised encryption mode, so it satisfies the mandatory-encryption
    // requirement: the PUT succeeds and advertises `aws:kms`.
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("must"),
                Some("kms"),
                &[],
                &[("x-amz-server-side-encryption", "aws:kms")],
                b"x".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "SSE-KMS satisfies mandatory encryption");
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        Some("aws:kms")
    );

    // (4) An inbound replica (admin + marker) without an SSE header is force-encrypted, NOT refused.
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("must"),
                Some("rep"),
                &[],
                &[("x-amz-meta-cairn-replica", "true")],
                b"x".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::OK,
        "a replica PUT into a mandatory-SSE bucket must succeed (force-encrypted, not refused)"
    );
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        Some("AES256"),
        "the replica is transparently encrypted"
    );
    let rep_row = h
        .meta
        .current_version(
            &BucketName::parse("must").unwrap(),
            &ObjectKey::parse("rep").unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    assert!(
        rep_row.sse_descriptor.is_some(),
        "the replicated object is stored encrypted"
    );

    // (5) A bucket pairing `required` with a default algorithm encrypts a header-less client PUT
    //     (the default applies) rather than refusing it.
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("mustdef"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    h.meta
        .submit(Mutation::SetBucketConfig {
            bucket: BucketName::parse("mustdef").unwrap(),
            aspect: ConfigAspect::Encryption,
            doc: Some(ConfigDoc(
                r#"{"algorithm":"AES256","required":true}"#.to_owned(),
            )),
        })
        .await
        .unwrap();
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mustdef"),
                Some("k"),
                &[],
                &[],
                b"x".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        Some("AES256"),
        "with a default algorithm, a header-less PUT is encrypted, not refused"
    );
}

/// A `required:true`-without-algorithm bucket must STILL refuse a plaintext client PUT even when
/// `CAIRN_ENCRYPT_AT_REST` is on. Transparent at-rest encryption satisfies the data goal but not the
/// client-facing required-bucket contract (an `AtRest` object advertises nothing), so the reject must
/// fire — the client is required to send SSE. (Crypto-review F1: pre-fix, at-rest silently accepted
/// the PUT because the plan carried a DEK.)
#[tokio::test]
async fn mandatory_sse_still_refuses_plaintext_client_put_with_at_rest_on() {
    use cairn_types::bucket::{ConfigAspect, ConfigDoc};
    use cairn_types::meta::Mutation;
    let h = harness_encrypt_at_rest().await;

    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("must"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    h.meta
        .submit(Mutation::SetBucketConfig {
            bucket: BucketName::parse("must").unwrap(),
            aspect: ConfigAspect::Encryption,
            doc: Some(ConfigDoc(r#"{"required":true}"#.to_owned())),
        })
        .await
        .unwrap();

    // A header-less client PUT: at-rest would encrypt it as `AtRest`, but the required-bucket
    // contract demands the CLIENT send SSE — so it is still refused with 400.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("must"),
                Some("plain"),
                &[],
                &[],
                b"x".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "at-rest must NOT let a required bucket silently accept a plaintext client PUT"
    );

    // An explicit SSE-S3 PUT is accepted (satisfies the contract, advertised).
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("must"),
                Some("sealed"),
                &[],
                &[("x-amz-server-side-encryption", "AES256")],
                b"x".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        Some("AES256")
    );
}

/// Resource regression (ARCH 7.5, audit #11): a PUT declaring a `content-length` above the
/// configured object-size ceiling is refused on the HEADER alone — before any body is staged — so a
/// client cannot pin server memory or disk by declaring a huge object. The harness ceiling is 5 GiB.
#[tokio::test]
async fn oversize_content_length_is_refused_before_staging() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("big"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    // ~10 GB declared, a tiny actual body: the declared length alone must trip EntityTooLarge.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("big"),
                Some("k"),
                &[],
                &[("content-length", "9999999999")],
                b"tiny".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "a content-length above the object-size ceiling must be refused (EntityTooLarge)"
    );
    // The object must not have been created.
    assert!(
        h.meta
            .current_version(
                &BucketName::parse("big").unwrap(),
                &ObjectKey::parse("k").unwrap(),
            )
            .await
            .unwrap()
            .is_none(),
        "the over-ceiling PUT must not have staged or committed any object"
    );
}

/// ACL replication, inbound side (ARCH 20.4): a ReplicateObject-authorized PUT applies the SOURCE
/// ACL carried as a base64(JSON) `x-amz-meta-cairn-replica-acl` header; a malformed header fails
/// OPEN (no ACL, no 4xx — a 4xx would be terminal at the source and stall that key's outbox); an
/// ordinary writer cannot apply one; and `BucketOwnerEnforced` drops it entirely, exactly as it
/// drops a client `x-amz-acl`.
#[tokio::test]
async fn inbound_replica_applies_acl_fail_open_and_respects_ownership() {
    use base64::Engine as _;
    use cairn_types::authz::{Acl, Grant, Grantee, Permission};

    let h = harness_with_authz(Arc::new(cairn_authz::PolicyEngine)).await;
    acl_enabled_bucket(&h, "racl").await;

    let acl = Acl {
        owner: UserId("admin".to_owned()),
        grants: vec![Grant {
            grantee: Grantee::AllUsers,
            permission: Permission::Read,
        }],
    };
    let acl_b64 =
        base64::engine::general_purpose::STANDARD.encode(serde_json::to_vec(&acl).unwrap());
    let racl = BucketName::parse("racl").unwrap();

    // (1) A valid ACL header on an admin replica PUT is applied verbatim.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("racl"),
                Some("ok"),
                &[],
                &[
                    ("x-amz-meta-cairn-replica", "true"),
                    ("x-amz-meta-cairn-replica-acl", acl_b64.as_str()),
                ],
                b"x".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let ok_row = h
        .meta
        .current_version(&racl, &ObjectKey::parse("ok").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        ok_row.acl.as_ref(),
        Some(&acl),
        "a valid replica ACL header is applied verbatim"
    );

    // (2) A malformed ACL header fails OPEN: 2xx and no ACL stored (never a 4xx that stalls the outbox).
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("racl"),
                Some("bad"),
                &[],
                &[
                    ("x-amz-meta-cairn-replica", "true"),
                    ("x-amz-meta-cairn-replica-acl", "!!!not-base64!!!"),
                ],
                b"x".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::OK,
        "a malformed replica ACL must fail open, not error"
    );
    let bad_row = h
        .meta
        .current_version(&racl, &ObjectKey::parse("bad").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert!(
        bad_row.acl.is_none(),
        "a malformed replica ACL header stores no ACL (fail-open)"
    );

    // (3) An ordinary PutObject-only member cannot apply a replica ACL: the marker selects the
    //     distinct ReplicateObject action, so authorization rejects the whole write.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("racl"),
                Some("mem"),
                &[],
                &[
                    ("x-amz-meta-cairn-replica", "true"),
                    ("x-amz-meta-cairn-replica-acl", acl_b64.as_str()),
                ],
                b"x".to_vec(),
                member_with_policy(
                    "intruder",
                    r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::racl/*"}]}"#,
                ),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    assert!(
        h.meta
            .current_version(&racl, &ObjectKey::parse("mem").unwrap())
            .await
            .unwrap()
            .is_none(),
        "an unauthorized replica ACL write must not commit"
    );

    // (4) Under BucketOwnerEnforced (the default ownership) a replica ACL is dropped, just like a
    //     client x-amz-acl.
    versioned_bucket(&h, "boe").await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("boe"),
                Some("k"),
                &[],
                &[
                    ("x-amz-meta-cairn-replica", "true"),
                    ("x-amz-meta-cairn-replica-acl", acl_b64.as_str()),
                ],
                b"x".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let boe_row = h
        .meta
        .current_version(
            &BucketName::parse("boe").unwrap(),
            &ObjectKey::parse("k").unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    assert!(
        boe_row.acl.is_none(),
        "BucketOwnerEnforced drops the replicated ACL"
    );
}

#[tokio::test]
async fn inbound_replica_preserves_version_id_idempotently() {
    let h = harness_with_authz(Arc::new(cairn_authz::PolicyEngine)).await;
    versioned_bucket(&h, "rvp").await;
    let bkt = BucketName::parse("rvp").unwrap();
    let key = ObjectKey::parse("k").unwrap();
    let pinned = "00000000000000000000000000000abc";

    // An admin replica PUT carrying the preserved version id stores the version under THAT id.
    let do_replica = || async {
        drain(
            send(
                &h.svc,
                req(
                    Method::PUT,
                    Some("rvp"),
                    Some("k"),
                    &[],
                    &[
                        ("x-amz-meta-cairn-replica", "true"),
                        ("x-amz-meta-cairn-replica-version-id", pinned),
                    ],
                    b"replicated-bytes".to_vec(),
                ),
            )
            .await,
        )
        .await
    };
    let (st, _, _) = do_replica().await;
    assert_eq!(st, StatusCode::OK);
    let cur = h.meta.current_version(&bkt, &key).await.unwrap().unwrap();
    assert_eq!(
        cur.version_id.as_str(),
        pinned,
        "the source version id is preserved"
    );
    assert_eq!(
        cur.replication_status,
        Some(cairn_types::meta::ReplicationStatus::Replica)
    );

    // Re-delivery of the same (key, version id) is an idempotent upsert — still exactly one version.
    let (st, _, _) = do_replica().await;
    assert_eq!(st, StatusCode::OK);
    let versions = h
        .meta
        .list_versions(
            &bkt,
            &cairn_types::meta::ListQuery {
                limit: 100,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        versions.items.len(),
        1,
        "re-delivery did not create a duplicate version"
    );

    // A PutObject-only member cannot pin a version id (audit #16): the marker selects
    // ReplicateObject, which its ordinary write grant does not authorize.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("rvp"),
                Some("k2"),
                &[],
                &[
                    ("x-amz-meta-cairn-replica", "true"),
                    ("x-amz-meta-cairn-replica-version-id", pinned),
                ],
                b"forged".to_vec(),
                member_with_policy(
                    "intruder",
                    r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::rvp/*"}]}"#,
                ),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    assert!(
        h.meta
            .current_version(&bkt, &ObjectKey::parse("k2").unwrap())
            .await
            .unwrap()
            .is_none(),
        "the forged version-id write must not commit"
    );
}

#[tokio::test]
async fn replication_config_requires_versioning() {
    let h = harness().await;
    // A plain, unversioned bucket.
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("rcv"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;

    // Configuring replication on an unversioned bucket is refused (replication ships versions).
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("rcv"),
                None,
                &[("replication", "")],
                &[],
                replication_config_xml("", false),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "replication config must require versioning"
    );

    // Enable versioning, and the same config is now accepted — so a rule can only exist on a
    // versioned bucket, keeping new-write replication and resync consistent.
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("rcv"),
                None,
                &[("versioning", "")],
                &[],
                b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"
                    .to_vec(),
            ),
        )
        .await,
    )
    .await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("rcv"),
                None,
                &[("replication", "")],
                &[],
                replication_config_xml("", false),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::NO_CONTENT,
        "replication config is accepted once the bucket is versioned"
    );
}

#[tokio::test]
async fn delete_marker_replication_enqueues_when_enabled() {
    let h = harness().await;
    versioned_bucket(&h, "dmr").await;
    set_replication(&h, "dmr", "", true).await;
    let now = cairn_types::Timestamp::from_secs(4_000_000_000);

    // PUT then plain DELETE inserts a delete marker; with delete_marker_replication on, the
    // marker is enqueued (one entry for the object create + one for the marker).
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("dmr"), Some("k"), &[], &[], b"x".to_vec()),
        )
        .await,
    )
    .await;
    let after_put = h.meta.list_due_replication(100, now).await.unwrap().len();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::DELETE, Some("dmr"), Some("k"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    let after_delete = h.meta.list_due_replication(100, now).await.unwrap();
    assert_eq!(
        after_delete.len(),
        after_put + 1,
        "delete-marker replication enqueues an entry when enabled"
    );
    assert!(
        after_delete
            .iter()
            .any(|e| e.operation == cairn_types::meta::ReplicationOp::DeleteMarker),
        "a DeleteMarker outbox op is present"
    );
}

/// A multipart-completed object on a replication-enabled bucket must enqueue replication exactly
/// like a single PUT (audit: CompleteMultipart previously hard-coded `replication: Vec::new()`, so
/// large multipart uploads — the objects you most want replicated — silently never shipped).
#[tokio::test]
async fn multipart_complete_enqueues_replication() {
    let h = harness().await;
    versioned_bucket(&h, "mprepl").await;
    set_replication(&h, "mprepl", "", false).await;
    let now = cairn_types::Timestamp::from_secs(4_000_000_000);

    // Initiate.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("mprepl"),
                Some("big.bin"),
                &[("uploads", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let upload_id = between(
        &String::from_utf8(body).unwrap(),
        "<UploadId>",
        "</UploadId>",
    );

    // Two parts (part 1 must be >= 5 MiB).
    let part1 = vec![b'a'; 5 * 1024 * 1024];
    let part2 = b"tail".to_vec();
    let (_, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mprepl"),
                Some("big.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[],
                part1,
            ),
        )
        .await,
    )
    .await;
    let etag1 = header(&hdrs, "etag").unwrap().to_owned();
    let (_, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mprepl"),
                Some("big.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "2")],
                &[],
                part2,
            ),
        )
        .await,
    )
    .await;
    let etag2 = header(&hdrs, "etag").unwrap().to_owned();

    // Nothing is owed yet — only the completion enqueues.
    assert_eq!(
        h.meta.list_due_replication(100, now).await.unwrap().len(),
        0
    );

    let complete = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag1}</ETag></Part>\
         <Part><PartNumber>2</PartNumber><ETag>{etag2}</ETag></Part></CompleteMultipartUpload>"
    );
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("mprepl"),
                Some("big.bin"),
                &[("uploadId", upload_id.as_str())],
                &[],
                complete.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let due = h.meta.list_due_replication(100, now).await.unwrap();
    assert_eq!(due.len(), 1, "multipart completion enqueues replication");
    assert_eq!(due[0].key.as_str(), "big.bin");
    assert_eq!(
        due[0].operation,
        cairn_types::meta::ReplicationOp::ObjectCreate
    );
}

/// A server-side copy into a replication-enabled bucket must enqueue replication for the new
/// destination version (audit: CopyObject previously hard-coded `replication: Vec::new()`, so
/// copied objects silently never propagated).
#[tokio::test]
async fn copy_object_enqueues_replication() {
    let h = harness().await;
    versioned_bucket(&h, "cprepl").await;
    set_replication(&h, "cprepl", "", false).await;
    let now = cairn_types::Timestamp::from_secs(4_000_000_000);

    // Source PUT enqueues one entry.
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("cprepl"),
                Some("src.txt"),
                &[],
                &[("content-type", "text/plain")],
                b"original".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        h.meta.list_due_replication(100, now).await.unwrap().len(),
        1
    );

    // Copy src -> dst within the replicated bucket.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("cprepl"),
                Some("dst.txt"),
                &[],
                &[("x-amz-copy-source", "/cprepl/src.txt")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let due = h.meta.list_due_replication(100, now).await.unwrap();
    assert_eq!(due.len(), 2, "the copy enqueues a second replication entry");
    assert!(
        due.iter().any(|e| e.key.as_str() == "dst.txt"
            && e.operation == cairn_types::meta::ReplicationOp::ObjectCreate),
        "the copied destination object is enqueued, got {due:?}"
    );
}

#[tokio::test]
async fn bulk_delete_reports_marker_and_rejects_oversize() {
    let h = harness().await;
    versioned_bucket(&h, "bdm").await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("bdm"), Some("k"), &[], &[], b"x".to_vec()),
        )
        .await,
    )
    .await;

    // A plain bulk delete in a versioned bucket inserts a marker; the result reports it.
    let del = "<Delete><Object><Key>k</Key></Object></Delete>";
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("bdm"),
                None,
                &[("delete", "")],
                &[],
                del.as_bytes().to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let xml = String::from_utf8(body).unwrap();
    assert!(xml.contains("<DeleteMarker>true</DeleteMarker>"), "{xml}");
    assert!(xml.contains("<DeleteMarkerVersionId>"), "{xml}");

    // A batch of >1000 keys is rejected as MalformedXML (400).
    let mut big = String::from("<Delete>");
    for i in 0..1001 {
        big.push_str(&format!("<Object><Key>k{i}</Key></Object>"));
    }
    big.push_str("</Delete>");
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("bdm"),
                None,
                &[("delete", "")],
                &[],
                big.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn bulk_delete_suspended_inserts_null_marker_not_permanent() {
    let h = harness().await;
    versioned_bucket(&h, "bdsus").await;
    // Write an identified version while Enabled.
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("bdsus"),
                Some("k"),
                &[],
                &[],
                b"keep".to_vec(),
            ),
        )
        .await,
    )
    .await;
    // Suspend versioning.
    let vcfg =
        b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>".to_vec();
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("bdsus"),
                None,
                &[("versioning", "")],
                &[],
                vcfg,
            ),
        )
        .await,
    )
    .await;

    // A bulk delete in a Suspended bucket must insert a NULL-version delete marker — NOT permanently
    // remove the object (the prior identified version must survive). Previously the bulk path
    // collapsed Suspended to Unversioned and destroyed data.
    let del = "<Delete><Object><Key>k</Key></Object></Delete>";
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("bdsus"),
                None,
                &[("delete", "")],
                &[],
                del.as_bytes().to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let xml = String::from_utf8(body).unwrap();
    assert!(
        xml.contains("<DeleteMarker>true</DeleteMarker>"),
        "suspended bulk delete inserts a marker: {xml}"
    );

    // The earlier identified version is retained (data not destroyed): a versions listing still
    // shows a real <Version> entry alongside the new delete marker.
    let (_, _, vbody) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("bdsus"),
                None,
                &[("versions", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    let vxml = String::from_utf8(vbody).unwrap();
    assert!(
        vxml.contains("<Version>"),
        "identified version retained under Suspended bulk delete: {vxml}"
    );
}

/// Regression: a DUPLICATE key (the same key listed twice) in one bulk delete against a
/// Suspended-versioning bucket must NOT race itself. Bulk-delete entries run concurrently across
/// DISTINCT keys for throughput, but a Suspended bare-key delete is a DeleteVersion-then-
/// CreateDeleteMarker two-step, and CreateDeleteMarker is a bare INSERT with no upsert — two
/// duplicate entries both running that two-step concurrently could have both DeleteVersion calls
/// land before either CreateDeleteMarker, so the second insert collides on the
/// (bucket, key, version_id) UNIQUE constraint and surfaces a spurious InternalError. Both entries
/// for the duplicate key must succeed with no error.
#[tokio::test]
async fn bulk_delete_duplicate_key_in_suspended_bucket_does_not_race() {
    let h = harness().await;
    versioned_bucket(&h, "bddup").await;
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("bddup"),
                Some("k"),
                &[],
                &[],
                b"v1".to_vec(),
            ),
        )
        .await,
    )
    .await;
    let vcfg =
        b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>".to_vec();
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("bddup"),
                None,
                &[("versioning", "")],
                &[],
                vcfg,
            ),
        )
        .await,
    )
    .await;

    // The SAME key listed twice in one request — permitted by the API.
    let del = "<Delete><Object><Key>k</Key></Object><Object><Key>k</Key></Object></Delete>";
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("bddup"),
                None,
                &[("delete", "")],
                &[],
                del.as_bytes().to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let xml = String::from_utf8(body).unwrap();
    assert!(
        !xml.contains("<Error>"),
        "a duplicate key must not race itself into a spurious error: {xml}"
    );
    assert_eq!(
        xml.matches("<DeleteMarker>true</DeleteMarker>").count(),
        2,
        "both duplicate entries must succeed with a delete-marker insert: {xml}"
    );
}

// ===========================================================================================
// Object Lock / WORM / retention / legal hold (ARCH 13/15)
// ===========================================================================================

async fn create_lock_bucket(h: &Harness, bucket: &str) {
    let (status, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some(bucket),
                None,
                &[],
                &[("x-amz-bucket-object-lock-enabled", "true")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "create object-lock bucket");
}

/// Create an Object-Lock-enabled bucket, PUT one object, and return its `(version_id)`.
async fn lock_bucket_with_object(h: &Harness, bucket: &str, key: &str) -> String {
    create_lock_bucket(h, bucket).await;
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some(bucket),
                Some(key),
                &[],
                &[],
                b"payload".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "put object");
    header(&hdrs, "x-amz-version-id")
        .expect("object-lock bucket is versioned, so a PUT returns a version id")
        .to_owned()
}

fn retention_body(mode: &str, until: &str) -> Vec<u8> {
    format!("<Retention><Mode>{mode}</Mode><RetainUntilDate>{until}</RetainUntilDate></Retention>")
        .into_bytes()
}

fn default_retention_body(mode: &str, unit: &str, period: u32) -> Vec<u8> {
    format!(
        "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled>\
         <Rule><DefaultRetention><Mode>{mode}</Mode><{unit}>{period}</{unit}>\
         </DefaultRetention></Rule></ObjectLockConfiguration>"
    )
    .into_bytes()
}

/// A bucket created with Object Lock is forced to versioning Enabled and reports its lock config.
#[tokio::test]
async fn object_lock_create_forces_versioning_and_reports_config() {
    let h = harness().await;
    let _v = lock_bucket_with_object(&h, "olbucket", "k").await;

    // Versioning is Enabled (forced by Object Lock).
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("olbucket"),
                None,
                &[("versioning", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let xml = String::from_utf8(body).unwrap();
    assert!(
        xml.contains("<Status>Enabled</Status>"),
        "versioning forced Enabled: {xml}"
    );

    // GET ?object-lock reports it enabled.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("olbucket"),
                None,
                &[("object-lock", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let xml = String::from_utf8(body).unwrap();
    assert!(
        xml.contains("<ObjectLockEnabled>Enabled</ObjectLockEnabled>"),
        "{xml}"
    );
}

#[tokio::test]
async fn object_lock_put_commits_tags_retention_and_legal_hold_together() {
    let h = harness().await;
    create_lock_bucket(&h, "olatomic").await;

    let (status, headers, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("olatomic"),
                Some("protected"),
                &[],
                &[
                    ("x-amz-object-lock-mode", "COMPLIANCE"),
                    (
                        "x-amz-object-lock-retain-until-date",
                        "2099-01-01T00:00:00Z",
                    ),
                    ("x-amz-object-lock-legal-hold", "ON"),
                    ("x-amz-tagging", "class=records"),
                ],
                b"payload".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let version = VersionId::from_string(
        header(&headers, "x-amz-version-id")
            .expect("version id")
            .to_owned(),
    );
    let bucket = BucketName::parse("olatomic").unwrap();
    let key = ObjectKey::parse("protected").unwrap();
    let lock = h
        .meta
        .get_object_lock(&bucket, &key, &version)
        .await
        .unwrap();
    assert_eq!(
        lock.retention.unwrap().mode,
        cairn_types::ObjectLockMode::Compliance
    );
    assert!(lock.legal_hold);
    assert_eq!(
        h.meta
            .get_object_tags(&bucket, &key, &version)
            .await
            .unwrap(),
        vec![("class".to_owned(), "records".to_owned())]
    );

    // Incomplete explicit retention is rejected before any visible version is installed.
    let (status, _, response) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("olatomic"),
                Some("invalid"),
                &[],
                &[("x-amz-object-lock-mode", "GOVERNANCE")],
                b"must-not-commit".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        String::from_utf8(response)
            .unwrap()
            .contains("<Code>InvalidRequest</Code>")
    );
    assert!(
        h.meta
            .current_version(&bucket, &ObjectKey::parse("invalid").unwrap())
            .await
            .unwrap()
            .is_none()
    );

    // A bad header token is an InvalidArgument, not MalformedXML (there is no XML body involved).
    let (status, _, response) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("olatomic"),
                Some("invalid-mode"),
                &[],
                &[
                    ("x-amz-object-lock-mode", "INVALID"),
                    (
                        "x-amz-object-lock-retain-until-date",
                        "2099-01-01T00:00:00Z",
                    ),
                ],
                b"must-not-commit".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        String::from_utf8(response)
            .unwrap()
            .contains("<Code>InvalidArgument</Code>")
    );
    assert!(
        h.meta
            .current_version(&bucket, &ObjectKey::parse("invalid-mode").unwrap())
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn object_lock_copy_copies_tags_but_never_source_lock_state() {
    let h = harness().await;
    create_lock_bucket(&h, "olcopy").await;
    let (status, source_headers, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("olcopy"),
                Some("source"),
                &[],
                &[
                    ("x-amz-object-lock-mode", "COMPLIANCE"),
                    (
                        "x-amz-object-lock-retain-until-date",
                        "2099-01-01T00:00:00Z",
                    ),
                    ("x-amz-object-lock-legal-hold", "ON"),
                    ("x-amz-tagging", "source=yes"),
                ],
                b"source".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(header(&source_headers, "x-amz-version-id").is_some());

    let (status, copied_headers, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("olcopy"),
                Some("copied"),
                &[],
                &[("x-amz-copy-source", "/olcopy/source")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let copied_version = VersionId::from_string(
        header(&copied_headers, "x-amz-version-id")
            .expect("copy version")
            .to_owned(),
    );
    let bucket = BucketName::parse("olcopy").unwrap();
    let copied_key = ObjectKey::parse("copied").unwrap();
    assert_eq!(
        h.meta
            .get_object_lock(&bucket, &copied_key, &copied_version)
            .await
            .unwrap(),
        cairn_types::ObjectLockState::default(),
        "COPY carries tags, not the source version's WORM capability"
    );
    assert_eq!(
        h.meta
            .get_object_tags(&bucket, &copied_key, &copied_version)
            .await
            .unwrap(),
        vec![("source".to_owned(), "yes".to_owned())]
    );

    let (status, explicit_headers, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("olcopy"),
                Some("explicit"),
                &[],
                &[
                    ("x-amz-copy-source", "/olcopy/source"),
                    ("x-amz-object-lock-mode", "GOVERNANCE"),
                    (
                        "x-amz-object-lock-retain-until-date",
                        "2099-01-01T00:00:00Z",
                    ),
                    ("x-amz-object-lock-legal-hold", "ON"),
                ],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let explicit_version = VersionId::from_string(
        header(&explicit_headers, "x-amz-version-id")
            .expect("copy version")
            .to_owned(),
    );
    let state = h
        .meta
        .get_object_lock(
            &bucket,
            &ObjectKey::parse("explicit").unwrap(),
            &explicit_version,
        )
        .await
        .unwrap();
    assert_eq!(
        state.retention.unwrap().mode,
        cairn_types::ObjectLockMode::Governance
    );
    assert!(state.legal_hold);
}

/// COMPLIANCE retention can never be deleted or weakened before it expires — not even with the
/// governance-bypass header.
#[tokio::test]
async fn object_lock_compliance_is_immutable() {
    let h = harness().await;
    let v = lock_bucket_with_object(&h, "compl", "doc").await;

    // Apply a COMPLIANCE retention far in the future.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("compl"),
                Some("doc"),
                &[("retention", ""), ("versionId", &v)],
                &[],
                retention_body("COMPLIANCE", "2099-01-01T00:00:00Z"),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "set compliance retention");

    // Permanent version delete is denied.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("compl"),
                Some("doc"),
                &[("versionId", &v)],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "compliance blocks delete");

    // Even WITH the bypass header it stays denied (compliance is never bypassable).
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("compl"),
                Some("doc"),
                &[("versionId", &v)],
                &[("x-amz-bypass-governance-retention", "true")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::FORBIDDEN,
        "compliance ignores bypass header"
    );

    // Shortening the COMPLIANCE retention is denied too.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("compl"),
                Some("doc"),
                &[("retention", ""), ("versionId", &v)],
                &[],
                retention_body("COMPLIANCE", "2030-01-01T00:00:00Z"),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "compliance cannot be shortened");
}

/// GOVERNANCE retention blocks a permanent delete, but the bypass header (with permission) lifts it.
#[tokio::test]
async fn object_lock_governance_bypass() {
    let h = harness().await;
    let v = lock_bucket_with_object(&h, "gov", "doc").await;

    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("gov"),
                Some("doc"),
                &[("retention", ""), ("versionId", &v)],
                &[],
                retention_body("GOVERNANCE", "2099-01-01T00:00:00Z"),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Without the bypass header: denied.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("gov"),
                Some("doc"),
                &[("versionId", &v)],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::FORBIDDEN,
        "governance blocks without bypass"
    );

    // With the bypass header (AllowAll authz grants the action): permitted.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("gov"),
                Some("doc"),
                &[("versionId", &v)],
                &[("x-amz-bypass-governance-retention", "true")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT, "governance delete with bypass");
}

#[tokio::test]
async fn denied_bypass_capability_does_not_reject_an_unprotected_delete() {
    let h = harness_with_authz(Arc::new(DenyGovernanceBypass)).await;
    create_lock_bucket(&h, "govcap").await;

    let (status, headers, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("govcap"),
                Some("unlocked"),
                &[],
                &[],
                b"x".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let version = header(&headers, "x-amz-version-id").unwrap();
    let (status, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("govcap"),
                Some("unlocked"),
                &[("versionId", version)],
                &[("x-amz-bypass-governance-retention", "true")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NO_CONTENT,
        "an unused, denied bypass capability must not reject an otherwise valid delete"
    );

    let (status, headers, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("govcap"),
                Some("bad-header"),
                &[],
                &[],
                b"x".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let version = header(&headers, "x-amz-version-id").unwrap().to_owned();
    let (status, _, response) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("govcap"),
                Some("bad-header"),
                &[("versionId", version.as_str())],
                &[("x-amz-bypass-governance-retention", "not-a-boolean")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        String::from_utf8(response)
            .unwrap()
            .contains("<Code>InvalidArgument</Code>")
    );

    let (status, headers, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("govcap"),
                Some("governed"),
                &[],
                &[
                    ("x-amz-object-lock-mode", "GOVERNANCE"),
                    (
                        "x-amz-object-lock-retain-until-date",
                        "2099-01-01T00:00:00Z",
                    ),
                ],
                b"x".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let version = header(&headers, "x-amz-version-id").unwrap();
    let (status, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("govcap"),
                Some("governed"),
                &[("versionId", version)],
                &[("x-amz-bypass-governance-retention", "true")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "the Writer must consume the denied capability when governance protection is active"
    );
}

/// Legal hold blocks a permanent delete regardless of retention, and releasing it re-enables delete.
#[tokio::test]
async fn object_lock_legal_hold_blocks_then_releases() {
    let h = harness().await;
    let v = lock_bucket_with_object(&h, "lhold", "doc").await;

    // Turn legal hold ON.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("lhold"),
                Some("doc"),
                &[("legal-hold", ""), ("versionId", &v)],
                &[],
                b"<LegalHold><Status>ON</Status></LegalHold>".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Delete denied while held — even with the governance-bypass header.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("lhold"),
                Some("doc"),
                &[("versionId", &v)],
                &[("x-amz-bypass-governance-retention", "true")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "legal hold blocks delete");

    // Release it.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("lhold"),
                Some("doc"),
                &[("legal-hold", ""), ("versionId", &v)],
                &[],
                b"<LegalHold><Status>OFF</Status></LegalHold>".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Now the delete succeeds.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("lhold"),
                Some("doc"),
                &[("versionId", &v)],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::NO_CONTENT,
        "delete after legal-hold release"
    );
}

#[tokio::test]
async fn object_lock_bulk_delete_reports_protected_versions_per_key() {
    let h = harness().await;
    create_lock_bucket(&h, "olbulk").await;
    let mut versions = Vec::new();
    for (key, headers) in [
        (
            "protected",
            vec![
                ("x-amz-object-lock-mode", "COMPLIANCE"),
                (
                    "x-amz-object-lock-retain-until-date",
                    "2099-01-01T00:00:00Z",
                ),
            ],
        ),
        ("unlocked", Vec::new()),
    ] {
        let (status, response_headers, _) = drain(
            send(
                &h.svc,
                req(
                    Method::PUT,
                    Some("olbulk"),
                    Some(key),
                    &[],
                    &headers,
                    b"x".to_vec(),
                ),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        versions.push((
            key,
            header(&response_headers, "x-amz-version-id")
                .unwrap()
                .to_owned(),
        ));
    }
    let xml = format!(
        "<Delete><Object><Key>protected</Key><VersionId>{}</VersionId></Object>\
         <Object><Key>unlocked</Key><VersionId>{}</VersionId></Object></Delete>",
        versions[0].1, versions[1].1
    );
    let (status, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("olbulk"),
                None,
                &[("delete", "")],
                &[],
                xml.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let body = String::from_utf8(body).unwrap();
    assert!(
        body.contains("<Key>protected</Key>") && body.contains("<Code>AccessDenied</Code>"),
        "{body}"
    );
    assert!(
        body.contains("<Deleted><Key>unlocked</Key>"),
        "the unlocked sibling must still be deleted: {body}"
    );

    let bucket = BucketName::parse("olbulk").unwrap();
    assert!(
        h.meta
            .get_version(
                &bucket,
                &ObjectKey::parse("protected").unwrap(),
                &VersionId::from_string(versions[0].1.clone()),
            )
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        h.meta
            .get_version(
                &bucket,
                &ObjectKey::parse("unlocked").unwrap(),
                &VersionId::from_string(versions[1].1.clone()),
            )
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn object_lock_bulk_delete_keeps_corrupt_state_internal_and_opaque() {
    let (h, concrete_meta) = in_memory_harness().await;
    create_lock_bucket(&h, "olbulk-corrupt").await;
    let (status, headers, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("olbulk-corrupt"),
                Some("protected"),
                &[],
                &[],
                b"x".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let version = header(&headers, "x-amz-version-id").unwrap().to_owned();
    let bucket = BucketName::parse("olbulk-corrupt").unwrap();
    concrete_meta.install_raw_object_lock_configuration(
        &bucket,
        serde_json::to_string(&cairn_types::ObjectLockConfiguration {
            enabled: false,
            default_retention: None,
        })
        .unwrap(),
    );

    let delete = format!(
        "<Delete><Object><Key>protected</Key><VersionId>{version}</VersionId></Object></Delete>"
    );
    let (status, _, response) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("olbulk-corrupt"),
                None,
                &[("delete", "")],
                &[],
                delete.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "DeleteObjects reports failures per key"
    );
    let response = String::from_utf8(response).unwrap();
    assert!(
        response.contains("<Code>InternalError</Code>"),
        "{response}"
    );
    assert!(
        response.contains("We encountered an internal error. Please try again."),
        "{response}"
    );
    assert!(
        !response.contains("invalid object lock")
            && !response.contains("invalid stored Object Lock"),
        "internal durable-state detail leaked: {response}"
    );
    assert!(
        h.meta
            .get_version(
                &bucket,
                &ObjectKey::parse("protected").unwrap(),
                &VersionId::from_string(version),
            )
            .await
            .unwrap()
            .is_some(),
        "corrupt Object Lock state must fail closed"
    );
}

/// A bucket default retention is stamped onto new objects, surfaced by GET ?retention and echoed
/// on HEAD; and an over-the-wire GET ?legal-hold round-trips.
#[tokio::test]
async fn object_lock_default_retention_stamped_and_echoed() {
    let h = harness().await;
    // Create lock-enabled bucket (no object yet).
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("def"),
                None,
                &[],
                &[("x-amz-bucket-object-lock-enabled", "true")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Configure a default GOVERNANCE retention of 30 days.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("def"),
                None,
                &[("object-lock", "")],
                &[],
                b"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled>\
                  <Rule><DefaultRetention><Mode>GOVERNANCE</Mode><Days>30</Days></DefaultRetention>\
                  </Rule></ObjectLockConfiguration>"
                    .to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "set default retention");

    // PUT an object — default retention is stamped.
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("def"), Some("d"), &[], &[], b"x".to_vec()),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let v = header(&hdrs, "x-amz-version-id").unwrap().to_owned();

    // GET ?retention shows a GOVERNANCE retention.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("def"),
                Some("d"),
                &[("retention", ""), ("versionId", &v)],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let xml = String::from_utf8(body).unwrap();
    assert!(
        xml.contains("<Mode>GOVERNANCE</Mode>"),
        "default retention surfaced: {xml}"
    );

    // HEAD echoes the lock headers.
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(Method::HEAD, Some("def"), Some("d"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(header(&hdrs, "x-amz-object-lock-mode"), Some("GOVERNANCE"));
    assert_eq!(header(&hdrs, "x-amz-object-lock-legal-hold"), Some("OFF"));

    // And the default retention blocks an unbypassed permanent delete.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("def"),
                Some("d"),
                &[("versionId", &v)],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "default retention blocks delete");
}

#[tokio::test]
async fn object_lock_retention_starts_at_commit_and_expired_explicit_intent_cleans_up() {
    let (h, _, clock) = in_memory_harness_with_clock().await;
    create_lock_bucket(&h, "olslow").await;
    let (status, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("olslow"),
                None,
                &[("object-lock", "")],
                &[],
                default_retention_body("GOVERNANCE", "Days", 1),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Advance the injected clock while the body is being consumed. The default must start after
    // staging, when the new version is ready for the Writer, rather than at request admission.
    let (request, _) = req(
        Method::PUT,
        Some("olslow"),
        Some("defaulted"),
        &[],
        &[],
        Vec::new(),
    );
    let body_clock = clock.clone();
    let body: cairn_types::BodyStream = Box::pin(futures_util::stream::once(async move {
        body_clock.advance_secs(2 * 86_400);
        Ok(Bytes::from_static(b"slow upload"))
    }));
    let (status, headers, _) = drain(send(&h.svc, (request, body)).await).await;
    assert_eq!(status, StatusCode::OK);
    let commit_time = clock.now();
    let version = VersionId::from_string(
        header(&headers, "x-amz-version-id")
            .expect("version id")
            .to_owned(),
    );
    let bucket = BucketName::parse("olslow").unwrap();
    let lock = h
        .meta
        .get_object_lock(&bucket, &ObjectKey::parse("defaulted").unwrap(), &version)
        .await
        .unwrap();
    assert_eq!(
        lock.retention.unwrap().retain_until,
        commit_time.plus_secs(86_400),
        "time spent staging must not consume the default-retention period"
    );

    // An explicit deadline can be valid when the request begins yet lapse while a slow body is
    // staged. The Writer rechecks it against the commit timestamp; the protocol returns a typed
    // client error, installs no version, and removes the rejected staged artifact.
    let before_files = blob_file_count(h._dir.path());
    let deadline = cairn_xml::format_iso8601(clock.now().plus_secs(86_400));
    let (request, _) = req(
        Method::PUT,
        Some("olslow"),
        Some("expired"),
        &[],
        &[
            ("x-amz-object-lock-mode", "GOVERNANCE"),
            ("x-amz-object-lock-retain-until-date", deadline.as_str()),
        ],
        Vec::new(),
    );
    let body_clock = clock.clone();
    let body: cairn_types::BodyStream = Box::pin(futures_util::stream::once(async move {
        body_clock.advance_secs(2 * 86_400);
        Ok(Bytes::from_static(b"must not commit"))
    }));
    let (status, _, response) = drain(send(&h.svc, (request, body)).await).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        String::from_utf8(response)
            .unwrap()
            .contains("<Code>InvalidArgument</Code>")
    );
    assert!(
        h.meta
            .current_version(&bucket, &ObjectKey::parse("expired").unwrap())
            .await
            .unwrap()
            .is_none()
    );
    h.settle_recovery().await;
    assert_eq!(
        blob_file_count(h._dir.path()),
        before_files,
        "a post-stage retention rejection leaked its staged blob"
    );
}

#[tokio::test]
async fn multipart_completion_atomically_installs_pinned_tags_and_lock_intent() {
    let h = harness().await;
    create_lock_bucket(&h, "olmpu").await;

    // Initiation pins explicit legal hold and tags, but deliberately has no explicit retention.
    // The default configured afterwards must therefore be resolved at completion.
    let upload_id = initiate(
        &h.svc,
        "olmpu",
        "defaulted",
        &[
            ("x-amz-object-lock-legal-hold", "ON"),
            ("x-amz-tagging", "kind=defaulted"),
        ],
    )
    .await;
    let (status, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("olmpu"),
                None,
                &[("object-lock", "")],
                &[],
                default_retention_body("COMPLIANCE", "Days", 2),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let etag = upload_part(
        &h.svc,
        "olmpu",
        "defaulted",
        &upload_id,
        1,
        b"one-part".to_vec(),
    )
    .await;
    let (status, headers, _) =
        complete(&h.svc, "olmpu", "defaulted", &upload_id, &[(1, &etag)]).await;
    assert_eq!(status, StatusCode::OK);
    let version = VersionId::from_string(
        header(&headers, "x-amz-version-id")
            .expect("multipart version")
            .to_owned(),
    );
    let bucket = BucketName::parse("olmpu").unwrap();
    let key = ObjectKey::parse("defaulted").unwrap();
    let state = h
        .meta
        .get_object_lock(&bucket, &key, &version)
        .await
        .unwrap();
    assert_eq!(
        state.retention.unwrap().mode,
        cairn_types::ObjectLockMode::Compliance,
        "the completion-time default is applied"
    );
    assert!(state.legal_hold);
    assert_eq!(
        h.meta
            .get_object_tags(&bucket, &key, &version)
            .await
            .unwrap(),
        vec![("kind".to_owned(), "defaulted".to_owned())]
    );

    // Explicit retention pinned at initiation wins over that bucket default.
    let explicit_upload = initiate(
        &h.svc,
        "olmpu",
        "explicit",
        &[
            ("x-amz-object-lock-mode", "GOVERNANCE"),
            (
                "x-amz-object-lock-retain-until-date",
                "2099-01-01T00:00:00Z",
            ),
            ("x-amz-tagging", "kind=explicit"),
        ],
    )
    .await;
    let explicit_etag = upload_part(
        &h.svc,
        "olmpu",
        "explicit",
        &explicit_upload,
        1,
        b"one-part".to_vec(),
    )
    .await;
    let (status, headers, _) = complete(
        &h.svc,
        "olmpu",
        "explicit",
        &explicit_upload,
        &[(1, &explicit_etag)],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let version = VersionId::from_string(
        header(&headers, "x-amz-version-id")
            .expect("multipart version")
            .to_owned(),
    );
    let state = h
        .meta
        .get_object_lock(&bucket, &ObjectKey::parse("explicit").unwrap(), &version)
        .await
        .unwrap();
    assert_eq!(
        state.retention.unwrap().mode,
        cairn_types::ObjectLockMode::Governance
    );
}

/// Default retention has positive, explicit maxima. Invalid replacements are `InvalidArgument`
/// and leave the last valid durable configuration unchanged.
#[tokio::test]
async fn object_lock_default_retention_bounds_are_atomic() {
    let h = harness().await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("bounds"),
                None,
                &[],
                &[("x-amz-bucket-object-lock-enabled", "true")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    for (unit, maximum) in [
        ("Days", cairn_types::DefaultRetention::MAX_DAYS),
        ("Years", cairn_types::DefaultRetention::MAX_YEARS),
    ] {
        let (st, _, _) = drain(
            send(
                &h.svc,
                req(
                    Method::PUT,
                    Some("bounds"),
                    None,
                    &[("object-lock", "")],
                    &[],
                    default_retention_body("GOVERNANCE", unit, maximum),
                ),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{unit} maximum must be accepted");

        for invalid in [0, maximum + 1] {
            let (st, _, body) = drain(
                send(
                    &h.svc,
                    req(
                        Method::PUT,
                        Some("bounds"),
                        None,
                        &[("object-lock", "")],
                        &[],
                        default_retention_body("GOVERNANCE", unit, invalid),
                    ),
                )
                .await,
            )
            .await;
            assert_eq!(
                st,
                StatusCode::BAD_REQUEST,
                "{unit}={invalid} must be rejected"
            );
            let body = String::from_utf8(body).unwrap();
            assert!(
                body.contains("<Code>InvalidArgument</Code>"),
                "wrong S3 error for {unit}={invalid}: {body}"
            );
        }

        let (st, _, body) = drain(
            send(
                &h.svc,
                req(
                    Method::GET,
                    Some("bounds"),
                    None,
                    &[("object-lock", "")],
                    &[],
                    vec![],
                ),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let body = String::from_utf8(body).unwrap();
        assert!(
            body.contains(&format!("<{unit}>{maximum}</{unit}>")),
            "failed replacement changed the durable config: {body}"
        );
    }
}

/// An unsupported period already present in metadata must block new protected writes and
/// permanent deletes, but replacing the bucket configuration remains available for repair.
#[tokio::test]
async fn invalid_stored_default_retention_fails_closed_and_is_repairable() {
    let (h, concrete_meta) = in_memory_harness().await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("repair"),
                None,
                &[],
                &[("x-amz-bucket-object-lock-enabled", "true")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Create an unlocked historical version before injecting the invalid durable document.
    let (st, headers, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("repair"),
                Some("old"),
                &[],
                &[],
                b"old".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let old_version = header(&headers, "x-amz-version-id").unwrap().to_owned();

    let bucket = BucketName::parse("repair").unwrap();
    let invalid = cairn_types::ObjectLockConfiguration {
        enabled: true,
        default_retention: Some(cairn_types::DefaultRetention {
            mode: cairn_types::ObjectLockMode::Governance,
            period: cairn_types::RetentionPeriod::Years(u32::MAX),
        }),
    };
    concrete_meta
        .install_raw_object_lock_configuration(&bucket, serde_json::to_string(&invalid).unwrap());

    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("repair"),
                Some("new"),
                &[],
                &[],
                b"must-not-commit".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(
        String::from_utf8(body)
            .unwrap()
            .contains("<Code>InternalError</Code>")
    );
    assert!(
        h.meta
            .current_version(&bucket, &ObjectKey::parse("new").unwrap())
            .await
            .unwrap()
            .is_none(),
        "invalid stored retention committed an unlocked object"
    );

    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("repair"),
                Some("old"),
                &[("versionId", &old_version)],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::INTERNAL_SERVER_ERROR,
        "corrupt lock config must block permanent deletion"
    );
    assert!(
        h.meta
            .get_version(
                &bucket,
                &ObjectKey::parse("old").unwrap(),
                &cairn_types::VersionId::from_string(old_version.clone()),
            )
            .await
            .unwrap()
            .is_some()
    );

    // The repair path parses only the replacement, so it is not blocked by the corrupt old doc.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("repair"),
                None,
                &[("object-lock", "")],
                &[],
                default_retention_body("GOVERNANCE", "Days", 1),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "valid replacement must repair config");

    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("repair"),
                Some("old"),
                &[("versionId", &old_version)],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT, "delete works after repair");
}

#[tokio::test]
async fn disabled_stored_object_lock_configuration_is_corrupt_not_absent() {
    let (h, concrete_meta) = in_memory_harness().await;
    create_lock_bucket(&h, "disabled-row").await;
    let (status, headers, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("disabled-row"),
                Some("old"),
                &[],
                &[],
                b"old".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let old_version = header(&headers, "x-amz-version-id").unwrap().to_owned();
    let bucket = BucketName::parse("disabled-row").unwrap();
    concrete_meta.install_raw_object_lock_configuration(
        &bucket,
        serde_json::to_string(&cairn_types::ObjectLockConfiguration {
            enabled: false,
            default_retention: None,
        })
        .unwrap(),
    );

    // A present-but-disabled row is malformed immutable security state. It must never look like a
    // bucket that simply lacks Object Lock.
    let (status, _, response) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("disabled-row"),
                None,
                &[("object-lock", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    let response = String::from_utf8(response).unwrap();
    assert!(response.contains("<Code>InternalError</Code>"));
    assert!(!response.contains("invalid stored Object Lock configuration"));

    let (status, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("disabled-row"),
                Some("new"),
                &[],
                &[],
                b"must-not-commit".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(
        h.meta
            .current_version(&bucket, &ObjectKey::parse("new").unwrap())
            .await
            .unwrap()
            .is_none()
    );

    let (status, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("disabled-row"),
                Some("old"),
                &[("versionId", old_version.as_str())],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(
        h.meta
            .get_version(
                &bucket,
                &ObjectKey::parse("old").unwrap(),
                &VersionId::from_string(old_version),
            )
            .await
            .unwrap()
            .is_some()
    );

    // The specialized configuration mutation deliberately remains the repair seam.
    let (status, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("disabled-row"),
                None,
                &[("object-lock", "")],
                &[],
                b"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled>\
                  </ObjectLockConfiguration>"
                    .to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
}

/// Retention requires a lock-enabled bucket; object-lock config requires versioning.
#[tokio::test]
async fn object_lock_guards() {
    let h = harness().await;
    // A plain (non-lock) bucket.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("plain"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("plain"),
                Some("k"),
                &[],
                &[],
                b"x".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let _ = hdrs;

    // PUT ?retention on a non-lock bucket -> 400 InvalidRequest.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("plain"),
                Some("k"),
                &[("retention", "")],
                &[],
                retention_body("GOVERNANCE", "2099-01-01T00:00:00Z"),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "retention needs a lock-enabled bucket"
    );

    // Object Lock can be enabled only by bucket creation; a later enable attempt is an
    // InvalidBucketState conflict even if the caller first enabled versioning.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("plain"),
                None,
                &[("versioning", "")],
                &[],
                b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"
                    .to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("plain"),
                None,
                &[("object-lock", "")],
                &[],
                b"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled>\
                  </ObjectLockConfiguration>"
                    .to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "Object Lock cannot be enabled after bucket creation"
    );
}

#[tokio::test]
async fn object_lock_enablement_and_required_versioning_are_immutable() {
    let h = harness().await;
    create_lock_bucket(&h, "olimmutable").await;

    for body in [
        b"<ObjectLockConfiguration></ObjectLockConfiguration>".to_vec(),
        b"<ObjectLockConfiguration><ObjectLockEnabled>Disabled</ObjectLockEnabled>\
          </ObjectLockConfiguration>"
            .to_vec(),
    ] {
        let (status, _, _) = drain(
            send(
                &h.svc,
                req(
                    Method::PUT,
                    Some("olimmutable"),
                    None,
                    &[("object-lock", "")],
                    &[],
                    body,
                ),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    let (status, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("olimmutable"),
                None,
                &[("versioning", "")],
                &[],
                b"<VersioningConfiguration><Status>Suspended</Status>\
                  </VersioningConfiguration>"
                    .to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(
        String::from_utf8(body)
            .unwrap()
            .contains("<Code>InvalidBucketState</Code>")
    );

    let (status, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("olimmutable"),
                None,
                &[("object-lock", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        String::from_utf8(body)
            .unwrap()
            .contains("<ObjectLockEnabled>Enabled</ObjectLockEnabled>")
    );
}

// ===========================================================================================
// Webhook event notifications (ARCH 20-style): emission on object events
// ===========================================================================================

use cairn_types::notification::{NotificationConfig, WebhookEndpoint};

async fn set_notifications(
    meta: &Arc<dyn MetadataStore>,
    bucket: &str,
    endpoints: Vec<WebhookEndpoint>,
) {
    let config = NotificationConfig { endpoints };
    meta.submit(cairn_types::Mutation::SetBucketConfig {
        bucket: BucketName::parse(bucket).unwrap(),
        aspect: cairn_types::bucket::ConfigAspect::Notification,
        doc: Some(cairn_types::bucket::ConfigDoc(
            serde_json::to_string(&config).unwrap(),
        )),
    })
    .await
    .unwrap();
}

fn endpoint(id: &str, events: &[&str], prefix: Option<&str>) -> WebhookEndpoint {
    WebhookEndpoint {
        id: id.to_owned(),
        url: "http://sink.test/hook".to_owned(),
        events: events.iter().map(|s| (*s).to_owned()).collect(),
        prefix: prefix.map(str::to_owned),
        suffix: None,
        secret: None,
    }
}

/// A PUT and a DELETE on a notification-configured bucket enqueue the matching events with the
/// S3-event-record JSON shape; a non-matching prefix is filtered out.
#[tokio::test]
async fn webhook_events_emitted_on_put_and_delete() {
    let h = harness().await;
    let now = cairn_types::Timestamp::from_secs(2_000_000_000); // TestClock default is fixed; due immediately.

    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("evbucket"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    // Two endpoints: one catches everything, one only the "logs/" prefix.
    set_notifications(
        &h.meta,
        "evbucket",
        vec![
            endpoint("all", &["s3:ObjectCreated:*", "s3:ObjectRemoved:*"], None),
            endpoint("logs", &["s3:ObjectCreated:*"], Some("logs/")),
        ],
    )
    .await;

    // PUT a key NOT under logs/ — only the "all" endpoint matches.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("evbucket"),
                Some("data.txt"),
                &[],
                &[],
                b"hi".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let due = h.meta.list_due_webhooks(100, now).await.unwrap();
    assert_eq!(
        due.len(),
        1,
        "only the catch-all endpoint matched the non-logs key"
    );
    let e = &due[0];
    assert_eq!(e.endpoint_id, "all");
    assert!(matches!(
        e.event,
        cairn_types::notification::EventKind::ObjectCreatedPut
    ));
    // Payload is the S3 event-record JSON.
    let v: serde_json::Value = serde_json::from_str(&e.payload).unwrap();
    assert_eq!(v["Records"][0]["eventName"], "s3:ObjectCreated:Put");
    assert_eq!(v["Records"][0]["s3"]["bucket"]["name"], "evbucket");
    assert_eq!(v["Records"][0]["s3"]["object"]["key"], "data.txt");

    // PUT under logs/ — BOTH endpoints match → two new entries.
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("evbucket"),
                Some("logs/a.log"),
                &[],
                &[],
                b"x".to_vec(),
            ),
        )
        .await,
    )
    .await;
    let due = h.meta.list_due_webhooks(100, now).await.unwrap();
    let logs_entries: Vec<_> = due
        .iter()
        .filter(|e| e.key.as_str() == "logs/a.log")
        .collect();
    assert_eq!(
        logs_entries.len(),
        2,
        "both endpoints matched the logs/ key"
    );

    // DELETE the data.txt key (unversioned bucket → ObjectRemoved:Delete) — only "all" subscribes.
    drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("evbucket"),
                Some("data.txt"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    let removed: Vec<_> = h
        .meta
        .list_due_webhooks(100, now)
        .await
        .unwrap()
        .into_iter()
        .filter(|e| {
            matches!(
                e.event,
                cairn_types::notification::EventKind::ObjectRemovedDelete
            )
        })
        .collect();
    assert_eq!(removed.len(), 1, "delete emitted one ObjectRemoved event");
    assert_eq!(removed[0].endpoint_id, "all");
}

/// A bucket with no notification config emits nothing (the common, zero-overhead path).
#[tokio::test]
async fn no_webhook_config_emits_nothing() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("plainb"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("plainb"),
                Some("k"),
                &[],
                &[],
                b"x".to_vec(),
            ),
        )
        .await,
    )
    .await;
    let due = h
        .meta
        .list_due_webhooks(100, cairn_types::Timestamp::from_secs(2_000_000_000))
        .await
        .unwrap();
    assert!(
        due.is_empty(),
        "no notifications configured → no events enqueued"
    );
}

// ===========================================================================================
// STS session credentials: the owner/admin short-circuit is suppressed (ARCH 14)
// ===========================================================================================

/// A session principal for `user` carrying an optional scoped policy (always least-privilege:
/// Member role, `is_session = true`).
fn session_of(user: &str, policy: Option<std::sync::Arc<cairn_types::authz::Policy>>) -> Principal {
    Principal {
        user_id: UserId(user.to_owned()),
        display_name: user.to_owned(),
        access_key_id: format!("{user}-session"),
        role: Role::Member,
        method: AuthMethod::SigV4Header,
        chunk_signing: None,
        user_policy: policy,
        is_session: true,
    }
}

/// Account-level S3 operations still pass through the identity-policy boundary. In particular, a
/// temporary session has no authenticated-user baseline for listing or creating buckets, while an
/// explicit scoped grant can authorize exactly those operations. Long-term users retain Cairn's
/// authenticated baseline, but a matching identity Deny still overrides it (ARCH 14/15).
#[tokio::test]
async fn service_actions_honor_session_scope_and_identity_denies() {
    let h = harness_with_authz(Arc::new(cairn_authz::PolicyEngine)).await;

    let status = |response: (StatusCode, Vec<(String, String)>, Vec<u8>)| response.0;

    // Regression: the old service-level paths checked only that a principal existed, so an
    // unscoped session could enumerate and create buckets despite its least-privilege contract.
    assert_eq!(
        status(
            drain(
                send(
                    &h.svc,
                    req_with_principal(
                        Method::GET,
                        None,
                        None,
                        &[],
                        &[],
                        vec![],
                        session_of("parent", None),
                    ),
                )
                .await,
            )
            .await,
        ),
        StatusCode::FORBIDDEN,
        "an unscoped session cannot list buckets"
    );
    assert_eq!(
        status(
            drain(
                send(
                    &h.svc,
                    req_with_principal(
                        Method::PUT,
                        Some("session-denied-create"),
                        None,
                        &[],
                        &[],
                        vec![],
                        session_of("parent", None),
                    ),
                )
                .await,
            )
            .await,
        ),
        StatusCode::FORBIDDEN,
        "an unscoped session cannot create a bucket"
    );
    assert!(
        h.meta
            .get_bucket(&BucketName::parse("session-denied-create").unwrap())
            .await
            .unwrap()
            .is_none(),
        "authorization runs before the create mutation"
    );

    let scoped = cairn_authz::parse_user_policy(
        r#"{"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":"s3:ListAllMyBuckets","Resource":"*","Condition":{"IpAddress":{"aws:SourceIp":"127.0.0.1/32"},"Bool":{"aws:SecureTransport":"false"},"DateEquals":{"aws:CurrentTime":"1700000000"}}},
            {"Effect":"Allow","Action":"s3:CreateBucket","Resource":"arn:aws:s3:::session-allowed-create","Condition":{"IpAddress":{"aws:SourceIp":"127.0.0.1/32"},"Bool":{"aws:SecureTransport":"false"},"DateEquals":{"aws:CurrentTime":"1700000000"}}}
        ]}"#,
    )
    .unwrap();
    assert_eq!(
        status(
            drain(
                send(
                    &h.svc,
                    req_with_principal(
                        Method::GET,
                        None,
                        None,
                        &[],
                        &[],
                        vec![],
                        session_of("parent", Some(std::sync::Arc::new(scoped.clone()))),
                    ),
                )
                .await,
            )
            .await,
        ),
        StatusCode::OK,
        "a session can list when its own policy explicitly grants the service action"
    );
    assert_eq!(
        status(
            drain(
                send(
                    &h.svc,
                    req_with_principal(
                        Method::PUT,
                        Some("session-allowed-create"),
                        None,
                        &[],
                        &[],
                        vec![],
                        session_of("parent", Some(std::sync::Arc::new(scoped.clone()))),
                    ),
                )
                .await,
            )
            .await,
        ),
        StatusCode::OK,
        "a session can create only the bucket its own policy grants"
    );
    assert_eq!(
        status(
            drain(
                send(
                    &h.svc,
                    req_with_principal(
                        Method::PUT,
                        Some("session-outside-scope"),
                        None,
                        &[],
                        &[],
                        vec![],
                        session_of("parent", Some(std::sync::Arc::new(scoped))),
                    ),
                )
                .await,
            )
            .await,
        ),
        StatusCode::FORBIDDEN,
        "a CreateBucket allow for one ARN cannot authorize a different bucket"
    );
    assert!(
        h.meta
            .get_bucket(&BucketName::parse("session-outside-scope").unwrap())
            .await
            .unwrap()
            .is_none()
    );

    // Preserve the pre-existing Cairn contract for ordinary long-term credentials: successful
    // authentication is the service-operation baseline unless an identity Deny matches.
    let baseline_member = member("baseline-member");
    assert_eq!(
        status(
            drain(
                send(
                    &h.svc,
                    req_with_principal(
                        Method::GET,
                        None,
                        None,
                        &[],
                        &[],
                        vec![],
                        baseline_member.clone(),
                    ),
                )
                .await,
            )
            .await,
        ),
        StatusCode::OK
    );
    assert_eq!(
        status(
            drain(
                send(
                    &h.svc,
                    req_with_principal(
                        Method::PUT,
                        Some("baseline-member-create"),
                        None,
                        &[],
                        &[],
                        vec![],
                        baseline_member,
                    ),
                )
                .await,
            )
            .await,
        ),
        StatusCode::OK
    );

    let member_deny = member_with_policy(
        "member-denied",
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:ListAllMyBuckets","Resource":"*","Condition":{"IpAddress":{"aws:SourceIp":"127.0.0.1/32"}}}]}"#,
    );
    assert_eq!(
        status(
            drain(
                send(
                    &h.svc,
                    req_with_principal(Method::GET, None, None, &[], &[], vec![], member_deny,),
                )
                .await
            )
            .await,
        ),
        StatusCode::FORBIDDEN,
        "a source-conditioned identity Deny binds an ordinary member's authenticated baseline"
    );

    let mut admin_deny = admin();
    admin_deny.user_policy = Some(std::sync::Arc::new(
        cairn_authz::parse_user_policy(
            r#"{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:CreateBucket","Resource":"arn:aws:s3:::admin-denied-create"}]}"#,
        )
        .unwrap(),
    ));
    assert_eq!(
        status(
            drain(
                send(
                    &h.svc,
                    req_with_principal(
                        Method::PUT,
                        Some("admin-denied-create"),
                        None,
                        &[],
                        &[],
                        vec![],
                        admin_deny,
                    ),
                )
                .await
            )
            .await,
        ),
        StatusCode::FORBIDDEN,
        "an identity Deny binds an administrator's authenticated baseline"
    );

    // Anonymous requests remain denied at the same service-level authorization choke point.
    let (mut anonymous_list, list_body) = req(Method::GET, None, None, &[], &[], vec![]);
    anonymous_list.principal = None;
    assert_eq!(
        status(drain(h.svc.handle(anonymous_list, list_body).await).await),
        StatusCode::FORBIDDEN
    );
    let (mut anonymous_create, create_body) = req(
        Method::PUT,
        Some("anonymous-denied-create"),
        None,
        &[],
        &[],
        vec![],
    );
    anonymous_create.principal = None;
    assert_eq!(
        status(drain(h.svc.handle(anonymous_create, create_body).await).await),
        StatusCode::FORBIDDEN
    );
}

/// A session derived from a bucket's owner does NOT inherit the owner short-circuit: with no scoped
/// grant it is denied, even though a plain (non-session) owner principal is allowed.
#[tokio::test]
async fn session_does_not_inherit_owner_bypass() {
    let h = harness_with_authz(Arc::new(cairn_authz::PolicyEngine)).await;
    let owner = member("owner");

    // Owner creates a bucket and writes an object (owner short-circuit allows both).
    drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("ownerbkt"),
                None,
                &[],
                &[],
                vec![],
                owner.clone(),
            ),
        )
        .await,
    )
    .await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("ownerbkt"),
                Some("obj"),
                &[],
                &[],
                b"data".to_vec(),
                owner.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // A session for the SAME owner identity, but with no scoped policy, is denied (the owner
    // short-circuit is suppressed for sessions — least privilege).
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::GET,
                Some("ownerbkt"),
                Some("obj"),
                &[],
                &[],
                vec![],
                session_of("owner", None),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::FORBIDDEN,
        "session has no implicit owner access"
    );

    // Control: the plain (non-session) owner principal CAN read it (owner short-circuit applies).
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::GET,
                Some("ownerbkt"),
                Some("obj"),
                &[],
                &[],
                vec![],
                owner.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "the real owner still has access");

    // A session WITH a scoped policy granting the read is allowed — exactly what it was granted.
    let policy: cairn_types::authz::Policy = cairn_authz::parse_user_policy(
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::ownerbkt/*"}]}"#,
    )
    .unwrap();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::GET,
                Some("ownerbkt"),
                Some("obj"),
                &[],
                &[],
                vec![],
                session_of("owner", Some(std::sync::Arc::new(policy))),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::OK,
        "a session can do exactly what its scoped policy grants"
    );
}

/// Audit 2026-07: a real (non-preflight) cross-origin request carrying an Origin header must get
/// Access-Control-Allow-Origin/Expose-Headers/Vary on the RESPONSE, not just the OPTIONS preflight —
/// otherwise the browser blocks the response body even though the request succeeded.
#[tokio::test]
async fn cors_actual_request_gets_response_headers() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("corsc"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let cors = b"<CORSConfiguration><CORSRule>\
        <AllowedOrigin>https://app.example</AllowedOrigin>\
        <AllowedMethod>GET</AllowedMethod>\
        <ExposeHeader>ETag</ExposeHeader>\
        </CORSRule></CORSConfiguration>"
        .to_vec();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("corsc"), None, &[("cors", "")], &[], cors),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    // Store an object.
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("corsc"),
                Some("k"),
                &[],
                &[],
                b"hi".to_vec(),
            ),
        )
        .await,
    )
    .await;

    // A real cross-origin GET must carry the CORS response headers.
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("corsc"),
                Some("k"),
                &[],
                &[("origin", "https://app.example")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs, "access-control-allow-origin"),
        Some("https://app.example"),
        "actual cross-origin GET echoes the allowed origin"
    );
    assert_eq!(header(&hdrs, "vary"), Some("Origin"));
    assert_eq!(header(&hdrs, "access-control-expose-headers"), Some("ETag"));

    // A cross-origin request from a DISALLOWED origin gets no CORS headers.
    let (_, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("corsc"),
                Some("k"),
                &[],
                &[("origin", "https://evil.example")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(header(&hdrs, "access-control-allow-origin"), None);
}

// =================================================================================================
// Listing marker semantics (conformance/listing.py). S3 defines `marker` (v1) and `start-after`
// (v2) as the SAME exclusive parameter — "Amazon S3 starts listing AFTER this specified key" — and
// v1's `NextMarker` as the LAST key the page returned. Cairn had both halves inverted: an inclusive
// marker paired with a NextMarker naming the first key NOT returned. That pair is self-consistent,
// so Cairn's own pagination loop was duplicate-free and the defect stayed invisible; a client
// following the AWS contract (resume from the last key it saw) re-read one key per page boundary.
// These tests pin BOTH halves, since moving only one skips or duplicates a key.
// =================================================================================================

/// Create `bucket` and PUT each key with a one-byte body.
async fn seed_keys(h: &Harness, bucket: &str, keys: &[&str]) {
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some(bucket), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    for k in keys {
        let (st, _, _) = drain(
            send(
                &h.svc,
                req(Method::PUT, Some(bucket), Some(k), &[], &[], b"x".to_vec()),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
    }
}

/// GET the bucket listing with `query` and return the response body as a string.
async fn list_body(h: &Harness, bucket: &str, query: &[(&str, &str)]) -> String {
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(Method::GET, Some(bucket), None, query, &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    String::from_utf8(body).unwrap()
}

/// Every `<Key>` in a listing body, in document order.
fn keys_of(body: &str) -> Vec<String> {
    body.match_indices("<Key>")
        .map(|(i, _)| {
            let rest = &body[i + "<Key>".len()..];
            rest[..rest.find("</Key>").unwrap()].to_owned()
        })
        .collect()
}

#[tokio::test]
async fn v1_marker_is_exclusive_and_next_marker_is_the_last_key_returned() {
    let h = harness().await;
    let keys: Vec<String> = (0..10).map(|i| format!("k{i:02}")).collect();
    let refs: Vec<&str> = keys.iter().map(String::as_str).collect();
    seed_keys(&h, "v1mark", &refs).await;

    // NextMarker names the LAST key of the page, not the first key withheld.
    let page1 = list_body(&h, "v1mark", &[("max-keys", "3")]).await;
    assert_eq!(keys_of(&page1), ["k00", "k01", "k02"]);
    assert!(page1.contains("<IsTruncated>true</IsTruncated>"));
    assert_eq!(
        between(&page1, "<NextMarker>", "</NextMarker>"),
        "k02",
        "NextMarker is the last key returned, not the first one withheld: {page1}"
    );

    // `marker` is EXCLUSIVE: listing resumes strictly after the named key.
    let after = list_body(&h, "v1mark", &[("marker", "k04")]).await;
    assert_eq!(
        keys_of(&after),
        ["k05", "k06", "k07", "k08", "k09"],
        "marker=k04 must start at k05"
    );

    // The sharpest evidence the old behavior was wrong: `marker` and its v2 sibling `start-after`
    // are the same S3 parameter, so they must agree exactly.
    let start_after = list_body(&h, "v1mark", &[("list-type", "2"), ("start-after", "k04")]).await;
    assert_eq!(
        keys_of(&after),
        keys_of(&start_after),
        "v1 marker and v2 start-after must agree on exclusivity"
    );

    // The whole loop still returns every key exactly once, in order — the property that must not
    // regress while both halves move.
    let mut seen: Vec<String> = Vec::new();
    let mut marker: Option<String> = None;
    for _ in 0..25 {
        let body = match &marker {
            Some(m) => list_body(&h, "v1mark", &[("max-keys", "3"), ("marker", m)]).await,
            None => list_body(&h, "v1mark", &[("max-keys", "3")]).await,
        };
        seen.extend(keys_of(&body));
        if !body.contains("<IsTruncated>true</IsTruncated>") {
            break;
        }
        marker = Some(between(&body, "<NextMarker>", "</NextMarker>"));
    }
    assert_eq!(seen, keys, "v1 pagination returns every key exactly once");
}

#[tokio::test]
async fn v1_delimiter_pagination_advances_past_a_common_prefix() {
    let h = harness().await;
    seed_keys(
        &h,
        "v1delim",
        &[
            "a/b/c1.txt",
            "a/b/c2.txt",
            "a/d.txt",
            "b/e.txt",
            "m::n",
            "m::o",
        ],
    )
    .await;

    // The page is all CommonPrefixes, so NextMarker is the last PREFIX — the last entry returned in
    // result order, keys and prefixes interleaved.
    let page1 = list_body(&h, "v1delim", &[("delimiter", "/"), ("max-keys", "2")]).await;
    assert!(page1.contains("<Prefix>a/</Prefix>") && page1.contains("<Prefix>b/</Prefix>"));
    assert!(page1.contains("<IsTruncated>true</IsTruncated>"));
    let next = between(&page1, "<NextMarker>", "</NextMarker>");
    assert_eq!(next, "b/", "NextMarker is the last CommonPrefix returned");

    // Resuming from a prefix marker must skip the WHOLE group, not land on its first member —
    // otherwise `b/` is re-emitted every page and the listing never advances.
    let page2 = list_body(
        &h,
        "v1delim",
        &[
            ("delimiter", "/"),
            ("max-keys", "2"),
            ("marker", next.as_str()),
        ],
    )
    .await;
    assert_eq!(keys_of(&page2), ["m::n", "m::o"], "got: {page2}");
    assert!(
        !page2.contains("<Prefix>b/</Prefix>"),
        "the grouped prefix must not repeat: {page2}"
    );
}

#[tokio::test]
async fn start_after_naming_a_real_key_that_ends_in_the_delimiter_is_not_a_group_skip() {
    let h = harness().await;
    // `photos/` is a real (folder-marker) object here, and under `prefix=photos/` nothing rolls up,
    // so it is an ordinary key marker. Treating any marker that merely ENDS in the delimiter as a
    // group would swallow `photos/a.jpg`.
    seed_keys(&h, "folder", &["photos/", "photos/a.jpg", "photos/b.jpg"]).await;
    let body = list_body(
        &h,
        "folder",
        &[
            ("list-type", "2"),
            ("prefix", "photos/"),
            ("delimiter", "/"),
            ("start-after", "photos/"),
        ],
    )
    .await;
    assert_eq!(
        keys_of(&body),
        ["photos/a.jpg", "photos/b.jpg"],
        "a key marker that ends in the delimiter is not a group: {body}"
    );
}

#[tokio::test]
async fn list_object_versions_bare_key_marker_is_exclusive() {
    let h = harness().await;
    seed_keys(&h, "vermark", &["v1", "v2", "v3"]).await;

    // A bare `key-marker` (no version-id-marker) begins the results AFTER that key.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("vermark"),
                None,
                &[("versions", ""), ("key-marker", "v1")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let body = String::from_utf8(body).unwrap();
    assert_eq!(
        keys_of(&body),
        ["v2", "v3"],
        "a bare key-marker is exclusive: {body}"
    );
}

#[tokio::test]
async fn list_object_versions_paired_marker_still_resumes_within_a_key() {
    let h = harness().await;
    versioned_bucket(&h, "verpair").await;
    // Three versions of ONE key: paging must resume INSIDE the key, which is exactly what the
    // key-marker + version-id-marker PAIR means — and why the bare form's exclusivity must not
    // leak into it.
    for _ in 0..3 {
        drain(
            send(
                &h.svc,
                req(
                    Method::PUT,
                    Some("verpair"),
                    Some("k"),
                    &[],
                    &[],
                    b"x".to_vec(),
                ),
            )
            .await,
        )
        .await;
    }

    let page1 = list_body(&h, "verpair", &[("versions", ""), ("max-keys", "2")]).await;
    assert_eq!(keys_of(&page1).len(), 2, "page 1 holds two versions");
    let key_marker = between(&page1, "<NextKeyMarker>", "</NextKeyMarker>");
    let vid_marker = between(&page1, "<NextVersionIdMarker>", "</NextVersionIdMarker>");
    assert_eq!(key_marker, "k");
    assert!(!vid_marker.is_empty(), "the paired marker is emitted");

    let page2 = list_body(
        &h,
        "verpair",
        &[
            ("versions", ""),
            ("max-keys", "2"),
            ("key-marker", key_marker.as_str()),
            ("version-id-marker", vid_marker.as_str()),
        ],
    )
    .await;
    assert_eq!(
        keys_of(&page2).len(),
        1,
        "the paired marker resumes WITHIN the key, returning its last version: {page2}"
    );
}

/// An undecodable continuation token must be rejected, never folded into "no token": collapsing
/// invalid to absent silently restarts the listing at page 1, so a paginating consumer whose token
/// got truncated re-processes the bucket forever instead of failing.
#[tokio::test]
async fn undecodable_continuation_token_is_invalid_argument() {
    let h = harness().await;
    seed_keys(&h, "badtok", &["a", "b", "c"]).await;

    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("badtok"),
                None,
                &[
                    ("list-type", "2"),
                    ("continuation-token", "!!!not-base64!!!"),
                ],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "got: {st}");
    let body = String::from_utf8(body).unwrap();
    assert!(body.contains("<Code>InvalidArgument</Code>"), "{body}");
    assert!(
        !body.contains("<Key>a</Key>"),
        "a bad token must not silently restart the listing: {body}"
    );
}

#[tokio::test]
async fn list_objects_v2_echoes_start_after() {
    let h = harness().await;
    seed_keys(&h, "echosa", &["k1", "k2", "k3"]).await;
    let body = list_body(&h, "echosa", &[("list-type", "2"), ("start-after", "k1")]).await;
    assert!(
        body.contains("<StartAfter>k1</StartAfter>"),
        "S3 echoes StartAfter: {body}"
    );
    // Absent start-after emits no element at all.
    let body = list_body(&h, "echosa", &[("list-type", "2")]).await;
    assert!(!body.contains("<StartAfter>"), "{body}");
}

/// `max-parts=0` must not advertise a page the client can never leave: `LIMIT 0+1` marks the page
/// truncated while the page itself is emptied, so `IsTruncated=true` ships with no
/// NextPartNumberMarker and a client looping on IsTruncated spins or restarts at part 1.
#[tokio::test]
async fn list_parts_max_parts_zero_is_not_an_unterminable_page() {
    let h = harness().await;
    let (upload_id, _) = start_upload_with_part(&h, "mpzero", "obj.bin").await;

    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("mpzero"),
                Some("obj.bin"),
                &[("uploadId", upload_id.as_str()), ("max-parts", "0")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let body = String::from_utf8(body).unwrap();
    assert!(
        !body.contains("<Part>"),
        "max-parts=0 returns no parts: {body}"
    );
    assert!(
        !body.contains("<IsTruncated>true</IsTruncated>")
            || body.contains("<NextPartNumberMarker>"),
        "truncated with no marker is unterminable: {body}"
    );

    // The same strict parse the other page-size parameters get.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("mpzero"),
                Some("obj.bin"),
                &[("uploadId", upload_id.as_str()), ("max-parts", "abc")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert!(
        String::from_utf8(body)
            .unwrap()
            .contains("<Code>InvalidArgument</Code>")
    );
}

/// A version-scoped DELETE must report WHICH version it removed and whether that version was a
/// delete marker. Without both headers a client cannot confirm that the canonical undelete (DELETE
/// the delete marker and the object comes back) removed a marker rather than a data version.
#[tokio::test]
async fn version_scoped_delete_reports_delete_marker_and_version_id() {
    let h = harness().await;
    versioned_bucket(&h, "delhdr").await;
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("delhdr"),
                Some("obj"),
                &[],
                &[],
                b"data".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let data_version = header(&hdrs, "x-amz-version-id").unwrap().to_owned();

    // A plain DELETE creates a delete marker (this branch already set both headers).
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("delhdr"),
                Some("obj"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    assert_eq!(header(&hdrs, "x-amz-delete-marker"), Some("true"));
    let marker_version = header(&hdrs, "x-amz-version-id").unwrap().to_owned();

    // THE UNDELETE: removing the marker by version id must report that a MARKER was removed.
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("delhdr"),
                Some("obj"),
                &[("versionId", marker_version.as_str())],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    assert_eq!(
        header(&hdrs, "x-amz-delete-marker"),
        Some("true"),
        "the version removed WAS a delete marker"
    );
    assert_eq!(
        header(&hdrs, "x-amz-version-id"),
        Some(marker_version.as_str()),
        "the response names the version removed"
    );

    // Removing a real data version reports the same two headers, with the flag FALSE — the
    // distinction the client is asking for.
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("delhdr"),
                Some("obj"),
                &[("versionId", data_version.as_str())],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    assert_eq!(
        header(&hdrs, "x-amz-delete-marker"),
        Some("false"),
        "a data version is not a delete marker"
    );
    assert_eq!(
        header(&hdrs, "x-amz-version-id"),
        Some(data_version.as_str())
    );
}

/// Part ordering is a property of the request document alone and S3 validates it first. With the
/// checks interleaved, parts [(2, small), (1, small)] passed the ordering test at entry 0 and then
/// tripped the undersized test there — reporting EntityTooSmall for a request whose actual defect
/// is the ordering the client must fix first.
#[tokio::test]
async fn complete_multipart_reports_invalid_part_order_before_entity_too_small() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("mporder"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("mporder"),
                Some("obj.bin"),
                &[("uploads", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let upload_id = between(
        &String::from_utf8(body).unwrap(),
        "<UploadId>",
        "</UploadId>",
    );

    // Two SMALL parts: each would independently trip the 5 MiB non-final-part rule.
    let mut etags = Vec::new();
    for pn in ["1", "2"] {
        let (st, hdrs, _) = drain(
            send(
                &h.svc,
                req(
                    Method::PUT,
                    Some("mporder"),
                    Some("obj.bin"),
                    &[("uploadId", upload_id.as_str()), ("partNumber", pn)],
                    &[],
                    b"tiny".to_vec(),
                ),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        etags.push(header(&hdrs, "etag").unwrap().to_owned());
    }

    // Ask for them BACKWARDS. Both defects are present; S3 reports the ordering one.
    let xml = format!(
        "<CompleteMultipartUpload><Part><PartNumber>2</PartNumber><ETag>{}</ETag></Part>\
         <Part><PartNumber>1</PartNumber><ETag>{}</ETag></Part></CompleteMultipartUpload>",
        etags[1], etags[0]
    );
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("mporder"),
                Some("obj.bin"),
                &[("uploadId", upload_id.as_str())],
                &[],
                xml.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    let body = String::from_utf8(body).unwrap();
    assert!(
        body.contains("<Code>InvalidPartOrder</Code>"),
        "ordering is reported before size, got: {body}"
    );
}

/// PR #1 stripped the `aws-chunked` TRANSFER coding from the stored `content-encoding` on the PUT
/// path; the copy path kept its own header read and was missed. A stored `aws-chunked` makes every
/// later GET advertise a coding the response does not use.
#[tokio::test]
async fn copy_object_strips_aws_chunked_from_stored_content_encoding() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("cpenc"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("cpenc"),
                Some("src"),
                &[],
                &[],
                b"payload".to_vec(),
            ),
        )
        .await,
    )
    .await;

    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("cpenc"),
                Some("dst"),
                &[],
                &[
                    ("x-amz-copy-source", "/cpenc/src"),
                    ("x-amz-metadata-directive", "REPLACE"),
                    ("content-encoding", "aws-chunked,gzip"),
                ],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("cpenc"), Some("dst"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs, "content-encoding"),
        Some("gzip"),
        "the transfer coding is stripped, the real coding kept"
    );
}

/// RFC 7233: "If the selected representation is zero length, the byte-range-spec is unsatisfiable."
/// A suffix range selecting no bytes is equally unsatisfiable. Both answered 206 with a
/// self-contradictory `bytes 0-0/0` Content-Range before the fix.
#[tokio::test]
async fn suffix_range_selecting_no_bytes_is_invalid_range() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("rng"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("rng"),
                Some("empty.bin"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("rng"),
                Some("full.bin"),
                &[],
                &[],
                b"abcdefghij".to_vec(),
            ),
        )
        .await,
    )
    .await;

    // Any suffix against a zero-length representation.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("rng"),
                Some("empty.bin"),
                &[],
                &[("range", "bytes=-5")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::RANGE_NOT_SATISFIABLE, "suffix on empty");

    // A zero-length suffix against a non-empty object.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("rng"),
                Some("full.bin"),
                &[],
                &[("range", "bytes=-0")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::RANGE_NOT_SATISFIABLE, "bytes=-0");

    // The satisfiable suffix still works — the fix must not over-reject.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("rng"),
                Some("full.bin"),
                &[],
                &[("range", "bytes=-3")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::PARTIAL_CONTENT);
    assert_eq!(body, b"hij");
}

/// ARCH 26.3: mutating S3 data-plane ops are recorded in the audit log (actor + action + resource +
/// salient attributes), while reads are NOT. A PutObject records a `PutObject` entry naming the
/// bucket/key/actor and carrying the size + ETag; GET/HEAD/ListObjects add nothing; a DeleteObject
/// records a `DeleteObject` entry. Fails outright without the handler wiring (the log stays empty).
#[tokio::test]
async fn mutating_s3_ops_are_audited_and_reads_are_not() {
    let h = harness().await;

    // Create the bucket (bucket creation itself is a control-plane concern, not audited here).
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("audit-bkt"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        h.meta.list_activity(100).await.unwrap().is_empty(),
        "bucket create must not add an S3 audit entry"
    );

    // PUT an object -> one PutObject audit entry with the full salient attributes.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("audit-bkt"),
                Some("docs/a.txt"),
                &[],
                &[("content-type", "text/plain")],
                b"hello world".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let log = h.meta.list_activity(100).await.unwrap();
    assert_eq!(
        log.len(),
        1,
        "PutObject must record exactly one audit entry"
    );
    let put = &log[0];
    assert_eq!(put.action, "PutObject");
    assert_eq!(put.bucket.as_deref(), Some("audit-bkt"));
    assert_eq!(put.key.as_deref(), Some("docs/a.txt"));
    assert_eq!(put.size, Some(11));
    // ETag is stored unquoted; "hello world" -> md5 5eb63bbbe01eeed093cb22bb8f5acdc3.
    assert_eq!(
        put.etag.as_deref(),
        Some("5eb63bbbe01eeed093cb22bb8f5acdc3")
    );
    // The actor is the requester's access-key id (the admin principal's is "k").
    assert_eq!(put.actor.as_deref(), Some("k"));

    // Reads must NOT be audited: a GET, a HEAD, and a ListObjects add nothing to the log.
    for parts in [
        req(
            Method::GET,
            Some("audit-bkt"),
            Some("docs/a.txt"),
            &[],
            &[],
            vec![],
        ),
        req(
            Method::HEAD,
            Some("audit-bkt"),
            Some("docs/a.txt"),
            &[],
            &[],
            vec![],
        ),
        req(Method::GET, Some("audit-bkt"), None, &[], &[], vec![]),
    ] {
        let (st, _, _) = drain(send(&h.svc, parts).await).await;
        assert_eq!(st, StatusCode::OK);
    }
    assert_eq!(
        h.meta.list_activity(100).await.unwrap().len(),
        1,
        "reads (GET/HEAD/ListObjects) must not add audit entries"
    );

    // DELETE the object -> a DeleteObject audit entry (unversioned bucket: permanent removal).
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("audit-bkt"),
                Some("docs/a.txt"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    let log = h.meta.list_activity(100).await.unwrap();
    assert_eq!(log.len(), 2, "DeleteObject must add a second audit entry");
    let del = log
        .iter()
        .find(|e| e.action == "DeleteObject")
        .expect("a DeleteObject audit entry is recorded");
    assert_eq!(del.bucket.as_deref(), Some("audit-bkt"));
    assert_eq!(del.key.as_deref(), Some("docs/a.txt"));
    assert_eq!(del.actor.as_deref(), Some("k"));
}

/// ARCH 26.3, versioning state: a plain DELETE in an Enabled bucket inserts a delete marker through
/// `CreateDeleteMarker`, whose activity row is co-committed with the marker. The response must
/// still name the marker, and the audit log must gain exactly one `DeleteObject` row.
#[tokio::test]
async fn versioned_delete_marker_audit_is_co_committed_with_the_marker() {
    let h = harness().await;
    let bucket = "audit-versioned";
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some(bucket), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let vcfg =
        b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".to_vec();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some(bucket),
                None,
                &[("versioning", "")],
                &[],
                vcfg,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some(bucket),
                Some("docs/a.txt"),
                &[],
                &[],
                b"hello".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, headers, _) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some(bucket),
                Some("docs/a.txt"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    assert_eq!(header(&headers, "x-amz-delete-marker"), Some("true"));
    assert!(
        header(&headers, "x-amz-version-id").is_some_and(|id| !id.is_empty()),
        "the created marker's version id must be returned"
    );

    let log = h.meta.list_activity(100).await.unwrap();
    let deletes: Vec<_> = log
        .iter()
        .filter(|entry| entry.action == "DeleteObject")
        .collect();
    assert_eq!(
        deletes.len(),
        1,
        "the marker path must record exactly one co-committed DeleteObject row"
    );
    assert_eq!(deletes[0].bucket.as_deref(), Some(bucket));
    assert_eq!(deletes[0].key.as_deref(), Some("docs/a.txt"));
    assert_eq!(deletes[0].actor.as_deref(), Some("k"));
}

// --- Composite multipart checksums (Phase 1) -------------------------------------------------

fn crc32_b64(data: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(crc32fast::hash(data).to_be_bytes())
}

/// Independently compose the object-level COMPOSITE CRC32 the same way AWS does: base64-decode each
/// per-part CRC32 digest, concatenate the raw bytes, CRC32 the concatenation, base64-encode, and
/// append the `-N` part-count suffix. Used to cross-check Cairn's composition (checksum-of-checksums,
/// not a whole-object hash).
fn expected_composite_crc32(part_b64: &[&str]) -> String {
    use base64::Engine;
    let b64 = base64::engine::general_purpose::STANDARD;
    let mut concat = Vec::new();
    for p in part_b64 {
        concat.extend_from_slice(&b64.decode(p).unwrap());
    }
    format!(
        "{}-{}",
        b64.encode(crc32fast::hash(&concat).to_be_bytes()),
        part_b64.len()
    )
}

/// Initiate a multipart upload on a freshly-created bucket, returning the upload id.
async fn init_mpu(h: &Harness, bucket: &str, key: &str) -> String {
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some(bucket), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some(bucket),
                Some(key),
                &[("uploads", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    between(
        &String::from_utf8(body).unwrap(),
        "<UploadId>",
        "</UploadId>",
    )
}

/// A part upload carrying a WRONG `x-amz-checksum-crc32` is rejected as BadDigest, and the just-staged
/// part is deleted so no orphan blob is leaked (the no-orphan invariant).
#[tokio::test]
async fn upload_part_wrong_checksum_is_bad_digest_and_no_orphan() {
    let h = harness().await;
    let upload_id = init_mpu(&h, "mpc-bad", "k.bin").await;
    let part = b"a part body".to_vec();
    let wrong = crc32_b64(b"different bytes entirely");
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mpc-bad"),
                Some("k.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[("x-amz-checksum-crc32", wrong.as_str())],
                part,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "wrong part checksum must be BadDigest"
    );
    // The retained consumer drains exact debt after the request returns; no part bytes remain
    // once backend quiescence and physical cleanup have completed.
    h.settle_recovery().await;
    let session_dir = h
        ._dir
        .path()
        .join(".staging")
        .join("multipart")
        .join(&upload_id);
    let leftover = std::fs::read_dir(&session_dir)
        .map(|rd| rd.count())
        .unwrap_or(0);
    assert_eq!(leftover, 0, "a rejected part must leave no staged blob");
}

/// SECURITY regression (Phase-1 audit fast-follow, parity with `put_verifies_signed_content_sha256`):
/// `UploadPart` must verify a header-form SigV4 `x-amz-content-sha256` against the staged part body,
/// exactly as `put_object` does (audit #25). Without the check a MITM on a plaintext hop could swap
/// part bytes past the signature. The verification-only hash is dropped afterwards so a part that
/// never requested a SHA-256 checksum does not silently advertise one at Complete.
#[tokio::test]
async fn upload_part_verifies_signed_content_sha256() {
    let h = harness().await;
    // sha256("hi"); a wrong hash that no body produces.
    let good = "8f434346648f6b96df89dda901c5176b10a6d83961dd3c1ac88b59b2dc327aa4";
    let bad = "0000000000000000000000000000000000000000000000000000000000000000";

    // (1) A part body matching the signed hash is accepted.
    let ok_id = init_mpu(&h, "spb", "match.bin").await;
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("spb"),
                Some("match.bin"),
                &[("uploadId", ok_id.as_str()), ("partNumber", "1")],
                &[("x-amz-content-sha256", good)],
                b"hi".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::OK,
        "a part matching the signed sha256 is accepted"
    );
    // (3) The verification-only SHA-256 is dropped: an unrequested checksum is not echoed on the part
    // (and so is never persisted on the part record or composed into the completed object's checksum).
    assert!(
        header(&hdrs, "x-amz-checksum-sha256").is_none(),
        "an unrequested verification sha256 must not be echoed on the part"
    );

    // (2) A part body NOT matching the signed hash is BadDigest, and leaves no staged orphan — this is
    // the assertion that fails without the fix (an unverified swap is accepted 200 and staged).
    let bad_id = init_mpu(&h, "spb", "swap.bin").await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("spb"),
                Some("swap.bin"),
                &[("uploadId", bad_id.as_str()), ("partNumber", "1")],
                &[("x-amz-content-sha256", bad)],
                b"hi".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "a part not matching the signed sha256 is BadDigest"
    );
    h.settle_recovery().await;
    let session_dir = h
        ._dir
        .path()
        .join(".staging")
        .join("multipart")
        .join(&bad_id);
    let leftover = std::fs::read_dir(&session_dir)
        .map(|rd| rd.count())
        .unwrap_or(0);
    assert_eq!(
        leftover, 0,
        "a signed-hash-rejected part must leave no staged blob"
    );
}

/// A part carrying more than one `x-amz-checksum-*` algorithm is rejected — exactly one algorithm may
/// be stored per part so object-level composition stays unambiguous.
#[tokio::test]
async fn upload_part_two_checksum_algorithms_is_invalid_request() {
    let h = harness().await;
    let upload_id = init_mpu(&h, "mpc-two", "k.bin").await;
    let part = b"body bytes".to_vec();
    let c32 = crc32_b64(&part);
    let s256 = sha256_b64(&part);
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mpc-two"),
                Some("k.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[
                    ("x-amz-checksum-crc32", c32.as_str()),
                    ("x-amz-checksum-sha256", s256.as_str()),
                ],
                part,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "two algorithms per part must be InvalidRequest"
    );
}

/// A full 2-part CRC32 multipart upload composes an object-level COMPOSITE checksum: the Complete
/// response body carries `<ChecksumCRC32>` (the checksum-of-checksums with a `-2` suffix) and
/// `<ChecksumType>COMPOSITE</ChecksumType>`, and a checksum-mode GET echoes the same value + type.
#[tokio::test]
async fn multipart_crc32_composes_composite_checksum() {
    let h = harness().await;
    let upload_id = init_mpu(&h, "mpc-c32", "obj.bin").await;
    let part1 = vec![b'a'; 5 * 1024 * 1024];
    let part2 = b"the-tail".to_vec();
    let c1 = crc32_b64(&part1);
    let c2 = crc32_b64(&part2);

    let (st, hdrs1, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mpc-c32"),
                Some("obj.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[("x-amz-checksum-crc32", c1.as_str())],
                part1,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs1, "x-amz-checksum-crc32"),
        Some(c1.as_str()),
        "part upload echoes its checksum"
    );
    let etag1 = header(&hdrs1, "etag").unwrap().to_owned();

    let (_, hdrs2, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mpc-c32"),
                Some("obj.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "2")],
                &[("x-amz-checksum-crc32", c2.as_str())],
                part2,
            ),
        )
        .await,
    )
    .await;
    let etag2 = header(&hdrs2, "etag").unwrap().to_owned();

    let complete = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag1}</ETag></Part>\
         <Part><PartNumber>2</PartNumber><ETag>{etag2}</ETag></Part></CompleteMultipartUpload>"
    );
    let (st, chdrs, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("mpc-c32"),
                Some("obj.bin"),
                &[("uploadId", upload_id.as_str())],
                &[],
                complete.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let expected = expected_composite_crc32(&[c1.as_str(), c2.as_str()]);
    assert!(
        expected.ends_with("-2"),
        "composite carries the part-count suffix"
    );
    let body_s = String::from_utf8(body).unwrap();
    assert!(
        body_s.contains(&format!("<ChecksumCRC32>{expected}</ChecksumCRC32>")),
        "complete body carries the composite: {body_s}"
    );
    assert!(
        body_s.contains("<ChecksumType>COMPOSITE</ChecksumType>"),
        "{body_s}"
    );
    assert_eq!(
        header(&chdrs, "x-amz-checksum-crc32"),
        Some(expected.as_str())
    );
    assert_eq!(header(&chdrs, "x-amz-checksum-type"), Some("COMPOSITE"));

    // A checksum-mode GET echoes the composite value and type.
    let (st, ghdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("mpc-c32"),
                Some("obj.bin"),
                &[],
                &[("x-amz-checksum-mode", "ENABLED")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&ghdrs, "x-amz-checksum-crc32"),
        Some(expected.as_str())
    );
    assert_eq!(header(&ghdrs, "x-amz-checksum-type"), Some("COMPOSITE"));

    // The sidecar must carry the composed checksum, not just the parts: `assemble` never computes a
    // COMPOSITE value, so a rebuilt row would otherwise lose the checksum the live row advertises.
    let row = h
        .meta
        .current_version(
            &BucketName::parse("mpc-c32").unwrap(),
            &ObjectKey::parse("obj.bin").unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row.checksums,
        vec![cairn_types::object::ChecksumValue {
            algorithm: cairn_types::object::ChecksumAlgorithm::Crc32,
            value: expected.clone(),
        }]
    );
    let sidecar_path = h._dir.path().join(format!(
        "{}.meta",
        row.storage_path.as_ref().expect("assembled path").as_str()
    ));
    let record = cairn_types::storage::ObjectMetadataRecord::decode(
        &tokio::fs::read(&sidecar_path).await.unwrap(),
    )
    .unwrap();
    assert_eq!(record.checksums, row.checksums);
    assert_eq!(record.multipart_parts, row.multipart_parts);
}

/// A CRC64NVME multipart upload composes a whole-object FULL_OBJECT checksum (CRC64NVME has no
/// composite form): the object checksum has NO `-N` suffix, its type is FULL_OBJECT, and it equals the
/// CRC64NVME of the same bytes uploaded as a single-part PUT.
#[tokio::test]
async fn multipart_crc64nvme_recomputes_full_object_checksum() {
    let h = harness().await;
    let upload_id = init_mpu(&h, "mpc-c64", "obj.bin").await;
    let part1 = vec![b'a'; 5 * 1024 * 1024];
    let part2 = b"the-tail".to_vec();

    // The SDK selector header asks the server to COMPUTE crc64nvme over each part (no value to verify).
    let sel = [("x-amz-sdk-checksum-algorithm", "CRC64NVME")];
    let (st, hdrs1, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mpc-c64"),
                Some("obj.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &sel,
                part1.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let etag1 = header(&hdrs1, "etag").unwrap().to_owned();
    let (_, hdrs2, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mpc-c64"),
                Some("obj.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "2")],
                &sel,
                part2.clone(),
            ),
        )
        .await,
    )
    .await;
    let etag2 = header(&hdrs2, "etag").unwrap().to_owned();

    let complete = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag1}</ETag></Part>\
         <Part><PartNumber>2</PartNumber><ETag>{etag2}</ETag></Part></CompleteMultipartUpload>"
    );
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("mpc-c64"),
                Some("obj.bin"),
                &[("uploadId", upload_id.as_str())],
                &[],
                complete.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let body_s = String::from_utf8(body).unwrap();
    assert!(
        body_s.contains("<ChecksumType>FULL_OBJECT</ChecksumType>"),
        "{body_s}"
    );

    let (_, ghdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("mpc-c64"),
                Some("obj.bin"),
                &[],
                &[("x-amz-checksum-mode", "ENABLED")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    let obj_crc = header(&ghdrs, "x-amz-checksum-crc64nvme")
        .expect("object crc64nvme present")
        .to_owned();
    assert!(
        !obj_crc.contains('-'),
        "a FULL_OBJECT crc64nvme carries no -N suffix: {obj_crc}"
    );
    assert_eq!(header(&ghdrs, "x-amz-checksum-type"), Some("FULL_OBJECT"));

    // The same concatenated bytes as a single-part PUT must yield the identical whole-object crc64nvme.
    let mut whole = part1.clone();
    whole.extend_from_slice(&part2);
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mpc-c64"),
                Some("single.bin"),
                &[],
                &sel,
                whole,
            ),
        )
        .await,
    )
    .await;
    let (_, shdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("mpc-c64"),
                Some("single.bin"),
                &[],
                &[("x-amz-checksum-mode", "ENABLED")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        header(&shdrs, "x-amz-checksum-crc64nvme"),
        Some(obj_crc.as_str()),
        "multipart FULL_OBJECT crc64nvme equals the single-part whole-object crc64nvme"
    );
}

/// A multipart upload where only SOME parts carry a checksum (simulating a mixed UploadPart +
/// UploadPartCopy session) completes with 200 and NO object-level checksum — never bricking an upload
/// just because a part lacked a checksum (backward-compatible degrade).
#[tokio::test]
async fn multipart_mixed_present_and_absent_checksums_has_no_object_checksum() {
    let h = harness().await;
    let upload_id = init_mpu(&h, "mpc-mix", "obj.bin").await;
    let part1 = vec![b'a'; 5 * 1024 * 1024];
    let part2 = b"the-tail".to_vec();
    let c1 = crc32_b64(&part1);

    let (st, hdrs1, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mpc-mix"),
                Some("obj.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[("x-amz-checksum-crc32", c1.as_str())],
                part1,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let etag1 = header(&hdrs1, "etag").unwrap().to_owned();
    // Part 2 carries no checksum at all.
    let (_, hdrs2, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mpc-mix"),
                Some("obj.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "2")],
                &[],
                part2,
            ),
        )
        .await,
    )
    .await;
    let etag2 = header(&hdrs2, "etag").unwrap().to_owned();

    let complete = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag1}</ETag></Part>\
         <Part><PartNumber>2</PartNumber><ETag>{etag2}</ETag></Part></CompleteMultipartUpload>"
    );
    let (st, chdrs, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("mpc-mix"),
                Some("obj.bin"),
                &[("uploadId", upload_id.as_str())],
                &[],
                complete.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::OK,
        "a mixed-checksum upload must still complete"
    );
    assert!(header(&chdrs, "x-amz-checksum-crc32").is_none());
    assert!(!String::from_utf8(body).unwrap().contains("<ChecksumCRC32>"));
}

/// A multipart upload whose PRESENT part checksums use genuinely inconsistent algorithms is rejected
/// with InvalidRequest — composing across algorithms would produce undefined bytes.
#[tokio::test]
async fn multipart_inconsistent_present_algorithms_is_invalid_request() {
    let h = harness().await;
    let upload_id = init_mpu(&h, "mpc-inc", "obj.bin").await;
    let part1 = vec![b'a'; 5 * 1024 * 1024];
    let part2 = b"the-tail".to_vec();
    let c1 = crc32_b64(&part1);
    let s2 = sha256_b64(&part2);

    let (st, hdrs1, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mpc-inc"),
                Some("obj.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[("x-amz-checksum-crc32", c1.as_str())],
                part1,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let etag1 = header(&hdrs1, "etag").unwrap().to_owned();
    let (_, hdrs2, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mpc-inc"),
                Some("obj.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "2")],
                &[("x-amz-checksum-sha256", s2.as_str())],
                part2,
            ),
        )
        .await,
    )
    .await;
    let etag2 = header(&hdrs2, "etag").unwrap().to_owned();

    let complete = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag1}</ETag></Part>\
         <Part><PartNumber>2</PartNumber><ETag>{etag2}</ETag></Part></CompleteMultipartUpload>"
    );
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("mpc-inc"),
                Some("obj.bin"),
                &[("uploadId", upload_id.as_str())],
                &[],
                complete.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "inconsistent present part algorithms must be InvalidRequest"
    );
}

/// Read the stored `sse_descriptor` (JSON) of a key's current version, or `None` if unencrypted.
async fn stored_descriptor(h: &Harness, bucket: &str, key: &str) -> Option<String> {
    h.meta
        .current_version(
            &BucketName::parse(bucket).unwrap(),
            &ObjectKey::parse(key).unwrap(),
        )
        .await
        .unwrap()
        .unwrap()
        .sse_descriptor
}

/// The `mode` field of a stored descriptor JSON: `Some("at-rest")` for transparent at-rest, `None`
/// when the field is absent (a plain SSE-S3 descriptor serializes without it).
fn descriptor_mode(descriptor_json: &str) -> Option<String> {
    serde_json::from_str::<serde_json::Value>(descriptor_json)
        .unwrap()
        .get("mode")
        .and_then(|m| m.as_str())
        .map(str::to_owned)
}

/// With `CAIRN_ENCRYPT_AT_REST` on, a plain PUT (no SSE header) round-trips, is stored ENCRYPTED
/// with an `AtRest`-mode descriptor, and does NOT advertise `x-amz-server-side-encryption` on
/// PUT/GET/HEAD (transparent operator encryption). An explicit SSE-S3 PUT in the same bucket IS
/// advertised (`AES256`) and stores an SSE-S3 (mode-absent) descriptor.
#[tokio::test]
async fn at_rest_transparent_encryption_stores_encrypted_but_does_not_advertise() {
    let h = harness_encrypt_at_rest().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("enc"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;

    // A plain PUT with no SSE header.
    let payload = b"transparent at-rest payload".to_vec();
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("enc"),
                Some("plain.txt"),
                &[],
                &[("content-type", "text/plain")],
                payload.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        None,
        "a transparent at-rest object must NOT advertise SSE on the PUT response"
    );

    // Stored encrypted: the descriptor is present and its mode is `at-rest`.
    let desc = stored_descriptor(&h, "enc", "plain.txt")
        .await
        .expect("at-rest object stores an sse_descriptor");
    assert_eq!(descriptor_mode(&desc).as_deref(), Some("at-rest"));
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&desc).unwrap()["blob_format_version"],
        cairn_types::sse::AUTHENTICATED_BLOB_FORMAT_VERSION,
        "new encrypted object metadata must pin the authenticated CRNB reader"
    );

    // GET round-trips the exact bytes and advertises nothing.
    let (st, hdrs, got) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("enc"),
                Some("plain.txt"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(got, payload, "at-rest encryption is transparent on read");
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        None,
        "GET of a transparent at-rest object must NOT advertise SSE"
    );

    // HEAD likewise advertises nothing.
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::HEAD,
                Some("enc"),
                Some("plain.txt"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(header(&hdrs, "x-amz-server-side-encryption"), None);

    // An EXPLICIT SSE-S3 PUT in the same bucket IS advertised and stores an SSE-S3 descriptor.
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("enc"),
                Some("explicit.txt"),
                &[],
                &[("x-amz-server-side-encryption", "AES256")],
                b"explicit sse".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        Some("AES256"),
        "an explicitly-requested SSE-S3 object IS advertised"
    );
    let desc = stored_descriptor(&h, "enc", "explicit.txt").await.unwrap();
    assert_eq!(
        descriptor_mode(&desc),
        None,
        "an SSE-S3 descriptor serializes without a `mode` field (advertised as AES256)"
    );
    let (_, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("enc"),
                Some("explicit.txt"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        Some("AES256"),
        "GET of an explicit SSE-S3 object advertises AES256"
    );
}

/// With at-rest encryption OFF (the default), a plain PUT stores PLAINTEXT — no descriptor, nothing
/// advertised — unchanged from before the feature.
#[tokio::test]
async fn at_rest_off_stores_plaintext() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("plainb"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("plainb"),
                Some("k.txt"),
                &[],
                &[],
                b"unencrypted".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(header(&hdrs, "x-amz-server-side-encryption"), None);
    assert_eq!(
        stored_descriptor(&h, "plainb", "k.txt").await,
        None,
        "with at-rest off a plain PUT stores no sse_descriptor"
    );
}

/// Fails closed: an encrypted object whose DEK cannot be unwrapped (the master key that sealed it is
/// gone) errors on GET rather than returning plaintext or zeros. Modeled by writing under one master
/// key and reading through a service holding a different key, sharing the same metadata + blob.
#[tokio::test]
async fn encrypted_object_unopenable_dek_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    let meta: Arc<dyn MetadataStore> = Arc::new(cairn_meta::open_in_memory().unwrap());
    let blob: Arc<dyn BlobStore> = Arc::new(
        cairn_blob::LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
            .await
            .unwrap(),
    );
    let clock = Arc::new(cairn_types::testing::TestClock::default());
    let runtime = storage_runtime(meta.clone(), blob.clone(), None).await;
    let mk = |key: [u8; 32], at_rest: bool| {
        S3Service::new(
            meta.clone(),
            blob.clone(),
            Arc::new(cairn_types::testing::AllowAll),
            clock.clone(),
            Arc::new(cairn_crypto::SystemCrypto::new(key.into()))
                as Arc<dyn cairn_types::traits::Crypto>,
            "us-east-1".to_owned(),
            5 * 1024 * 1024 * 1024,
        )
        .with_storage_runtime(runtime.clone())
        .with_encrypt_at_rest(at_rest)
    };
    let writer = mk([1u8; 32], true);
    let reader = mk([2u8; 32], false); // a different master key can never unwrap the DEK

    // A distinctive plaintext token that does NOT appear in the key/bucket names, so an error
    // response echoing the resource path can't be mistaken for a plaintext leak.
    const TOKEN: &[u8] = b"ZZUNIQUEPLAINTEXTTOKENZZ";
    drain(
        send(
            &writer,
            req(Method::PUT, Some("failc"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let (st, _, _) = drain(
        send(
            &writer,
            req(
                Method::PUT,
                Some("failc"),
                Some("obj.bin"),
                &[],
                &[],
                TOKEN.to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _, body) = drain(
        send(
            &reader,
            req(
                Method::GET,
                Some("failc"),
                Some("obj.bin"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_ne!(st, StatusCode::OK, "an unopenable DEK must fail the GET");
    assert!(
        !body.windows(TOKEN.len()).any(|w| w == TOKEN),
        "a fail-closed GET must never leak plaintext, got {body:?}"
    );
    assert!(
        body.iter().any(|&b| b != 0),
        "a fail-closed GET must never return zeros"
    );
}

/// With at-rest encryption on, both a CopyObject destination and a completed multipart object are
/// stored encrypted (`AtRest` descriptor) and round-trip on GET.
#[tokio::test]
async fn at_rest_copy_and_multipart_are_encrypted() {
    let h = harness_encrypt_at_rest().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("encb"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;

    // Seed a source object, then server-side copy it within the same at-rest bucket.
    let src_body = b"copy me while encrypting".to_vec();
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("encb"),
                Some("src.bin"),
                &[],
                &[],
                src_body.clone(),
            ),
        )
        .await,
    )
    .await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("encb"),
                Some("dst.bin"),
                &[],
                &[("x-amz-copy-source", "/encb/src.bin")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let desc = stored_descriptor(&h, "encb", "dst.bin")
        .await
        .expect("copy destination stores an sse_descriptor under at-rest");
    assert_eq!(descriptor_mode(&desc).as_deref(), Some("at-rest"));
    let (st, _, got) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("encb"), Some("dst.bin"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(got, src_body, "copied at-rest object round-trips");

    // Multipart: initiate, upload two parts, complete — the assembled object is encrypted.
    let body_s = String::from_utf8(
        drain(
            send(
                &h.svc,
                req(
                    Method::POST,
                    Some("encb"),
                    Some("mp.bin"),
                    &[("uploads", "")],
                    &[],
                    vec![],
                ),
            )
            .await,
        )
        .await
        .2,
    )
    .unwrap();
    let upload_id = between(&body_s, "<UploadId>", "</UploadId>");
    let part1 = vec![b'z'; 5 * 1024 * 1024];
    let part2 = b"-encrypted-tail".to_vec();
    let (_, h1, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("encb"),
                Some("mp.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[],
                part1.clone(),
            ),
        )
        .await,
    )
    .await;
    let etag1 = header(&h1, "etag").unwrap().to_owned();
    let (_, h2, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("encb"),
                Some("mp.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "2")],
                &[],
                part2.clone(),
            ),
        )
        .await,
    )
    .await;
    let etag2 = header(&h2, "etag").unwrap().to_owned();
    let complete = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag1}</ETag></Part>\
         <Part><PartNumber>2</PartNumber><ETag>{etag2}</ETag></Part></CompleteMultipartUpload>"
    );
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("encb"),
                Some("mp.bin"),
                &[("uploadId", upload_id.as_str())],
                &[],
                complete.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        None,
        "a transparent at-rest multipart object does not advertise SSE"
    );
    let desc = stored_descriptor(&h, "encb", "mp.bin")
        .await
        .expect("assembled multipart object stores an sse_descriptor under at-rest");
    assert_eq!(descriptor_mode(&desc).as_deref(), Some("at-rest"));
    let (st, _, got) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("encb"), Some("mp.bin"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let mut expected = part1;
    expected.extend_from_slice(&part2);
    assert_eq!(got, expected, "assembled at-rest object round-trips");
}

// ---------------------------------------------------------------------------------------------
// Part-level SSE at rest (ARCH 27, Increment 3a). An SSE / bucket-default / at-rest multipart
// upload stages every part as ciphertext on disk; the assembled object round-trips byte-exact and
// the ETag stays the plaintext md5(concat(part_md5s))-N. Every ciphertext assertion targets the
// real LocalBlobStore staging files.
// ---------------------------------------------------------------------------------------------

fn once_body(data: Vec<u8>) -> cairn_types::BodyStream {
    Box::pin(futures_util::stream::once(
        async move { Ok(Bytes::from(data)) },
    ))
}

/// The staged part files of an in-flight upload, in part-number order.
fn staged_part_paths(root: &std::path::Path, upload_id: &str) -> Vec<std::path::PathBuf> {
    let dir = root.join(".staging").join("multipart").join(upload_id);
    let mut v: Vec<std::path::PathBuf> = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(Result::ok)
        .map(|e| e.path())
        .collect();
    v.sort();
    v
}

/// Recognize both legacy v2 and current v3 encrypted CRNB containers via the blob crate's
/// structural predicate so this protocol regression does not duplicate a format-version constant.
fn is_version_encrypted(path: &std::path::Path) -> bool {
    let raw = std::fs::read(path).unwrap();
    let trailer_len = cairn_blob::compress::TRAILER_BYTES;
    raw.len() >= trailer_len
        && cairn_blob::compress::is_encrypted_container_trailer(
            &raw[raw.len() - trailer_len..],
            raw.len() as u64,
        )
}

fn build_svc(
    meta: Arc<dyn MetadataStore>,
    blob: Arc<dyn BlobStore>,
    key: [u8; 32],
    runtime: StorageWriteRuntime,
) -> S3Service {
    let clock = Arc::new(cairn_types::testing::TestClock::default());
    let crypto: Arc<dyn cairn_types::traits::Crypto> =
        Arc::new(cairn_crypto::SystemCrypto::new(key.into()));
    S3Service::new(
        meta,
        blob,
        Arc::new(cairn_types::testing::AllowAll),
        clock,
        crypto,
        "us-east-1".to_owned(),
        5 * 1024 * 1024 * 1024,
    )
    .with_storage_runtime(runtime)
}

/// Initiate a multipart upload with the given initiate headers and return the upload id.
async fn initiate(svc: &S3Service, bucket: &str, key: &str, headers: &[(&str, &str)]) -> String {
    let (st, _, body) = drain(
        send(
            svc,
            req(
                Method::POST,
                Some(bucket),
                Some(key),
                &[("uploads", "")],
                headers,
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "initiate multipart");
    between(
        &String::from_utf8(body).unwrap(),
        "<UploadId>",
        "</UploadId>",
    )
}

/// Upload one body part; returns its ETag header.
async fn upload_part(
    svc: &S3Service,
    bucket: &str,
    key: &str,
    upload_id: &str,
    n: u16,
    body: Vec<u8>,
) -> String {
    let (st, hdrs, _) = drain(
        send(
            svc,
            req(
                Method::PUT,
                Some(bucket),
                Some(key),
                &[("uploadId", upload_id), ("partNumber", &n.to_string())],
                &[],
                body,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "upload part {n}");
    header(&hdrs, "etag").unwrap().to_owned()
}

async fn complete(
    svc: &S3Service,
    bucket: &str,
    key: &str,
    upload_id: &str,
    etags: &[(u16, &str)],
) -> (StatusCode, Vec<(String, String)>, Vec<u8>) {
    let parts: String = etags
        .iter()
        .map(|(n, e)| format!("<Part><PartNumber>{n}</PartNumber><ETag>{e}</ETag></Part>"))
        .collect();
    let complete = format!("<CompleteMultipartUpload>{parts}</CompleteMultipartUpload>");
    drain(
        send(
            svc,
            req(
                Method::POST,
                Some(bucket),
                Some(key),
                &[("uploadId", upload_id)],
                &[],
                complete.into_bytes(),
            ),
        )
        .await,
    )
    .await
}

/// An explicit-AES256 multipart upload stages BOTH parts as ciphertext on disk, then completes to an
/// object that GETs byte-exact, advertises AES256, and keeps the `-N` plaintext ETag. Fails before
/// 3a: parts were staged plaintext.
#[tokio::test]
async fn multipart_sse_parts_are_ciphertext_and_object_roundtrips() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("msse"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let uid = initiate(
        &h.svc,
        "msse",
        "big.bin",
        &[("x-amz-server-side-encryption", "AES256")],
    )
    .await;

    let part1 = vec![b'A'; 6 * 1024 * 1024];
    let part2 = b"the-tail".to_vec();
    let e1 = upload_part(&h.svc, "msse", "big.bin", &uid, 1, part1.clone()).await;
    let e2 = upload_part(&h.svc, "msse", "big.bin", &uid, 2, part2.clone()).await;

    // Both staged part files are ciphertext (VERSION_ENCRYPTED) BEFORE complete deletes the session.
    let staged = staged_part_paths(h._dir.path(), &uid);
    assert_eq!(staged.len(), 2, "two staged parts");
    for p in &staged {
        assert!(
            is_version_encrypted(p),
            "staged SSE part must be ciphertext: {p:?}"
        );
    }

    let (st, hdrs, body) = complete(&h.svc, "msse", "big.bin", &uid, &[(1, &e1), (2, &e2)]).await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        String::from_utf8(body).unwrap().contains("-2"),
        "ETag has -N suffix"
    );
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        Some("AES256")
    );

    let (st, hdrs, got) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("msse"), Some("big.bin"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let mut expected = part1.clone();
    expected.extend_from_slice(&part2);
    assert_eq!(got, expected);
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        Some("AES256")
    );

    // A part read goes through the same decryption/range path as a whole-object read.
    let (st, hdrs, got_part) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("msse"),
                Some("big.bin"),
                &[("partNumber", "2")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::PARTIAL_CONTENT);
    assert_eq!(got_part, part2);
    assert_eq!(
        header(&hdrs, "content-range"),
        Some("bytes 6291456-6291463/6291464")
    );
    assert_eq!(header(&hdrs, "x-amz-mp-parts-count"), Some("2"));
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        Some("AES256")
    );
}

/// The HIGH-finding regression: an SSE session mixing one UploadPart and one UploadPartCopy stages
/// BOTH as ciphertext and the completed object round-trips. Fails if §5.3 (upload_part_copy) is
/// omitted — the copied part would be plaintext (or read raw), corrupting the object.
#[tokio::test]
async fn mixed_uploadpart_and_uploadpartcopy_sse_all_ciphertext() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("mix"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    // A plaintext source object; its first 5 MiB is copied into part 1.
    let mut source = vec![b'a'; 5 * 1024 * 1024];
    source.extend_from_slice(&vec![b'b'; 4096]);
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mix"),
                Some("src.bin"),
                &[],
                &[],
                source.clone(),
            ),
        )
        .await,
    )
    .await;

    let uid = initiate(
        &h.svc,
        "mix",
        "dest.bin",
        &[("x-amz-server-side-encryption", "AES256")],
    )
    .await;

    // Part 1: UploadPartCopy of the first 5 MiB.
    let copy_range = format!("bytes=0-{}", 5 * 1024 * 1024 - 1);
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mix"),
                Some("dest.bin"),
                &[("uploadId", uid.as_str()), ("partNumber", "1")],
                &[
                    ("x-amz-copy-source", "/mix/src.bin"),
                    ("x-amz-copy-source-range", copy_range.as_str()),
                ],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let e1 = between(&String::from_utf8(body).unwrap(), "<ETag>", "</ETag>");

    // Part 2: a regular body part.
    let part2 = b"copied-tail".to_vec();
    let e2 = upload_part(&h.svc, "mix", "dest.bin", &uid, 2, part2.clone()).await;

    // Both staged files — the copied one AND the body one — are ciphertext.
    let staged = staged_part_paths(h._dir.path(), &uid);
    assert_eq!(staged.len(), 2);
    for p in &staged {
        assert!(
            is_version_encrypted(p),
            "mixed staged part must be ciphertext: {p:?}"
        );
    }

    let (st, _, _) = complete(&h.svc, "mix", "dest.bin", &uid, &[(1, &e1), (2, &e2)]).await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, got) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("mix"), Some("dest.bin"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let mut expected = vec![b'a'; 5 * 1024 * 1024];
    expected.extend_from_slice(&part2);
    assert_eq!(got, expected);
}

/// With CAIRN_ENCRYPT_AT_REST and NO SSE header, multipart parts are still ciphertext on disk and the
/// object round-trips, but GET advertises nothing (transparent AtRest).
#[tokio::test]
async fn multipart_at_rest_parts_are_ciphertext() {
    let h = harness_encrypt_at_rest().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("atr"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let uid = initiate(&h.svc, "atr", "big.bin", &[]).await;
    let part1 = vec![b'C'; 6 * 1024 * 1024];
    let part2 = b"tail".to_vec();
    let e1 = upload_part(&h.svc, "atr", "big.bin", &uid, 1, part1.clone()).await;
    let e2 = upload_part(&h.svc, "atr", "big.bin", &uid, 2, part2.clone()).await;

    for p in &staged_part_paths(h._dir.path(), &uid) {
        assert!(
            is_version_encrypted(p),
            "at-rest staged part must be ciphertext"
        );
    }

    let (st, hdrs, _) = complete(&h.svc, "atr", "big.bin", &uid, &[(1, &e1), (2, &e2)]).await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        header(&hdrs, "x-amz-server-side-encryption").is_none(),
        "AtRest advertises nothing"
    );

    let (st, hdrs, got) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("atr"), Some("big.bin"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let mut expected = part1.clone();
    expected.extend_from_slice(&part2);
    assert_eq!(got, expected);
    assert!(header(&hdrs, "x-amz-server-side-encryption").is_none());
}

/// A bucket-default AES256 with no request header pins encrypt_parts at initiate: the staged parts are
/// ciphertext and complete advertises AES256.
#[tokio::test]
async fn bucket_default_sse_multipart_parts_ciphertext() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("bdef"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let put_xml = cairn_xml::server_side_encryption_configuration("AES256", None, false);
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("bdef"),
                None,
                &[("encryption", "")],
                &[],
                put_xml.into_bytes(),
            ),
        )
        .await,
    )
    .await;

    let uid = initiate(&h.svc, "bdef", "big.bin", &[]).await;
    let part1 = vec![b'D'; 6 * 1024 * 1024];
    let part2 = b"tail".to_vec();
    let e1 = upload_part(&h.svc, "bdef", "big.bin", &uid, 1, part1.clone()).await;
    let e2 = upload_part(&h.svc, "bdef", "big.bin", &uid, 2, part2.clone()).await;

    for p in &staged_part_paths(h._dir.path(), &uid) {
        assert!(
            is_version_encrypted(p),
            "bucket-default SSE staged part must be ciphertext"
        );
    }

    let (st, hdrs, _) = complete(&h.svc, "bdef", "big.bin", &uid, &[(1, &e1), (2, &e2)]).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        Some("AES256")
    );
    let (st, _, got) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("bdef"), Some("big.bin"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let mut expected = part1.clone();
    expected.extend_from_slice(&part2);
    assert_eq!(got, expected);
}

/// The protocol mints a DISTINCT per-part DEK on every staging: re-uploading the same part number
/// stores a different sealed `part_dek`. Guards against a future refactor to a session-shared key
/// (the blob unit test only proves the blob honors distinct keys).
#[tokio::test]
async fn reupload_part_mints_distinct_dek() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("reup"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let uid = initiate(
        &h.svc,
        "reup",
        "big.bin",
        &[("x-amz-server-side-encryption", "AES256")],
    )
    .await;

    upload_part(
        &h.svc,
        "reup",
        "big.bin",
        &uid,
        1,
        vec![b'x'; 6 * 1024 * 1024],
    )
    .await;
    let upload = cairn_types::id::UploadId::from_string(uid.clone());
    let first = h.meta.list_parts(&upload, 0, 100).await.unwrap().items[0]
        .part_dek
        .clone()
        .expect("part 1 has a sealed DEK");
    assert!(
        first.starts_with(cairn_types::sse::AUTHENTICATED_PART_DEK_PREFIX),
        "new multipart parts must pin authenticated CRNB v3 outside the blob"
    );

    upload_part(
        &h.svc,
        "reup",
        "big.bin",
        &uid,
        1,
        vec![b'y'; 6 * 1024 * 1024],
    )
    .await;
    let second = h.meta.list_parts(&upload, 0, 100).await.unwrap().items[0]
        .part_dek
        .clone()
        .expect("re-uploaded part 1 has a sealed DEK");
    assert!(
        second.starts_with(cairn_types::sse::AUTHENTICATED_PART_DEK_PREFIX),
        "re-uploaded multipart parts must retain the v3 format marker"
    );

    assert_ne!(first, second, "re-upload must mint a fresh per-part DEK");
}

/// Tampering with a staged part's on-disk ciphertext fails the completion closed (GCM auth error at
/// assemble) and writes no object version.
#[tokio::test]
async fn tampered_part_fails_complete() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("tmp"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let uid = initiate(
        &h.svc,
        "tmp",
        "big.bin",
        &[("x-amz-server-side-encryption", "AES256")],
    )
    .await;
    let e1 = upload_part(
        &h.svc,
        "tmp",
        "big.bin",
        &uid,
        1,
        vec![b'A'; 6 * 1024 * 1024],
    )
    .await;
    let e2 = upload_part(&h.svc, "tmp", "big.bin", &uid, 2, b"tail".to_vec()).await;

    // Flip a byte in part 1's block-0 ciphertext.
    let staged = staged_part_paths(h._dir.path(), &uid);
    let mut raw = std::fs::read(&staged[0]).unwrap();
    raw[0] ^= 0xff;
    std::fs::write(&staged[0], &raw).unwrap();

    let (st, _, _) = complete(&h.svc, "tmp", "big.bin", &uid, &[(1, &e1), (2, &e2)]).await;
    assert_ne!(st, StatusCode::OK, "a tampered part must fail completion");
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("tmp"), Some("big.bin"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND, "no object version written");
}

/// A wrong master ring at completion fails to open the part DEKs — closed, BEFORE claiming — so no
/// object is written and the upload stays retryable under the correct key.
#[tokio::test]
async fn wrong_master_key_fails_complete() {
    let dir = tempfile::tempdir().unwrap();
    let meta: Arc<dyn MetadataStore> = Arc::new(cairn_meta::open_in_memory().unwrap());
    let blob: Arc<dyn BlobStore> = Arc::new(
        cairn_blob::LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
            .await
            .unwrap(),
    );
    let runtime = storage_runtime(meta.clone(), blob.clone(), None).await;
    let svc1 = build_svc(meta.clone(), blob.clone(), [7u8; 32], runtime.clone());
    let svc2 = build_svc(meta.clone(), blob.clone(), [8u8; 32], runtime);

    drain(send(&svc1, req(Method::PUT, Some("wmk"), None, &[], &[], vec![])).await).await;
    let uid = initiate(
        &svc1,
        "wmk",
        "big.bin",
        &[("x-amz-server-side-encryption", "AES256")],
    )
    .await;
    let e1 = upload_part(
        &svc1,
        "wmk",
        "big.bin",
        &uid,
        1,
        vec![b'A'; 6 * 1024 * 1024],
    )
    .await;
    let e2 = upload_part(&svc1, "wmk", "big.bin", &uid, 2, b"tail".to_vec()).await;

    // Completing under the WRONG ring cannot open the sealed part DEKs -> fails closed, no object.
    let (st, _, _) = complete(&svc2, "wmk", "big.bin", &uid, &[(1, &e1), (2, &e2)]).await;
    assert_ne!(st, StatusCode::OK, "wrong master key must fail completion");
    let (st, _, _) = drain(
        send(
            &svc1,
            req(Method::GET, Some("wmk"), Some("big.bin"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::NOT_FOUND,
        "no object after failed completion"
    );

    // The session stayed retryable: completing under the CORRECT ring succeeds.
    let (st, _, _) = complete(&svc1, "wmk", "big.bin", &uid, &[(1, &e1), (2, &e2)]).await;
    assert_eq!(
        st,
        StatusCode::OK,
        "the upload stayed retryable under the correct key"
    );
}

/// Back-compat: a pre-v21 in-flight session (encrypt_parts=0, sse_requested=1, plaintext parts with
/// NULL part_dek) still completes via the legacy plaintext-parts -> encrypt-at-assemble path, and the
/// object GETs byte-exact + advertises AES256.
#[tokio::test]
async fn pre_v21_session_completes_legacy() {
    let dir = tempfile::tempdir().unwrap();
    let meta: Arc<dyn MetadataStore> = Arc::new(cairn_meta::open_in_memory().unwrap());
    let blob: Arc<dyn BlobStore> = Arc::new(
        cairn_blob::LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
            .await
            .unwrap(),
    );
    let generation = StorageToken::generate();
    meta.submit(cairn_types::Mutation::BeginStorageGeneration {
        generation: generation.clone(),
    })
    .await
    .unwrap();
    let runtime = runtime_in_generation(meta.clone(), blob.clone(), generation.clone(), None);
    let svc = build_svc(meta.clone(), blob.clone(), [7u8; 32], runtime);
    drain(send(&svc, req(Method::PUT, Some("leg"), None, &[], &[], vec![])).await).await;

    // Fabricate a legacy session: sse_requested but NO part encryption, and plaintext parts.
    let upload = cairn_types::id::UploadId::generate();
    let bucket = BucketName::parse("leg").unwrap();
    let key = ObjectKey::parse("big.bin").unwrap();
    let session = cairn_types::meta::MultipartSession {
        upload_id: upload.clone(),
        bucket: bucket.clone(),
        key: key.clone(),
        content_type: "application/octet-stream".to_owned(),
        content_disposition: None,
        status: cairn_types::meta::MultipartStatus::Active,
        owner_id: UserId("admin".to_owned()),
        initiated_by: UserId("admin".to_owned()),
        intended_acl: None,
        replica_intent: None,
        user_metadata: Vec::new(),
        initial_tags: Vec::new(),
        lock_intent: cairn_types::ExplicitObjectLockIntent::default(),
        sse_requested: true,
        encrypt_parts: false,
        sse_kms_requested: false,
        sse_kms_key_id: None,
        sse_bucket_key_enabled: false,
        created_at: cairn_types::time::Timestamp(0),
        updated_at: cairn_types::time::Timestamp(0),
    };
    meta.submit(cairn_types::meta::Mutation::CreateMultipart {
        session: Box::new(session),
        limits: cairn_types::meta::MultipartLimits::default(),
    })
    .await
    .unwrap();

    let part1 = vec![b'L'; 6 * 1024 * 1024];
    let part2 = b"legacy-tail".to_vec();
    let mut etags = Vec::new();
    for (n, body) in [(1u16, part1.clone()), (2u16, part2.clone())] {
        let staged = seed_plaintext_part(&*meta, &*blob, &generation, &upload, n, body).await;
        etags.push((n, staged.md5_hex));
    }

    let refs: Vec<(u16, &str)> = etags.iter().map(|(n, e)| (*n, e.as_str())).collect();
    let (st, hdrs, _) = complete(&svc, "leg", "big.bin", upload.as_str(), &refs).await;
    assert_eq!(st, StatusCode::OK, "legacy session completes");
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        Some("AES256")
    );

    let (st, _, got) = drain(
        send(
            &svc,
            req(Method::GET, Some("leg"), Some("big.bin"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let mut expected = part1.clone();
    expected.extend_from_slice(&part2);
    assert_eq!(got, expected);
}

/// SSE-KMS multipart (ARCH 27, Increment 3b): an explicit `x-amz-server-side-encryption: aws:kms` +
/// key id at initiate stages every part as ciphertext, and the assembled object advertises aws:kms +
/// The `CreateMultipartUpload` response itself echoes the requested SSE (ARCH 27): AWS surfaces the
/// algorithm + key id + BucketKeyEnabled on the initiate response so the SDK sees it before any part
/// upload. Fails before the initiate-echo fix: `create_multipart` returned only `x-amz-request-id`.
#[tokio::test]
async fn multipart_kms_initiate_response_advertises_aws_kms_and_key_id() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("kmpi"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let (st, hdrs, _body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("kmpi"),
                Some("obj"),
                &[("uploads", "")],
                &[
                    ("x-amz-server-side-encryption", "aws:kms"),
                    ("x-amz-server-side-encryption-aws-kms-key-id", "alias/app"),
                    ("x-amz-server-side-encryption-bucket-key-enabled", "true"),
                ],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        Some("aws:kms"),
        "initiate advertises aws:kms"
    );
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption-aws-kms-key-id"),
        Some("alias/app"),
        "initiate echoes the key id"
    );
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption-bucket-key-enabled"),
        Some("true"),
        "initiate echoes BucketKeyEnabled"
    );
}

/// the key id at complete, keeps the `-N` plaintext ETag, and GETs byte-exact. Fails before 3b:
/// `create_multipart` returned `NotImplemented` for `aws:kms`.
#[tokio::test]
async fn multipart_kms_put_complete_advertises_aws_kms_and_key_id() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("kmpm"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let uid = initiate(
        &h.svc,
        "kmpm",
        "big.bin",
        &[
            ("x-amz-server-side-encryption", "aws:kms"),
            ("x-amz-server-side-encryption-aws-kms-key-id", "alias/app"),
        ],
    )
    .await;
    let part1 = vec![b'K'; 6 * 1024 * 1024];
    let part2 = b"kms-tail".to_vec();
    let e1 = upload_part(&h.svc, "kmpm", "big.bin", &uid, 1, part1.clone()).await;
    let e2 = upload_part(&h.svc, "kmpm", "big.bin", &uid, 2, part2.clone()).await;

    for p in &staged_part_paths(h._dir.path(), &uid) {
        assert!(
            is_version_encrypted(p),
            "an aws:kms multipart part must be staged as ciphertext"
        );
    }

    let (st, hdrs, body) = complete(&h.svc, "kmpm", "big.bin", &uid, &[(1, &e1), (2, &e2)]).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        Some("aws:kms"),
        "complete advertises aws:kms"
    );
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption-aws-kms-key-id"),
        Some("alias/app"),
        "complete echoes the KMS key id"
    );
    assert!(
        String::from_utf8_lossy(&body).contains("-2"),
        "multipart ETag keeps the part-count suffix"
    );

    // HEAD echoes the same SSE surface, and GET returns the exact concatenated plaintext.
    let (st, hhdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::HEAD,
                Some("kmpm"),
                Some("big.bin"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hhdrs, "x-amz-server-side-encryption"),
        Some("aws:kms")
    );
    assert_eq!(
        header(&hhdrs, "x-amz-server-side-encryption-aws-kms-key-id"),
        Some("alias/app")
    );
    let (st, _, got) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("kmpm"), Some("big.bin"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let mut expected = part1.clone();
    expected.extend_from_slice(&part2);
    assert_eq!(got, expected);
}

/// SSE-KMS multipart with bucket-key-enabled at initiate round-trips: complete advertises
/// `x-amz-server-side-encryption-bucket-key-enabled: true`. Fails before 3b (aws:kms rejected at
/// initiate).
#[tokio::test]
async fn multipart_kms_bucket_key_enabled_round_trips() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("kmpb"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let uid = initiate(
        &h.svc,
        "kmpb",
        "big.bin",
        &[
            ("x-amz-server-side-encryption", "aws:kms"),
            ("x-amz-server-side-encryption-aws-kms-key-id", "alias/app"),
            ("x-amz-server-side-encryption-bucket-key-enabled", "true"),
        ],
    )
    .await;
    let e1 = upload_part(
        &h.svc,
        "kmpb",
        "big.bin",
        &uid,
        1,
        vec![b'B'; 6 * 1024 * 1024],
    )
    .await;
    let e2 = upload_part(&h.svc, "kmpb", "big.bin", &uid, 2, b"tail".to_vec()).await;

    let (st, hdrs, _) = complete(&h.svc, "kmpb", "big.bin", &uid, &[(1, &e1), (2, &e2)]).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption"),
        Some("aws:kms")
    );
    assert_eq!(
        header(&hdrs, "x-amz-server-side-encryption-bucket-key-enabled"),
        Some("true"),
        "bucket-key-enabled survives initiate -> complete"
    );
}

/// SSE-KMS multipart is never downgraded: the assembled object's advertised mode is aws:kms, never
/// AES256 and never absent. Guards the fail-closed intent that an aws:kms initiate cannot silently
/// become SSE-S3/plaintext at complete.
#[tokio::test]
async fn multipart_kms_survives_and_is_not_downgraded() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("kmpd"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let uid = initiate(
        &h.svc,
        "kmpd",
        "big.bin",
        &[
            ("x-amz-server-side-encryption", "aws:kms"),
            ("x-amz-server-side-encryption-aws-kms-key-id", "alias/app"),
        ],
    )
    .await;
    let e1 = upload_part(
        &h.svc,
        "kmpd",
        "big.bin",
        &uid,
        1,
        vec![b'D'; 6 * 1024 * 1024],
    )
    .await;
    let e2 = upload_part(&h.svc, "kmpd", "big.bin", &uid, 2, b"tail".to_vec()).await;
    let (st, _, _) = complete(&h.svc, "kmpd", "big.bin", &uid, &[(1, &e1), (2, &e2)]).await;
    assert_eq!(st, StatusCode::OK);

    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::HEAD,
                Some("kmpd"),
                Some("big.bin"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let mode = header(&hdrs, "x-amz-server-side-encryption");
    assert_eq!(mode, Some("aws:kms"), "must stay aws:kms");
    assert_ne!(mode, Some("AES256"), "must not downgrade to SSE-S3");
    assert!(mode.is_some(), "must not downgrade to plaintext");
}

/// Fail-closed at INITIATE: with a `CAIRN_KMS_KEY_IDS` allow-list configured, an aws:kms initiate
/// naming a key id NOT on the list is rejected up front (`InvalidArgument`) and creates no session —
/// never a silent downgrade at complete. Fails before 3b for the opposite reason (aws:kms rejected as
/// `NotImplemented` regardless of the key id).
#[tokio::test]
async fn multipart_kms_unknown_key_id_rejected_at_initiate() {
    let dir = tempfile::tempdir().unwrap();
    let meta: Arc<dyn MetadataStore> = Arc::new(cairn_meta::open_in_memory().unwrap());
    let blob: Arc<dyn BlobStore> = Arc::new(
        cairn_blob::LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
            .await
            .unwrap(),
    );
    let clock = Arc::new(cairn_types::testing::TestClock::default());
    let crypto: Arc<dyn cairn_types::traits::Crypto> =
        Arc::new(cairn_crypto::SystemCrypto::new([7u8; 32].into()));
    let runtime = storage_runtime(meta.clone(), blob.clone(), None).await;
    let svc = S3Service::new(
        meta.clone(),
        blob,
        Arc::new(cairn_types::testing::AllowAll),
        clock,
        crypto.clone(),
        "us-east-1".to_owned(),
        5 * 1024 * 1024 * 1024,
    )
    .with_storage_runtime(runtime.clone())
    .with_key_provider(Arc::new(cairn_protocol::LocalRingProvider::new(
        crypto,
        Some(vec!["alias/allowed".to_owned()]),
    )));

    drain(send(&svc, req(Method::PUT, Some("kmpa"), None, &[], &[], vec![])).await).await;

    // An id NOT on the allow-list is rejected at initiate.
    let (st, _, body) = drain(
        send(
            &svc,
            req(
                Method::POST,
                Some("kmpa"),
                Some("denied.bin"),
                &[("uploads", "")],
                &[
                    ("x-amz-server-side-encryption", "aws:kms"),
                    ("x-amz-server-side-encryption-aws-kms-key-id", "alias/nope"),
                ],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "initiate fails closed");
    assert!(
        String::from_utf8_lossy(&body).contains("InvalidArgument"),
        "expected InvalidArgument, got {}",
        String::from_utf8_lossy(&body)
    );

    // No session was created for the rejected upload.
    let uploads = meta
        .list_multipart_uploads(&BucketName::parse("kmpa").unwrap(), &Default::default())
        .await
        .unwrap();
    assert!(
        uploads.items.is_empty(),
        "a rejected aws:kms initiate must not create a session"
    );

    // A key id ON the allow-list is accepted at initiate.
    let uid = initiate(
        &svc,
        "kmpa",
        "ok.bin",
        &[
            ("x-amz-server-side-encryption", "aws:kms"),
            (
                "x-amz-server-side-encryption-aws-kms-key-id",
                "alias/allowed",
            ),
        ],
    )
    .await;
    assert!(!uid.is_empty(), "an allow-listed key id initiates");
}

/// Run a fixed 2-part multipart upload on `h` (bucket freshly created): part 1 is 5 MiB of `a`, part 2
/// is `the-tail`, with `p1_headers`/`p2_headers` applied to the respective UploadPart. Returns the
/// multipart ETag (from the Complete result body) and the object-level `obj_checksum` header read back
/// via a checksum-mode GET. The part plaintext is fixed, so a run on a plaintext harness and a run on an
/// at-rest/SSE harness must yield BYTE-IDENTICAL results iff the ETag/checksum are computed over
/// plaintext (never the ciphertext staged on disk).
async fn two_part_object_checksum(
    h: &Harness,
    bucket: &str,
    key: &str,
    p1_headers: &[(&str, &str)],
    p2_headers: &[(&str, &str)],
    obj_checksum: &str,
) -> (String, String) {
    let uid = init_mpu(h, bucket, key).await;
    let part1 = vec![b'a'; 5 * 1024 * 1024];
    let part2 = b"the-tail".to_vec();
    let (st, h1, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some(bucket),
                Some(key),
                &[("uploadId", uid.as_str()), ("partNumber", "1")],
                p1_headers,
                part1,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "upload part 1");
    let e1 = header(&h1, "etag").unwrap().to_owned();
    let (st, h2, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some(bucket),
                Some(key),
                &[("uploadId", uid.as_str()), ("partNumber", "2")],
                p2_headers,
                part2,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "upload part 2");
    let e2 = header(&h2, "etag").unwrap().to_owned();
    let (st, _, cbody) = complete(&h.svc, bucket, key, &uid, &[(1, &e1), (2, &e2)]).await;
    assert_eq!(st, StatusCode::OK, "complete multipart");
    let etag = between(&String::from_utf8(cbody).unwrap(), "<ETag>", "</ETag>");
    let (st, ghdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some(bucket),
                Some(key),
                &[],
                &[("x-amz-checksum-mode", "ENABLED")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "checksum-mode GET");
    let cksum = header(&ghdrs, obj_checksum).unwrap_or_default().to_owned();
    (etag, cksum)
}

/// The multipart ETag and the object-level COMPOSITE/FULL_OBJECT checksums are computed over the
/// PLAINTEXT even when the parts (and the assembled object) are ciphertext on disk. A refactor that
/// hashed ciphertext would silently break default-on SDK download integrity on every encrypted-bucket
/// multipart object with NO existing test failing — this pins it by asserting byte-identical ETag +
/// checksum between an at-rest harness and a plaintext harness for the same plaintext.
#[tokio::test]
async fn multipart_checksum_is_over_plaintext_with_encryption() {
    let plain = harness().await;
    let enc = harness_encrypt_at_rest().await;

    // CRC32 COMPOSITE via explicit per-part digests (fixed plaintext -> identical values on both runs).
    let c1 = crc32_b64(&vec![b'a'; 5 * 1024 * 1024]);
    let c2 = crc32_b64(b"the-tail");
    let (etag_p, crc_p) = two_part_object_checksum(
        &plain,
        "mpp",
        "obj.bin",
        &[("x-amz-checksum-crc32", c1.as_str())],
        &[("x-amz-checksum-crc32", c2.as_str())],
        "x-amz-checksum-crc32",
    )
    .await;
    let (etag_e, crc_e) = two_part_object_checksum(
        &enc,
        "mpe",
        "obj.bin",
        &[("x-amz-checksum-crc32", c1.as_str())],
        &[("x-amz-checksum-crc32", c2.as_str())],
        "x-amz-checksum-crc32",
    )
    .await;
    assert_eq!(
        etag_p, etag_e,
        "multipart ETag must be the plaintext MD5 form (identical encrypted vs plaintext)"
    );
    assert_eq!(
        crc_p, crc_e,
        "composite CRC32 must be composed over plaintext part digests"
    );
    assert!(
        crc_p.ends_with("-2"),
        "composite carries the part-count suffix"
    );
    assert_eq!(crc_p, expected_composite_crc32(&[c1.as_str(), c2.as_str()]));

    // CRC64NVME FULL_OBJECT via the SDK selector (the server computes over each part's plaintext).
    let sel = [("x-amz-sdk-checksum-algorithm", "CRC64NVME")];
    let (etag2_p, crc64_p) = two_part_object_checksum(
        &plain,
        "mpp2",
        "obj.bin",
        &sel,
        &sel,
        "x-amz-checksum-crc64nvme",
    )
    .await;
    let (etag2_e, crc64_e) = two_part_object_checksum(
        &enc,
        "mpe2",
        "obj.bin",
        &sel,
        &sel,
        "x-amz-checksum-crc64nvme",
    )
    .await;
    assert_eq!(
        etag2_p, etag2_e,
        "multipart ETag identical for crc64 run too"
    );
    assert_eq!(
        crc64_p, crc64_e,
        "full-object CRC64NVME must be recomputed over the whole plaintext"
    );
    assert!(
        !crc64_p.is_empty() && !crc64_p.contains('-'),
        "a FULL_OBJECT crc64nvme carries no -N suffix: {crc64_p}"
    );

    // The at-rest objects really ARE ciphertext on disk (both algo runs); the plaintext harness is not.
    for bucket in ["mpe", "mpe2"] {
        let row = enc
            .meta
            .current_version(
                &BucketName::parse(bucket).unwrap(),
                &ObjectKey::parse("obj.bin").unwrap(),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(
            is_version_encrypted(&enc._dir.path().join(row.storage_path.unwrap().as_str())),
            "the at-rest assembled object must be a ciphertext blob"
        );
    }
    let prow = plain
        .meta
        .current_version(
            &BucketName::parse("mpp").unwrap(),
            &ObjectKey::parse("obj.bin").unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    assert!(
        !is_version_encrypted(&plain._dir.path().join(prow.storage_path.unwrap().as_str())),
        "the plaintext-harness object is stored in the clear (the checksum equality is not trivially so)"
    );
}

/// Fail-closed guard (service.rs ~1812): a multipart session flagged `encrypt_parts = true` whose
/// recorded part carries NO sealed `part_dek` (a corrupt/tampered session — the happy path always
/// couples the on-disk ciphertext with its DEK) MUST fail CompleteMultipartUpload with Internal (500)
/// and commit NO object. Without the guard the plaintext part would be assembled into an "encrypted"
/// object — silent plaintext-into-SSE.
#[tokio::test]
async fn complete_multipart_encrypted_session_with_plaintext_part_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    let meta: Arc<dyn MetadataStore> = Arc::new(cairn_meta::open_in_memory().unwrap());
    let blob: Arc<dyn BlobStore> = Arc::new(
        cairn_blob::LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
            .await
            .unwrap(),
    );
    let generation = StorageToken::generate();
    meta.submit(cairn_types::Mutation::BeginStorageGeneration {
        generation: generation.clone(),
    })
    .await
    .unwrap();
    let runtime = runtime_in_generation(meta.clone(), blob.clone(), generation.clone(), None);
    let svc = build_svc(meta.clone(), blob.clone(), [7u8; 32], runtime);
    drain(send(&svc, req(Method::PUT, Some("fcb"), None, &[], &[], vec![])).await).await;

    // Fabricate a corrupt session: encrypt_parts=true, but its parts are staged PLAINTEXT (part_dek NULL).
    let upload = cairn_types::id::UploadId::generate();
    let bucket = BucketName::parse("fcb").unwrap();
    let key = ObjectKey::parse("big.bin").unwrap();
    let session = cairn_types::meta::MultipartSession {
        upload_id: upload.clone(),
        bucket: bucket.clone(),
        key: key.clone(),
        content_type: "application/octet-stream".to_owned(),
        content_disposition: None,
        status: cairn_types::meta::MultipartStatus::Active,
        owner_id: UserId("admin".to_owned()),
        initiated_by: UserId("admin".to_owned()),
        intended_acl: None,
        replica_intent: None,
        user_metadata: Vec::new(),
        initial_tags: Vec::new(),
        lock_intent: cairn_types::ExplicitObjectLockIntent::default(),
        sse_requested: true,
        encrypt_parts: true,
        sse_kms_requested: false,
        sse_kms_key_id: None,
        sse_bucket_key_enabled: false,
        created_at: cairn_types::time::Timestamp(0),
        updated_at: cairn_types::time::Timestamp(0),
    };
    meta.submit(cairn_types::meta::Mutation::CreateMultipart {
        session: Box::new(session),
        limits: cairn_types::meta::MultipartLimits::default(),
    })
    .await
    .unwrap();

    let part1 = vec![b'P'; 6 * 1024 * 1024];
    let part2 = b"tail".to_vec();
    let mut etags = Vec::new();
    for (n, bytes) in [(1u16, part1.clone()), (2u16, part2.clone())] {
        let staged = seed_plaintext_part(&*meta, &*blob, &generation, &upload, n, bytes).await;
        etags.push((n, staged.md5_hex));
    }

    let refs: Vec<(u16, &str)> = etags.iter().map(|(n, e)| (*n, e.as_str())).collect();
    let (st, _, _) = complete(&svc, "fcb", "big.bin", upload.as_str(), &refs).await;
    assert_eq!(
        st,
        StatusCode::INTERNAL_SERVER_ERROR,
        "an encrypt_parts session with a plaintext part must fail closed"
    );

    // No object was committed (the guard fires BEFORE the session is claimed/assembled).
    let (st, _, _) = drain(
        send(
            &svc,
            req(Method::GET, Some("fcb"), Some("big.bin"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::NOT_FOUND,
        "no object may be readable after a fail-closed completion"
    );
}

/// Per-version SSE DEKs (ARCH 27) in a versioning-Enabled bucket: two SSE-S3 PUTs of the same key mint
/// DISTINCT per-version sse_descriptors over DISTINCT blobs; a `?versionId=v1` GET returns v1's exact
/// bytes under v1's own DEK while the current GET returns v2; and v1's blob is NOT reclaimed by the v2
/// commit (v1 stays GETtable). A version GET that resolved the wrong version's DEK/blob — or a v2 commit
/// that reclaimed v1 — would be silent data loss.
#[tokio::test]
async fn sse_per_version_deks_are_distinct_and_addressable() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("vsse"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let vcfg =
        b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".to_vec();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("vsse"),
                None,
                &[("versioning", "")],
                &[],
                vcfg,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let sse = [("x-amz-server-side-encryption", "AES256")];
    let v1_bytes = b"version-one-plaintext".to_vec();
    let (st, hv1, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("vsse"),
                Some("k"),
                &[],
                &sse,
                v1_bytes.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let v1 = header(&hv1, "x-amz-version-id").unwrap().to_owned();

    let v2_bytes = b"VERSION-TWO-different-length-plaintext".to_vec();
    let (st, hv2, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("vsse"),
                Some("k"),
                &[],
                &sse,
                v2_bytes.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let v2 = header(&hv2, "x-amz-version-id").unwrap().to_owned();
    assert_ne!(v1, v2, "each PUT mints a new version id");

    // Distinct per-version sealed-DEK descriptors over distinct blobs.
    let bucket = BucketName::parse("vsse").unwrap();
    let key = ObjectKey::parse("k").unwrap();
    let r1 = h
        .meta
        .get_version(
            &bucket,
            &key,
            &cairn_types::id::VersionId::from_string(v1.clone()),
        )
        .await
        .unwrap()
        .unwrap();
    let r2 = h
        .meta
        .get_version(
            &bucket,
            &key,
            &cairn_types::id::VersionId::from_string(v2.clone()),
        )
        .await
        .unwrap()
        .unwrap();
    let d1 = r1.sse_descriptor.expect("v1 is encrypted");
    let d2 = r2.sse_descriptor.expect("v2 is encrypted");
    assert_ne!(d1, d2, "each version carries its own sealed DEK descriptor");
    assert_ne!(
        r1.storage_path, r2.storage_path,
        "each version is a distinct blob"
    );

    // GET ?versionId=v1 returns v1's exact bytes (decrypted under v1's own DEK), advertising AES256.
    let (st, gh1, b1) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("vsse"),
                Some("k"),
                &[("versionId", v1.as_str())],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        b1, v1_bytes,
        "a version GET must return THAT version's plaintext"
    );
    assert_eq!(header(&gh1, "x-amz-server-side-encryption"), Some("AES256"));

    // The current GET returns v2 exactly.
    let (st, _, bc) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("vsse"), Some("k"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(bc, v2_bytes, "the current GET returns v2");

    // v1's blob was NOT reclaimed by the v2 commit: it is still GETtable and byte-exact.
    let (st, _, b1_again) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("vsse"),
                Some("k"),
                &[("versionId", v1.as_str())],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::OK,
        "v1 must survive the v2 commit (not reclaimed)"
    );
    assert_eq!(b1_again, v1_bytes);
}

/// Every object-producing path must distinguish unavailable intent from absent configuration.
/// Persisted malformed XML also exercises the production SQLite backend, bypassing only the
/// validated configuration API to model corruption/legacy state.
#[tokio::test]
async fn replication_intent_errors_prevent_commits_and_preserve_multipart_retry() {
    use cairn_types::bucket::{ConfigAspect, ConfigDoc};
    use cairn_types::meta::Mutation;
    use cairn_types::time::Timestamp;
    for mode in 0..3 {
        let (h, faults) = if mode == 2 {
            (harness().await, None)
        } else {
            let (h, meta) = in_memory_harness().await;
            (h, Some(meta))
        };
        versioned_bucket(&h, "intent-errors").await;
        let bucket = BucketName::parse("intent-errors").unwrap();
        let (status, headers, _) = drain(
            send(
                &h.svc,
                req(
                    Method::PUT,
                    Some("intent-errors"),
                    Some("source"),
                    &[],
                    &[],
                    b"source".to_vec(),
                ),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let source_version = header(&headers, "x-amz-version-id").unwrap().to_owned();
        let upload = initiate(&h.svc, "intent-errors", "multipart", &[]).await;
        let etag = upload_part(
            &h.svc,
            "intent-errors",
            "multipart",
            &upload,
            1,
            b"part".to_vec(),
        )
        .await;
        let files_before = blob_file_count(h._dir.path());
        if mode == 0 {
            faults
                .as_ref()
                .unwrap()
                .set_replication_config_reads_failing(true);
        } else {
            h.meta
                .submit(Mutation::SetBucketConfig {
                    bucket: bucket.clone(),
                    aspect: ConfigAspect::Replication,
                    doc: Some(ConfigDoc("<broken".to_owned())),
                })
                .await
                .unwrap();
        }
        for (key, headers, body) in [
            ("put", vec![], b"new".to_vec()),
            (
                "copy",
                vec![("x-amz-copy-source", "/intent-errors/source")],
                vec![],
            ),
        ] {
            let (status, _, response) = drain(
                send(
                    &h.svc,
                    req(
                        Method::PUT,
                        Some("intent-errors"),
                        Some(key),
                        &[],
                        &headers,
                        body,
                    ),
                )
                .await,
            )
            .await;
            assert_eq!(
                status,
                StatusCode::INTERNAL_SERVER_ERROR,
                "mode {mode}: {response:?}"
            );
            assert!(
                h.meta
                    .current_version(&bucket, &ObjectKey::parse(key).unwrap())
                    .await
                    .unwrap()
                    .is_none()
            );
            h.settle_recovery().await;
            assert_eq!(
                blob_file_count(h._dir.path()),
                files_before,
                "failed write leaked a blob"
            );
        }
        let (status, _, _) =
            complete(&h.svc, "intent-errors", "multipart", &upload, &[(1, &etag)]).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(
            h.meta
                .current_version(&bucket, &ObjectKey::parse("multipart").unwrap())
                .await
                .unwrap()
                .is_none()
        );
        h.settle_recovery().await;
        let session = h
            .meta
            .get_multipart(&cairn_types::UploadId::from_string(upload.clone()))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(session.status, cairn_types::meta::MultipartStatus::Active);
        assert_eq!(
            blob_file_count(h._dir.path()),
            files_before,
            "failed completion leaked assembled data"
        );
        let (status, _, _) = drain(
            send(
                &h.svc,
                req(
                    Method::DELETE,
                    Some("intent-errors"),
                    Some("source"),
                    &[],
                    &[],
                    vec![],
                ),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            h.meta
                .current_version(&bucket, &ObjectKey::parse("source").unwrap())
                .await
                .unwrap()
                .unwrap()
                .version_id
                .as_str(),
            source_version
        );
        // Both bare keys fail, while a named version remains independently deletable.
        let xml = format!(
            "<Delete><Object><Key>source</Key></Object><Object><Key>other</Key></Object><Object><Key>source</Key><VersionId>{source_version}</VersionId></Object></Delete>"
        );
        let (status, _, response) = drain(
            send(
                &h.svc,
                req(
                    Method::POST,
                    Some("intent-errors"),
                    None,
                    &[("delete", "")],
                    &[],
                    xml.into_bytes(),
                ),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let response = String::from_utf8(response).unwrap();
        assert_eq!(
            response.matches("<Code>InternalError</Code>").count(),
            2,
            "{response}"
        );
        assert_eq!(response.matches("<Deleted>").count(), 1, "{response}");
        assert!(
            h.meta
                .current_version(&bucket, &ObjectKey::parse("other").unwrap())
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            h.meta
                .get_version(
                    &bucket,
                    &ObjectKey::parse("source").unwrap(),
                    &VersionId::from_string(source_version)
                )
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            h.meta
                .claim_replication_batch(100, Timestamp(i64::MAX / 2))
                .await
                .unwrap()
                .is_empty()
        );
        if let Some(meta) = &faults {
            meta.set_replication_config_reads_failing(false);
        }
        set_replication(&h, "intent-errors", "", true).await;
        let (status, _, _) =
            complete(&h.svc, "intent-errors", "multipart", &upload, &[(1, &etag)]).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "completion can retry after configuration recovery"
        );
        assert_eq!(
            h.meta
                .claim_replication_batch(100, Timestamp(i64::MAX / 2))
                .await
                .unwrap()
                .len(),
            1
        );
    }
}

/// A replica upload's capability is pinned at initiate, persists through every part, and cannot
/// be acquired by supplying replica headers to an ordinary upload. Retry keeps source identity.
#[tokio::test]
async fn multipart_replica_intent_is_authorized_persisted_and_idempotent() {
    use base64::Engine as _;
    use sha2::Digest as _;
    let h = harness_with_authz(Arc::new(cairn_authz::PolicyEngine)).await;
    versioned_bucket(&h, "replica-mpu").await;
    set_replication(&h, "replica-mpu", "", false).await;
    h.meta
        .submit(cairn_types::Mutation::SetBucketConfig {
            bucket: BucketName::parse("replica-mpu").unwrap(),
            aspect: cairn_types::ConfigAspect::Encryption,
            doc: Some(cairn_types::ConfigDoc(r#"{"required":true}"#.to_owned())),
        })
        .await
        .unwrap();
    let writer = member_with_policy(
        "writer",
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::replica-mpu/*"}]}"#,
    );
    let replicator = member_with_policy(
        "replicator",
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ReplicateObject","Resource":"arn:aws:s3:::replica-mpu/*"}]}"#,
    );
    let source_id = VersionId::generate();
    let bytes = b"authenticated multipart replica";
    let checksum = base64::engine::general_purpose::STANDARD.encode(sha2::Sha256::digest(bytes));
    let headers = [
        ("x-amz-meta-cairn-replica", "true"),
        ("x-amz-meta-cairn-replica-version-id", source_id.as_str()),
        ("x-amz-checksum-sha256", checksum.as_str()),
        ("x-amz-tagging", "origin=source"),
        ("cache-control", "max-age=120"),
        ("content-language", "en"),
        ("x-amz-meta-note", "preserved"),
    ];
    let (status, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::POST,
                Some("replica-mpu"),
                Some("key"),
                &[("uploads", "")],
                &headers,
                vec![],
                writer.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "ordinary writer cannot initiate replica intent"
    );

    // A forged marker on an ordinary session cannot promote it, even with a replication principal.
    let (_, _, body) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::POST,
                Some("replica-mpu"),
                Some("ordinary"),
                &[("uploads", "")],
                &[],
                vec![],
                writer.clone(),
            ),
        )
        .await,
    )
    .await;
    let ordinary = between(
        &String::from_utf8(body).unwrap(),
        "<UploadId>",
        "</UploadId>",
    );
    let (status, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("replica-mpu"),
                Some("ordinary"),
                &[("uploadId", &ordinary), ("partNumber", "1")],
                &headers,
                bytes.to_vec(),
                replicator.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(
        h.meta
            .get_multipart(&UploadId::from_string(ordinary))
            .await
            .unwrap()
            .unwrap()
            .replica_intent
            .is_none()
    );

    for attempt in 0..2 {
        let (status, _, body) = drain(
            send(
                &h.svc,
                req_with_principal(
                    Method::POST,
                    Some("replica-mpu"),
                    Some("key"),
                    &[("uploads", "")],
                    &headers,
                    vec![],
                    replicator.clone(),
                ),
            )
            .await,
        )
        .await;
        assert_eq!(
            status,
            StatusCode::OK,
            "replication-only credential can initiate: {body:?}"
        );
        let upload = between(
            &String::from_utf8(body).unwrap(),
            "<UploadId>",
            "</UploadId>",
        );
        let session = h
            .meta
            .get_multipart(&UploadId::from_string(upload.clone()))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            session.replica_intent.as_ref().unwrap().version_id,
            source_id
        );
        assert!(session.encrypt_parts);
        for (method, query) in [
            (
                Method::PUT,
                vec![("uploadId", upload.as_str()), ("partNumber", "1")],
            ),
            (Method::POST, vec![("uploadId", upload.as_str())]),
            (Method::DELETE, vec![("uploadId", upload.as_str())]),
        ] {
            let (status, _, _) = drain(
                send(
                    &h.svc,
                    req_with_principal(
                        method,
                        Some("replica-mpu"),
                        Some("key"),
                        &query,
                        &[],
                        vec![],
                        writer.clone(),
                    ),
                )
                .await,
            )
            .await;
            assert_eq!(
                status,
                StatusCode::FORBIDDEN,
                "writer cannot mutate a replica session"
            );
        }
        // Appended uploadId must never turn a metadata GET into a replication operation.
        let (status, _, _) = drain(
            send(
                &h.svc,
                req_with_principal(
                    Method::GET,
                    Some("replica-mpu"),
                    Some("key"),
                    &[("uploadId", &upload), ("tagging", "")],
                    &[],
                    vec![],
                    replicator.clone(),
                ),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        let (status, part_headers, _) = drain(
            send(
                &h.svc,
                req_with_principal(
                    Method::PUT,
                    Some("replica-mpu"),
                    Some("key"),
                    &[("uploadId", &upload), ("partNumber", "1")],
                    &[],
                    bytes.to_vec(),
                    replicator.clone(),
                ),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let etag = header(&part_headers, "etag").unwrap();
        let complete = format!(
            "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
        );
        let (status, result_headers, body) = drain(
            send(
                &h.svc,
                req_with_principal(
                    Method::POST,
                    Some("replica-mpu"),
                    Some("key"),
                    &[("uploadId", &upload)],
                    &[],
                    complete.into_bytes(),
                    replicator.clone(),
                ),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "attempt {attempt}: {body:?}");
        assert_eq!(
            header(&result_headers, "x-amz-version-id"),
            Some(source_id.as_str())
        );
        let (status, get_headers, actual) = drain(
            send(
                &h.svc,
                req(
                    Method::GET,
                    Some("replica-mpu"),
                    Some("key"),
                    &[],
                    &[("x-amz-checksum-mode", "ENABLED")],
                    vec![],
                ),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(actual, bytes);
        assert_eq!(header(&get_headers, "cache-control"), Some("max-age=120"));
        assert_eq!(header(&get_headers, "content-language"), Some("en"));
        assert_eq!(
            header(&get_headers, "x-amz-server-side-encryption"),
            Some("AES256")
        );
        assert_eq!(
            header(&get_headers, "x-amz-checksum-sha256"),
            Some(checksum.as_str())
        );
        let bucket = BucketName::parse("replica-mpu").unwrap();
        let key = ObjectKey::parse("key").unwrap();
        let row = h
            .meta
            .current_version(&bucket, &key)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.version_id, source_id);
        assert_eq!(
            row.replication_status,
            Some(cairn_types::meta::ReplicationStatus::Replica)
        );
        assert_eq!(
            h.meta
                .get_object_tags(&bucket, &key, &source_id)
                .await
                .unwrap(),
            vec![("origin".to_owned(), "source".to_owned())]
        );
        assert!(
            h.meta
                .list_due_replication(100, cairn_types::Timestamp::from_secs(4_000_000_000))
                .await
                .unwrap()
                .is_empty()
        );
    }
}

#[tokio::test]
async fn put_and_copy_persist_internal_plaintext_digest_without_checksum_headers() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("digest-bkt"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let content = b"plaintext digest for put and copy";
    let expected = blake3::hash(content).to_hex().to_string();
    let (status, headers, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("digest-bkt"),
                Some("source"),
                &[],
                &[],
                content.to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(header(&headers, "x-amz-checksum-sha256").is_none());
    let (status, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("digest-bkt"),
                Some("copy"),
                &[],
                &[("x-amz-copy-source", "/digest-bkt/source")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    for key in ["source", "copy"] {
        let row = h
            .meta
            .current_version(
                &BucketName::parse("digest-bkt").unwrap(),
                &ObjectKey::parse(key).unwrap(),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.internal_blake3, Some(expected.clone()));
        assert_eq!(row.internal_sha256, None);
        assert!(row.checksums.is_empty());
        let (status, headers, _) = drain(
            send(
                &h.svc,
                req(
                    Method::HEAD,
                    Some("digest-bkt"),
                    Some(key),
                    &[],
                    &[("x-amz-checksum-mode", "ENABLED")],
                    vec![],
                ),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(header(&headers, "x-amz-checksum-sha256").is_none());
    }
}

#[tokio::test]
async fn missing_replica_multipart_cleanup_requires_replication_authority() {
    let h = harness_with_authz(Arc::new(cairn_authz::PolicyEngine)).await;
    versioned_bucket(&h, "cleanup-replica").await;
    let replicator = member_with_policy(
        "replicator",
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ReplicateObject","Resource":"arn:aws:s3:::cleanup-replica/*"}]}"#,
    );
    let ordinary = member_with_policy(
        "ordinary",
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:PutObject","s3:ListMultipartUploadParts","s3:AbortMultipartUpload"],"Resource":"arn:aws:s3:::cleanup-replica/*"}]}"#,
    );
    let marker = [("x-amz-meta-cairn-replica", "true")];
    let source_version = VersionId::generate();
    let (_, _, body) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::POST,
                Some("cleanup-replica"),
                Some("key"),
                &[("uploads", "")],
                &[
                    ("x-amz-meta-cairn-replica", "true"),
                    (
                        "x-amz-meta-cairn-replica-version-id",
                        source_version.as_str(),
                    ),
                ],
                vec![],
                replicator.clone(),
            ),
        )
        .await,
    )
    .await;
    let upload = between(
        &String::from_utf8(body).unwrap(),
        "<UploadId>",
        "</UploadId>",
    );
    let (status, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::DELETE,
                Some("cleanup-replica"),
                Some("key"),
                &[("uploadId", &upload)],
                &marker,
                vec![],
                replicator.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    for method in [Method::GET, Method::DELETE] {
        for (principal, headers, expected) in [
            (replicator.clone(), marker.as_slice(), StatusCode::NOT_FOUND),
            (replicator.clone(), &[][..], StatusCode::FORBIDDEN),
            (ordinary.clone(), marker.as_slice(), StatusCode::FORBIDDEN),
            (ordinary.clone(), &[][..], StatusCode::NOT_FOUND),
        ] {
            let (status, _, body) = drain(
                send(
                    &h.svc,
                    req_with_principal(
                        method.clone(),
                        Some("cleanup-replica"),
                        Some("key"),
                        &[("uploadId", &upload), ("max-parts", "1")],
                        headers,
                        vec![],
                        principal,
                    ),
                )
                .await,
            )
            .await;
            assert_eq!(
                status,
                expected,
                "{method}: {}",
                String::from_utf8_lossy(&body)
            );
            if expected == StatusCode::NOT_FOUND {
                assert!(String::from_utf8_lossy(&body).contains("<Code>NoSuchUpload</Code>"));
            }
        }
        // A higher-precedence tagging request cannot become a cleanup probe by appending uploadId.
        let (status, _, _) = drain(
            send(
                &h.svc,
                req_with_principal(
                    method.clone(),
                    Some("cleanup-replica"),
                    Some("key"),
                    &[("uploadId", &upload), ("tagging", "")],
                    &marker,
                    vec![],
                    replicator.clone(),
                ),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
    }
    let (status, _, body) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::POST,
                Some("cleanup-replica"),
                Some("ordinary"),
                &[("uploads", "")],
                &[],
                vec![],
                ordinary.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let ordinary_upload = between(
        &String::from_utf8(body).unwrap(),
        "<UploadId>",
        "</UploadId>",
    );
    for method in [Method::GET, Method::DELETE] {
        let (status, _, _) = drain(
            send(
                &h.svc,
                req_with_principal(
                    method,
                    Some("cleanup-replica"),
                    Some("ordinary"),
                    &[("uploadId", &ordinary_upload)],
                    &marker,
                    vec![],
                    replicator.clone(),
                ),
            )
            .await,
        )
        .await;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "a marker cannot promote an ordinary session"
        );
    }
    assert!(
        h.meta
            .get_multipart(&UploadId::from_string(ordinary_upload))
            .await
            .unwrap()
            .is_some()
    );
    for method in [Method::PUT, Method::POST] {
        let (status, _, _) = drain(
            send(
                &h.svc,
                req_with_principal(
                    method,
                    Some("cleanup-replica"),
                    Some("key"),
                    &[("uploadId", &upload), ("partNumber", "1")],
                    &marker,
                    vec![],
                    replicator.clone(),
                ),
            )
            .await,
        )
        .await;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "missing-session authority only covers cleanup probes"
        );
    }
}

#[tokio::test]
async fn lifecycle_expiration_header_reports_current_matching_rules() {
    let (h, _meta, _clock) = in_memory_harness_with_clock().await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("ttl-bucket"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let lifecycle = br#"<LifecycleConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
        <Rule><ID>two-days</ID><Filter><Prefix>docs/</Prefix></Filter><Status>Enabled</Status>
            <Expiration><Days>2</Days></Expiration></Rule>
        <Rule><ID>tagged</ID><Filter><Tag><Key>ttl</Key><Value>1d</Value></Tag></Filter><Status>Enabled</Status>
            <Expiration><Days>1</Days></Expiration></Rule>
    </LifecycleConfiguration>"#;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("ttl-bucket"),
                None,
                &[("lifecycle", "")],
                &[("content-type", "application/xml")],
                lifecycle.to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    // Prefix rule: the header appears on the PUT and is stable on HEAD/GET.
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("ttl-bucket"),
                Some("docs/a.txt"),
                &[],
                &[],
                b"prefix".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let expected = "expiry-date=\"Thu, 16 Nov 2023 22:13:20 GMT\", rule-id=\"two-days\"";
    assert_eq!(header(&hdrs, "x-amz-expiration"), Some(expected));

    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::HEAD,
                Some("ttl-bucket"),
                Some("docs/a.txt"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(header(&hdrs, "x-amz-expiration"), Some(expected));

    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("ttl-bucket"),
                Some("docs/a.txt"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(header(&hdrs, "x-amz-expiration"), Some(expected));

    // Tag rule: the tag query is used when the lifecycle configuration has tag filters.
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("ttl-bucket"),
                Some("other.txt"),
                &[],
                &[("x-amz-tagging", "ttl=1d")],
                b"tagged".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs, "x-amz-expiration"),
        Some("expiry-date=\"Wed, 15 Nov 2023 22:13:20 GMT\", rule-id=\"tagged\"")
    );

    // No matching prefix/tag: no header.
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("ttl-bucket"),
                Some("plain.txt"),
                &[],
                &[],
                b"plain".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(header(&hdrs, "x-amz-expiration"), None);
}

#[tokio::test]
async fn lifecycle_expiration_header_is_current_version_only() {
    let (h, _meta, _clock) = in_memory_harness_with_clock().await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("versioned"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let versioning = br#"<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>"#;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("versioned"),
                None,
                &[("versioning", "")],
                &[("content-type", "application/xml")],
                versioning.to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let lifecycle = br#"<LifecycleConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
        <Rule><ID>two-days</ID><Filter><Prefix></Prefix></Filter><Status>Enabled</Status>
            <Expiration><Days>2</Days></Expiration></Rule>
    </LifecycleConfiguration>"#;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("versioned"),
                None,
                &[("lifecycle", "")],
                &[("content-type", "application/xml")],
                lifecycle.to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("versioned"),
                Some("key.txt"),
                &[],
                &[],
                b"one".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let first_version = header(&hdrs, "x-amz-version-id")
        .expect("versioned PUT returns a version id")
        .to_owned();
    assert!(header(&hdrs, "x-amz-expiration").is_some());

    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("versioned"),
                Some("key.txt"),
                &[],
                &[],
                b"two".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::HEAD,
                Some("versioned"),
                Some("key.txt"),
                &[("versionId", first_version.as_str())],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs, "x-amz-expiration"),
        None,
        "S3 reports x-amz-expiration only for the current version"
    );
}

#[tokio::test]
async fn object_ttl_header_is_stored_only_when_the_bucket_opts_in() {
    let (h, meta, clock) = in_memory_harness_with_clock().await;
    for bucket in ["ttl-opt-in", "ttl-off"] {
        let (st, _, _) = drain(
            send(
                &h.svc,
                req(Method::PUT, Some(bucket), None, &[], &[], vec![]),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
    }
    meta.submit(cairn_types::Mutation::SetBucketConfig {
        bucket: BucketName::parse("ttl-opt-in").unwrap(),
        aspect: cairn_types::bucket::ConfigAspect::ObjectTtl,
        doc: Some(cairn_types::bucket::ConfigDoc(
            r#"{"enabled":true,"max_ttl_secs":7200}"#.to_owned(),
        )),
    })
    .await
    .unwrap();

    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("ttl-opt-in"),
                Some("expiring.txt"),
                &[],
                &[("x-amz-meta-object-expires", "+1h")],
                b"body".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs, "x-amz-meta-object-expires"),
        Some("2023-11-14T23:13:20.000Z")
    );
    let row = meta
        .get_version(
            &BucketName::parse("ttl-opt-in").unwrap(),
            &ObjectKey::parse("expiring.txt").unwrap(),
            &VersionId::null(),
        )
        .await
        .unwrap()
        .expect("object row");
    assert_eq!(row.expire_at, Some(clock.now().plus_secs(3_600)));
    assert!(
        !row.user_metadata
            .iter()
            .any(|(name, _)| name == "object-expires"),
        "the opt-in header is consumed into expire_at, not retained as user metadata"
    );

    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::HEAD,
                Some("ttl-opt-in"),
                Some("expiring.txt"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs, "x-amz-meta-object-expires"),
        Some("2023-11-14T23:13:20.000Z")
    );

    // Over the bucket ceiling and zero are rejected before publication.
    for value in ["+3h", "+0s"] {
        let (st, _, _) = drain(
            send(
                &h.svc,
                req(
                    Method::PUT,
                    Some("ttl-opt-in"),
                    Some("rejected.txt"),
                    &[],
                    &[("x-amz-meta-object-expires", value)],
                    b"body".to_vec(),
                ),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{value} must be rejected");
    }

    // A bucket that has not opted in treats the header as ordinary user metadata.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("ttl-off"),
                Some("ordinary.txt"),
                &[],
                &[("x-amz-meta-object-expires", "+1h")],
                b"body".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let row = meta
        .get_version(
            &BucketName::parse("ttl-off").unwrap(),
            &ObjectKey::parse("ordinary.txt").unwrap(),
            &VersionId::null(),
        )
        .await
        .unwrap()
        .expect("object row");
    assert_eq!(row.expire_at, None);
    assert!(
        row.user_metadata
            .iter()
            .any(|(name, value)| name == "object-expires" && value == "+1h"),
        "a non-opted-in bucket keeps the header as user metadata"
    );
}

#[tokio::test]
async fn copy_object_carries_ttl_only_into_an_opted_in_destination() {
    let (h, meta, _clock) = in_memory_harness_with_clock().await;
    for bucket in ["ttl-copy", "ttl-copy-target", "ttl-off-target"] {
        let (st, _, _) = drain(
            send(
                &h.svc,
                req(Method::PUT, Some(bucket), None, &[], &[], vec![]),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
    }
    for bucket in ["ttl-copy", "ttl-copy-target"] {
        meta.submit(cairn_types::Mutation::SetBucketConfig {
            bucket: BucketName::parse(bucket).unwrap(),
            aspect: cairn_types::bucket::ConfigAspect::ObjectTtl,
            doc: Some(cairn_types::bucket::ConfigDoc(
                r#"{"enabled":true,"max_ttl_secs":7200}"#.to_owned(),
            )),
        })
        .await
        .unwrap();
    }

    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("ttl-copy"),
                Some("src"),
                &[],
                &[("x-amz-meta-object-expires", "+1h")],
                b"body".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let source = meta
        .get_version(
            &BucketName::parse("ttl-copy").unwrap(),
            &ObjectKey::parse("src").unwrap(),
            &VersionId::null(),
        )
        .await
        .unwrap()
        .unwrap();
    let source_expiry = source.expire_at.expect("source TTL");

    // COPY carries the absolute deadline into an opted-in destination.
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("ttl-copy-target"),
                Some("copied"),
                &[],
                &[("x-amz-copy-source", "/ttl-copy/src")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs, "x-amz-meta-object-expires"),
        Some("2023-11-14T23:13:20.000Z")
    );
    let copied = meta
        .get_version(
            &BucketName::parse("ttl-copy-target").unwrap(),
            &ObjectKey::parse("copied").unwrap(),
            &VersionId::null(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(copied.expire_at, Some(source_expiry));

    // REPLACE without a fresh TTL clears it.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("ttl-copy-target"),
                Some("replaced"),
                &[],
                &[
                    ("x-amz-copy-source", "/ttl-copy/src"),
                    ("x-amz-metadata-directive", "REPLACE"),
                ],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let replaced = meta
        .get_version(
            &BucketName::parse("ttl-copy-target").unwrap(),
            &ObjectKey::parse("replaced").unwrap(),
            &VersionId::null(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(replaced.expire_at, None);

    // A destination that has not opted in does not inherit an active TTL.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("ttl-off-target"),
                Some("copied"),
                &[],
                &[("x-amz-copy-source", "/ttl-copy/src")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let dropped = meta
        .get_version(
            &BucketName::parse("ttl-off-target").unwrap(),
            &ObjectKey::parse("copied").unwrap(),
            &VersionId::null(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(dropped.expire_at, None);
}

#[tokio::test]
async fn multipart_ttl_is_pinned_at_initiate_and_resolved_at_complete() {
    let (h, meta, clock) = in_memory_harness_with_clock().await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("ttl-mpu"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    meta.submit(cairn_types::Mutation::SetBucketConfig {
        bucket: BucketName::parse("ttl-mpu").unwrap(),
        aspect: cairn_types::bucket::ConfigAspect::ObjectTtl,
        doc: Some(cairn_types::bucket::ConfigDoc(
            r#"{"enabled":true,"max_ttl_secs":7200}"#.to_owned(),
        )),
    })
    .await
    .unwrap();

    // A malformed TTL is rejected before a session is created.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("ttl-mpu"),
                Some("bad"),
                &[("uploads", "")],
                &[("x-amz-meta-object-expires", "+0s")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("ttl-mpu"),
                Some("big.bin"),
                &[("uploads", "")],
                &[("x-amz-meta-object-expires", "+1h")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let upload_id = between(
        &String::from_utf8(body).unwrap(),
        "<UploadId>",
        "</UploadId>",
    );

    let part = vec![b'a'; 5 * 1024 * 1024];
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("ttl-mpu"),
                Some("big.bin"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[],
                part,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let etag = header(&hdrs, "etag").unwrap().to_owned();
    let complete = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
    );
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("ttl-mpu"),
                Some("big.bin"),
                &[("uploadId", upload_id.as_str())],
                &[("content-type", "application/xml")],
                complete.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&hdrs, "x-amz-meta-object-expires"),
        Some("2023-11-14T23:13:20.000Z")
    );
    let row = meta
        .get_version(
            &BucketName::parse("ttl-mpu").unwrap(),
            &ObjectKey::parse("big.bin").unwrap(),
            &VersionId::null(),
        )
        .await
        .unwrap()
        .expect("completed object row");
    assert_eq!(row.expire_at, Some(clock.now().plus_secs(3_600)));
    assert!(
        !row.user_metadata
            .iter()
            .any(|(name, _)| name == "object-expires"),
        "completion consumes the pinned TTL header"
    );
}

#[tokio::test]
async fn expired_ttl_objects_disappear_from_reads_and_listings() {
    let (h, meta, clock) = in_memory_harness_with_clock().await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("ttl-visible"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    meta.submit(cairn_types::Mutation::SetBucketConfig {
        bucket: BucketName::parse("ttl-visible").unwrap(),
        aspect: cairn_types::bucket::ConfigAspect::ObjectTtl,
        doc: Some(cairn_types::bucket::ConfigDoc(
            r#"{"enabled":true,"max_ttl_secs":7200}"#.to_owned(),
        )),
    })
    .await
    .unwrap();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("ttl-visible"),
                Some("short.txt"),
                &[],
                &[("x-amz-meta-object-expires", "+1h")],
                b"body".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Visible before the deadline.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("ttl-visible"),
                Some("short.txt"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    clock.advance_secs(3_600);
    for method in [Method::GET, Method::HEAD] {
        let (st, _, _) = drain(
            send(
                &h.svc,
                req(
                    method.clone(),
                    Some("ttl-visible"),
                    Some("short.txt"),
                    &[],
                    &[],
                    vec![],
                ),
            )
            .await,
        )
        .await;
        assert_eq!(
            st,
            StatusCode::NOT_FOUND,
            "{method} hides the expired object"
        );
    }

    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("ttl-visible"),
                None,
                &[("list-type", "2")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        !String::from_utf8(body).unwrap().contains("<Contents>"),
        "ListObjectsV2 must omit expired keys"
    );

    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("ttl-visible"),
                None,
                &[("versions", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        !String::from_utf8(body).unwrap().contains("<Version>"),
        "ListObjectVersions must omit expired versions"
    );
}

#[tokio::test]
async fn put_writes_a_sidecar_that_matches_the_published_row() {
    let h = harness().await;
    let bucket = BucketName::parse("sidecar-identity").unwrap();
    assert_eq!(
        send(
            &h.svc,
            req(Method::PUT, Some(bucket.as_str()), None, &[], &[], vec![])
        )
        .await
        .status,
        StatusCode::OK
    );
    let (status, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some(bucket.as_str()),
                Some("dir/object"),
                &[("content-type", "text/plain")],
                &[],
                b"sidecar identity".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let row = h
        .meta
        .current_version(&bucket, &ObjectKey::parse("dir/object").unwrap())
        .await
        .unwrap()
        .expect("published row");
    let data = row.storage_path.clone().expect("physical row");
    let data_path = h._dir.path().join(data.as_str());
    let data_bytes = std::fs::read(&data_path).unwrap();
    // A small plaintext object carries one inline trailer instead of a separate sidecar.
    let record = match cairn_types::storage::object_metadata_path(&data)
        .map(|metadata| h._dir.path().join(metadata.as_str()))
        .filter(|metadata| metadata.exists())
    {
        Some(metadata) => {
            let bytes = std::fs::read(metadata).unwrap();
            cairn_types::storage::ObjectMetadataRecord::decode(&bytes).unwrap()
        }
        None => {
            let (record, payload_len) =
                cairn_types::storage::ObjectMetadataRecord::decode_inline_file(&data_bytes)
                    .unwrap()
                    .expect("inline trailer");
            assert_eq!(
                &data_bytes[..payload_len as usize],
                b"sidecar identity",
                "inline payload must be exactly the client body"
            );
            record
        }
    };
    assert_eq!(record.bucket, row.bucket);
    assert_eq!(record.key, row.key);
    assert_eq!(record.version_id, row.version_id);
    assert_eq!(record.row_id, row.id);
    assert_eq!(record.storage_path, data);
    assert_eq!(record.size_logical, row.size_logical);
    assert_eq!(record.size_physical, row.size_physical);
    assert_eq!(record.etag, row.etag);
    assert_eq!(record.content_type, row.content_type);
    assert_eq!(
        record.format_version,
        cairn_types::storage::OBJECT_METADATA_V3_FORMAT_VERSION
    );
    assert_eq!(record.internal_blake3, row.internal_blake3);
    assert_eq!(record.internal_sha256, row.internal_sha256);
    assert_eq!(record.checksums, row.checksums);
    assert_eq!(record.sse_descriptor, row.sse_descriptor);
    if record.storage_path == data && data_bytes.len() == row.size_physical as usize {
        assert_eq!(data_bytes, b"sidecar identity");
    }
}

/// STO-07 regression: CompleteMultipartUpload must act on the part rows authoritative under its
/// completion claim. A replacement committed between the pre-claim snapshot and the claim records
/// cleanup debt for the superseded part; draining that cleanup must not make completion open a
/// deleted old path or publish superseded bytes.
#[tokio::test]
async fn complete_multipart_rereads_authoritative_parts_under_claim_after_replacement_cleanup() {
    use cairn_types::{Mutation, MutationOutcome};
    let (h, meta, generation) = claim_race_harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("race"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("race"),
                Some("obj"),
                &[("uploads", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let upload_id = between(
        &String::from_utf8(body).unwrap(),
        "<UploadId>",
        "</UploadId>",
    );
    let (st, headers, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("race"),
                Some("obj"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[],
                b"old-part".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let old_etag = header(&headers, "etag").unwrap().to_owned();
    let upload = UploadId::from_string(upload_id.clone());
    let old_path = meta.list_parts(&upload, 0, 10).await.unwrap().items[0]
        .storage_path
        .clone();

    meta.hang_next_multipart_claim_admit();
    let complete_body = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{old_etag}</ETag></Part></CompleteMultipartUpload>"
    );
    let svc_complete = h.svc.clone();
    let upload_for_task = upload_id.clone();
    let complete_task = tokio::spawn(async move {
        drain(
            send(
                &svc_complete,
                req(
                    Method::POST,
                    Some("race"),
                    Some("obj"),
                    &[("uploadId", upload_for_task.as_str())],
                    &[],
                    complete_body.into_bytes(),
                ),
            )
            .await,
        )
        .await
    });
    wait_multipart_claim_admit_hanging(&meta).await;

    // Replace the part while completion is paused before its claim.
    let (st, headers, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("race"),
                Some("obj"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[],
                b"replacement-part".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let replacement_etag = header(&headers, "etag").unwrap().to_owned();

    // Drain the superseded part's cleanup debt (its old path is no longer referenced).
    let MutationOutcome::StorageCleanupBatch(batch) = h
        .meta
        .submit(Mutation::ClaimStorageCleanup {
            generation: generation.clone(),
            limit: 64,
            now: cairn_types::Timestamp(1000),
            lease_secs: 60,
        })
        .await
        .unwrap()
    else {
        panic!("cleanup batch expected");
    };
    assert!(
        batch.iter().any(|cleanup| cleanup.path == old_path),
        "replacing the part must enqueue cleanup debt for the superseded path"
    );
    for cleanup in batch {
        let (_, lease) =
            StorageIoWatch::new(cleanup.id.clone(), cleanup.generation.clone(), Arc::new(()));
        h.blob.cleanup_storage(&cleanup, lease).await.unwrap();
        let _ = h
            .meta
            .submit(Mutation::Storage {
                bucket: cleanup.bucket.clone(),
                operation: StorageMutation::FinishCleanup {
                    cleanup,
                    now: cairn_types::Timestamp(1000),
                },
            })
            .await
            .unwrap();
    }
    assert!(
        !h._dir.path().join(old_path.as_str()).exists(),
        "cleanup drain must unlink the superseded part file"
    );

    meta.release_multipart_claim_admit();
    let (st, _, resp) = tokio::time::timeout(std::time::Duration::from_secs(5), complete_task)
        .await
        .expect("complete finishes after release")
        .unwrap();
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "the old ETag must be invalid against the replacement under the claim: {}",
        String::from_utf8_lossy(&resp)
    );
    assert!(String::from_utf8_lossy(&resp).contains("InvalidPart"));
    h.settle_recovery().await;
    assert!(
        h.meta
            .current_version(
                &BucketName::parse("race").unwrap(),
                &ObjectKey::parse("obj").unwrap()
            )
            .await
            .unwrap()
            .is_none()
    );

    // Retrying with the authoritative replacement ETag succeeds and publishes its bytes.
    let retry = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{replacement_etag}</ETag></Part></CompleteMultipartUpload>"
    );
    let (st, _, resp) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("race"),
                Some("obj"),
                &[("uploadId", upload_id.as_str())],
                &[],
                retry.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{}", String::from_utf8_lossy(&resp));
    let (st, _, got) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("race"), Some("obj"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(got, b"replacement-part");
}

/// PERF-10 regression: a multipart request reuses the one session read performed for
/// pre-authorization replica classification instead of querying `get_multipart` twice.
#[tokio::test]
async fn multipart_request_reads_session_once() {
    let (h, meta) = in_memory_harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("one-read"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("one-read"),
                Some("obj"),
                &[("uploads", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let upload_id = between(
        &String::from_utf8(body).unwrap(),
        "<UploadId>",
        "</UploadId>",
    );
    let before = meta.multipart_session_reads();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("one-read"),
                Some("obj"),
                &[("uploadId", upload_id.as_str())],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        meta.multipart_session_reads(),
        before + 1,
        "ListParts must reuse the pre-authorization session read"
    );
    let before = meta.multipart_session_reads();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("one-read"),
                Some("obj"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[],
                b"part".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        meta.multipart_session_reads(),
        before + 1,
        "UploadPart must reuse the pre-authorization session read"
    );
}

/// PERF-08 regression: activity and webhook outbox entries co-commit with PUT/Copy/Delete/
/// CompleteMultipart publication (no separate FULL audit or EnqueueWebhooks commits), and a
/// 1,000-key DeleteObjects-style batch submits one accumulated EnqueueWebhooks batch.
#[tokio::test]
async fn notification_and_activity_co_commit_and_bulk_webhooks_batch_once() {
    let (h, meta) = in_memory_harness().await;
    let now = cairn_types::Timestamp::from_secs(2_000_000_000);
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("perf8"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    set_notifications(
        &h.meta,
        "perf8",
        vec![endpoint(
            "all",
            &["s3:ObjectCreated:*", "s3:ObjectRemoved:*"],
            None,
        )],
    )
    .await;

    let webhook_submits = meta.webhook_batch_submits();
    let activity_submits = meta.activity_submits();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("perf8"),
                Some("obj"),
                &[],
                &[],
                b"payload".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("perf8"),
                Some("copy"),
                &[],
                &[("x-amz-copy-source", "/perf8/obj")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::DELETE, Some("perf8"), Some("obj"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    // CompleteMultipartUpload notification + activity also co-commit.
    let (upload_id, etag) = start_upload_with_part(&h, "perf8", "mp").await;
    let complete = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
    );
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("perf8"),
                Some("mp"),
                &[("uploadId", upload_id.as_str())],
                &[],
                complete.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    assert_eq!(
        meta.webhook_batch_submits(),
        webhook_submits,
        "PUT/Copy/Delete/Complete webhooks must co-commit, not submit EnqueueWebhooks"
    );
    assert_eq!(
        meta.activity_submits(),
        activity_submits,
        "PUT/Copy/Delete/Complete activity must co-commit, not submit RecordActivity"
    );
    let due = h.meta.list_due_webhooks(100, now).await.unwrap();
    let events: Vec<_> = due
        .iter()
        .map(|e| format!("{:?}:{}", e.event, e.key.as_str()))
        .collect();
    assert!(
        events.iter().any(|e| e.contains("ObjectCreatedPut:obj")),
        "{events:?}"
    );
    assert!(
        events.iter().any(|e| e.contains("ObjectCreatedCopy:copy")),
        "{events:?}"
    );
    assert!(
        events.iter().any(|e| e.contains("ObjectRemovedDelete:obj")),
        "{events:?}"
    );
    assert!(
        events
            .iter()
            .any(|e| e.contains("CompleteMultipartUpload:mp")),
        "{events:?}"
    );
    let activity = h.meta.list_activity(100).await.unwrap();
    for action in [
        "PutObject",
        "CopyObject",
        "DeleteObject",
        "CompleteMultipartUpload",
    ] {
        assert!(
            activity.iter().any(|a| a.action == action),
            "co-committed activity missing {action}: {activity:?}"
        );
    }

    for key in ["d1", "d2", "d3"] {
        drain(
            send(
                &h.svc,
                req(
                    Method::PUT,
                    Some("perf8"),
                    Some(key),
                    &[],
                    &[],
                    b"x".to_vec(),
                ),
            )
            .await,
        )
        .await;
    }
    let webhook_submits = meta.webhook_batch_submits();
    let activity_submits = meta.activity_submits();
    let delete_body = b"<Delete><Object><Key>d1</Key></Object><Object><Key>d2</Key></Object><Object><Key>d3</Key></Object></Delete>".to_vec();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("perf8"),
                None,
                &[("delete", "")],
                &[],
                delete_body,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        meta.webhook_batch_submits(),
        webhook_submits + 1,
        "bulk delete must accumulate all matching webhooks into one EnqueueWebhooks commit"
    );
    assert_eq!(
        meta.activity_submits(),
        activity_submits + 1,
        "bulk delete keeps its single aggregate RecordActivity"
    );
    let due = h.meta.list_due_webhooks(100, now).await.unwrap();
    for key in ["d1", "d2", "d3"] {
        assert!(
            due.iter().any(|e| {
                e.key.as_str() == key
                    && matches!(
                        e.event,
                        cairn_types::notification::EventKind::ObjectRemovedDelete
                    )
            }),
            "missing bulk delete notification for {key}"
        );
    }
}

#[tokio::test]
async fn sidecar_record_carries_final_commit_time_and_row_identity() {
    let (h, meta, clock) = in_memory_harness_with_clock().await;
    let create = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("commit-meta"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(create.0, StatusCode::OK);
    let bucket = BucketName::parse("commit-meta").unwrap();
    let key = ObjectKey::parse("slow").unwrap();
    let preflight_time = clock.now();
    let (request, _) = req(
        Method::PUT,
        Some("commit-meta"),
        Some("slow"),
        &[],
        &[],
        Vec::new(),
    );
    let body_clock = clock.clone();
    let body: cairn_types::BodyStream = Box::pin(futures_util::stream::once(async move {
        body_clock.advance_secs(30);
        Ok(Bytes::from_static(b"slow upload"))
    }));
    let (status, _, _) = drain(send(&h.svc, (request, body)).await).await;
    assert_eq!(status, StatusCode::OK);
    let row = meta
        .current_version(&bucket, &key)
        .await
        .unwrap()
        .expect("committed row");
    assert!(
        row.updated_at > preflight_time,
        "the live row keeps the commit timestamp after staging"
    );
    let storage_path = row.storage_path.clone().expect("storage path");
    let bytes = std::fs::read(h._dir.path().join(storage_path.as_str())).unwrap();
    let (record, payload_len) =
        cairn_types::storage::ObjectMetadataRecord::decode_inline_file(&bytes)
            .unwrap()
            .expect("inline protocol-3 record");
    assert_eq!(payload_len, row.size_physical);
    assert_eq!(record.row_id, row.id);
    assert_eq!(record.created_at, row.created_at);
    assert_eq!(record.updated_at, row.updated_at);
    assert_eq!(record.expire_at, row.expire_at);
    assert_eq!(record.updated_at, clock.now());
}

/// STO-03: a rejected ordinary PUT (post-stage conditional failure) must commit exact cleanup
/// debt before the error response returns, even when the recovery worker is paused. A crash after
/// the response can therefore never let startup rebuild resurrect the rejected upload over the
/// existing object.
#[tokio::test]
async fn rejected_conditional_put_durably_abandons_staged_write() {
    let (mut h, concrete) = in_memory_harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("reject-put"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("reject-put"),
                Some("key"),
                &[],
                &[],
                b"original".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let bucket = BucketName::parse("reject-put").unwrap();
    let key = ObjectKey::parse("key").unwrap();
    let original = concrete
        .current_version(&bucket, &key)
        .await
        .unwrap()
        .expect("original row");

    let (recovery_tx, mut recovery_rx) = tokio::sync::mpsc::unbounded_channel();
    let recover =
        Arc::new(move |recovery: StorageWriteRecovery| recovery_tx.send(recovery).is_ok());
    h.svc = h
        .svc
        .clone()
        .with_storage_runtime(storage_runtime(h.meta.clone(), h.blob.clone(), Some(recover)).await);

    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("reject-put"),
                Some("key"),
                &[],
                &[("if-none-match", "*")],
                b"rejected replacement".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::PRECONDITION_FAILED);

    // The recovery callback has not run, yet the exact staged file still exists while its durable
    // cleanup debt is already committed.
    let recovery = tokio::time::timeout(std::time::Duration::from_secs(1), recovery_rx.recv())
        .await
        .expect("rejection must durably abandon and enqueue recovery")
        .expect("recovery receiver remains open");
    let abandoned_path = recovery.plan.final_path().unwrap().clone();
    assert!(
        h.blob.probe(&abandoned_path).await.is_ok(),
        "paused worker has not physically unlinked the abandoned file"
    );
    let (abandoned_record, _) = cairn_types::storage::ObjectMetadataRecord::decode_inline_file(
        &std::fs::read(h._dir.path().join(abandoned_path.as_str())).unwrap(),
    )
    .unwrap()
    .expect("rejected file still carries its inline metadata trailer");
    assert!(
        abandoned_record.is_staged(),
        "a rejected write must leave its durable metadata staged/uncommitted"
    );
    let batch = match h
        .meta
        .submit(cairn_types::Mutation::ClaimStorageCleanup {
            generation: recovery.plan.generation.clone(),
            limit: 64,
            now: cairn_types::Timestamp(1),
            lease_secs: 60,
        })
        .await
        .unwrap()
    {
        cairn_types::MutationOutcome::StorageCleanupBatch(batch) => batch,
        other => panic!("unexpected cleanup outcome: {other:?}"),
    };
    assert!(
        batch
            .iter()
            .any(|cleanup| cleanup.bucket == bucket && cleanup.path == abandoned_path),
        "durable cleanup debt must protect the rejected file from rebuild resurrection"
    );
    let current = concrete
        .current_version(&bucket, &key)
        .await
        .unwrap()
        .expect("original row remains");
    assert_eq!(current.id, original.id);
}

/// STO-19: a fixed clock makes delete+recreate land at the same owner and creation millisecond;
/// the durable immutable incarnation id must still distinguish the two buckets.
#[tokio::test]
async fn bucket_create_delete_recreate_at_same_millisecond_gets_a_new_incarnation_id() {
    let (h, meta, clock) = in_memory_harness_with_clock().await;
    let name = "same-ms-recreate";
    let bucket_name = BucketName::parse(name).unwrap();
    let (status, _, _) =
        drain(send(&h.svc, req(Method::PUT, Some(name), None, &[], &[], vec![])).await).await;
    assert_eq!(status, StatusCode::OK);
    let first = meta
        .get_bucket(&bucket_name)
        .await
        .unwrap()
        .expect("first bucket");
    assert_eq!(first.created_at, clock.now());
    assert!(first.incarnation_id.is_well_formed());

    let (status, _, _) = drain(
        send(
            &h.svc,
            req(Method::DELETE, Some(name), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    let (status, _, _) =
        drain(send(&h.svc, req(Method::PUT, Some(name), None, &[], &[], vec![])).await).await;
    assert_eq!(status, StatusCode::OK);
    let second = meta
        .get_bucket(&bucket_name)
        .await
        .unwrap()
        .expect("recreated bucket");
    assert_eq!(
        second.created_at, first.created_at,
        "the fixed clock keeps both creates in the same millisecond"
    );
    assert_eq!(
        second.owner_id, first.owner_id,
        "the same principal creates both"
    );
    assert_ne!(
        second.incarnation_id, first.incarnation_id,
        "delete+recreate must mint a fresh immutable incarnation id"
    );
}

/// STO-04: the shared bucket fence serializes object publication with exclusive bucket delete and
/// quota/configuration operations, so an overlay-fast acknowledgement cannot interleave with a
/// bucket deletion or configuration change.
#[tokio::test]
async fn bucket_fence_serializes_publication_and_bucket_operations() {
    let (mut h, _) = in_memory_harness().await;
    let fence = Arc::new(cairn_types::WriteFence::new());
    h.svc = h.svc.clone().with_write_fence(fence.clone());
    for bucket in ["fenced-put", "fenced-delete"] {
        let (status, _, _) = drain(
            send(
                &h.svc,
                req(Method::PUT, Some(bucket), None, &[], &[], vec![]),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
    }

    let exclusive = fence.write_bucket("fenced-put").await;
    let svc = h.svc.clone();
    let put = tokio::spawn(async move {
        drain(
            send(
                &svc,
                req(
                    Method::PUT,
                    Some("fenced-put"),
                    Some("key"),
                    &[],
                    &[],
                    b"value".to_vec(),
                ),
            )
            .await,
        )
        .await
    });
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    assert!(
        !put.is_finished(),
        "object publication must wait for the exclusive bucket operation"
    );
    drop(exclusive);
    let (status, _, _) = put.await.unwrap();
    assert_eq!(status, StatusCode::OK);

    let shared = fence.read_bucket("fenced-delete").await;
    let svc = h.svc.clone();
    let delete = tokio::spawn(async move {
        drain(
            send(
                &svc,
                req(
                    Method::DELETE,
                    Some("fenced-delete"),
                    None,
                    &[],
                    &[],
                    vec![],
                ),
            )
            .await,
        )
        .await
    });
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    assert!(
        !delete.is_finished(),
        "bucket delete must wait for in-flight object publication readers"
    );
    drop(shared);
    let (status, _, _) = delete.await.unwrap();
    assert_eq!(status, StatusCode::NO_CONTENT);
}

struct BlockingTagAuthz {
    entered_tx: std::sync::mpsc::Sender<()>,
    release_rx: Mutex<std::sync::mpsc::Receiver<()>>,
    blocked: AtomicBool,
}

impl cairn_types::traits::AuthorizationEngine for BlockingTagAuthz {
    fn evaluate(&self, input: &cairn_types::authz::AuthzInput) -> cairn_types::authz::Decision {
        use cairn_types::authz::{Action, Decision, DenyReason};
        if matches!(input.action, Action::GetObject | Action::GetObjectVersion) {
            if !self.blocked.swap(true, Ordering::AcqRel) {
                let _ = self.entered_tx.send(());
                let _ = self.release_rx.lock().unwrap().recv();
            }
            if input
                .context
                .existing_tags
                .iter()
                .any(|(key, value)| key == "visibility" && value == "public")
            {
                return Decision::Allow;
            }
            return Decision::Deny(DenyReason::DefaultDeny);
        }
        Decision::Allow
    }
}

/// SEC-03: authorization evaluates the current object's tags, but a concurrent overwrite must not
/// let the request read the replacement version using the old authorization decision.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn authorization_snapshot_prevents_reading_concurrently_overwritten_private_object() {
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let authz = Arc::new(BlockingTagAuthz {
        entered_tx,
        release_rx: Mutex::new(release_rx),
        blocked: AtomicBool::new(false),
    });
    let h = harness_with_authz(authz).await;
    let bucket = "sec-tag-race";
    let create = drain(
        send(
            &h.svc,
            req(Method::PUT, Some(bucket), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(create.0, StatusCode::OK);
    // A bucket policy makes authorization consult object tags even for the owner-created bucket.
    let bucket_name = BucketName::parse(bucket).unwrap();
    h.meta
        .submit(cairn_types::Mutation::SetBucketConfig {
            bucket: bucket_name.clone(),
            aspect: cairn_types::ConfigAspect::Policy,
            doc: Some(cairn_types::ConfigDoc(
                r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::sec-tag-race/*"}]}"#
                    .to_owned(),
            )),
        })
        .await
        .unwrap();
    let put_public = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some(bucket),
                Some("key"),
                &[],
                &[("x-amz-tagging", "visibility=public")],
                b"public bytes".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(put_public.0, StatusCode::OK);

    let svc = h.svc.clone();
    let get = tokio::spawn(async move {
        drain(
            send(
                &svc,
                req(Method::GET, Some(bucket), Some("key"), &[], &[], vec![]),
            )
            .await,
        )
        .await
    });
    tokio::task::spawn_blocking(move || {
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("GET authorization must reach the blocked tag decision")
    })
    .await
    .unwrap();

    let overwrite = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some(bucket),
                Some("key"),
                &[],
                &[("x-amz-tagging", "visibility=private")],
                b"private bytes".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(overwrite.0, StatusCode::OK);
    release_tx.send(()).unwrap();

    let (status, _, body) = get.await.unwrap();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body, b"public bytes",
        "the request must act on the exact object snapshot authorization evaluated"
    );
    assert_ne!(body, b"private bytes");
}

#[tokio::test]
async fn sidecar_record_stores_resolved_object_lock_intent() {
    let (h, meta, _clock) = in_memory_harness_with_clock().await;
    create_lock_bucket(&h, "resolved-lock").await;
    let (status, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("resolved-lock"),
                None,
                &[("object-lock", "")],
                &[],
                default_retention_body("GOVERNANCE", "Days", 2),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("resolved-lock"),
                Some("locked"),
                &[],
                &[],
                b"locked bytes".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let bucket = BucketName::parse("resolved-lock").unwrap();
    let key = ObjectKey::parse("locked").unwrap();
    let row = meta
        .current_version(&bucket, &key)
        .await
        .unwrap()
        .expect("row");
    let storage_path = row.storage_path.clone().unwrap();
    let bytes = std::fs::read(h._dir.path().join(storage_path.as_str())).unwrap();
    let (record, _) = cairn_types::storage::ObjectMetadataRecord::decode_inline_file(&bytes)
        .unwrap()
        .expect("inline record");
    let lock = meta
        .get_object_lock(&bucket, &key, &row.version_id)
        .await
        .unwrap();
    assert_eq!(record.lock_intent.retention, lock.retention);
    assert_eq!(record.lock_intent.legal_hold, Some(lock.legal_hold));
    assert_eq!(
        record.lock_intent.retention.unwrap().retain_until,
        row.created_at.plus_secs(2 * 86_400)
    );
}

fn published_record(
    h: &Harness,
    row: &cairn_types::ObjectVersionRow,
) -> cairn_types::storage::ObjectMetadataRecord {
    let data = row.storage_path.clone().expect("physical row");
    if let Some(metadata) = cairn_types::storage::object_metadata_path(&data) {
        let path = h._dir.path().join(metadata.as_str());
        if path.exists() {
            let bytes = std::fs::read(path).unwrap();
            return cairn_types::storage::ObjectMetadataRecord::decode(&bytes).unwrap();
        }
    }
    let data_bytes = std::fs::read(h._dir.path().join(data.as_str())).unwrap();
    let (record, _) = cairn_types::storage::ObjectMetadataRecord::decode_inline_file(&data_bytes)
        .unwrap()
        .expect("inline metadata trailer");
    record
}

#[tokio::test]
async fn sidecar_record_ttl_matches_the_live_row_for_relative_and_copy() {
    let h = harness().await;
    for bucket in ["sidecar-ttl-src", "sidecar-ttl-dst", "sidecar-ttl-off"] {
        let (st, _, _) = drain(
            send(
                &h.svc,
                req(Method::PUT, Some(bucket), None, &[], &[], vec![]),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
    }
    for bucket in ["sidecar-ttl-src", "sidecar-ttl-dst"] {
        h.meta
            .submit(cairn_types::Mutation::SetBucketConfig {
                bucket: BucketName::parse(bucket).unwrap(),
                aspect: cairn_types::bucket::ConfigAspect::ObjectTtl,
                doc: Some(cairn_types::bucket::ConfigDoc(
                    r#"{"enabled":true,"max_ttl_secs":7200}"#.to_owned(),
                )),
            })
            .await
            .unwrap();
    }
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("sidecar-ttl-src"),
                Some("relative"),
                &[],
                &[("x-amz-meta-object-expires", "+1h")],
                b"body".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let src_key = ObjectKey::parse("relative").unwrap();
    let src_bucket = BucketName::parse("sidecar-ttl-src").unwrap();
    let src_row = h
        .meta
        .get_version(&src_bucket, &src_key, &VersionId::null())
        .await
        .unwrap()
        .unwrap();
    assert!(src_row.expire_at.is_some(), "relative TTL resolved");
    assert_eq!(
        published_record(&h, &src_row).expire_at,
        src_row.expire_at,
        "durable sidecar must carry the same resolved relative deadline as the row"
    );

    // Copying a TTL-bearing source into a non-opted-in destination drops expiry from BOTH the row
    // and the durable sidecar (it must not reappear as expired after a rebuild).
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("sidecar-ttl-off"),
                Some("copied"),
                &[],
                &[("x-amz-copy-source", "/sidecar-ttl-src/relative")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let dropped = h
        .meta
        .get_version(
            &BucketName::parse("sidecar-ttl-off").unwrap(),
            &ObjectKey::parse("copied").unwrap(),
            &VersionId::null(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(dropped.expire_at, None);
    assert_eq!(
        published_record(&h, &dropped).expire_at,
        dropped.expire_at,
        "copied-to-non-TTL sidecar must not retain the source expiry"
    );

    // Copying into an opted-in TTL destination carries the same absolute deadline into both.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("sidecar-ttl-dst"),
                Some("copied"),
                &[],
                &[("x-amz-copy-source", "/sidecar-ttl-src/relative")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let carried = h
        .meta
        .get_version(
            &BucketName::parse("sidecar-ttl-dst").unwrap(),
            &ObjectKey::parse("copied").unwrap(),
            &VersionId::null(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(carried.expire_at, src_row.expire_at);
    assert_eq!(published_record(&h, &carried).expire_at, carried.expire_at);
}

#[tokio::test]
async fn expired_ttl_objects_are_hidden_from_copy_upload_part_copy_attributes_and_metadata() {
    let (h, meta, clock) = in_memory_harness_with_clock().await;
    for bucket in ["ttl-hidden", "ttl-copy-dest"] {
        let (st, _, _) = drain(
            send(
                &h.svc,
                req(Method::PUT, Some(bucket), None, &[], &[], vec![]),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
    }
    for bucket in ["ttl-hidden", "ttl-copy-dest"] {
        meta.submit(cairn_types::Mutation::SetBucketConfig {
            bucket: BucketName::parse(bucket).unwrap(),
            aspect: cairn_types::bucket::ConfigAspect::ObjectTtl,
            doc: Some(cairn_types::bucket::ConfigDoc(
                r#"{"enabled":true,"max_ttl_secs":7200}"#.to_owned(),
            )),
        })
        .await
        .unwrap();
    }
    // A small payroll object for metadata/attribute paths and a >=5 MiB source for part copy.
    for (key, body) in [
        ("meta.txt", vec![b'm'; 16]),
        ("big.bin", vec![b'b'; 5 * 1024 * 1024]),
    ] {
        let (st, _, _) = drain(
            send(
                &h.svc,
                req(
                    Method::PUT,
                    Some("ttl-hidden"),
                    Some(key),
                    &[],
                    &[("x-amz-meta-object-expires", "+1h")],
                    body,
                ),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::OK, "seed {key}");
    }
    clock.advance_secs(3_600);

    // CopyObject (REPLACE + explicit fresh TTL) must not resurrect the expired source.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("ttl-copy-dest"),
                Some("copied"),
                &[],
                &[
                    ("x-amz-copy-source", "/ttl-hidden/meta.txt"),
                    ("x-amz-metadata-directive", "REPLACE"),
                    ("x-amz-meta-object-expires", "+1h"),
                ],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND, "expired copy source hidden");
    assert!(
        meta.get_version(
            &BucketName::parse("ttl-copy-dest").unwrap(),
            &ObjectKey::parse("copied").unwrap(),
            &VersionId::null(),
        )
        .await
        .unwrap()
        .is_none()
    );

    // UploadPartCopy from the expired 5 MiB source is hidden after multipart initiation.
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("ttl-copy-dest"),
                Some("multipart"),
                &[("uploads", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let xml = String::from_utf8(body).unwrap();
    let upload_id = xml
        .split_once("<UploadId>")
        .and_then(|(_, rest)| rest.split_once("</UploadId>"))
        .map(|(id, _)| id.to_owned())
        .expect("multipart initiate returns UploadId");
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("ttl-copy-dest"),
                Some("multipart"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[("x-amz-copy-source", "/ttl-hidden/big.bin")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::NOT_FOUND,
        "expired upload-part-copy source hidden"
    );

    // GetObjectAttributes and every metadata handler resolve through the same visibility predicate.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("ttl-hidden"),
                Some("meta.txt"),
                &[("attributes", "")],
                &[("x-amz-object-attributes", "ETag,ObjectSize")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    for (method, query) in [
        (Method::GET, vec![("tagging", "")]),
        (Method::PUT, vec![("tagging", "")]),
        (Method::DELETE, vec![("tagging", "")]),
        (Method::GET, vec![("acl", "")]),
        (Method::PUT, vec![("acl", "")]),
        (Method::GET, vec![("retention", "")]),
        (Method::GET, vec![("legal-hold", "")]),
    ] {
        let body = if method == Method::PUT && query[0].0 == "tagging" {
            b"<Tagging><TagSet/></Tagging>".to_vec()
        } else {
            vec![]
        };
        let (st, _, _) = drain(
            send(
                &h.svc,
                req(
                    method.clone(),
                    Some("ttl-hidden"),
                    Some("meta.txt"),
                    &query,
                    &[],
                    body,
                ),
            )
            .await,
        )
        .await;
        assert_eq!(
            st,
            StatusCode::NOT_FOUND,
            "{method} ?{} must hide expired object",
            query[0].0
        );
    }
}

#[tokio::test]
async fn block_public_access_rejects_public_acl_and_policy_writes() {
    let h = harness_with_authz(Arc::new(cairn_authz::PolicyEngine)).await;
    acl_enabled_bucket(&h, "bpa-enforce").await;
    let cfg = b"<PublicAccessBlockConfiguration><BlockPublicAcls>true</BlockPublicAcls><IgnorePublicAcls>false</IgnorePublicAcls><BlockPublicPolicy>true</BlockPublicPolicy><RestrictPublicBuckets>false</RestrictPublicBuckets></PublicAccessBlockConfiguration>".to_vec();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("bpa-enforce"),
                None,
                &[("publicAccessBlock", "")],
                &[],
                cfg,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Seed a private object so ACL subresource writes have a target.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("bpa-enforce"),
                Some("obj"),
                &[],
                &[],
                b"body".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Inline canned public ACL on PutObject is rejected before the object is stored.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("bpa-enforce"),
                Some("inline-public"),
                &[],
                &[("x-amz-acl", "public-read")],
                b"body".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    assert!(
        h.meta
            .current_version(
                &BucketName::parse("bpa-enforce").unwrap(),
                &ObjectKey::parse("inline-public").unwrap(),
            )
            .await
            .unwrap()
            .is_none()
    );

    // PutObjectAcl and PutBucketAcl public grants are rejected with 403.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("bpa-enforce"),
                Some("obj"),
                &[("acl", "")],
                &[("x-amz-acl", "public-read")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("bpa-enforce"),
                None,
                &[("acl", "")],
                &[("x-amz-acl", "public-read")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Public bucket policy write is rejected when BlockPublicPolicy is on.
    let public_policy = br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::bpa-enforce/*"}]}"#.to_vec();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("bpa-enforce"),
                None,
                &[("policy", "")],
                &[],
                public_policy,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Anonymous access remains denied (nothing public was stored).
    let (mut anon, anon_body) = req(
        Method::GET,
        Some("bpa-enforce"),
        Some("obj"),
        &[],
        &[],
        vec![],
    );
    anon.principal = None;
    let (st, _, _) = drain(h.svc.handle(anon, anon_body).await).await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Account-level BlockPublicAcls also applies to a fresh bucket.
    h.meta
        .submit(cairn_types::Mutation::SetAccountPublicAccessBlock(
            cairn_types::authz::PublicAccessBlock {
                block_public_acls: true,
                ..Default::default()
            },
        ))
        .await
        .unwrap();
    acl_enabled_bucket(&h, "bpa-account").await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("bpa-account"),
                Some("inline"),
                &[],
                &[("x-amz-acl", "public-read")],
                b"body".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn inline_write_headers_require_dedicated_actions() {
    let h = harness_with_authz(Arc::new(cairn_authz::PolicyEngine)).await;
    acl_enabled_bucket(&h, "inline-acl").await;
    create_lock_bucket(&h, "inline-lock").await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("inline-tags"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    // Seed a private object for plain-put success.
    let writer = member_with_policy(
        "writer",
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":["arn:aws:s3:::inline-tags/*","arn:aws:s3:::inline-lock/*","arn:aws:s3:::inline-acl/*"]}]}"#,
    );

    // Plain PutObject is allowed by the PutObject-only grant.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("inline-tags"),
                Some("plain"),
                &[],
                &[],
                b"ok".to_vec(),
                writer.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Inline tagging on PutObject requires PutObjectTagging.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("inline-tags"),
                Some("tagged"),
                &[],
                &[("x-amz-tagging", "team=eng")],
                b"body".to_vec(),
                writer.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    // Inline tagging on CreateMultipartUpload likewise requires PutObjectTagging.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::POST,
                Some("inline-tags"),
                Some("mpu"),
                &[("uploads", "")],
                &[("x-amz-tagging", "team=eng")],
                vec![],
                writer.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    // Inline Object Lock headers on PutObject require the dedicated retention/legal-hold actions.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("inline-lock"),
                Some("locked"),
                &[],
                &[
                    ("x-amz-object-lock-mode", "GOVERNANCE"),
                    (
                        "x-amz-object-lock-retain-until-date",
                        "2099-01-01T00:00:00Z",
                    ),
                ],
                b"body".to_vec(),
                writer.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    // Inline canned ACL on PutObject requires PutObjectAcl.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req_with_principal(
                Method::PUT,
                Some("inline-acl"),
                Some("canned"),
                &[],
                &[("x-amz-acl", "public-read")],
                b"body".to_vec(),
                writer,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Granting the dedicated actions lets each inline write succeed.
    let privileged = member_with_policy(
        "privileged",
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:PutObject","s3:PutObjectTagging","s3:PutObjectRetention","s3:PutObjectLegalHold","s3:PutObjectAcl"],"Resource":["arn:aws:s3:::inline-tags/*","arn:aws:s3:::inline-lock/*","arn:aws:s3:::inline-acl/*"]}]}"#,
    );
    for (bucket, headers) in [
        ("inline-tags", vec![("x-amz-tagging", "team=eng")]),
        (
            "inline-lock",
            vec![
                ("x-amz-object-lock-mode", "GOVERNANCE"),
                (
                    "x-amz-object-lock-retain-until-date",
                    "2099-01-01T00:00:00Z",
                ),
            ],
        ),
        ("inline-acl", vec![("x-amz-acl", "public-read")]),
    ] {
        let (st, _, _) = drain(
            send(
                &h.svc,
                req_with_principal(
                    Method::PUT,
                    Some(bucket),
                    Some("allowed"),
                    &[],
                    &headers,
                    b"body".to_vec(),
                    privileged.clone(),
                ),
            )
            .await,
        )
        .await;
        assert_eq!(
            st,
            StatusCode::OK,
            "dedicated-action grant succeeds on {bucket}"
        );
    }
}

/// Audit PERF-05: a versioned GET on one key must not wait on another key's pending overlay
/// fold. The fold for `pending` is deliberately held in flight; with a policy on the bucket the
/// version-scoped authorization path also runs, and `seed` still answers promptly while a
/// versioned read of `pending` itself still waits for its own key.
#[tokio::test]
async fn versioned_get_waits_only_for_its_own_overlay_key() {
    use std::time::Duration;
    let (h, meta) = in_memory_harness().await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("perf05"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let vcfg =
        b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".to_vec();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("perf05"),
                None,
                &[("versioning", "")],
                &[],
                vcfg,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let policy = br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":["s3:GetObject","s3:GetObjectVersion"],"Resource":"arn:aws:s3:::perf05/*"}]}"#.to_vec();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("perf05"),
                None,
                &[("policy", "")],
                &[],
                policy,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    let (st, seed_headers, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("perf05"),
                Some("seed"),
                &[],
                &[],
                b"seed".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let seed_version = header(&seed_headers, "x-amz-version-id")
        .expect("versioned seed response")
        .to_owned();

    let meta_dyn: Arc<dyn MetadataStore> = meta.clone();
    let overlay = cairn_protocol::Overlay::start(meta_dyn, 16);
    let svc = h.svc.with_overlay(overlay);
    meta.hang_next_object_put_ack();
    let (st, _, _) = drain(
        send(
            &svc,
            req(
                Method::PUT,
                Some("perf05"),
                Some("pending"),
                &[],
                &[],
                b"pending".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    for _ in 0..1000 {
        if meta.object_put_ack_is_hanging() {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(
        meta.object_put_ack_is_hanging(),
        "the pending key's overlay fold should be held in flight"
    );

    let (status, _, body) = tokio::time::timeout(Duration::from_secs(2), async {
        let resp = send(
            &svc,
            req(
                Method::GET,
                Some("perf05"),
                Some("seed"),
                &[("versionId", seed_version.as_str())],
                &[],
                vec![],
            ),
        )
        .await;
        drain(resp).await
    })
    .await
    .expect("versioned GET of an unrelated key must not wait for the global overlay");
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, b"seed");

    let pending = tokio::time::timeout(Duration::from_millis(50), async {
        send(
            &svc,
            req(
                Method::GET,
                Some("perf05"),
                Some("pending"),
                &[("versionId", "null")],
                &[],
                vec![],
            ),
        )
        .await
    })
    .await;
    assert!(
        pending.is_err(),
        "a versioned read of the pending key itself must wait for its own fold"
    );
}

// --- audit remediation regression tests (low lane) -------------------------------------------

async fn harness_with_max_object_size(max: u64) -> Harness {
    let dir = tempfile::tempdir().unwrap();
    let meta: Arc<dyn MetadataStore> = Arc::new(cairn_meta::open_in_memory().unwrap());
    let blob: Arc<dyn BlobStore> = Arc::new(
        cairn_blob::LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
            .await
            .unwrap(),
    );
    let clock = Arc::new(cairn_types::testing::TestClock::default());
    let crypto: Arc<dyn cairn_types::traits::Crypto> =
        Arc::new(cairn_crypto::SystemCrypto::new([7u8; 32].into()));
    let (runtime, recovery_slots) = storage_runtime_with_slots(meta.clone(), blob.clone()).await;
    let svc = S3Service::new(
        meta.clone(),
        blob.clone(),
        Arc::new(cairn_types::testing::AllowAll),
        clock,
        crypto,
        "us-east-1".to_owned(),
        max,
    )
    .with_storage_runtime(runtime.clone());
    Harness {
        svc,
        runtime,
        recovery_slots,
        meta,
        blob,
        _dir: dir,
    }
}

async fn harness_with_clock_and_after_assemble_gate() -> (
    Harness,
    Arc<AssembleGateBlob>,
    Arc<cairn_types::testing::TestClock>,
) {
    let dir = tempfile::tempdir().unwrap();
    let meta: Arc<dyn MetadataStore> = Arc::new(cairn_meta::open_in_memory().unwrap());
    let inner: Arc<dyn BlobStore> = Arc::new(
        cairn_blob::LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
            .await
            .unwrap(),
    );
    let gate = Arc::new(AssembleGateBlob::new_after_assemble(inner));
    let blob: Arc<dyn BlobStore> = gate.clone();
    let clock = Arc::new(cairn_types::testing::TestClock::default());
    let (runtime, recovery_slots) = storage_runtime_with_slots(meta.clone(), blob.clone()).await;
    let svc = S3Service::new(
        meta.clone(),
        blob.clone(),
        Arc::new(cairn_types::testing::AllowAll),
        clock.clone(),
        Arc::new(cairn_crypto::SystemCrypto::new([7u8; 32].into())),
        "us-east-1".to_owned(),
        5 * 1024 * 1024 * 1024,
    )
    .with_storage_runtime(runtime.clone());
    (
        Harness {
            svc,
            runtime,
            recovery_slots,
            meta,
            blob,
            _dir: dir,
        },
        gate,
        clock,
    )
}

#[tokio::test]
async fn corrupt_bucket_encryption_config_fails_closed() {
    let h = harness().await;
    let bucket = BucketName::parse("badenccfg").unwrap();
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("badenccfg"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    for corrupt in [
        "{not json",
        r#"{"required":"yes"}"#,
        r#"{"algorithm":"rot13"}"#,
    ] {
        h.meta
            .submit(cairn_types::Mutation::SetBucketConfig {
                bucket: bucket.clone(),
                aspect: cairn_types::ConfigAspect::Encryption,
                doc: Some(cairn_types::ConfigDoc(corrupt.to_owned())),
            })
            .await
            .unwrap();
        let (st, _, _) = drain(
            send(
                &h.svc,
                req(
                    Method::GET,
                    Some("badenccfg"),
                    None,
                    &[("encryption", "")],
                    &[],
                    vec![],
                ),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::INTERNAL_SERVER_ERROR, "GET {corrupt}");
        let (st, _, _) = drain(
            send(
                &h.svc,
                req(
                    Method::PUT,
                    Some("badenccfg"),
                    Some("k"),
                    &[],
                    &[],
                    b"plaintext".to_vec(),
                ),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::INTERNAL_SERVER_ERROR, "PUT {corrupt}");
        assert!(
            h.meta
                .current_version(&bucket, &ObjectKey::parse("k").unwrap())
                .await
                .unwrap()
                .is_none(),
            "corrupt encryption config must not accept a write"
        );
    }
}

#[tokio::test]
async fn multipart_commit_time_and_ttl_start_after_assembly() {
    let (h, gate, clock) = harness_with_clock_and_after_assemble_gate().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("mpttl"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    h.meta
        .submit(cairn_types::Mutation::SetBucketConfig {
            bucket: BucketName::parse("mpttl").unwrap(),
            aspect: cairn_types::ConfigAspect::ObjectTtl,
            doc: Some(cairn_types::ConfigDoc(
                r#"{"enabled":true,"max_ttl_secs":7200}"#.to_owned(),
            )),
        })
        .await
        .unwrap();
    let upload = initiate(
        &h.svc,
        "mpttl",
        "obj",
        &[("x-amz-meta-object-expires", "+1h")],
    )
    .await;
    let etag = upload_part(&h.svc, "mpttl", "obj", &upload, 1, b"body".to_vec()).await;
    let xml = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
    );
    let svc = h.svc.clone();
    let upload_clone = upload.clone();
    let task = tokio::spawn(async move {
        drain(
            send(
                &svc,
                req(
                    Method::POST,
                    Some("mpttl"),
                    Some("obj"),
                    &[("uploadId", upload_clone.as_str())],
                    &[],
                    xml.into_bytes(),
                ),
            )
            .await,
        )
        .await
    });
    gate.wait_until_entered().await;
    let before = clock.now();
    clock.advance_secs(600);
    gate.release();
    let (st, _, _) = task.await.unwrap();
    assert_eq!(st, StatusCode::OK);
    let row = h
        .meta
        .current_version(
            &BucketName::parse("mpttl").unwrap(),
            &ObjectKey::parse("obj").unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.created_at, clock.now());
    assert!(row.created_at > before);
    assert_eq!(row.expire_at, Some(clock.now().plus_secs(3_600)));
}

#[tokio::test]
async fn multipart_default_object_lock_starts_after_assembly() {
    let (h, gate, clock) = harness_with_clock_and_after_assemble_gate().await;
    create_lock_bucket(&h, "mplock").await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("mplock"),
                None,
                &[("object-lock", "")],
                &[],
                default_retention_body("GOVERNANCE", "Days", 1),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let upload = initiate(&h.svc, "mplock", "obj", &[]).await;
    let etag = upload_part(&h.svc, "mplock", "obj", &upload, 1, b"body".to_vec()).await;
    let xml = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
    );
    let svc = h.svc.clone();
    let upload_clone = upload.clone();
    let task = tokio::spawn(async move {
        drain(
            send(
                &svc,
                req(
                    Method::POST,
                    Some("mplock"),
                    Some("obj"),
                    &[("uploadId", upload_clone.as_str())],
                    &[],
                    xml.into_bytes(),
                ),
            )
            .await,
        )
        .await
    });
    gate.wait_until_entered().await;
    clock.advance_secs(600);
    gate.release();
    let (st, _, _) = task.await.unwrap();
    assert_eq!(st, StatusCode::OK);
    let bucket = BucketName::parse("mplock").unwrap();
    let key = ObjectKey::parse("obj").unwrap();
    let row = h
        .meta
        .current_version(&bucket, &key)
        .await
        .unwrap()
        .unwrap();
    let lock = h
        .meta
        .get_object_lock(&bucket, &key, &row.version_id)
        .await
        .unwrap();
    assert_eq!(
        lock.retention.unwrap().retain_until,
        clock.now().plus_secs(86_400),
        "assembly duration must not shorten bucket default retention"
    );
}

#[tokio::test]
async fn public_access_block_and_ownership_require_valid_xml() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("xmlcfg"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    for bad in [
        &b""[..],
        b"not xml",
        b"<PublicAccessBlockConfiguration><BlockPublicAcls>",
        b"<PublicAccessBlockConfiguration><BlockPublicAcls>yes</BlockPublicAcls></PublicAccessBlockConfiguration>",
    ] {
        let (st, _, _) = drain(
            send(
                &h.svc,
                req(
                    Method::PUT,
                    Some("xmlcfg"),
                    None,
                    &[("publicAccessBlock", "")],
                    &[],
                    bad.to_vec(),
                ),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
    }
    // Malformed PAB documents must not have stored an all-false configuration.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("xmlcfg"),
                None,
                &[("publicAccessBlock", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND, "no partial PAB config stored");
    // A namespace-prefixed valid document parses.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("xmlcfg"),
                None,
                &[("publicAccessBlock", "")],
                &[],
                b"<s3:PublicAccessBlockConfiguration xmlns:s3=\"x\"><s3:BlockPublicAcls>true</s3:BlockPublicAcls></s3:PublicAccessBlockConfiguration>".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    for bad in [
        &b"<OwnershipControls><Rule>"[..],
        b"<OwnershipControls><!-- ObjectWriter --></OwnershipControls>",
        b"<OwnershipControls><Rule><ObjectOwnership>Bogus</ObjectOwnership></Rule></OwnershipControls>",
    ] {
        let (st, _, _) = drain(
            send(
                &h.svc,
                req(
                    Method::PUT,
                    Some("xmlcfg"),
                    None,
                    &[("ownershipControls", "")],
                    &[],
                    bad.to_vec(),
                ),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
    }
    let (_, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("xmlcfg"),
                None,
                &[("ownershipControls", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert!(
        String::from_utf8(body)
            .unwrap()
            .contains("BucketOwnerEnforced"),
        "malformed ownership bodies must not change the mode"
    );
}

#[tokio::test]
async fn acl_ids_are_xml_escaped_on_read() {
    let h = harness().await;
    acl_enabled_bucket(&h, "aclx").await;
    let body = b"<AccessControlPolicy>\
        <Owner><ID>o&lt;&amp;</ID></Owner>\
        <AccessControlList>\
            <Grant><Grantee xsi:type=\"CanonicalUser\"><ID>u&lt;&amp;</ID></Grantee><Permission>READ</Permission></Grant>\
        </AccessControlList>\
        </AccessControlPolicy>".to_vec();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("aclx"), None, &[("acl", "")], &[], body),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("aclx"), None, &[("acl", "")], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let xml = String::from_utf8(body).unwrap();
    assert!(xml.contains("o&lt;&amp;"), "escaped owner id: {xml}");
    assert!(!xml.contains("<ID>o<&"), "raw owner id injected: {xml}");
    let parsed = cairn_xml::parse_access_control_policy(xml.as_bytes()).unwrap();
    assert_eq!(parsed.owner, UserId("o<&".to_owned()));
}

#[tokio::test]
async fn put_bucket_versioning_rejects_missing_or_unversioned_status() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("verbad"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    for bad in [
        &b""[..],
        b"not xml",
        b"<VersioningConfiguration/>",
        b"<VersioningConfiguration><Status></Status></VersioningConfiguration>",
        b"<VersioningConfiguration><Status>Unversioned</Status></VersioningConfiguration>",
    ] {
        let (st, _, _) = drain(
            send(
                &h.svc,
                req(
                    Method::PUT,
                    Some("verbad"),
                    None,
                    &[("versioning", "")],
                    &[],
                    bad.to_vec(),
                ),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
    }
    let enabled =
        b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".to_vec();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("verbad"),
                None,
                &[("versioning", "")],
                &[],
                enabled.clone(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    // Enabled -> Unversioned is rejected and state stays Enabled.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("verbad"),
                None,
                &[("versioning", "")],
                &[],
                b"<VersioningConfiguration><Status>Unversioned</Status></VersioningConfiguration>"
                    .to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    let (_, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("verbad"),
                None,
                &[("versioning", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert!(
        String::from_utf8(body)
            .unwrap()
            .contains("<Status>Enabled</Status>")
    );
}

#[tokio::test]
async fn streaming_put_at_ceiling_is_not_rejected_by_framed_content_length() {
    let h = harness_with_max_object_size(64).await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("streambig"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let payload = vec![b'x'; 64];
    let mut framed = Vec::new();
    framed.extend_from_slice(format!("{:x}\r\n", payload.len()).as_bytes());
    framed.extend_from_slice(&payload);
    framed.extend_from_slice(b"\r\n0\r\n\r\n");
    assert!(framed.len() > 64);
    let content_length = framed.len().to_string();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("streambig"),
                Some("obj"),
                &[],
                &[
                    ("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD"),
                    ("content-length", content_length.as_str()),
                    ("x-amz-decoded-content-length", "64"),
                ],
                framed,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("streambig"),
                Some("obj"),
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body, payload);
    // Declared decoded length above the ceiling is rejected before staging.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("streambig"),
                Some("too-big"),
                &[],
                &[
                    ("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD"),
                    ("x-amz-decoded-content-length", "65"),
                ],
                b"1\r\nx\r\n0\r\n\r\n".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    // Plain oversize declared length stays rejected.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("streambig"),
                Some("plain-big"),
                &[],
                &[("content-length", "65")],
                b"x".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn bucket_existence_oracles_return_uniform_access_denied() {
    let h = harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("oracleb"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    for bucket in ["oracleb", "no-such-oracle-bucket"] {
        let (st, _, _) = drain(
            send(
                &h.svc,
                req(
                    Method::OPTIONS,
                    Some(bucket),
                    None,
                    &[],
                    &[
                        ("origin", "https://app.example"),
                        ("access-control-request-method", "GET"),
                    ],
                    vec![],
                ),
            )
            .await,
        )
        .await;
        assert_eq!(st, StatusCode::FORBIDDEN, "preflight {bucket}");
    }
    // Copy from a non-existent bucket returns the same AccessDenied as an unauthorized existing one.
    let h = harness_with_authz(Arc::new(DenyGetObjectOn("srcb"))).await;
    for b in ["destb"] {
        drain(send(&h.svc, req(Method::PUT, Some(b), None, &[], &[], vec![])).await).await;
    }
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("destb"),
                Some("dst"),
                &[],
                &[("x-amz-copy-source", "/missing-src-bucket/key")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    assert!(
        !String::from_utf8(body).unwrap().contains("NoSuchBucket"),
        "missing source bucket must not be distinguishable"
    );
}

#[tokio::test]
async fn minor_protocol_validation_hardening() {
    let h = harness().await;
    acl_enabled_bucket(&h, "hardening").await;
    // Invalid canned ACL is rejected instead of being silently ignored.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("hardening"),
                Some("k"),
                &[],
                &[("x-amz-acl", "not-a-canned-acl")],
                b"x".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert!(
        h.meta
            .current_version(
                &BucketName::parse("hardening").unwrap(),
                &ObjectKey::parse("k").unwrap()
            )
            .await
            .unwrap()
            .is_none()
    );
    // Invalid bucket-key-enabled boolean is rejected.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("hardening"),
                Some("k"),
                &[],
                &[
                    ("x-amz-server-side-encryption", "aws:kms"),
                    ("x-amz-server-side-encryption-aws-kms-key-id", "alias/app"),
                    ("x-amz-server-side-encryption-bucket-key-enabled", "maybe"),
                ],
                b"x".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    // Invalid UTF-8 policy is rejected, not lossily stored.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("hardening"),
                None,
                &[("policy", "")],
                &[],
                vec![0xff, 0xfe, 0x00],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    // list_parts rejects a malformed marker and accepts an empty marker.
    let upload = initiate(&h.svc, "hardening", "obj", &[]).await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("hardening"),
                Some("obj"),
                &[("uploadId", upload.as_str()), ("part-number-marker", "abc")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::GET,
                Some("hardening"),
                Some("obj"),
                &[("uploadId", upload.as_str()), ("part-number-marker", "")],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    // Upload listing rejects an unimplemented delimiter instead of ignoring it.
    for (delimiter, expected) in [("", StatusCode::OK), ("/", StatusCode::NOT_IMPLEMENTED)] {
        let (st, _, _) = drain(
            send(
                &h.svc,
                req(
                    Method::GET,
                    Some("hardening"),
                    None,
                    &[("uploads", ""), ("delimiter", delimiter)],
                    &[],
                    vec![],
                ),
            )
            .await,
        )
        .await;
        assert_eq!(st, expected, "delimiter {delimiter:?}");
    }
    // Copy source range past the object end is rejected (no silent clamp).
    drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("hardening"),
                Some("src"),
                &[],
                &[],
                b"abc".to_vec(),
            ),
        )
        .await,
    )
    .await;
    let upload2 = initiate(&h.svc, "hardening", "dst", &[]).await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("hardening"),
                Some("dst"),
                &[("uploadId", upload2.as_str()), ("partNumber", "1")],
                &[
                    ("x-amz-copy-source", "/hardening/src"),
                    ("x-amz-copy-source-range", "bytes=0-10"),
                ],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::RANGE_NOT_SATISFIABLE);
    // Malformed copy-source percent escapes are rejected.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("hardening"),
                Some("badcopy"),
                &[],
                &[("x-amz-copy-source", "/hardening/%ZZ")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn malformed_stored_sse_descriptor_fails_head_closed() {
    use cairn_types::meta::{InitialObjectState, Precondition};
    let (h, meta) = in_memory_harness().await;
    drain(
        send(
            &h.svc,
            req(Method::PUT, Some("badsse"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("badsse"),
                Some("k"),
                &[],
                &[],
                b"x".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let bucket = BucketName::parse("badsse").unwrap();
    let key = ObjectKey::parse("k").unwrap();
    let mut corrupt = meta.current_version(&bucket, &key).await.unwrap().unwrap();
    corrupt.sse_descriptor = Some("{bad".to_owned());
    let generation = StorageToken::generate();
    meta.submit(cairn_types::Mutation::BeginStorageGeneration {
        generation: generation.clone(),
    })
    .await
    .unwrap();
    corrupt.id = StorageToken::generate().as_str().to_owned();
    let planned = h
        .blob
        .plan_write(
            bucket.clone(),
            generation,
            StorageWriteTarget::Object {
                key: key.clone(),
                version_id: corrupt.version_id.clone(),
                row_id: corrupt.id.clone(),
            },
        )
        .unwrap();
    let plan = planned.plan().clone();
    let cairn_types::MutationOutcome::StorageAdmission(receipt) = h
        .meta
        .submit(cairn_types::Mutation::Storage {
            bucket: bucket.clone(),
            operation: StorageMutation::Reserve {
                plan: Box::new(plan.clone()),
                now: cairn_types::Timestamp(1),
            },
        })
        .await
        .unwrap()
    else {
        panic!("object admission expected")
    };
    let (_, lease) =
        StorageIoWatch::new(plan.attempt.clone(), plan.generation.clone(), Arc::new(()));
    let permit = planned.admit(receipt, lease).unwrap();
    let path = plan.final_path().unwrap().clone();
    let source = h
        ._dir
        .path()
        .join(corrupt.storage_path.as_ref().unwrap().as_str());
    let destination = h._dir.path().join(path.as_str());
    let temporary = h._dir.path().join(
        plan.paths
            .iter()
            .find(|path| path.role == cairn_types::storage::StoragePathRole::Temporary)
            .unwrap()
            .path
            .as_str(),
    );
    std::fs::copy(&source, &temporary).unwrap();
    std::fs::File::open(&temporary).unwrap().sync_all().unwrap();
    std::fs::rename(temporary, &destination).unwrap();
    std::fs::File::open(destination.parent().unwrap())
        .unwrap()
        .sync_all()
        .unwrap();
    corrupt.storage_path = Some(path);
    h.meta
        .submit(cairn_types::Mutation::PublishStorageWrite {
            plan: Box::new(plan),
            operation: Box::new(cairn_types::Mutation::PutObjectVersion {
                row: Box::new(corrupt),
                precondition: Precondition::default(),
                initial_state: InitialObjectState::default(),
                replication: Vec::new(),
            }),
            index_spool: cairn_types::blob::IndexSpoolState::Materialized,
            activity: None,
            webhooks: Vec::new(),
        })
        .await
        .unwrap();
    drop(permit);
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::HEAD, Some("badsse"), Some("k"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::INTERNAL_SERVER_ERROR);
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("badsse"), Some("k"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::INTERNAL_SERVER_ERROR);
}

/// STO-03: after the Writer publication succeeds, a metadata-finalization failure returns no ACK
/// but must never abandon or delete the live row/file; the durable record stays staged and a
/// later reconciliation sees the path as live.
#[tokio::test]
async fn finalize_failure_after_publication_preserves_live_put_row_and_staged_metadata() {
    let hf = harness_with_finalize_fault(false, false).await;
    let h = &hf.harness;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("fin-put"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    hf.fault.fail_next();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("fin-put"),
                Some("object"),
                &[],
                &[],
                b"published bytes".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::INTERNAL_SERVER_ERROR);

    let bucket = BucketName::parse("fin-put").unwrap();
    let key = ObjectKey::parse("object").unwrap();
    let row = hf
        .meta
        .current_version(&bucket, &key)
        .await
        .unwrap()
        .expect("the published row stays live after finalization failure");
    let storage_path = row.storage_path.clone().unwrap();
    let record = hf.record(&row);
    assert!(
        record.is_staged(),
        "finalization failed before the committed marker was written"
    );
    let abs = h._dir.path().join(storage_path.as_str());
    assert!(abs.is_file());
    h.settle_recovery().await;
    assert!(
        abs.is_file(),
        "a post-publication finalization failure must not abandon or unlink the live file"
    );
    assert_eq!(
        hf.meta
            .current_version(&bucket, &key)
            .await
            .unwrap()
            .unwrap()
            .id,
        row.id
    );
}

#[tokio::test]
async fn finalize_failure_after_publication_preserves_live_copy_and_complete_rows() {
    let hf = harness_with_finalize_fault(false, false).await;
    let h = &hf.harness;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("fin-copy"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("fin-copy"),
                Some("src"),
                &[],
                &[],
                b"copy source".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Copy: publication succeeded, then finalization fails.
    hf.fault.fail_next();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("fin-copy"),
                Some("dst"),
                &[],
                &[("x-amz-copy-source", "/fin-copy/src")],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::INTERNAL_SERVER_ERROR);
    let bucket = BucketName::parse("fin-copy").unwrap();
    let dst = hf
        .meta
        .current_version(&bucket, &ObjectKey::parse("dst").unwrap())
        .await
        .unwrap()
        .expect("copy row stays live");
    let dst_path = dst.storage_path.clone().unwrap();
    assert!(hf.record(&dst).is_staged());
    assert!(h._dir.path().join(dst_path.as_str()).is_file());
    h.settle_recovery().await;
    assert!(h._dir.path().join(dst_path.as_str()).is_file());

    // CompleteMultipartUpload: publication succeeded, then finalization fails.
    let upload_id = init_mpu(h, "fin-complete", "done").await;
    let (st, hdrs, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("fin-complete"),
                Some("done"),
                &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                &[],
                b"assembled bytes".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let etag = header(&hdrs, "etag").unwrap().to_owned();
    let complete = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
    );
    hf.fault.fail_next();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::POST,
                Some("fin-complete"),
                Some("done"),
                &[("uploadId", upload_id.as_str())],
                &[("content-type", "application/xml")],
                complete.into_bytes(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::INTERNAL_SERVER_ERROR);
    let complete_bucket = BucketName::parse("fin-complete").unwrap();
    let done = hf
        .meta
        .current_version(&complete_bucket, &ObjectKey::parse("done").unwrap())
        .await
        .unwrap()
        .expect("completed row stays live");
    let done_path = done.storage_path.clone().unwrap();
    assert!(hf.record(&done).is_staged());
    assert!(h._dir.path().join(done_path.as_str()).is_file());
    h.settle_recovery().await;
    assert!(h._dir.path().join(done_path.as_str()).is_file());
}

/// STO-03 overlay-fast ordering: all checks and committed finalization happen before the overlay
/// ACK; while finalization is paused the row is invisible and the durable record is still staged.
#[tokio::test]
async fn overlay_fast_finalization_precedes_ack_and_failure_leaves_no_row() {
    let hf = harness_with_finalize_fault(true, false).await;
    let h = &hf.harness;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("ov-fin"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    hf.fault.pause_next();
    let svc = h.svc.clone();
    let put = tokio::spawn(async move {
        drain(
            send(
                &svc,
                req(
                    Method::PUT,
                    Some("ov-fin"),
                    Some("key"),
                    &[],
                    &[],
                    b"overlay bytes".to_vec(),
                ),
            )
            .await,
        )
        .await
    });
    hf.fault.wait_until_entered().await;
    let bucket = BucketName::parse("ov-fin").unwrap();
    let key = ObjectKey::parse("key").unwrap();
    assert!(
        hf.meta
            .current_version(&bucket, &key)
            .await
            .unwrap()
            .is_none(),
        "the fold cannot see the row before the overlay ACK"
    );
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("ov-fin"), Some("key"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND, "no ACK before finalization");
    let bucket_dir = h._dir.path().join(bucket.as_str());
    let files: Vec<_> = std::fs::read_dir(&bucket_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(files.len(), 1, "one staged inline object file");
    let (staged_record, _) = cairn_types::storage::ObjectMetadataRecord::decode_inline_file(
        &std::fs::read(&files[0]).unwrap(),
    )
    .unwrap()
    .expect("staged inline record");
    assert!(
        staged_record.is_staged(),
        "finalization has not completed while paused"
    );
    hf.fault.release();
    let (st, _, _) = put.await.unwrap();
    assert_eq!(st, StatusCode::OK);
    hf.overlay.as_ref().unwrap().drain().await.unwrap();
    let row = hf
        .meta
        .current_version(&bucket, &key)
        .await
        .unwrap()
        .expect("acknowledged overlay write folds");
    assert!(
        !hf.record(&row).is_staged(),
        "ACK follows committed finalize"
    );
    let (st, _, body) = drain(
        send(
            &h.svc,
            req(Method::GET, Some("ov-fin"), Some("key"), &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body, b"overlay bytes");

    // A finalization failure before overlay ACK leaves no row and durably abandons the staged file.
    hf.fault.fail_next();
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("ov-fin"),
                Some("other"),
                &[],
                &[],
                b"must not ack".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(
        hf.meta
            .current_version(&bucket, &ObjectKey::parse("other").unwrap())
            .await
            .unwrap()
            .is_none()
    );
    h.settle_recovery().await;
    assert_eq!(
        blob_file_count(h._dir.path()),
        1,
        "only the committed key file remains after the rejected overlay write is reclaimed"
    );
}

/// STO-03 cancellation: dropping an overlay-fast request while deferred before committed
/// finalization leaves an uncommitted staged file and no visible row.
#[tokio::test]
async fn cancelled_overlay_fast_put_stays_staged_and_recoverable() {
    let mut hf = harness_with_finalize_fault(true, true).await;
    let h = &hf.harness;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("ov-cancel"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    hf.fault.pause_next();
    let svc = h.svc.clone();
    let put = tokio::spawn(async move {
        drain(
            send(
                &svc,
                req(
                    Method::PUT,
                    Some("ov-cancel"),
                    Some("key"),
                    &[],
                    &[],
                    b"cancelled bytes".to_vec(),
                ),
            )
            .await,
        )
        .await
    });
    hf.fault.wait_until_entered().await;
    put.abort();
    let _ = put.await;
    let recovery = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        hf.recovery_rx.as_mut().unwrap().recv(),
    )
    .await
    .expect("cancellation must enqueue recovery")
    .expect("recovery channel stays open");
    let staged_path = recovery.plan.final_path().unwrap().clone();
    let abs = h._dir.path().join(staged_path.as_str());
    assert!(
        abs.is_file(),
        "cancelled staged file remains until recovery"
    );
    let (record, _) = cairn_types::storage::ObjectMetadataRecord::decode_inline_file(
        &std::fs::read(&abs).unwrap(),
    )
    .unwrap()
    .expect("staged inline record");
    assert!(record.is_staged());
    assert!(
        hf.meta
            .current_version(
                &BucketName::parse("ov-cancel").unwrap(),
                &ObjectKey::parse("key").unwrap()
            )
            .await
            .unwrap()
            .is_none()
    );
}

/// STO-03 cancellation after a synchronous publication but during finalization: cleanup is
/// already disarmed, so the live row and file survive even though no ACK was returned.
#[tokio::test]
async fn cancelled_sync_put_during_finalize_preserves_live_row_and_file() {
    let mut hf = harness_with_finalize_fault(false, true).await;
    let h = &hf.harness;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("sync-cancel"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    hf.fault.pause_next();
    let svc = h.svc.clone();
    let put = tokio::spawn(async move {
        drain(
            send(
                &svc,
                req(
                    Method::PUT,
                    Some("sync-cancel"),
                    Some("key"),
                    &[],
                    &[],
                    b"published before cancel".to_vec(),
                ),
            )
            .await,
        )
        .await
    });
    hf.fault.wait_until_entered().await;
    put.abort();
    let _ = put.await;
    let bucket = BucketName::parse("sync-cancel").unwrap();
    let key = ObjectKey::parse("key").unwrap();
    let row = hf
        .meta
        .current_version(&bucket, &key)
        .await
        .unwrap()
        .expect("publication committed before cancellation");
    let storage_path = row.storage_path.clone().unwrap();
    assert!(hf.record(&row).is_staged());
    let abs = h._dir.path().join(storage_path.as_str());
    assert!(abs.is_file());
    assert!(
        hf.recovery_rx.as_mut().unwrap().try_recv().is_err(),
        "a disarmed post-publication guard must not enqueue cleanup on cancellation"
    );
    h.settle_recovery().await;
    assert!(abs.is_file());
    assert_eq!(
        hf.meta
            .current_version(&bucket, &key)
            .await
            .unwrap()
            .unwrap()
            .id,
        row.id
    );
}

/// STO-03 cancellation before publication leaves only an uncommitted staged file and enqueues
/// recovery; no row becomes visible.
#[tokio::test]
async fn cancelled_sync_put_before_publication_stays_staged_with_no_row() {
    let mut hf = harness_with_finalize_fault(false, true).await;
    let h = &hf.harness;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("sync-pre-cancel"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    hf.meta.hang_next_publish_object_write();
    let svc = h.svc.clone();
    let put = tokio::spawn(async move {
        drain(
            send(
                &svc,
                req(
                    Method::PUT,
                    Some("sync-pre-cancel"),
                    Some("key"),
                    &[],
                    &[],
                    b"staged before cancel".to_vec(),
                ),
            )
            .await,
        )
        .await
    });
    wait_publish_object_write_hanging(&hf.meta).await;
    put.abort();
    let _ = put.await;
    let recovery = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        hf.recovery_rx.as_mut().unwrap().recv(),
    )
    .await
    .expect("pre-publication cancellation must enqueue recovery")
    .expect("recovery channel stays open");
    let staged_path = recovery.plan.final_path().unwrap().clone();
    let abs = h._dir.path().join(staged_path.as_str());
    assert!(abs.is_file());
    let (record, _) = cairn_types::storage::ObjectMetadataRecord::decode_inline_file(
        &std::fs::read(&abs).unwrap(),
    )
    .unwrap()
    .expect("staged inline record");
    assert!(record.is_staged());
    assert!(
        hf.meta
            .current_version(
                &BucketName::parse("sync-pre-cancel").unwrap(),
                &ObjectKey::parse("key").unwrap()
            )
            .await
            .unwrap()
            .is_none()
    );
}

/// STO-03 rejection ordering: bad-checksum and expired-TTL ordinary writes both leave only staged
/// records before their durable abandonment, and the later bad-checksum/expiry decisions cannot
/// mark them committed.
#[tokio::test]
async fn rejected_bad_checksum_and_expired_ttl_writes_keep_staged_metadata() {
    let (mut h, meta, clock) = in_memory_harness_with_clock().await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some("reject-more"), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (recovery_tx, mut recovery_rx) = tokio::sync::mpsc::unbounded_channel();
    let recover =
        Arc::new(move |recovery: StorageWriteRecovery| recovery_tx.send(recovery).is_ok());
    h.svc = h
        .svc
        .clone()
        .with_storage_runtime(storage_runtime(h.meta.clone(), h.blob.clone(), Some(recover)).await);

    // Post-stage bad checksum rejection.
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("reject-more"),
                Some("bad-checksum"),
                &[],
                &[("x-amz-checksum-crc32", "AAAAAA==")],
                b"payload bytes".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    let recovery = tokio::time::timeout(std::time::Duration::from_secs(2), recovery_rx.recv())
        .await
        .expect("bad checksum rejection must abandon durably")
        .expect("recovery channel open");
    let path = recovery.plan.final_path().unwrap().clone();
    let (record, _) = cairn_types::storage::ObjectMetadataRecord::decode_inline_file(
        &std::fs::read(h._dir.path().join(path.as_str())).unwrap(),
    )
    .unwrap()
    .expect("inline staged record");
    assert!(record.is_staged());
    resolve_storage(&*h.meta, &*h.blob, &recovery).await;

    // Post-stage TTL expiry rejection (deadline lapses while the slow body is staged).
    meta.submit(cairn_types::Mutation::SetBucketConfig {
        bucket: BucketName::parse("reject-more").unwrap(),
        aspect: cairn_types::bucket::ConfigAspect::ObjectTtl,
        doc: Some(cairn_types::bucket::ConfigDoc(
            r#"{"enabled":true,"max_ttl_secs":7200}"#.to_owned(),
        )),
    })
    .await
    .unwrap();
    let (request, _) = req(
        Method::PUT,
        Some("reject-more"),
        Some("expired-ttl"),
        &[],
        &[("x-amz-meta-object-expires", "+1h")],
        Vec::new(),
    );
    let body_clock = clock.clone();
    let body: cairn_types::BodyStream = Box::pin(futures_util::stream::once(async move {
        body_clock.advance_secs(7_200);
        Ok(Bytes::from_static(b"expired during staging"))
    }));
    let (st, _, _) = drain(send(&h.svc, (request, body)).await).await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    let recovery = tokio::time::timeout(std::time::Duration::from_secs(2), recovery_rx.recv())
        .await
        .expect("expired TTL rejection must abandon durably")
        .expect("recovery channel open");
    let path = recovery.plan.final_path().unwrap().clone();
    let (record, _) = cairn_types::storage::ObjectMetadataRecord::decode_inline_file(
        &std::fs::read(h._dir.path().join(path.as_str())).unwrap(),
    )
    .unwrap()
    .expect("inline staged record");
    assert!(record.is_staged());
    resolve_storage(&*h.meta, &*h.blob, &recovery).await;
    assert!(
        meta.current_version(
            &BucketName::parse("reject-more").unwrap(),
            &ObjectKey::parse("bad-checksum").unwrap()
        )
        .await
        .unwrap()
        .is_none()
    );
}

/// STO-03 bucket delete/recreate during staging: the publication check rejects, the staged record
/// stays uncommitted and durably abandoned, and no row lands in the recreated bucket.
#[tokio::test]
async fn bucket_delete_recreate_during_staging_leaves_only_staged_rejected_file() {
    let (mut h, meta, clock) = in_memory_harness_with_clock().await;
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("recreate-during-put"),
                None,
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (recovery_tx, mut recovery_rx) = tokio::sync::mpsc::unbounded_channel();
    let recover =
        Arc::new(move |recovery: StorageWriteRecovery| recovery_tx.send(recovery).is_ok());
    h.svc = h
        .svc
        .clone()
        .with_storage_runtime(storage_runtime(h.meta.clone(), h.blob.clone(), Some(recover)).await);

    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let body: cairn_types::BodyStream = Box::pin(futures_util::stream::once(async move {
        let _ = started_tx.send(());
        let _ = release_rx.await;
        Ok(Bytes::from_static(b"staged while bucket is replaced"))
    }));
    let (request, _) = req(
        Method::PUT,
        Some("recreate-during-put"),
        Some("key"),
        &[],
        &[],
        Vec::new(),
    );
    let svc = h.svc.clone();
    let put = tokio::spawn(async move { drain(send(&svc, (request, body)).await).await });
    started_rx.await.expect("put body reaches staging");
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::DELETE,
                Some("recreate-during-put"),
                None,
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    clock.advance_secs(10);
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some("recreate-during-put"),
                None,
                &[],
                &[],
                vec![],
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let _ = release_tx.send(());
    let (st, _, _) = put.await.unwrap();
    assert_eq!(st, StatusCode::NOT_FOUND);
    let recovery = tokio::time::timeout(std::time::Duration::from_secs(2), recovery_rx.recv())
        .await
        .expect("recreated-bucket rejection must durably abandon")
        .expect("recovery channel open");
    let path = recovery.plan.final_path().unwrap().clone();
    let (record, _) = cairn_types::storage::ObjectMetadataRecord::decode_inline_file(
        &std::fs::read(h._dir.path().join(path.as_str())).unwrap(),
    )
    .unwrap()
    .expect("staged inline record");
    assert!(record.is_staged());
    assert!(
        meta.current_version(
            &BucketName::parse("recreate-during-put").unwrap(),
            &ObjectKey::parse("key").unwrap()
        )
        .await
        .unwrap()
        .is_none()
    );
    resolve_storage(&*h.meta, &*h.blob, &recovery).await;
}

// ===========================================================================================
// NV-07 — concrete x-amz-content-sha256 verification on bounded non-PUT/UploadPart bodies
// ===========================================================================================

const NV07_BAD_DIGEST: &str = "0000000000000000000000000000000000000000000000000000000000000000";

fn nv07_sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(Sha256::digest(bytes))
}

#[derive(Clone, Copy, Debug)]
enum BodyOp {
    CompleteMultipart,
    DeleteObjects,
    PutBucketVersioning,
    PutBucketTagging,
    PutBucketCors,
    PutBucketPolicy,
    PutLifecycle,
    PutReplication,
    PutBucketEncryption,
    PutBucketAcl,
    PutPublicAccessBlock,
    PutOwnershipControls,
    PutBucketObjectLock,
    PutObjectTagging,
    PutObjectAcl,
    PutObjectRetention,
    PutObjectLegalHold,
}

const ALL_BODY_OPS: &[BodyOp] = &[
    BodyOp::CompleteMultipart,
    BodyOp::DeleteObjects,
    BodyOp::PutBucketVersioning,
    BodyOp::PutBucketTagging,
    BodyOp::PutBucketCors,
    BodyOp::PutBucketPolicy,
    BodyOp::PutLifecycle,
    BodyOp::PutReplication,
    BodyOp::PutBucketEncryption,
    BodyOp::PutBucketAcl,
    BodyOp::PutPublicAccessBlock,
    BodyOp::PutOwnershipControls,
    BodyOp::PutBucketObjectLock,
    BodyOp::PutObjectTagging,
    BodyOp::PutObjectAcl,
    BodyOp::PutObjectRetention,
    BodyOp::PutObjectLegalHold,
];

fn body_op_name(op: BodyOp) -> &'static str {
    match op {
        BodyOp::CompleteMultipart => "CompleteMultipartUpload",
        BodyOp::DeleteObjects => "DeleteObjects",
        BodyOp::PutBucketVersioning => "PutBucketVersioning",
        BodyOp::PutBucketTagging => "PutBucketTagging",
        BodyOp::PutBucketCors => "PutBucketCors",
        BodyOp::PutBucketPolicy => "PutBucketPolicy",
        BodyOp::PutLifecycle => "PutLifecycle",
        BodyOp::PutReplication => "PutReplication",
        BodyOp::PutBucketEncryption => "PutBucketEncryption",
        BodyOp::PutBucketAcl => "PutBucketAcl",
        BodyOp::PutPublicAccessBlock => "PutPublicAccessBlock",
        BodyOp::PutOwnershipControls => "PutOwnershipControls",
        BodyOp::PutBucketObjectLock => "PutBucketObjectLock",
        BodyOp::PutObjectTagging => "PutObjectTagging",
        BodyOp::PutObjectAcl => "PutObjectAcl",
        BodyOp::PutObjectRetention => "PutObjectRetention",
        BodyOp::PutObjectLegalHold => "PutObjectLegalHold",
    }
}

struct BodyScenario {
    h: Harness,
    bucket: String,
    method: Method,
    key: Option<String>,
    query: Vec<(&'static str, String)>,
    body: Vec<u8>,
    limit: usize,
    ok_status: StatusCode,
}

fn nv07_single_request(
    s: &BodyScenario,
    headers: &[(&str, &str)],
) -> (S3Request, cairn_types::BodyStream) {
    let query: Vec<(&str, &str)> = s.query.iter().map(|(k, v)| (*k, v.as_str())).collect();
    let (request, _) = req(
        s.method.clone(),
        Some(&s.bucket),
        s.key.as_deref(),
        &query,
        headers,
        Vec::new(),
    );
    let body_bytes = s.body.clone();
    let body: cairn_types::BodyStream = Box::pin(futures_util::stream::once(async move {
        Ok::<Bytes, cairn_types::error::BodyError>(Bytes::from(body_bytes))
    }));
    (request, body)
}

fn nv07_acl_body() -> Vec<u8> {
    b"<AccessControlPolicy>\
      <Owner><ID>admin</ID></Owner>\
      <AccessControlList>\
      <Grant><Grantee xsi:type=\"CanonicalUser\"><ID>admin</ID></Grantee><Permission>FULL_CONTROL</Permission></Grant>\
      </AccessControlList>\
      </AccessControlPolicy>"
        .to_vec()
}

const NV07_TAGGING_BODY: &[u8] =
    b"<Tagging><TagSet><Tag><Key>env</Key><Value>prod</Value></Tag></TagSet></Tagging>";

async fn nv07_create_bucket(h: &Harness, bucket: &str) {
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(Method::PUT, Some(bucket), None, &[], &[], vec![]),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
}

async fn nv07_put_object(h: &Harness, bucket: &str, key: &str) {
    let (st, _, _) = drain(
        send(
            &h.svc,
            req(
                Method::PUT,
                Some(bucket),
                Some(key),
                &[],
                &[],
                b"payload".to_vec(),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
}

async fn nv07_status_and_code(
    h: &Harness,
    request: (S3Request, cairn_types::BodyStream),
) -> (StatusCode, String) {
    let (st, _, body) = drain(send(&h.svc, request).await).await;
    (st, String::from_utf8_lossy(&body).into_owned())
}

async fn nv07_send_chunks(
    h: &Harness,
    method: Method,
    bucket: &str,
    key: Option<&str>,
    query: &[(&str, &str)],
    headers: &[(&str, &str)],
    chunks: Vec<Vec<u8>>,
) -> (StatusCode, String) {
    let (request, _) = req(method, Some(bucket), key, query, headers, Vec::new());
    let body: cairn_types::BodyStream =
        Box::pin(futures_util::stream::iter(chunks.into_iter().map(
            |chunk| Ok::<Bytes, cairn_types::error::BodyError>(Bytes::from(chunk)),
        )));
    nv07_status_and_code(h, (request, body)).await
}

/// Snapshot the bucket's durable metadata state (row, all config aspects, versions/tags/locks,
/// multipart sessions/parts, activity, webhook outbox, and replication counts) to prove a rejected
/// request neither mutated metadata nor emitted side effects.
async fn nv07_snapshot(h: &Harness, bucket: &str) -> String {
    use cairn_types::bucket::ConfigAspect;
    let meta: &dyn MetadataStore = &*h.meta;
    let name = BucketName::parse(bucket).unwrap();
    let bucket_row = meta.get_bucket(&name).await.unwrap();
    let mut configs = Vec::new();
    for aspect in [
        ConfigAspect::Policy,
        ConfigAspect::Acl,
        ConfigAspect::Cors,
        ConfigAspect::Lifecycle,
        ConfigAspect::Replication,
        ConfigAspect::ReplicationTargets,
        ConfigAspect::Tagging,
        ConfigAspect::PublicAccessBlock,
        ConfigAspect::Encryption,
        ConfigAspect::ObjectLock,
        ConfigAspect::Notification,
        ConfigAspect::ObjectTtl,
    ] {
        let doc = meta
            .get_bucket_config(&name, aspect)
            .await
            .unwrap()
            .map(|d| d.0);
        configs.push(format!("{aspect:?}={doc:?}"));
    }
    let query = cairn_types::meta::ListQuery {
        limit: 1000,
        ..Default::default()
    };
    let versions = meta.list_versions(&name, &query).await.unwrap();
    let mut version_state = Vec::new();
    for row in versions.items {
        let tags = meta
            .get_object_tags(&name, &row.key, &row.version_id)
            .await
            .unwrap();
        let lock = meta
            .get_object_lock(&name, &row.key, &row.version_id)
            .await
            .unwrap();
        version_state.push(format!("{row:?} tags={tags:?} lock={lock:?}"));
    }
    let uploads = meta.list_multipart_uploads(&name, &query).await.unwrap();
    let mut upload_state = Vec::new();
    for session in uploads.items {
        let parts = meta
            .list_parts(&session.upload_id, 0, 1000)
            .await
            .unwrap()
            .items;
        upload_state.push(format!("{session:?} parts={parts:?}"));
    }
    let activity = meta.list_activity(100).await.unwrap();
    let webhooks = meta
        .list_due_webhooks(100, cairn_types::Timestamp(i64::MAX))
        .await
        .unwrap();
    let replication = meta.replication_counts(Some(&name)).await.unwrap();
    format!(
        "bucket={bucket_row:?}\nconfigs={configs:?}\nversions={version_state:?}\nuploads={upload_state:?}\nactivity={activity:?}\nwebhooks={webhooks:?}\nreplication={replication:?}"
    )
}

async fn body_op_scenario(op: BodyOp) -> BodyScenario {
    let h = harness().await;
    let mut s = BodyScenario {
        h,
        bucket: "nv07".to_owned(),
        method: Method::PUT,
        key: None,
        query: Vec::new(),
        body: Vec::new(),
        limit: 64 * 1024,
        ok_status: StatusCode::OK,
    };
    match op {
        BodyOp::CompleteMultipart => {
            let upload_id = init_mpu(&s.h, "nv07", "part.bin").await;
            let (st, hdrs, _) = drain(
                send(
                    &s.h.svc,
                    req(
                        Method::PUT,
                        Some("nv07"),
                        Some("part.bin"),
                        &[("uploadId", upload_id.as_str()), ("partNumber", "1")],
                        &[],
                        b"hello".to_vec(),
                    ),
                )
                .await,
            )
            .await;
            assert_eq!(st, StatusCode::OK);
            let etag = header(&hdrs, "etag").unwrap().to_owned();
            s.method = Method::POST;
            s.key = Some("part.bin".to_owned());
            s.query = vec![("uploadId", upload_id)];
            s.body = format!(
                "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
            )
            .into_bytes();
            s.limit = 8 * 1024 * 1024;
            s.ok_status = StatusCode::OK;
        }
        BodyOp::DeleteObjects => {
            nv07_create_bucket(&s.h, "nv07").await;
            nv07_put_object(&s.h, "nv07", "victim").await;
            s.method = Method::POST;
            s.query = vec![("delete", String::new())];
            s.body = b"<Delete><Object><Key>victim</Key></Object></Delete>".to_vec();
            s.limit = 8 * 1024 * 1024;
            s.ok_status = StatusCode::OK;
        }
        BodyOp::PutBucketVersioning => {
            nv07_create_bucket(&s.h, "nv07").await;
            s.query = vec![("versioning", String::new())];
            s.body = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"
                .to_vec();
            s.limit = 64 * 1024;
            s.ok_status = StatusCode::OK;
        }
        BodyOp::PutBucketTagging => {
            nv07_create_bucket(&s.h, "nv07").await;
            s.query = vec![("tagging", String::new())];
            s.body = NV07_TAGGING_BODY.to_vec();
            s.limit = 1024 * 1024;
            s.ok_status = StatusCode::NO_CONTENT;
        }
        BodyOp::PutBucketCors => {
            nv07_create_bucket(&s.h, "nv07").await;
            s.query = vec![("cors", String::new())];
            s.body = b"<CORSConfiguration><CORSRule><AllowedOrigin>https://app.example</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>".to_vec();
            s.limit = 1024 * 1024;
            s.ok_status = StatusCode::NO_CONTENT;
        }
        BodyOp::PutBucketPolicy => {
            nv07_create_bucket(&s.h, "nv07").await;
            s.query = vec![("policy", String::new())];
            s.body = br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::nv07/*"}]}"#.to_vec();
            s.limit = 1024 * 1024;
            s.ok_status = StatusCode::NO_CONTENT;
        }
        BodyOp::PutLifecycle => {
            nv07_create_bucket(&s.h, "nv07").await;
            s.query = vec![("lifecycle", String::new())];
            s.body = br#"<LifecycleConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Rule><ID>nv07</ID><Filter><Prefix></Prefix></Filter><Status>Enabled</Status><Expiration><Days>2</Days></Expiration></Rule></LifecycleConfiguration>"#.to_vec();
            s.limit = 1024 * 1024;
            s.ok_status = StatusCode::NO_CONTENT;
        }
        BodyOp::PutReplication => {
            nv07_create_bucket(&s.h, "nv07").await;
            let (st, _, _) = drain(
                send(
                    &s.h.svc,
                    req(
                        Method::PUT,
                        Some("nv07"),
                        None,
                        &[("versioning", "")],
                        &[],
                        b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"
                            .to_vec(),
                    ),
                )
                .await,
            )
            .await;
            assert_eq!(st, StatusCode::OK);
            s.query = vec![("replication", String::new())];
            s.body = replication_config_xml("", false);
            s.limit = 1024 * 1024;
            s.ok_status = StatusCode::NO_CONTENT;
        }
        BodyOp::PutBucketEncryption => {
            nv07_create_bucket(&s.h, "nv07").await;
            s.query = vec![("encryption", String::new())];
            s.body =
                cairn_xml::server_side_encryption_configuration("AES256", None, false).into_bytes();
            s.limit = 1024 * 1024;
            s.ok_status = StatusCode::OK;
        }
        BodyOp::PutBucketAcl => {
            acl_enabled_bucket(&s.h, "nv07").await;
            s.query = vec![("acl", String::new())];
            s.body = nv07_acl_body();
            s.limit = 256 * 1024;
            s.ok_status = StatusCode::OK;
        }
        BodyOp::PutPublicAccessBlock => {
            nv07_create_bucket(&s.h, "nv07").await;
            s.query = vec![("publicAccessBlock", String::new())];
            s.body = b"<PublicAccessBlockConfiguration><BlockPublicAcls>true</BlockPublicAcls><IgnorePublicAcls>false</IgnorePublicAcls><BlockPublicPolicy>true</BlockPublicPolicy><RestrictPublicBuckets>false</RestrictPublicBuckets></PublicAccessBlockConfiguration>".to_vec();
            s.limit = 64 * 1024;
            s.ok_status = StatusCode::OK;
        }
        BodyOp::PutOwnershipControls => {
            nv07_create_bucket(&s.h, "nv07").await;
            s.query = vec![("ownershipControls", String::new())];
            s.body = b"<OwnershipControls><Rule><ObjectOwnership>ObjectWriter</ObjectOwnership></Rule></OwnershipControls>".to_vec();
            s.limit = 64 * 1024;
            s.ok_status = StatusCode::OK;
        }
        BodyOp::PutBucketObjectLock => {
            create_lock_bucket(&s.h, "nv07").await;
            s.query = vec![("object-lock", String::new())];
            s.body = default_retention_body("GOVERNANCE", "Days", 1);
            s.limit = 64 * 1024;
            s.ok_status = StatusCode::OK;
        }
        BodyOp::PutObjectTagging => {
            nv07_create_bucket(&s.h, "nv07").await;
            nv07_put_object(&s.h, "nv07", "doc").await;
            s.key = Some("doc".to_owned());
            s.query = vec![("tagging", String::new())];
            s.body = NV07_TAGGING_BODY.to_vec();
            s.limit = 64 * 1024;
            s.ok_status = StatusCode::OK;
        }
        BodyOp::PutObjectAcl => {
            acl_enabled_bucket(&s.h, "nv07").await;
            nv07_put_object(&s.h, "nv07", "doc").await;
            s.key = Some("doc".to_owned());
            s.query = vec![("acl", String::new())];
            s.body = nv07_acl_body();
            s.limit = 256 * 1024;
            s.ok_status = StatusCode::OK;
        }
        BodyOp::PutObjectRetention => {
            let version = lock_bucket_with_object(&s.h, "nv07", "doc").await;
            s.key = Some("doc".to_owned());
            s.query = vec![("retention", String::new()), ("versionId", version)];
            s.body = retention_body("GOVERNANCE", "2099-01-01T00:00:00Z");
            s.limit = 64 * 1024;
            s.ok_status = StatusCode::OK;
        }
        BodyOp::PutObjectLegalHold => {
            let version = lock_bucket_with_object(&s.h, "nv07", "doc").await;
            s.key = Some("doc".to_owned());
            s.query = vec![("legal-hold", String::new()), ("versionId", version)];
            s.body = b"<LegalHold><Status>ON</Status></LegalHold>".to_vec();
            s.limit = 64 * 1024;
            s.ok_status = StatusCode::OK;
        }
    }
    s
}

#[tokio::test]
async fn nv07_table_every_bounded_body_operation_verifies_concrete_sha256() {
    for &op in ALL_BODY_OPS {
        let s = body_op_scenario(op).await;
        let name = body_op_name(op);
        let good = nv07_sha256_hex(&s.body);
        let before = nv07_snapshot(&s.h, &s.bucket).await;

        // A concrete digest mismatch is BadDigest and occurs before parsing/mutation.
        let (st, xml) = nv07_status_and_code(
            &s.h,
            nv07_single_request(&s, &[("x-amz-content-sha256", NV07_BAD_DIGEST)]),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{name}: mismatch status");
        assert!(
            xml.contains("<Code>BadDigest</Code>"),
            "{name}: mismatch must be BadDigest, got {xml}"
        );
        assert_eq!(
            nv07_snapshot(&s.h, &s.bucket).await,
            before,
            "{name}: BadDigest must leave metadata and side effects untouched"
        );

        // Size violation keeps priority over digest verification and remains EntityTooLarge.
        let mut oversize = s.body.clone();
        oversize.resize(s.limit + 1, b'x');
        let query: Vec<(&str, &str)> = s.query.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let (st, xml) = nv07_send_chunks(
            &s.h,
            s.method.clone(),
            &s.bucket,
            s.key.as_deref(),
            &query,
            &[("x-amz-content-sha256", NV07_BAD_DIGEST)],
            vec![oversize],
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{name}: oversize status");
        assert!(
            xml.contains("<Code>EntityTooLarge</Code>"),
            "{name}: oversize must stay EntityTooLarge even with a bad digest, got {xml}"
        );
        assert_eq!(
            nv07_snapshot(&s.h, &s.bucket).await,
            before,
            "{name}: EntityTooLarge must leave metadata untouched"
        );

        // The matching concrete digest succeeds with the operation's normal status.
        let (st, xml) = nv07_status_and_code(
            &s.h,
            nv07_single_request(&s, &[("x-amz-content-sha256", good.as_str())]),
        )
        .await;
        assert_eq!(
            st, s.ok_status,
            "{name}: matching digest must succeed; response={xml}"
        );
    }
}

#[tokio::test]
async fn nv07_header_variants_duplicates_presigned_unsigned_and_chunked_bodies() {
    let h = harness().await;
    nv07_create_bucket(&h, "nv07").await;
    let body = NV07_TAGGING_BODY.to_vec();
    let good = nv07_sha256_hex(&body);
    let tagging_query = [("tagging", "")];

    // Absent, sentinel, or malformed headers are outside concrete verification and still parse.
    let malformed_long = "z".repeat(64);
    for value in [
        None,
        Some("UNSIGNED-PAYLOAD"),
        Some("STREAMING-AWS4-HMAC-SHA256-PAYLOAD"),
        Some("STREAMING-UNSIGNED-PAYLOAD-TRAILER"),
        Some("not-a-digest"),
        Some(malformed_long.as_str()),
    ] {
        let headers: Vec<(&str, &str)> = value
            .map(|v| ("x-amz-content-sha256", v))
            .into_iter()
            .collect();
        let (st, xml) = nv07_send_chunks(
            &h,
            Method::PUT,
            "nv07",
            None,
            &tagging_query,
            &headers,
            vec![body.clone()],
        )
        .await;
        assert_eq!(
            st,
            StatusCode::NO_CONTENT,
            "header {value:?} must not be treated as a concrete digest: {xml}"
        );
    }

    // Whitespace-padded uppercase hex is trimmed/lowercased and matches across transport chunks.
    let padded_upper = format!("  {}  ", good.to_ascii_uppercase());
    let maybe_chunks = vec![
        body[..5].to_vec(),
        body[5..20].to_vec(),
        body[20..].to_vec(),
    ];
    let (st, xml) = nv07_send_chunks(
        &h,
        Method::PUT,
        "nv07",
        None,
        &tagging_query,
        &[("x-amz-content-sha256", padded_upper.as_str())],
        maybe_chunks,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::NO_CONTENT,
        "chunked body with uppercase+whitespace hex must verify: {xml}"
    );
    let stored = h
        .meta
        .get_bucket_config(
            &BucketName::parse("nv07").unwrap(),
            cairn_types::bucket::ConfigAspect::Tagging,
        )
        .await
        .unwrap()
        .expect("tagging stored");
    assert!(stored.0.contains("prod"), "tagging stored: {}", stored.0);

    // A chunked body with a wrong digest is rejected and leaves the prior config.
    let before = nv07_snapshot(&h, "nv07").await;
    let changed =
        b"<Tagging><TagSet><Tag><Key>env</Key><Value>changed</Value></Tag></TagSet></Tagging>"
            .to_vec();
    let (st, xml) = nv07_send_chunks(
        &h,
        Method::PUT,
        "nv07",
        None,
        &tagging_query,
        &[("x-amz-content-sha256", NV07_BAD_DIGEST)],
        vec![changed[..7].to_vec(), changed[7..].to_vec()],
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert!(xml.contains("<Code>BadDigest</Code>"), "{xml}");
    assert_eq!(
        nv07_snapshot(&h, "nv07").await,
        before,
        "chunked mismatch must not mutate state"
    );

    // Duplicate headers follow SigV4 first-value selection: good first succeeds, bad first rejects.
    let (st, xml) = nv07_send_chunks(
        &h,
        Method::PUT,
        "nv07",
        None,
        &tagging_query,
        &[
            ("x-amz-content-sha256", good.as_str()),
            ("x-amz-content-sha256", NV07_BAD_DIGEST),
        ],
        vec![body.clone()],
    )
    .await;
    assert_eq!(
        st,
        StatusCode::NO_CONTENT,
        "first header value is the effective SigV4 value and matches: {xml}"
    );
    let (st, xml) = nv07_send_chunks(
        &h,
        Method::PUT,
        "nv07",
        None,
        &tagging_query,
        &[
            ("x-amz-content-sha256", NV07_BAD_DIGEST),
            ("x-amz-content-sha256", good.as_str()),
        ],
        vec![body.clone()],
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert!(xml.contains("<Code>BadDigest</Code>"), "{xml}");

    // Presigned requests sign UNSIGNED-PAYLOAD regardless of headers, so they are excluded.
    let mut presigned = admin();
    presigned.method = AuthMethod::SigV4Presigned;
    let presigned_body =
        b"<Tagging><TagSet><Tag><Key>who</Key><Value>presigned</Value></Tag></TagSet></Tagging>"
            .to_vec();
    let (st, xml) = nv07_status_and_code(
        &h,
        (
            req_with_principal(
                Method::PUT,
                Some("nv07"),
                None,
                &tagging_query,
                &[("x-amz-content-sha256", NV07_BAD_DIGEST)],
                Vec::new(),
                presigned,
            )
            .0,
            Box::pin(futures_util::stream::once(async move {
                Ok::<Bytes, cairn_types::error::BodyError>(Bytes::from(presigned_body))
            })),
        ),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::NO_CONTENT,
        "presigned request is not bound to a concrete payload header: {xml}"
    );

    // Anonymous/unsigned requests have no signature binding and are excluded too.
    let unsigned_body =
        b"<Tagging><TagSet><Tag><Key>who</Key><Value>unsigned</Value></Tag></TagSet></Tagging>"
            .to_vec();
    let (mut request, _) = req(
        Method::PUT,
        Some("nv07"),
        None,
        &tagging_query,
        &[("x-amz-content-sha256", NV07_BAD_DIGEST)],
        Vec::new(),
    );
    request.principal = None;
    let unsigned_stream: cairn_types::BodyStream =
        Box::pin(futures_util::stream::once(async move {
            Ok::<Bytes, cairn_types::error::BodyError>(Bytes::from(unsigned_body))
        }));
    let (st, xml) = nv07_status_and_code(&h, (request, unsigned_stream)).await;
    assert_eq!(
        st,
        StatusCode::NO_CONTENT,
        "anonymous/unsigned request has no signature binding: {xml}"
    );

    // A malformed body-stream error retains InvalidArgument precedence over digest checking.
    let (request, _) = req(
        Method::PUT,
        Some("nv07"),
        None,
        &tagging_query,
        &[("x-amz-content-sha256", NV07_BAD_DIGEST)],
        Vec::new(),
    );
    let broken_body: cairn_types::BodyStream = Box::pin(futures_util::stream::once(async {
        Err::<Bytes, cairn_types::error::BodyError>(cairn_types::error::BodyError::Malformed(
            "broken".to_owned(),
        ))
    }));
    let (st, xml) = nv07_status_and_code(&h, (request, broken_body)).await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert!(
        xml.contains("<Code>InvalidArgument</Code>"),
        "stream error precedence: {xml}"
    );
}

#[tokio::test]
async fn nv07_malformed_xml_matching_hash_is_malformed_xml_but_mismatch_is_bad_digest() {
    let h = harness().await;
    nv07_create_bucket(&h, "nv07").await;
    let malformed = b"<VersioningConfiguration><Status>Enabled</Status>".to_vec();
    let good = nv07_sha256_hex(&malformed);

    let (st, xml) = nv07_send_chunks(
        &h,
        Method::PUT,
        "nv07",
        None,
        &[("versioning", "")],
        &[("x-amz-content-sha256", good.as_str())],
        vec![malformed.clone()],
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert!(
        xml.contains("<Code>MalformedXML</Code>"),
        "matching hash reaches parser: {xml}"
    );

    let (st, xml) = nv07_send_chunks(
        &h,
        Method::PUT,
        "nv07",
        None,
        &[("versioning", "")],
        &[("x-amz-content-sha256", NV07_BAD_DIGEST)],
        vec![malformed],
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert!(
        xml.contains("<Code>BadDigest</Code>"),
        "mismatch rejects before XML parsing: {xml}"
    );
}

#[tokio::test]
async fn nv07_auth_denied_remains_403_for_matching_and_mismatching_digests() {
    use cairn_types::authz::OwnershipMode;
    use cairn_types::bucket::{Bucket, VersioningState};

    let h = harness_with_authz(Arc::new(cairn_types::testing::DenyAll)).await;
    h.meta
        .submit(cairn_types::Mutation::CreateBucket(Box::new(Bucket::new(
            BucketName::parse("nv07").unwrap(),
            UserId("admin".to_owned()),
            cairn_types::Timestamp::from_secs(0),
            VersioningState::Unversioned,
            OwnershipMode::BucketOwnerEnforced,
            "us-east-1",
            None,
        ))))
        .await
        .unwrap();
    let body = NV07_TAGGING_BODY.to_vec();
    let good = nv07_sha256_hex(&body);
    let delete_body = b"<Delete><Object><Key>victim</Key></Object></Delete>".to_vec();
    let delete_good = nv07_sha256_hex(&delete_body);
    let cases = [
        (
            "tagging matching",
            Method::PUT,
            "tagging",
            body.clone(),
            good.clone(),
        ),
        (
            "tagging mismatch",
            Method::PUT,
            "tagging",
            body,
            NV07_BAD_DIGEST.to_owned(),
        ),
        (
            "delete matching",
            Method::POST,
            "delete",
            delete_body.clone(),
            delete_good,
        ),
        (
            "delete mismatch",
            Method::POST,
            "delete",
            delete_body,
            NV07_BAD_DIGEST.to_owned(),
        ),
    ];
    for (label, method, subresource, body_bytes, hash) in cases {
        let (st, xml) = nv07_send_chunks(
            &h,
            method,
            "nv07",
            None,
            &[(subresource, "")],
            &[("x-amz-content-sha256", hash.as_str())],
            vec![body_bytes],
        )
        .await;
        assert_eq!(
            st,
            StatusCode::FORBIDDEN,
            "{label}: auth denial precedes body verification"
        );
        assert!(
            xml.contains("<Code>AccessDenied</Code>") && !xml.contains("BadDigest"),
            "{label}: denial must not leak body-vs-auth: {xml}"
        );
    }
}
