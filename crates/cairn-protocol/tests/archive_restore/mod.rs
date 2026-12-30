use super::*;
use cairn_types::archive::{ArchiveState, RestoreState, restore_expiry};
use cairn_types::bucket::{ConfigAspect, ConfigDoc};
use cairn_types::{Mutation, MutationOutcome};
use sha2::{Digest, Sha256};

const BUCKET: &str = "archive-restore";
const KEY: &str = "data";
const TARGET: &str = "archive-target";
const LIFECYCLE_XML: &str = "\
    <LifecycleConfiguration><Rule><ID>archive</ID><Filter/><Status>Enabled</Status>\
    <Transition><Days>30</Days><StorageClass>GLACIER</StorageClass></Transition>\
    </Rule></LifecycleConfiguration>";
const RESTORE_XML: &[u8] = b"<RestoreRequest><Days>2</Days>\
    <GlacierJobParameters><Tier>Standard</Tier></GlacierJobParameters></RestoreRequest>";

fn request(
    method: Method,
    key: Option<&str>,
    query: &[(&str, &str)],
    headers: &[(&str, &str)],
    body: &[u8],
) -> (S3Request, cairn_types::BodyStream) {
    req(method, Some(BUCKET), key, query, headers, body.to_vec())
}

async fn enable_versioning(h: &Harness) {
    let response = send(
        &h.svc,
        request(
            Method::PUT,
            None,
            &[("versioning", "")],
            &[],
            b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>",
        ),
    )
    .await;
    assert_eq!(response.status, StatusCode::OK);
}

async fn put_transition(svc: &S3Service, bucket: &str) -> S3Response {
    send(
        svc,
        req(
            Method::PUT,
            Some(bucket),
            None,
            &[("lifecycle", "")],
            &[],
            LIFECYCLE_XML.as_bytes().to_vec(),
        ),
    )
    .await
}

async fn assert_error(response: S3Response, status: StatusCode, code: &str) {
    let (actual, _, body) = drain(response).await;
    let body = String::from_utf8(body).unwrap();
    assert_eq!(actual, status, "{body}");
    assert!(body.contains(&format!("<Code>{code}</Code>")), "{body}");
}

async fn archive_harness() -> (Harness, Arc<cairn_types::testing::TestClock>, VersionId) {
    let clock = Arc::new(cairn_types::testing::TestClock::default());
    let mut h = harness_with_clock(Arc::new(cairn_authz::PolicyEngine), clock.clone()).await;
    let version = seed_archive(&mut h, b"payload").await;
    (h, clock, version)
}

async fn seed_archive(h: &mut Harness, payload: &[u8]) -> VersionId {
    h.svc = h.svc.clone().with_archive_target(Some(TARGET.to_owned()));
    nv07_create_bucket(h, BUCKET).await;
    enable_versioning(h).await;
    assert_eq!(
        put_transition(&h.svc, BUCKET).await.status,
        StatusCode::NO_CONTENT
    );

    let response = send(
        &h.svc,
        request(
            Method::PUT,
            Some(KEY),
            &[],
            &[("x-amz-tagging", "access=allow")],
            payload,
        ),
    )
    .await;
    assert_eq!(response.status, StatusCode::OK);
    let version = VersionId::from_string(
        header(&response.headers, "x-amz-version-id")
            .unwrap()
            .to_owned(),
    );
    let bucket = h
        .meta
        .get_bucket(&BucketName::parse(BUCKET).unwrap())
        .await
        .unwrap()
        .unwrap();
    let key = ObjectKey::parse(KEY).unwrap();
    let mut archive = ArchiveState {
        target: TARGET.to_owned(),
        remote_key: format!("cairn-archive/v1/{}", "a".repeat(32)),
        remote_version: None,
        restore: RestoreState::None,
    };
    for remote_version in [None, Some("remote-version-1".to_owned())] {
        archive.remote_version = remote_version;
        let row = h
            .meta
            .get_version(&bucket.name, &key, &version)
            .await
            .unwrap()
            .unwrap();
        let change = archive
            .update(&bucket, &row, Some(LIFECYCLE_XML.to_owned()))
            .unwrap();
        assert!(matches!(
            h.meta.submit(change).await.unwrap(),
            MutationOutcome::StorageUpdated { applied: true }
        ));
        if archive.remote_version.is_none() {
            let resp = send(&h.svc, request(Method::GET, Some(KEY), &[], &[], b"")).await;
            let (status, headers, body) = drain(resp).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(header(&headers, "x-amz-storage-class"), None);
            assert_eq!(body, payload);
        }
    }
    version
}

#[tokio::test]
async fn a_hot_read_waiting_to_open_cannot_serve_a_newly_archived_version() {
    let mut h = harness().await;
    h.svc = h.svc.with_archive_target(Some(TARGET.to_owned()));
    nv07_create_bucket(&h, BUCKET).await;
    enable_versioning(&h).await;
    assert_eq!(
        put_transition(&h.svc, BUCKET).await.status,
        StatusCode::NO_CONTENT
    );
    let put = send(
        &h.svc,
        request(Method::PUT, Some(KEY), &[], &[], b"retained hot bytes"),
    )
    .await;
    assert_eq!(put.status, StatusCode::OK);
    let version =
        VersionId::from_string(header(&put.headers, "x-amz-version-id").unwrap().to_owned());
    let bucket = h
        .meta
        .get_bucket(&BucketName::parse(BUCKET).unwrap())
        .await
        .unwrap()
        .unwrap();
    let key = ObjectKey::parse(KEY).unwrap();
    let exchange = h.svc.fence_archive_reclamation(&bucket.name).await.unwrap();
    let mut delayed = std::pin::pin!(send(&h.svc, request(Method::GET, Some(KEY), &[], &[], b"")));
    assert!(
        delayed
            .as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            .is_pending()
    );
    for remote_version in [None, Some("pinned".to_owned())] {
        let state = ArchiveState {
            target: TARGET.to_owned(),
            remote_key: format!("cairn-archive/v1/{}", "a".repeat(32)),
            remote_version,
            restore: RestoreState::None,
        };
        let row = h
            .meta
            .get_version(&bucket.name, &key, &version)
            .await
            .unwrap()
            .unwrap();
        let update = state
            .update(&bucket, &row, Some(LIFECYCLE_XML.to_owned()))
            .unwrap();
        assert!(matches!(
            h.meta.submit(update).await.unwrap(),
            MutationOutcome::StorageUpdated { applied: true }
        ));
    }
    drop(exchange);
    assert_error(delayed.await, StatusCode::FORBIDDEN, "InvalidObjectState").await;
}

#[tokio::test]
async fn transition_config_requires_qualified_target_and_compatible_bucket() {
    let mut h = harness().await;
    nv07_create_bucket(&h, BUCKET).await;
    enable_versioning(&h).await;
    assert_error(
        put_transition(&h.svc, BUCKET).await,
        StatusCode::NOT_IMPLEMENTED,
        "NotImplemented",
    )
    .await;

    h.svc = h.svc.with_archive_target(Some(TARGET.to_owned()));
    nv07_create_bucket(&h, "archive-unversioned").await;
    create_lock_bucket(&h, "archive-locked").await;
    for bucket in ["archive-unversioned", "archive-locked"] {
        assert_error(
            put_transition(&h.svc, bucket).await,
            StatusCode::NOT_IMPLEMENTED,
            "NotImplemented",
        )
        .await;
    }
    assert_eq!(
        put_transition(&h.svc, BUCKET).await.status,
        StatusCode::NO_CONTENT
    );
    for (aspect, doc) in [
        (ConfigAspect::Replication, "<ReplicationConfiguration/>"),
        (ConfigAspect::ReplicationTargets, "[]"),
    ] {
        let bucket = BucketName::parse(BUCKET).unwrap();
        h.meta
            .submit(Mutation::SetBucketConfig {
                bucket: bucket.clone(),
                aspect,
                doc: Some(ConfigDoc(doc.to_owned())),
            })
            .await
            .unwrap();
        assert_error(
            put_transition(&h.svc, BUCKET).await,
            StatusCode::NOT_IMPLEMENTED,
            "NotImplemented",
        )
        .await;
        h.meta
            .submit(Mutation::SetBucketConfig {
                bucket,
                aspect,
                doc: None,
            })
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn restore_gates_cold_reads_and_copies_until_ready_and_before_expiry() {
    let (h, clock, version) = archive_harness().await;
    let named = [("versionId", version.as_str())];
    let restore = [("restore", ""), named[0]];
    let head = || request(Method::HEAD, Some(KEY), &named, &[], b"");
    let source = format!("/{BUCKET}/{KEY}?versionId={}", version.as_str());
    let create = send(
        &h.svc,
        request(
            Method::POST,
            Some("part-copy"),
            &[("uploads", "")],
            &[],
            b"",
        ),
    )
    .await;
    let (status, _, xml) = drain(create).await;
    assert_eq!(status, StatusCode::OK);
    let upload = between(
        &String::from_utf8(xml).unwrap(),
        "<UploadId>",
        "</UploadId>",
    );
    let upload_part = [("uploadId", upload.as_str()), ("partNumber", "1")];
    let copy_headers = [("x-amz-copy-source", source.as_str())];
    let copy = || request(Method::PUT, Some("copy"), &[], &copy_headers, b"");
    let copy_part = || {
        request(
            Method::PUT,
            Some("part-copy"),
            &upload_part,
            &copy_headers,
            b"",
        )
    };
    let get = || request(Method::GET, Some(KEY), &named, &[], b"");
    let get_range = || {
        request(
            Method::GET,
            Some(KEY),
            &named,
            &[("range", "bytes=1-2")],
            b"",
        )
    };
    let get_part = || {
        request(
            Method::GET,
            Some(KEY),
            &[named[0], ("partNumber", "1")],
            &[],
            b"",
        )
    };

    let response = send(&h.svc, head()).await;
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(
        header(&response.headers, "x-amz-storage-class"),
        Some("GLACIER")
    );
    assert_eq!(header(&response.headers, "x-amz-restore"), None);
    for read in [get(), get_range(), get_part(), copy(), copy_part()] {
        assert_error(
            send(&h.svc, read).await,
            StatusCode::FORBIDDEN,
            "InvalidObjectState",
        )
        .await;
    }

    let wrong_target = h
        .svc
        .clone()
        .with_archive_target(Some("different".to_owned()));
    assert_error(
        send(
            &wrong_target,
            request(Method::POST, Some(KEY), &restore, &[], RESTORE_XML),
        )
        .await,
        StatusCode::FORBIDDEN,
        "InvalidObjectState",
    )
    .await;
    let wrong_hash = "0".repeat(64);
    assert_error(
        send(
            &h.svc,
            request(
                Method::POST,
                Some(KEY),
                &restore,
                &[("x-amz-content-sha256", &wrong_hash)],
                RESTORE_XML,
            ),
        )
        .await,
        StatusCode::BAD_REQUEST,
        "BadDigest",
    )
    .await;
    assert_error(
        send(
            &h.svc,
            request(
                Method::POST,
                Some(KEY),
                &restore,
                &[],
                &vec![b' '; 16 * 1024 + 1],
            ),
        )
        .await,
        StatusCode::BAD_REQUEST,
        "EntityTooLarge",
    )
    .await;

    // Both requests finish central authorization against the same pre-restore version before
    // either body arrives, so the losing request must interpret the Writer's CAS failure.
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let signed_hash = hex::encode(Sha256::digest(RESTORE_XML));
    let start = || {
        let policy = r#"{"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":"s3:RestoreObject","Resource":"arn:aws:s3:::archive-restore/data"}
        ]}"#;
        let mut principal = member_with_policy("restore-user", policy);
        principal.method = AuthMethod::SigV4Header;
        let (req, _) = req_with_principal(
            Method::POST,
            Some(BUCKET),
            Some(KEY),
            &restore,
            &[("x-amz-content-sha256", &signed_hash)],
            Vec::new(),
            principal,
        );
        let barrier = barrier.clone();
        let body: cairn_types::BodyStream = Box::pin(futures_util::stream::once(async move {
            barrier.wait().await;
            Ok(Bytes::from_static(RESTORE_XML))
        }));
        send(&h.svc, (req, body))
    };
    let (first, second) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(start(), start())
    })
    .await
    .unwrap();
    let (created, duplicate) = if first.status == StatusCode::ACCEPTED {
        (first, second)
    } else {
        (second, first)
    };
    assert_eq!(created.status, StatusCode::ACCEPTED);
    assert_error(duplicate, StatusCode::CONFLICT, "RestoreAlreadyInProgress").await;

    let response = send(&h.svc, head()).await;
    assert_eq!(
        header(&response.headers, "x-amz-restore"),
        Some("ongoing-request=\"true\"")
    );
    assert_error(
        send(&h.svc, get()).await,
        StatusCode::FORBIDDEN,
        "InvalidObjectState",
    )
    .await;

    let bucket = h
        .meta
        .get_bucket(&BucketName::parse(BUCKET).unwrap())
        .await
        .unwrap()
        .unwrap();
    let row = h
        .meta
        .get_version(&bucket.name, &ObjectKey::parse(KEY).unwrap(), &version)
        .await
        .unwrap()
        .unwrap();
    let mut archive = ArchiveState::from_row(&row).unwrap().unwrap();
    assert_eq!(archive.restore, RestoreState::Pending { days: 2 });
    let now = clock.now();
    archive.restore = RestoreState::Ready {
        until: restore_expiry(now, 2).unwrap(),
    };
    assert!(matches!(
        h.meta
            .submit(archive.update(&bucket, &row, None).unwrap())
            .await
            .unwrap(),
        MutationOutcome::StorageUpdated { applied: true }
    ));
    let response = send(
        &h.svc,
        request(
            Method::POST,
            Some(KEY),
            &restore,
            &[],
            b"<RestoreRequest><Days>3</Days></RestoreRequest>",
        ),
    )
    .await;
    assert_eq!(response.status, StatusCode::OK);
    let (status, headers, body) = drain(send(&h.svc, get()).await).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, b"payload");
    assert_eq!(header(&headers, "x-amz-storage-class"), Some("GLACIER"));
    assert_eq!(
        header(&headers, "x-amz-restore"),
        Some("ongoing-request=\"false\", expiry-date=\"Sat, 18 Nov 2023 00:00:00 GMT\"")
    );
    for (read, expected_status, expected_bytes) in [
        (get_range(), StatusCode::PARTIAL_CONTENT, b"ay".as_slice()),
        (get_part(), StatusCode::OK, b"payload".as_slice()),
    ] {
        let (status, _, body) = drain(send(&h.svc, read).await).await;
        assert_eq!(status, expected_status);
        assert_eq!(body, expected_bytes);
    }
    for read in [copy(), copy_part()] {
        assert_eq!(send(&h.svc, read).await.status, StatusCode::OK);
    }

    clock.set(restore_expiry(now, 3).unwrap());
    let response = send(&h.svc, head()).await;
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(
        header(&response.headers, "x-amz-storage-class"),
        Some("GLACIER")
    );
    assert_eq!(header(&response.headers, "x-amz-restore"), None);
    for read in [get(), get_range(), get_part(), copy(), copy_part()] {
        assert_error(
            send(&h.svc, read).await,
            StatusCode::FORBIDDEN,
            "InvalidObjectState",
        )
        .await;
    }
    assert_eq!(
        send(
            &h.svc,
            request(
                Method::POST,
                Some(KEY),
                &[("restore", "")],
                &[],
                RESTORE_XML
            ),
        )
        .await
        .status,
        StatusCode::ACCEPTED,
    );
}

#[tokio::test]
async fn temporary_restore_reclamation_during_payload_open_is_not_corruption() {
    let clock = Arc::new(cairn_types::testing::TestClock::default());
    let dir = tempfile::tempdir().unwrap();
    let lease = cairn_types::testing::fixture_storage_io();
    let blob = Arc::new(
        cairn_blob::LocalBlobStore::open(dir.path(), lease.try_child().unwrap())
            .await
            .unwrap()
            .with_read_io_pool_size(1)
            .with_small_read_max(0),
    );
    // Metadata reads complete inline so the first poll of each request reaches the payload gate.
    let meta = Arc::new(cairn_types::testing::InMemoryMetadataStore::new());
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
    let mut h = Harness {
        svc,
        runtime,
        recovery_slots,
        meta,
        blob: blob.clone(),
        _dir: dir,
    };
    let payload = vec![b'x'; 64 * 1024];
    let version = seed_archive(&mut h, &payload).await;
    let bucket_name = BucketName::parse(BUCKET).unwrap();
    let bucket = h.meta.get_bucket(&bucket_name).await.unwrap().unwrap();
    let key = ObjectKey::parse(KEY).unwrap();
    let exact_row = || h.meta.get_version(&bucket.name, &key, &version);
    let named = [("versionId", version.as_str())];
    let restore_query = [named[0], ("restore", "")];
    let restore = |body| request(Method::POST, Some(KEY), &restore_query, &[], body);
    let post = send(&h.svc, restore(RESTORE_XML)).await;
    assert_eq!(post.status, StatusCode::ACCEPTED);
    let mut until = restore_expiry(clock.now(), 2).unwrap();
    for next in [
        RestoreState::Restoring { days: 2 },
        RestoreState::Temporary { until },
    ] {
        let row = exact_row().await.unwrap().unwrap();
        let mut placement = ArchiveState::from_row(&row).unwrap().unwrap();
        placement.restore = next;
        assert!(matches!(
            h.meta
                .submit(placement.update(&bucket, &row, None).unwrap())
                .await
                .unwrap(),
            MutationOutcome::StorageUpdated { applied: true }
        ));
    }
    let renewed = send(
        &h.svc,
        restore(b"<RestoreRequest><Days>3</Days></RestoreRequest>"),
    )
    .await;
    assert_eq!(renewed.status, StatusCode::OK);
    until = restore_expiry(clock.now(), 3).unwrap();
    let snapshot = exact_row().await.unwrap().unwrap();
    let placement = ArchiveState::from_row(&snapshot).unwrap().unwrap();
    assert_eq!(placement.restore, RestoreState::Temporary { until });

    let path = h
        ._dir
        .path()
        .join(snapshot.storage_path.as_ref().unwrap().as_str());
    let original_file = std::fs::read(&path).unwrap();
    std::fs::write(&path, b"truncated").unwrap();
    assert_error(
        send(&h.svc, request(Method::GET, Some(KEY), &named, &[], b"")).await,
        StatusCode::INTERNAL_SERVER_ERROR,
        "InternalError",
    )
    .await;
    assert_eq!(blob.plaintext_length_mismatch_total(), 1);
    std::fs::write(&path, original_file).unwrap();

    let source = format!("/{BUCKET}/{KEY}?versionId={}", version.as_str());
    let copy = [("x-amz-copy-source", source.as_str())];
    let (status, _, xml) = drain(
        send(
            &h.svc,
            request(Method::POST, Some("part"), &[("uploads", "")], &[], b""),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let upload = between(
        &String::from_utf8(xml).unwrap(),
        "<UploadId>",
        "</UploadId>",
    );
    let part = [("uploadId", upload.as_str()), ("partNumber", "1")];
    let reads = [
        request(Method::GET, Some(KEY), &[], &[], b""),
        request(
            Method::GET,
            Some(KEY),
            &named,
            &[("range", "bytes=1-2")],
            b"",
        ),
        request(Method::PUT, Some("copy"), &[], &copy, b""),
        request(Method::PUT, Some("part"), &part, &copy, b""),
    ];

    // The already-open portable/sendfile descriptor holds the sole read permit. A delayed raw
    // open would see the stub below, while the already-open stream must still see the old inode.
    let opened = send(&h.svc, request(Method::GET, Some(KEY), &named, &[], b"")).await;
    assert!(matches!(&opened.body, S3Body::ZeroCopy { .. }));
    let reclaim = h.svc.fence_archive_reclamation(&bucket.name).await.unwrap();
    let mut delayed = std::pin::pin!(futures_util::future::join_all(
        reads.into_iter().map(|read| send(&h.svc, read))
    ));
    assert!(
        delayed
            .as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            .is_pending()
    );

    clock.set(until);
    assert!(matches!(
        h.meta
            .submit(placement.claim_expiry(&bucket, &snapshot, until).unwrap())
            .await
            .unwrap(),
        MutationOutcome::StorageUpdated { applied: true }
    ));
    assert!(
        blob.exchange_archive(&bucket, &snapshot, None, lease)
            .await
            .unwrap()
    );
    // A read with no version selector must remain pinned to the old row, even if a hot version
    // becomes current while the open is delayed.
    let successor = request(Method::PUT, Some(KEY), &[], &[], b"hot successor");
    assert_eq!(send(&h.svc, successor).await.status, StatusCode::OK);
    drop(reclaim);
    let (status, _, bytes) = drain(opened).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bytes, payload);
    let responses = tokio::time::timeout(std::time::Duration::from_secs(5), delayed)
        .await
        .expect("the delayed reads should finish once the exchange releases the fence");
    for response in responses {
        assert_error(response, StatusCode::FORBIDDEN, "InvalidObjectState").await;
    }
    assert_eq!(blob.plaintext_length_mismatch_total(), 1);

    assert_eq!(
        send(&h.svc, restore(RESTORE_XML)).await.status,
        StatusCode::ACCEPTED
    );
    let row = exact_row().await.unwrap().unwrap();
    assert_eq!(
        ArchiveState::from_row(&row).unwrap().unwrap().restore,
        RestoreState::Restoring { days: 2 }
    );
    let head = send(&h.svc, request(Method::HEAD, Some(KEY), &named, &[], b"")).await;
    assert_eq!(
        header(&head.headers, "x-amz-restore"),
        Some("ongoing-request=\"true\"")
    );
    assert_error(
        send(&h.svc, restore(RESTORE_XML)).await,
        StatusCode::CONFLICT,
        "RestoreAlreadyInProgress",
    )
    .await;
}

#[tokio::test]
async fn restore_authorizes_exact_version_and_never_dispatches_other_subresources() {
    let (h, _, version) = archive_harness().await;
    let put = send(
        &h.svc,
        request(
            Method::PUT,
            Some(KEY),
            &[],
            &[("x-amz-tagging", "access=deny")],
            b"new",
        ),
    )
    .await;
    assert_eq!(put.status, StatusCode::OK);
    let restore = [("restore", ""), ("versionId", version.as_str())];
    let restore_as = |query: &[(&str, &str)], policy: &str| {
        req_with_principal(
            Method::POST,
            Some(BUCKET),
            Some(KEY),
            query,
            &[],
            RESTORE_XML.to_vec(),
            member_with_policy("member", policy),
        )
    };
    let put_only = r#"{"Version":"2012-10-17","Statement":[
        {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::archive-restore/data"}
    ]}"#;
    assert_error(
        send(&h.svc, restore_as(&restore, put_only)).await,
        StatusCode::FORBIDDEN,
        "AccessDenied",
    )
    .await;
    let tagged_restore = format!(
        r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Action":"s3:RestoreObject",
            "Resource":"arn:aws:s3:::archive-restore/data",
            "Condition":{{"StringEquals":{{"s3:ExistingObjectTag/access":"allow","s3:VersionId":"{}"}}}}}}]}}"#,
        version.as_str()
    );
    assert_error(
        send(&h.svc, restore_as(&[("restore", "")], &tagged_restore)).await,
        StatusCode::FORBIDDEN,
        "AccessDenied",
    )
    .await;
    let response = send(&h.svc, restore_as(&restore, &tagged_restore)).await;
    assert_eq!(
        response.status,
        StatusCode::ACCEPTED,
        "named version has the permitted tag"
    );
    assert_error(
        send(
            &h.svc,
            request(
                Method::POST,
                Some(KEY),
                &[("restore", ""), ("uploads", "")],
                &[],
                RESTORE_XML,
            ),
        )
        .await,
        StatusCode::BAD_REQUEST,
        "InvalidRequest",
    )
    .await;
    assert_error(
        send(
            &h.svc,
            request(
                Method::POST,
                Some(KEY),
                &[("restore", ""), ("uploadId", "upload")],
                &[],
                RESTORE_XML,
            ),
        )
        .await,
        StatusCode::BAD_REQUEST,
        "InvalidRequest",
    )
    .await;
    assert_error(
        send(
            &h.svc,
            request(Method::DELETE, Some(KEY), &restore, &[], b""),
        )
        .await,
        StatusCode::NOT_IMPLEMENTED,
        "NotImplemented",
    )
    .await;
    assert_error(
        send(
            &h.svc,
            request(
                Method::PUT,
                Some(KEY),
                &[("restore", "")],
                &[("x-amz-copy-source", "/archive-restore/other")],
                b"",
            ),
        )
        .await,
        StatusCode::NOT_IMPLEMENTED,
        "NotImplemented",
    )
    .await;
    assert_error(
        send(
            &h.svc,
            request(
                Method::POST,
                Some(KEY),
                &[("restore", "")],
                &[],
                RESTORE_XML,
            ),
        )
        .await,
        StatusCode::FORBIDDEN,
        "InvalidObjectState",
    )
    .await;
    let (status, _, body) =
        drain(send(&h.svc, request(Method::GET, Some(KEY), &[], &[], b"")).await).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, b"new");
}
