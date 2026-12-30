//! Applying one [`Mutation`] to the write driver, ported from `cairn-meta/src/apply.rs`. Each
//! call runs inside its own savepoint (managed by the async writer), so returning `Err` rolls
//! back only this mutation while its batch-mates commit. Preconditions are evaluated here, inside
//! the transaction, so the check and the upsert are atomic with respect to every other writer
//! (ARCH 11.6). The SQL, precondition logic, savepoint semantics, and outcomes are identical to
//! the rusqlite store.

use crate::driver::{AsyncSqlDriver, Value, query_one};
use crate::model::{self, opt_text, repl_op_str, repl_status_str, storage_class_str, to_json};
use cairn_types::MetaError;
use cairn_types::bucket::{
    ConfigAspect, DefaultRetention, ObjectLockConfiguration, RetentionPeriod, VersioningState,
};
use cairn_types::id::{BucketName, MultipartClaimToken, ObjectKey, StoragePath, VersionId};
use cairn_types::meta::{
    ClaimReleaseOutcome, IfNoneMatch, InitialObjectState, MAX_IMPORT_JOB_PRUNE_BATCH,
    MultipartCleanup, MultipartTerminalOutcome, Mutation, MutationOutcome, OutboxEntry,
    Precondition,
};
use cairn_types::object::{
    ETag, ExplicitObjectLockIntent, GovernanceBypass, ObjectLockMode, ObjectLockState,
    ObjectRetention, ObjectVersionRow,
};
use cairn_types::time::Timestamp;
use serde::Deserialize;

type R<T> = Result<T, MetaError>;

pub(crate) async fn insert_user(
    driver: &dyn AsyncSqlDriver,
    rec: &cairn_types::meta::UserRecord,
) -> R<()> {
    driver
        .execute(
            "DELETE FROM user_quotas WHERE user_id=?1",
            vec![Value::Text(rec.user.id.0.clone())],
        )
        .await?;
    driver
        .execute(
            "INSERT INTO users
             (id, display_name, access_key_id, secret_hash, sigv4_access_key_id,
              sigv4_secret_ciphertext, sigv4_secret_nonce, role, is_active, created_at, updated_at)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
            model::user_record_values(rec),
        )
        .await?;
    Ok(())
}

fn validate_bucket_incarnation(bucket: &cairn_types::bucket::Bucket) -> R<()> {
    if !bucket.incarnation_id.is_well_formed() {
        return Err(MetaError::Engine(
            "bucket creation requires a canonical incarnation id".into(),
        ));
    }
    Ok(())
}

/// Apply a mutation, returning its typed outcome or a typed error.
pub async fn apply(driver: &dyn AsyncSqlDriver, m: &Mutation) -> R<MutationOutcome> {
    match m {
        Mutation::AdmitStorageWrite {
            plan,
            operation,
            now,
        } => {
            plan.validate_admission(operation.as_ref())?;
            let admission = crate::storage::reserve(driver, &plan.bucket, plan, *now).await?;
            if matches!(
                admission,
                cairn_types::storage::StorageAdmission::NotApplied
            ) {
                return Ok(MutationOutcome::StorageAdmission(admission));
            }
            match apply_inner(driver, operation.as_ref()).await? {
                MutationOutcome::MultipartReserved => {
                    Ok(MutationOutcome::StorageAdmission(admission))
                }
                MutationOutcome::MultipartClaim(claim) => {
                    let admission = if let cairn_types::meta::ClaimOutcome::Claimed(session) =
                        &claim
                    {
                        if session.bucket != plan.bucket
                            || !matches!(
                                &plan.target, cairn_types::storage::StorageWriteTarget::Completion { key, .. }
                                    if key == &session.key
                            )
                        {
                            return Err(MetaError::Engine(
                                "storage completion routing mismatch".into(),
                            ));
                        }
                        admission
                    } else {
                        crate::storage::discard_unacknowledged(driver, plan).await?;
                        cairn_types::storage::StorageAdmission::NotApplied
                    };
                    Ok(MutationOutcome::StorageMultipartClaim { admission, claim })
                }
                _ => Err(MetaError::Engine(
                    "invalid joint storage admission outcome".into(),
                )),
            }
        }
        Mutation::PublishObjectWrite {
            plan,
            operation,
            index_spool,
            activity,
            webhooks,
            relaxed,
        } => {
            plan.validate_object_publication(operation.as_ref())?;
            if !crate::storage::object_publication_allowed(driver, plan).await? {
                return Ok(MutationOutcome::StoragePublicationNotApplied);
            }
            let outcome = match operation.as_ref() {
                Mutation::PutObjectVersion {
                    row,
                    precondition,
                    initial_state,
                    replication,
                } => {
                    let projected = if *relaxed {
                        crate::archive::recover(driver, plan.bucket_incarnation_id.as_ref(), row)
                            .await?
                    } else {
                        None
                    };
                    let rebuilt_stub = *relaxed && row.cold_locator.is_some();
                    if rebuilt_stub
                        && query_one(
                            driver,
                            "SELECT 1 FROM object_versions
                             WHERE bucket_name=?1 AND key=?2 AND version_id=?3",
                            vec![
                                Value::Text(row.bucket.as_str().to_owned()),
                                Value::Text(row.key.as_str().to_owned()),
                                Value::Text(row.version_id.as_str().to_owned()),
                            ],
                        )
                        .await?
                        .is_some()
                    {
                        return Err(MetaError::Integrity);
                    }
                    if rebuilt_stub {
                        crate::archive::rebase_rollups(driver, &plan.generation, row).await?;
                    }
                    let outcome = put_version(
                        driver,
                        projected.as_ref().unwrap_or(row),
                        precondition,
                        initial_state,
                        replication,
                        !*relaxed,
                    )
                    .await?;
                    if rebuilt_stub {
                        crate::archive::sync_projection(
                            driver,
                            &row.bucket,
                            &row.key,
                            &row.version_id,
                        )
                        .await?;
                        crate::archive::reset_rebuilt_restore(
                            driver,
                            plan.bucket_incarnation_id
                                .as_ref()
                                .ok_or(MetaError::Integrity)?,
                            projected.as_ref().ok_or(MetaError::Integrity)?,
                        )
                        .await?;
                    }
                    outcome
                }
                other => apply_inner(driver, other).await?,
            };
            if matches!(&outcome, MutationOutcome::Put { .. }) {
                crate::storage::resolve_paths(driver, plan, *index_spool).await?;
                if let Some(entry) = activity {
                    insert_activity_best_effort(driver, entry).await?;
                }
                for entry in webhooks {
                    enqueue_webhook(driver, entry).await?;
                }
            }
            Ok(outcome)
        }
        Mutation::AbandonObjectWrite { plan, quiescence } => {
            crate::storage::abandon_object(driver, plan, quiescence).await
        }
        Mutation::PublishStorageWrite {
            plan,
            operation,
            index_spool,
            activity,
            webhooks,
        } => {
            plan.validate_publication(operation.as_ref())?;
            if !crate::storage::owns_publication(driver, plan).await? {
                return Ok(MutationOutcome::StoragePublicationNotApplied);
            }
            let outcome = apply_inner(driver, operation.as_ref()).await?;
            if matches!(
                &outcome,
                MutationOutcome::Put { .. }
                    | MutationOutcome::PartRecorded { .. }
                    | MutationOutcome::MultipartTerminal(
                        MultipartTerminalOutcome::Completed { .. }
                    )
            ) {
                crate::storage::consume_published(driver, plan, *index_spool).await?;
                // A retried or duplicate activity id is the only failure that leaves the
                // publication intact: the row already exists, so the audit intent is satisfied.
                // Any other error can have aborted the enclosing transaction or be a real capacity
                // failure, so it must fail the publication instead of acknowledging an object from
                // a broken commit. The Writer's outer savepoint/COMMIT check remains authoritative.
                if let Some(entry) = activity {
                    insert_activity_best_effort(driver, entry).await?;
                }
                for entry in webhooks {
                    enqueue_webhook(driver, entry).await?;
                }
            }
            Ok(outcome)
        }
        Mutation::DeleteWithActivity {
            operation,
            activity,
            webhooks,
        } => {
            // The inner operation is restricted by construction so the audit outcome set below
            // cannot silently accept a non-delete that happens to have a similar result.
            if !matches!(
                operation.as_ref(),
                Mutation::DeleteVersion { .. } | Mutation::CreateDeleteMarker { .. }
            ) {
                return Err(MetaError::Engine(
                    "delete-with-activity requires DeleteVersion or CreateDeleteMarker".into(),
                ));
            }
            let outcome = apply_inner(driver, operation.as_ref()).await?;
            // A protected delete fails the request, so it must not record an audit row. Every
            // other applied outcome is exactly what the single-object handler answers 204 for.
            if matches!(
                &outcome,
                MutationOutcome::Deleted { .. }
                    | MutationOutcome::DeleteNotApplied
                    | MutationOutcome::DeleteMarker { .. }
            ) {
                // A retried or duplicate activity id is the only failure that leaves the delete
                // intact: the row already exists, so the audit intent is satisfied. Any other
                // error must fail the delete rather than acknowledge a transaction whose state is
                // no longer trustworthy. Mirror `PublishStorageWrite`'s activity handling.
                insert_activity_best_effort(driver, activity).await?;
                for entry in webhooks {
                    enqueue_webhook(driver, entry).await?;
                }
            }
            Ok(outcome)
        }
        other => {
            cairn_types::storage::validate_unadmitted_mutation(other)?;
            apply_inner(driver, other).await
        }
    }
}

async fn insert_activity_best_effort(
    driver: &dyn AsyncSqlDriver,
    entry: &cairn_types::meta::ActivityEntry,
) -> R<()> {
    match insert_activity(driver, entry).await {
        Ok(()) => Ok(()),
        Err(cairn_types::MetaError::Conflict) => {
            tracing::debug!(id = %entry.id, "duplicate activity id ignored");
            Ok(())
        }
        Err(error) => Err(error),
    }
}

async fn insert_activity(
    driver: &dyn AsyncSqlDriver,
    entry: &cairn_types::meta::ActivityEntry,
) -> R<()> {
    driver
        .execute(
            "INSERT INTO activity (id, action, bucket, key, size, etag, actor, at)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
            vec![
                Value::Text(entry.id.clone()),
                Value::Text(entry.action.clone()),
                opt_text(entry.bucket.clone()),
                opt_text(entry.key.clone()),
                entry.size.map_or(Value::Null, |s| Value::Int(s as i64)),
                opt_text(entry.etag.clone()),
                opt_text(entry.actor.clone()),
                Value::Int(entry.at.0),
            ],
        )
        .await?;
    Ok(())
}

async fn apply_inner(driver: &dyn AsyncSqlDriver, m: &Mutation) -> R<MutationOutcome> {
    if matches!(
        &m,
        Mutation::ReleaseMultipartReservation { .. }
            | Mutation::ReleaseMultipartCleanup { .. }
            | Mutation::ReleaseMultipartUploadCleanups { .. }
            | Mutation::RecoverMultipartStagingAccounting { .. }
    ) && let Some(baseline_id) = crate::baseline::held(driver).await?
    {
        return Ok(MutationOutcome::MultipartAccountingHeld { baseline_id });
    }

    match m {
        Mutation::BeginStorageBaseline { token } => crate::baseline::begin(driver, token).await,
        Mutation::ClassifyStorageBaseline {
            bucket,
            token,
            paths,
        } => crate::baseline::classify(driver, bucket, token, paths).await,
        Mutation::AuthorizeStorageBaselineRelease { proof } => {
            crate::baseline::authorize(driver, proof.token()).await
        }
        Mutation::FinalizeStorageBaselineLegacy { token, limit } => {
            crate::baseline::finalize(driver, token, *limit).await
        }
        Mutation::CompleteStorageBaseline {
            token,
            completed_at,
        } => crate::baseline::complete(driver, token, *completed_at).await,

        Mutation::AdmitStorageWrite { .. }
        | Mutation::PublishStorageWrite { .. }
        | Mutation::PublishObjectWrite { .. }
        | Mutation::AbandonObjectWrite { .. } => {
            Err(MetaError::Engine("nested storage operation".into()))
        }
        Mutation::DeleteWithActivity { .. } => {
            Err(MetaError::Engine("nested delete operation".into()))
        }
        Mutation::BeginStorageGeneration { generation } => {
            crate::storage::begin(driver, generation).await
        }
        Mutation::PrepareStorageRestore { generation } => {
            crate::storage::prepare_restore(driver, generation).await
        }
        Mutation::Storage { bucket, operation } => {
            crate::storage::apply(driver, bucket, operation).await
        }
        Mutation::SetArchive(update) => crate::archive::set(driver, update).await,
        Mutation::ListStorageIntents { generation, limit } => {
            crate::storage::recover(driver, generation, *limit).await
        }
        Mutation::ClaimStorageCleanup {
            generation,
            limit,
            now,
            lease_secs,
        } => crate::storage::claim(driver, generation, *limit, *now, *lease_secs).await,
        Mutation::ReplicationUpload { bucket, operation } => {
            crate::replication_upload::apply(driver, bucket, operation).await
        }
        Mutation::ClaimReplicationUploadCleanup {
            limit,
            now,
            lease_secs,
        } => crate::replication_upload::claim(driver, *limit, *now, *lease_secs).await,
        Mutation::PutObjectVersion {
            row,
            precondition,
            initial_state,
            replication,
        } => put_version(driver, row, precondition, initial_state, replication, true).await,
        Mutation::ResolveObjectWrite {
            bucket,
            key,
            version_id,
            row_id,
            storage_path,
        } => {
            let referenced = query_one(
                driver,
                "SELECT 1 FROM object_versions
                 WHERE bucket_name=?1 AND key=?2 AND version_id=?3
                   AND id=?4 AND storage_path=?5",
                vec![
                    Value::Text(bucket.as_str().to_owned()),
                    Value::Text(key.as_str().to_owned()),
                    Value::Text(version_id.as_str().to_owned()),
                    Value::Text(row_id.clone()),
                    Value::Text(storage_path.as_str().to_owned()),
                ],
            )
            .await?
            .is_some();
            Ok(MutationOutcome::ObjectWriteResolved { referenced })
        }
        Mutation::CreateDeleteMarker {
            bucket,
            key,
            version_id,
            owner_id,
            now,
            bypass,
            expected_current,
            replication,
        } => {
            if let Some(expected) = expected_current {
                let still_current = query_one(
                    driver,
                    "SELECT 1 FROM object_versions
                     WHERE bucket_name=?1 AND key=?2 AND version_id=?3
                       AND updated_at=?4 AND is_latest=1 AND is_delete_marker=0",
                    vec![
                        Value::Text(bucket.as_str().to_owned()),
                        Value::Text(key.as_str().to_owned()),
                        Value::Text(expected.version_id.as_str().to_owned()),
                        Value::Int(expected.updated_at.0),
                    ],
                )
                .await?
                .is_some();
                if !still_current {
                    return Ok(MutationOutcome::DeleteNotApplied);
                }
            }
            let row = ObjectVersionRow {
                id: uuid::Uuid::new_v4().simple().to_string(),
                bucket: bucket.clone(),
                key: key.clone(),
                version_id: version_id.clone(),
                is_latest: true,
                is_delete_marker: true,
                size_logical: 0,
                size_physical: 0,
                etag: ETag::from_string(String::new()),
                content_type: String::new(),
                content_encoding: None,
                cache_control: None,
                content_disposition: None,
                content_language: None,
                expires: None,
                expire_at: None,
                storage_path: None,
                compression: cairn_types::object::CompressionDescriptor::Uncompressed,
                storage_class: cairn_types::object::StorageClass::Standard,
                cold_locator: None,
                owner_id: owner_id.clone(),
                user_metadata: Vec::new(),
                acl: None,
                checksums: Vec::new(),
                sse_descriptor: None,
                replication_status: None,
                internal_blake3: None,
                internal_sha256: None,
                replicated_at: None,
                created_at: *now,
                updated_at: *now,
                multipart_parts: None,
            };
            if replacement_is_protected(
                driver,
                &row.bucket,
                &row.key,
                &row.version_id,
                *now,
                *bypass,
            )
            .await?
            {
                return Ok(MutationOutcome::DeleteProtected);
            }
            let freed = upsert_version(driver, &row).await?;
            replace_object_tags(driver, bucket, key, version_id, &[]).await?;
            write_object_lock_state(driver, bucket, key, version_id, ObjectLockState::default())
                .await?;
            for e in replication {
                enqueue(driver, e).await?;
            }
            Ok(MutationOutcome::DeleteMarker {
                version_id: version_id.clone(),
                freed,
            })
        }
        Mutation::DeleteVersion {
            bucket,
            key,
            version_id,
            expected_row_id,
            expected_updated_at,
            require_sole_key_version,
            now,
            bypass,
        } => {
            delete_version(
                driver,
                bucket,
                key,
                version_id,
                DeleteVersionGuard {
                    expected_row_id: expected_row_id.clone(),
                    expected_updated_at: *expected_updated_at,
                    require_sole_key_version: *require_sole_key_version,
                },
                *now,
                *bypass,
            )
            .await
        }
        Mutation::CreateMultipart { session: s, limits } => {
            validate_multipart_lock_intent(driver, &s.bucket, s.lock_intent, s.created_at).await?;
            let bucket_active = multipart_stat(
                driver,
                "multipart_bucket_stats",
                "bucket_name",
                s.bucket.as_str(),
                "active_uploads",
            )
            .await?;
            let principal_active = multipart_stat(
                driver,
                "multipart_principal_stats",
                "principal_id",
                s.initiated_by.0.as_str(),
                "active_uploads",
            )
            .await?;
            if bucket_active >= i64::from(limits.max_active_uploads_per_bucket)
                || principal_active >= i64::from(limits.max_active_uploads_per_principal)
            {
                return Err(MetaError::QuotaExceeded);
            }
            driver
                .execute(
                    "INSERT INTO multipart_uploads
                     (id, bucket_name, key, content_type, status, owner_id, intended_acl,
                      user_metadata, sse_requested, encrypt_parts, sse_kms_requested,
                      sse_kms_key_id, sse_bucket_key_enabled, created_at, updated_at, initiated_by,
                      initial_tags, lock_mode, retain_until, legal_hold, object_lock_intent_known, replica_intent, content_disposition)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23)",
                    vec![
                        Value::Text(s.upload_id.as_str().to_owned()),
                        Value::Text(s.bucket.as_str().to_owned()),
                        Value::Text(s.key.as_str().to_owned()),
                        Value::Text(s.content_type.clone()),
                        Value::Text(model::mp_status_str(s.status).to_owned()),
                        Value::Text(s.owner_id.0.clone()),
                        opt_text(s.intended_acl.as_ref().map(to_json)),
                        Value::Text(to_json(&s.user_metadata)),
                        Value::Int(s.sse_requested as i64),
                        Value::Int(s.encrypt_parts as i64),
                        Value::Int(s.sse_kms_requested as i64),
                        opt_text(s.sse_kms_key_id.clone()),
                        Value::Int(s.sse_bucket_key_enabled as i64),
                        Value::Int(s.created_at.0),
                        Value::Int(s.updated_at.0),
                        Value::Text(s.initiated_by.0.clone()),
                        Value::Text(to_json(&s.initial_tags)),
                        opt_text(
                            s.lock_intent
                                .retention
                                .map(|retention| model::lock_mode_str(retention.mode).to_owned()),
                        ),
                        s.lock_intent.retention.map_or(Value::Null, |retention| {
                            Value::Int(retention.retain_until.0)
                        }),
                        s.lock_intent
                            .legal_hold
                            .map_or(Value::Null, |on| Value::Int(on as i64)),
                        Value::Int(1),
                        opt_text(s.replica_intent.as_ref().map(to_json)),
                        opt_text(s.content_disposition.clone()),
                    ],
                )
                .await?;
            adjust_multipart_stats(driver, s.bucket.as_str(), s.initiated_by.0.as_str(), 1, 0)
                .await?;
            Ok(MutationOutcome::MultipartCreated(s.upload_id.clone()))
        }
        Mutation::ReserveMultipartPart {
            upload_id,
            part_number,
            attempt_id,
            reserved_bytes,
            max_parts_per_upload,
            now,
        } => {
            let context = active_multipart_context(driver, upload_id).await?;
            if let Some(row) = query_one(
                driver,
                "SELECT upload_id, part_number, reserved_bytes
                 FROM multipart_part_reservations WHERE attempt_id=?1",
                vec![Value::Text(attempt_id.clone())],
            )
            .await?
            {
                if row.get_text(0) == upload_id.as_str()
                    && row.get_i64(1) == i64::from(*part_number)
                    && row.get_i64(2) == *reserved_bytes as i64
                {
                    return Ok(MutationOutcome::MultipartReserved);
                }
                return Err(MetaError::QuotaExceeded);
            }
            // Turso does not yet accept a compound SELECT inside EXISTS. Count the two disjoint
            // sets instead: every committed part, plus reservations whose number is not already
            // committed. Both reads remain inside this mutation's writer savepoint, so the
            // cardinality decision and reservation insert are still atomic.
            let committed = query_one(
                driver,
                "SELECT COUNT(*),
                        COALESCE(MAX(CASE WHEN part_number=?2 THEN 1 ELSE 0 END), 0)
                 FROM multipart_parts WHERE upload_id=?1",
                vec![
                    Value::Text(upload_id.as_str().to_owned()),
                    Value::Int(i64::from(*part_number)),
                ],
            )
            .await?;
            let reserved_only = query_one(
                driver,
                "SELECT COUNT(*),
                        COALESCE(MAX(CASE WHEN r.part_number=?2 THEN 1 ELSE 0 END), 0)
                 FROM multipart_part_reservations r
                 LEFT JOIN multipart_parts p
                   ON p.upload_id=r.upload_id AND p.part_number=r.part_number
                 WHERE r.upload_id=?1 AND p.upload_id IS NULL",
                vec![
                    Value::Text(upload_id.as_str().to_owned()),
                    Value::Int(i64::from(*part_number)),
                ],
            )
            .await?;
            let distinct_parts = committed.as_ref().map_or(0, |row| row.get_i64(0))
                + reserved_only.as_ref().map_or(0, |row| row.get_i64(0));
            let number_exists = committed.is_some_and(|row| row.get_i64(1) != 0)
                || reserved_only.is_some_and(|row| row.get_i64(1) != 0);
            if !number_exists && distinct_parts >= i64::from(*max_parts_per_upload) {
                return Err(MetaError::QuotaExceeded);
            }
            enforce_multipart_reservation_quota(driver, &context, *reserved_bytes).await?;
            driver
                .execute(
                    "INSERT INTO multipart_part_reservations
                     (attempt_id, upload_id, part_number, reserved_bytes, created_at)
                     VALUES (?1,?2,?3,?4,?5)",
                    vec![
                        Value::Text(attempt_id.clone()),
                        Value::Text(upload_id.as_str().to_owned()),
                        Value::Int(i64::from(*part_number)),
                        Value::Int(*reserved_bytes as i64),
                        Value::Int(now.0),
                    ],
                )
                .await
                .map_err(|error| match error {
                    MetaError::Conflict => MetaError::QuotaExceeded,
                    other => other,
                })?;
            driver
                .execute(
                    "UPDATE multipart_uploads SET updated_at=?2
                     WHERE id=?1 AND status='active'",
                    vec![
                        Value::Text(upload_id.as_str().to_owned()),
                        Value::Int(now.0),
                    ],
                )
                .await?;
            adjust_multipart_stats(
                driver,
                &context.bucket,
                &context.principal,
                0,
                *reserved_bytes as i64,
            )
            .await?;
            Ok(MutationOutcome::MultipartReserved)
        }
        Mutation::ReleaseMultipartReservation {
            upload_id,
            attempt_id,
        } => {
            release_multipart_reservation(driver, upload_id, attempt_id).await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::RecordPart {
            upload_id,
            attempt_id,
            part,
        } => record_part(driver, upload_id, attempt_id, part.clone()).await,
        Mutation::ResolveMultipartPartWrite {
            upload_id,
            part_number,
            storage_path,
        } => {
            let referenced = query_one(
                driver,
                "SELECT EXISTS(
                     SELECT 1 FROM multipart_parts
                     WHERE upload_id=?1 AND part_number=?2 AND storage_path=?3
                 )",
                vec![
                    Value::Text(upload_id.as_str().to_owned()),
                    Value::Int(i64::from(*part_number)),
                    Value::Text(storage_path.as_str().to_owned()),
                ],
            )
            .await?
            .is_some_and(|row| row.get_i64(0) != 0);
            Ok(MutationOutcome::MultipartPartWriteResolved { referenced })
        }
        Mutation::ReleaseMultipartCleanup { cleanup_id } => {
            release_multipart_cleanup(driver, cleanup_id).await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::ReleaseMultipartUploadCleanups { upload_id } => {
            release_multipart_upload_cleanups(driver, upload_id).await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::RecoverMultipartStagingAccounting { limit } => {
            recover_multipart_staging_accounting(driver, *limit).await
        }
        Mutation::ClaimMultipart {
            upload_id,
            claim_token,
        } => claim_multipart(driver, upload_id, claim_token).await,
        Mutation::ReleaseMultipartClaim {
            upload_id,
            claim_token,
        } => {
            let released = driver
                .execute(
                    "UPDATE multipart_uploads
                     SET status='active', completion_claim_token=NULL
                     WHERE id=?1 AND status='completing' AND completion_claim_token=?2",
                    vec![
                        Value::Text(upload_id.as_str().to_owned()),
                        Value::Text(claim_token.as_str().to_owned()),
                    ],
                )
                .await?;
            Ok(MutationOutcome::MultipartClaimRelease(if released == 1 {
                ClaimReleaseOutcome::Released
            } else {
                ClaimReleaseOutcome::NotOwner
            }))
        }
        Mutation::RecoverMultipartClaims => {
            // Mirrors cairn-meta: a fresh process has no live completion owner, so restore every
            // transient `completing` claim to a retryable active session.
            driver
                .execute(
                    "UPDATE multipart_uploads
                     SET status='active', completion_claim_token=NULL
                     WHERE status='completing'",
                    vec![],
                )
                .await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::CompleteMultipart {
            upload_id,
            claim_token,
            row,
            precondition,
            replication,
        } => {
            let Some(initial_state) =
                multipart_initial_state(driver, upload_id, claim_token, &row.bucket, &row.key)
                    .await?
            else {
                return Ok(MutationOutcome::MultipartTerminal(
                    MultipartTerminalOutcome::NotOwner,
                ));
            };
            let bucket = row.bucket.clone();
            let key = row.key.clone();
            check_precondition(driver, &bucket, &key, precondition).await?;
            enforce_bucket_quota(driver, row).await?;
            enforce_user_quota(driver, row).await?;
            if replacement_is_protected(
                driver,
                &bucket,
                &key,
                &row.version_id,
                row.created_at,
                GovernanceBypass::Denied,
            )
            .await?
            {
                return Err(MetaError::ObjectProtected);
            }
            let (initial_tags, lock_state) = if row.is_delete_marker {
                (Vec::new(), ObjectLockState::default())
            } else {
                let lock_state = resolve_initial_object_lock(
                    driver,
                    &bucket,
                    initial_state.lock_intent,
                    row.created_at,
                )
                .await?;
                (initial_state.tags, lock_state)
            };
            if row.expire_at.is_some() && lock_state.is_protected(row.created_at) {
                return Err(MetaError::ObjectTtlConflict);
            }
            let version_id = row.version_id.clone();
            let superseded = upsert_version(driver, row).await?;
            replace_object_tags(driver, &bucket, &key, &version_id, &initial_tags).await?;
            write_object_lock_state(driver, &bucket, &key, &version_id, lock_state).await?;
            retire_multipart_session(driver, upload_id).await?;
            for e in replication {
                enqueue(driver, e).await?;
            }
            Ok(MutationOutcome::MultipartTerminal(
                MultipartTerminalOutcome::Completed {
                    superseded,
                    version_id,
                },
            ))
        }
        Mutation::AbortMultipart(upload_id) => {
            let active = query_one(
                driver,
                "SELECT EXISTS(
                     SELECT 1 FROM multipart_uploads WHERE id=?1 AND status='active'
                 )",
                vec![Value::Text(upload_id.as_str().to_owned())],
            )
            .await?
            .is_some_and(|row| row.get_i64(0) != 0);
            if active {
                retire_multipart_session(driver, upload_id).await?;
            }
            Ok(MutationOutcome::MultipartTerminal(if active {
                MultipartTerminalOutcome::Aborted
            } else {
                MultipartTerminalOutcome::NotOwner
            }))
        }
        Mutation::CreateBucket(b) => {
            validate_bucket_incarnation(b)?;
            // `compression_policy` is the spec column name (ARCH 34.1); `quota_bytes` defaults to
            // NULL (unlimited) since the frozen `Bucket` domain type carries no quota field.
            driver
                .execute(
                    "INSERT INTO buckets (name, owner_id, created_at, versioning_state, ownership_mode, region, compression_policy, incarnation_id)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
                    vec![
                        Value::Text(b.name.as_str().to_owned()),
                        Value::Text(b.owner_id.0.clone()),
                        Value::Int(b.created_at.0),
                        Value::Text(model::versioning_str(b.versioning).to_owned()),
                        Value::Text(model::ownership_str(b.ownership_mode).to_owned()),
                        Value::Text(b.region.clone()),
                        opt_text(b.compression.as_ref().map(to_json)),
                        Value::Text(b.incarnation_id.as_str().to_owned()),
                    ],
                )
                .await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::CreateObjectLockBucket(b) => {
            validate_bucket_incarnation(b)?;
            if b.versioning != VersioningState::Enabled {
                return Err(MetaError::InvalidBucketState);
            }
            driver
                .execute(
                    "INSERT INTO buckets (name, owner_id, created_at, versioning_state, ownership_mode, region, compression_policy, incarnation_id)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
                    vec![
                        Value::Text(b.name.as_str().to_owned()),
                        Value::Text(b.owner_id.0.clone()),
                        Value::Int(b.created_at.0),
                        Value::Text(model::versioning_str(b.versioning).to_owned()),
                        Value::Text(model::ownership_str(b.ownership_mode).to_owned()),
                        Value::Text(b.region.clone()),
                        opt_text(b.compression.as_ref().map(to_json)),
                        Value::Text(b.incarnation_id.as_str().to_owned()),
                    ],
                )
                .await?;
            let config = ObjectLockConfiguration {
                enabled: true,
                default_retention: None,
            };
            driver
                .execute(
                    "INSERT INTO bucket_config (bucket_name, aspect, doc)
                     VALUES (?1,'object_lock',?2)",
                    vec![
                        Value::Text(b.name.as_str().to_owned()),
                        Value::Text(to_json(&config)),
                    ],
                )
                .await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::DeleteBucket(name) => {
            // Re-check emptiness inside the savepoint so the check and the delete are atomic
            // (mirrors cairn-meta): objects OR in-progress multipart uploads keep a bucket non-empty
            // (audit 2026-07).
            let non_empty = query_one(
                driver,
                "SELECT EXISTS(SELECT 1 FROM object_versions WHERE bucket_name=?1) \
                      OR EXISTS(SELECT 1 FROM multipart_uploads WHERE bucket_name=?1)",
                vec![Value::Text(name.as_str().to_owned())],
            )
            .await?
            .map(|r| r.get_i64(0))
            .unwrap_or(0)
                != 0;
            if non_empty {
                return Err(MetaError::NotEmpty);
            }
            crate::storage::cancel_bucket(driver, name).await?;
            driver
                .execute(
                    "DELETE FROM bucket_config WHERE bucket_name=?1",
                    vec![Value::Text(name.as_str().to_owned())],
                )
                .await?;
            driver
                .execute(
                    "DELETE FROM buckets WHERE name=?1",
                    vec![Value::Text(name.as_str().to_owned())],
                )
                .await?;
            // A bucket is empty when deleted, so its roll-up row is already zero; drop it to keep
            // the counter table from accumulating tombstones for recreated bucket names.
            driver
                .execute(
                    "DELETE FROM bucket_stats WHERE bucket_name=?1",
                    vec![Value::Text(name.as_str().to_owned())],
                )
                .await?;
            // Take the bucket's usage-analytics with it: every per-bucket request_metrics row
            // (ARCH 26.5) keyed to this bucket is dropped in the same commit, so its history does not
            // linger and a recreated bucket of the same name never inherits the old series. Rows for
            // non-bucket operations (bucket_name '') are untouched.
            driver
                .execute(
                    "DELETE FROM request_metrics WHERE bucket_name=?1",
                    vec![Value::Text(name.as_str().to_owned())],
                )
                .await?;
            // Account-global share rows cannot carry a cross-shard bucket FK. Purge them explicitly
            // so a later same-name bucket cannot revive a pre-delete bearer capability.
            driver
                .execute(
                    "DELETE FROM object_shares WHERE bucket_name=?1",
                    vec![Value::Text(name.as_str().to_owned())],
                )
                .await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::SetBucketConfig {
            bucket,
            aspect,
            doc,
        } => {
            if *aspect == ConfigAspect::ObjectLock {
                return Err(MetaError::InvalidBucketState);
            }
            let aspect_s = config_aspect_str(*aspect);
            match doc {
                Some(d) => {
                    driver
                        .execute(
                            "INSERT OR REPLACE INTO bucket_config (bucket_name, aspect, doc) VALUES (?1,?2,?3)",
                            vec![
                                Value::Text(bucket.as_str().to_owned()),
                                Value::Text(aspect_s.to_owned()),
                                Value::Text(d.0.clone()),
                            ],
                        )
                        .await?;
                }
                None => {
                    driver
                        .execute(
                            "DELETE FROM bucket_config WHERE bucket_name=?1 AND aspect=?2",
                            vec![
                                Value::Text(bucket.as_str().to_owned()),
                                Value::Text(aspect_s.to_owned()),
                            ],
                        )
                        .await?;
                }
            }
            Ok(MutationOutcome::Ack)
        }
        Mutation::SetBucketConfigCas {
            bucket,
            aspect,
            expected,
            doc,
        } => {
            if *aspect == ConfigAspect::ObjectLock {
                return Err(MetaError::InvalidBucketState);
            }
            let aspect_s = config_aspect_str(*aspect);
            let current = query_one(
                driver,
                "SELECT doc FROM bucket_config WHERE bucket_name=?1 AND aspect=?2",
                vec![
                    Value::Text(bucket.as_str().to_owned()),
                    Value::Text(aspect_s.to_owned()),
                ],
            )
            .await?
            .and_then(|row| row.get_opt_text(0));
            let matches = match (&expected, &current) {
                (None, None) => true,
                (Some(expected), Some(current)) => expected.0 == *current,
                _ => false,
            };
            if !matches {
                return Err(MetaError::PreconditionFailed);
            }
            match doc {
                Some(d) => {
                    driver
                        .execute(
                            "INSERT OR REPLACE INTO bucket_config (bucket_name, aspect, doc) VALUES (?1,?2,?3)",
                            vec![
                                Value::Text(bucket.as_str().to_owned()),
                                Value::Text(aspect_s.to_owned()),
                                Value::Text(d.0.clone()),
                            ],
                        )
                        .await?;
                }
                None => {
                    driver
                        .execute(
                            "DELETE FROM bucket_config WHERE bucket_name=?1 AND aspect=?2",
                            vec![
                                Value::Text(bucket.as_str().to_owned()),
                                Value::Text(aspect_s.to_owned()),
                            ],
                        )
                        .await?;
                }
            }
            Ok(MutationOutcome::Ack)
        }
        Mutation::CompareAndSetBucketConfig {
            bucket,
            aspect,
            expected,
            doc,
        } => {
            if *aspect == ConfigAspect::ObjectLock {
                return Err(MetaError::InvalidBucketState);
            }
            let aspect_s = config_aspect_str(*aspect);
            let current = query_one(
                driver,
                "SELECT doc FROM bucket_config WHERE bucket_name=?1 AND aspect=?2",
                vec![
                    Value::Text(bucket.as_str().to_owned()),
                    Value::Text(aspect_s.to_owned()),
                ],
            )
            .await?
            .map(|row| row.get_text(0));
            if current != expected.as_ref().map(|d| d.0.clone()) {
                return Ok(MutationOutcome::BucketConfigCompareAndSet { applied: false });
            }
            match doc {
                Some(d) => {
                    driver
                        .execute(
                            "INSERT OR REPLACE INTO bucket_config (bucket_name, aspect, doc) VALUES (?1,?2,?3)",
                            vec![
                                Value::Text(bucket.as_str().to_owned()),
                                Value::Text(aspect_s.to_owned()),
                                Value::Text(d.0.clone()),
                            ],
                        )
                        .await?;
                }
                None => {
                    driver
                        .execute(
                            "DELETE FROM bucket_config WHERE bucket_name=?1 AND aspect=?2",
                            vec![
                                Value::Text(bucket.as_str().to_owned()),
                                Value::Text(aspect_s.to_owned()),
                            ],
                        )
                        .await?;
                }
            }
            Ok(MutationOutcome::BucketConfigCompareAndSet { applied: true })
        }
        Mutation::UpdateObjectLockConfiguration {
            bucket,
            default_retention,
        } => {
            if let Some(default) = default_retention {
                default
                    .validate()
                    .map_err(|_| MetaError::InvalidObjectLockState)?;
            }
            let versioning = query_one(
                driver,
                "SELECT versioning_state FROM buckets WHERE name=?1",
                vec![Value::Text(bucket.as_str().to_owned())],
            )
            .await?
            .map(|row| row.get_text(0));
            if versioning.as_deref() != Some("enabled") {
                return Err(MetaError::InvalidBucketState);
            }
            let exists = query_one(
                driver,
                "SELECT EXISTS(
                     SELECT 1 FROM bucket_config
                     WHERE bucket_name=?1 AND aspect='object_lock'
                 )",
                vec![Value::Text(bucket.as_str().to_owned())],
            )
            .await?
            .is_some_and(|row| row.get_i64(0) != 0);
            if !exists {
                return Err(MetaError::InvalidBucketState);
            }
            let config = ObjectLockConfiguration {
                enabled: true,
                default_retention: *default_retention,
            };
            driver
                .execute(
                    "UPDATE bucket_config SET doc=?2
                     WHERE bucket_name=?1 AND aspect='object_lock'",
                    vec![
                        Value::Text(bucket.as_str().to_owned()),
                        Value::Text(to_json(&config)),
                    ],
                )
                .await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::SetObjectRetention {
            bucket,
            key,
            version_id,
            retention,
            now,
            bypass,
        } => {
            ensure_object_version_exists(driver, bucket, key, version_id).await?;
            require_object_lock_bucket(driver, bucket).await?;
            if retention.is_some()
                && object_version_has_ttl(driver, bucket, key, version_id).await?
            {
                return Err(MetaError::ObjectTtlConflict);
            }
            if retention
                .as_ref()
                .is_some_and(|candidate| candidate.retain_until <= *now)
            {
                return Err(MetaError::InvalidObjectLockState);
            }
            let mut state = read_object_lock_state(driver, bucket, key, version_id).await?;
            enforce_retention_transition(state.retention, *retention, *now, *bypass)?;
            state.retention = *retention;
            write_object_lock_state(driver, bucket, key, version_id, state).await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::SetObjectLegalHold {
            bucket,
            key,
            version_id,
            on,
        } => {
            ensure_object_version_exists(driver, bucket, key, version_id).await?;
            require_object_lock_bucket(driver, bucket).await?;
            if *on && object_version_has_ttl(driver, bucket, key, version_id).await? {
                return Err(MetaError::ObjectTtlConflict);
            }
            let mut state = read_object_lock_state(driver, bucket, key, version_id).await?;
            state.legal_hold = *on;
            write_object_lock_state(driver, bucket, key, version_id, state).await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::SetVersioning { bucket, state } => {
            if *state != VersioningState::Enabled {
                let has_object_lock = query_one(
                    driver,
                    "SELECT EXISTS(
                         SELECT 1 FROM bucket_config
                         WHERE bucket_name=?1 AND aspect='object_lock'
                     )",
                    vec![Value::Text(bucket.as_str().to_owned())],
                )
                .await?
                .is_some_and(|row| row.get_i64(0) != 0);
                if has_object_lock {
                    return Err(MetaError::InvalidBucketState);
                }
            }
            if *state == VersioningState::Unversioned {
                // PR-07: versioning cannot be downgraded back to Unversioned once changed.
                let current = query_one(
                    driver,
                    "SELECT versioning_state FROM buckets WHERE name=?1",
                    vec![Value::Text(bucket.as_str().to_owned())],
                )
                .await?
                .map(|row| row.get_text(0));
                if current.as_deref().is_some_and(|current| {
                    current != model::versioning_str(VersioningState::Unversioned)
                }) {
                    return Err(MetaError::InvalidBucketState);
                }
            }
            driver
                .execute(
                    "UPDATE buckets SET versioning_state=?2 WHERE name=?1",
                    vec![
                        Value::Text(bucket.as_str().to_owned()),
                        Value::Text(model::versioning_str(*state).to_owned()),
                    ],
                )
                .await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::SetOwnership { bucket, mode } => {
            driver
                .execute(
                    "UPDATE buckets SET ownership_mode=?2 WHERE name=?1",
                    vec![
                        Value::Text(bucket.as_str().to_owned()),
                        Value::Text(model::ownership_str(*mode).to_owned()),
                    ],
                )
                .await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::SetBucketQuota {
            bucket,
            quota_bytes,
        } => {
            driver
                .execute(
                    "UPDATE buckets SET quota_bytes=?2 WHERE name=?1",
                    vec![
                        Value::Text(bucket.as_str().to_owned()),
                        (*quota_bytes).map_or(Value::Null, |q| Value::Int(q as i64)),
                    ],
                )
                .await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::SetBucketCompression { bucket, policy } => {
            driver
                .execute(
                    "UPDATE buckets SET compression_policy=?2 WHERE name=?1",
                    vec![
                        Value::Text(bucket.as_str().to_owned()),
                        policy
                            .as_ref()
                            .map_or(Value::Null, |p| Value::Text(to_json(p))),
                    ],
                )
                .await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::SetUserPolicy { user_id, policy } => {
            driver
                .execute(
                    "UPDATE users SET policy=?2 WHERE id=?1",
                    vec![
                        Value::Text(user_id.0.as_str().to_owned()),
                        policy
                            .as_ref()
                            .map_or(Value::Null, |s| Value::Text(s.clone())),
                    ],
                )
                .await?;
            crate::oidc::revoke_user(driver, user_id).await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::SetUserQuota {
            user_id,
            quota_bytes,
        } => {
            driver
                .execute(
                    "UPDATE users SET quota_bytes=?2 WHERE id=?1",
                    vec![
                        Value::Text(user_id.0.as_str().to_owned()),
                        (*quota_bytes).map_or(Value::Null, |q| Value::Int(q as i64)),
                    ],
                )
                .await?;
            // Mirror the SQLite backend's quota projection so both engines enforce and observe
            // exactly the same owner limit.
            match quota_bytes {
                Some(quota) => {
                    driver
                        .execute(
                            "INSERT INTO user_quotas (user_id, quota_bytes) VALUES (?1, ?2)
                             ON CONFLICT(user_id) DO UPDATE SET quota_bytes=excluded.quota_bytes",
                            vec![
                                Value::Text(user_id.0.as_str().to_owned()),
                                Value::Int(*quota as i64),
                            ],
                        )
                        .await?;
                }
                None => {
                    driver
                        .execute(
                            "DELETE FROM user_quotas WHERE user_id=?1",
                            vec![Value::Text(user_id.0.as_str().to_owned())],
                        )
                        .await?;
                }
            }
            Ok(MutationOutcome::Ack)
        }
        Mutation::RetryFailedReplication { bucket, now } => {
            match bucket {
                Some(b) => {
                    driver
                        .execute(
                            "UPDATE replication_outbox SET claim_token=NULL, status='pending', next_attempt_at=?2, attempts=0, lease_until=NULL \
                             WHERE status='failed' AND bucket_name=?1",
                            vec![Value::Text(b.as_str().to_owned()), Value::Int(now.0)],
                        )
                        .await?;
                }
                None => {
                    driver
                        .execute(
                            "UPDATE replication_outbox SET claim_token=NULL, status='pending', next_attempt_at=?1, attempts=0, lease_until=NULL \
                             WHERE status='failed'",
                            vec![Value::Int(now.0)],
                        )
                        .await?;
                }
            }
            Ok(MutationOutcome::Ack)
        }
        Mutation::RequeueReplicationVersions {
            bucket,
            only_encrypted,
            now,
            after_key,
            limit,
        } => {
            // Mirrors `cairn-meta`'s SQL exactly (the 4(+1)-site rule): select one page of KEYS with
            // terminal work, then drive both UPDATEs from that page's closed key range. See the
            // sqlite backend for why `INSERT OR IGNORE` cannot substitute for this, why `replica` is
            // excluded, why the `only_encrypted` EXISTS correlates on (bucket_name, key) and NOT on
            // version_id, why paging by ROW instead of by key silently reverts the mirror, and why
            // `replicated_at` is left alone here.
            let cursor = after_key
                .clone()
                .map_or(Value::Null, |k| Value::Text(k.clone()));
            let page_rows = driver
                .query(
                    "SELECT u.k FROM ( \
                         SELECT DISTINCT o.key AS k FROM replication_outbox o \
                         WHERE o.bucket_name=?1 AND o.status IN ('completed','failed') \
                           AND (?2 IS NULL OR o.key > ?2) \
                         UNION \
                         SELECT DISTINCT v.key AS k FROM object_versions v \
                         WHERE v.bucket_name=?1 AND v.replication_status IN ('completed','failed') \
                           AND (?2 IS NULL OR v.key > ?2) \
                     ) AS u \
                     WHERE ?3 = 0 OR EXISTS ( \
                         SELECT 1 FROM object_versions ov \
                         WHERE ov.bucket_name=?1 AND ov.key=u.k AND ov.sse_descriptor IS NOT NULL) \
                     ORDER BY u.k LIMIT ?4",
                    vec![
                        Value::Text(bucket.as_str().to_owned()),
                        cursor.clone(),
                        Value::Int(i64::from(*only_encrypted)),
                        Value::Int(i64::from(*limit)),
                    ],
                )
                .await?;
            let Some(page_end) = page_rows.last().map(|r| r.get_text(0)) else {
                return Ok(MutationOutcome::RowsRequeued {
                    rows: 0,
                    page_end: None,
                });
            };
            let outbox = driver
                .execute(
                    "UPDATE replication_outbox SET claim_token=NULL, status='pending', next_attempt_at=?2, attempts=0, lease_until=NULL \
                     WHERE bucket_name=?1 AND status IN ('completed','failed') \
                       AND (?3 IS NULL OR key > ?3) AND key <= ?4 \
                       AND (?5 = 0 OR EXISTS ( \
                            SELECT 1 FROM object_versions ov \
                            WHERE ov.bucket_name = replication_outbox.bucket_name \
                              AND ov.key = replication_outbox.key \
                              AND ov.sse_descriptor IS NOT NULL))",
                    vec![
                        Value::Text(bucket.as_str().to_owned()),
                        Value::Int(now.0),
                        cursor.clone(),
                        Value::Text(page_end.clone()),
                        Value::Int(i64::from(*only_encrypted)),
                    ],
                )
                .await?;
            // The ledger half is NARROWER than the outbox half: only `is_latest = 1` rows (which the
            // resync backfill's `list_current` enumeration will re-enqueue) or rows that still have
            // an outbox entry for this exact (bucket, key, version_id) may be flipped to `pending`.
            // See the sqlite backend for why — a non-current version whose outbox row was pruned has
            // nothing that could ever ship it, so `pending` there is the ledger claiming queued work
            // no queue holds, and the audit's `repair_pending` gauge could never fall to zero.
            let ledger = driver
                .execute(
                    "UPDATE object_versions SET replication_status=?2 \
                     WHERE bucket_name=?1 AND replication_status IN ('completed','failed') \
                       AND (?3 IS NULL OR key > ?3) AND key <= ?4 \
                       AND (is_latest = 1 OR EXISTS ( \
                            SELECT 1 FROM replication_outbox ob \
                            WHERE ob.bucket_name = object_versions.bucket_name \
                              AND ob.key = object_versions.key \
                              AND ob.version_id = object_versions.version_id)) \
                       AND (?5 = 0 OR EXISTS ( \
                            SELECT 1 FROM object_versions ov \
                            WHERE ov.bucket_name = object_versions.bucket_name \
                              AND ov.key = object_versions.key \
                              AND ov.sse_descriptor IS NOT NULL))",
                    vec![
                        Value::Text(bucket.as_str().to_owned()),
                        Value::Text(
                            repl_status_str(cairn_types::meta::ReplicationStatus::Pending)
                                .to_owned(),
                        ),
                        cursor,
                        Value::Text(page_end.clone()),
                        Value::Int(i64::from(*only_encrypted)),
                    ],
                )
                .await?;
            Ok(MutationOutcome::RowsRequeued {
                rows: outbox + ledger,
                page_end: Some(page_end),
            })
        }
        Mutation::SetAccountPublicAccessBlock(bpa) => {
            driver
                .execute(
                    "INSERT OR REPLACE INTO account_config (k, v) VALUES ('public_access_block', ?1)",
                    vec![Value::Text(to_json(&bpa))],
                )
                .await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::GuardObjectVersion {
            bucket,
            key,
            version_id,
            expected_row_id,
            expected_updated_at,
            operation,
        } => {
            let stored = query_one(
                driver,
                "SELECT id, updated_at FROM object_versions
                 WHERE bucket_name=?1 AND key=?2 AND version_id=?3",
                vec![
                    Value::Text(bucket.as_str().to_owned()),
                    Value::Text(key.as_str().to_owned()),
                    Value::Text(version_id.as_str().to_owned()),
                ],
            )
            .await?;
            let matches = stored.is_some_and(|row| {
                row.get_opt_text(0).as_deref() == Some(expected_row_id.as_str())
                    && row.get_opt_i64(1) == Some(expected_updated_at.0)
            });
            if !matches {
                return Err(MetaError::ObjectVersionNotFound);
            }
            match operation.as_ref() {
                operation @ (Mutation::PutObjectTags { .. }
                | Mutation::DeleteObjectTags { .. }
                | Mutation::SetObjectAcl { .. }
                | Mutation::SetObjectRetention { .. }
                | Mutation::SetObjectLegalHold { .. }) => {
                    Box::pin(apply_inner(driver, operation)).await
                }
                _ => Err(MetaError::Engine(
                    "guarded object version mutation is not metadata-only".into(),
                )),
            }
        }
        Mutation::PutObjectTags {
            bucket,
            key,
            version_id,
            tags,
        } => {
            driver
                .execute(
                    "DELETE FROM object_tags WHERE bucket_name=?1 AND key=?2 AND version_id=?3",
                    vec![
                        Value::Text(bucket.as_str().to_owned()),
                        Value::Text(key.as_str().to_owned()),
                        Value::Text(version_id.as_str().to_owned()),
                    ],
                )
                .await?;
            for (k, v) in tags {
                driver
                    .execute(
                        "INSERT INTO object_tags (bucket_name, key, version_id, tag_key, tag_value) VALUES (?1,?2,?3,?4,?5)",
                        vec![
                            Value::Text(bucket.as_str().to_owned()),
                            Value::Text(key.as_str().to_owned()),
                            Value::Text(version_id.as_str().to_owned()),
                            Value::Text(k.clone()),
                            Value::Text(v.clone()),
                        ],
                    )
                    .await?;
            }
            Ok(MutationOutcome::Ack)
        }
        Mutation::DeleteObjectTags {
            bucket,
            key,
            version_id,
        } => {
            driver
                .execute(
                    "DELETE FROM object_tags WHERE bucket_name=?1 AND key=?2 AND version_id=?3",
                    vec![
                        Value::Text(bucket.as_str().to_owned()),
                        Value::Text(key.as_str().to_owned()),
                        Value::Text(version_id.as_str().to_owned()),
                    ],
                )
                .await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::SetObjectAcl {
            bucket,
            key,
            version_id,
            acl,
        } => {
            // Replace the version row's `acl` JSON column; `None` stores SQL NULL (clears it).
            driver
                .execute(
                    "UPDATE object_versions SET acl=?4 WHERE bucket_name=?1 AND key=?2 AND version_id=?3",
                    vec![
                        Value::Text(bucket.as_str().to_owned()),
                        Value::Text(key.as_str().to_owned()),
                        Value::Text(version_id.as_str().to_owned()),
                        opt_text(acl.as_ref().map(to_json)),
                    ],
                )
                .await?;
            if !version_id.is_null() {
                crate::archive::sync_projection(driver, bucket, key, version_id).await?;
            }
            Ok(MutationOutcome::Ack)
        }
        Mutation::CreateUser(rec) => {
            insert_user(driver, rec).await?;
            Ok(MutationOutcome::UserCreated(rec.user.id.clone()))
        }
        Mutation::UpdateUser(rec) => {
            // Column-scoped UPDATE (not INSERT OR REPLACE) so the unlisted `policy`/`quota_bytes`
            // columns are preserved across a role/credential change (audit #10). The positional
            // params from `user_record_values` are unchanged: ?1=id (the WHERE key), ?2..?11 the
            // identity columns in the same order.
            driver
                .execute(
                    "UPDATE users SET
                       display_name=?2, access_key_id=?3, secret_hash=?4, sigv4_access_key_id=?5,
                       sigv4_secret_ciphertext=?6, sigv4_secret_nonce=?7, role=?8, is_active=?9,
                       created_at=?10, updated_at=?11
                     WHERE id=?1",
                    model::user_record_values(rec),
                )
                .await?;
            crate::oidc::revoke_user(driver, &rec.user.id).await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::DeactivateUser(id) => {
            driver
                .execute(
                    "UPDATE users SET is_active=0 WHERE id=?1",
                    vec![Value::Text(id.0.clone())],
                )
                .await?;
            crate::oidc::revoke_user(driver, id).await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::PatchUser {
            user_id,
            role,
            is_active,
            updated_at,
            expected_updated_at,
        } => {
            let rows = match (role, is_active) {
                (Some(role), Some(active)) => {
                    driver
                        .execute(
                            "UPDATE users SET role=?1, is_active=?2, updated_at=?3
                             WHERE id=?4 AND updated_at=?5",
                            vec![
                                Value::Text(model::role_str(*role).to_owned()),
                                Value::Int(i64::from(*active)),
                                Value::Int(updated_at.0),
                                Value::Text(user_id.0.clone()),
                                Value::Int(expected_updated_at.0),
                            ],
                        )
                        .await?
                }
                (Some(role), None) => {
                    driver
                        .execute(
                            "UPDATE users SET role=?1, updated_at=?2
                             WHERE id=?3 AND updated_at=?4",
                            vec![
                                Value::Text(model::role_str(*role).to_owned()),
                                Value::Int(updated_at.0),
                                Value::Text(user_id.0.clone()),
                                Value::Int(expected_updated_at.0),
                            ],
                        )
                        .await?
                }
                (None, Some(active)) => {
                    driver
                        .execute(
                            "UPDATE users SET is_active=?1, updated_at=?2
                             WHERE id=?3 AND updated_at=?4",
                            vec![
                                Value::Int(i64::from(*active)),
                                Value::Int(updated_at.0),
                                Value::Text(user_id.0.clone()),
                                Value::Int(expected_updated_at.0),
                            ],
                        )
                        .await?
                }
                (None, None) => return Err(MetaError::PreconditionFailed),
            };
            if rows != 1 {
                return Err(MetaError::PreconditionFailed);
            }
            crate::oidc::revoke_user(driver, user_id).await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::RotateUserCredentials {
            user_id,
            secret_hash,
            updated_at,
            expected_updated_at,
            expected_secret_hash,
        } => {
            let rows = driver
                .execute(
                    "UPDATE users SET secret_hash=?1, updated_at=?2
                     WHERE id=?3 AND updated_at=?4 AND secret_hash=?5",
                    vec![
                        Value::Text(secret_hash.clone()),
                        Value::Int(updated_at.0),
                        Value::Text(user_id.0.clone()),
                        Value::Int(expected_updated_at.0),
                        Value::Text(expected_secret_hash.clone()),
                    ],
                )
                .await?;
            if rows != 1 {
                return Err(MetaError::PreconditionFailed);
            }
            crate::oidc::revoke_user(driver, user_id).await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::DeleteUser(id) => {
            // Remove everything that lets the user act, in one commit: session credentials, then the
            // user row (which carries the identity policy column). Mirrors cairn-meta. user_stats is
            // deliberately left intact so it stays equal to the sum of the user's still-owned object
            // sizes (an enforced invariant); deleting it would make a later object deletion re-create
            // the row with a negative balance. Bucket ownership is checked by the caller.
            driver
                .execute(
                    "DELETE FROM session_credentials WHERE parent_user_id=?1",
                    vec![Value::Text(id.0.clone())],
                )
                .await?;
            crate::oidc::revoke_user(driver, id).await?;
            driver
                .execute(
                    "DELETE FROM oidc_identities WHERE user_id=?1",
                    vec![Value::Text(id.0.clone())],
                )
                .await?;
            driver
                .execute(
                    "DELETE FROM users WHERE id=?1",
                    vec![Value::Text(id.0.clone())],
                )
                .await?;
            driver
                .execute(
                    "DELETE FROM user_quotas WHERE user_id=?1",
                    vec![Value::Text(id.0.clone())],
                )
                .await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::SetOidcConfig(record) => crate::oidc::set_config(driver, record).await,
        Mutation::FinishOidcLogin(login) => crate::oidc::finish_login(driver, login).await,
        Mutation::RewrapOidcSecret {
            expected,
            replacement,
        } => {
            let count = driver
                .execute(
                    "UPDATE oidc_config SET client_secret_sealed=?1
                     WHERE id=1 AND client_secret_sealed=?2",
                    vec![
                        Value::Blob(replacement.clone()),
                        Value::Blob(expected.clone()),
                    ],
                )
                .await?;
            if count != 1 {
                return Err(MetaError::PreconditionFailed);
            }
            Ok(MutationOutcome::Ack)
        }
        Mutation::DeleteOidcSession(hash) => {
            driver
                .execute(
                    "DELETE FROM oidc_sessions WHERE token_hash=?1",
                    vec![Value::Text(hash.clone())],
                )
                .await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::RevokeOidcSessions => {
            driver.execute("DELETE FROM oidc_sessions", vec![]).await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::CreateSessionCredential(rec) => {
            driver
                .execute(
                    "INSERT INTO session_credentials
                     (access_key_id, parent_user_id, secret_ciphertext, secret_nonce,
                      session_token_hash, inline_policy, expires_at, created_at)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
                    vec![
                        Value::Text(rec.access_key_id.clone()),
                        Value::Text(rec.parent_user_id.0.clone()),
                        Value::Blob(rec.secret_ciphertext.clone()),
                        rec.secret_nonce.clone().map_or(Value::Null, Value::Blob),
                        Value::Text(rec.session_token_hash.clone()),
                        opt_text(rec.inline_policy.clone()),
                        Value::Int(rec.expires_at.0),
                        Value::Int(rec.created_at.0),
                    ],
                )
                .await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::DeleteExpiredSessionCredentials { before } => {
            driver
                .execute(
                    "DELETE FROM session_credentials WHERE expires_at < ?1",
                    vec![Value::Int(before.0)],
                )
                .await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::DeleteSessionCredential { access_key_id } => {
            driver
                .execute(
                    "DELETE FROM session_credentials WHERE access_key_id = ?1",
                    vec![Value::Text(access_key_id.clone())],
                )
                .await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::CreateImportJob(rec) => {
            driver
                .execute(
                    "INSERT INTO import_jobs
                     (id, source_endpoint, source_region, access_key_id, secret_ciphertext, secret_nonce,
                      ca_cert_pem, insecure_skip_verify, workers, state, buckets_json, objects_done,
                      objects_total, bytes_done, bytes_total, last_error, lease_until, created_at, updated_at)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19)",
                    vec![
                        Value::Text(rec.id.clone()),
                        Value::Text(rec.source_endpoint.clone()),
                        Value::Text(rec.source_region.clone()),
                        Value::Text(rec.access_key_id.clone()),
                        Value::Blob(rec.secret_ciphertext.clone()),
                        rec.secret_nonce.clone().map_or(Value::Null, Value::Blob),
                        opt_text(rec.ca_cert_pem.clone()),
                        Value::Int(i64::from(rec.insecure_skip_verify)),
                        Value::Int(i64::from(rec.workers)),
                        Value::Text(model::import_state_str(rec.state).to_owned()),
                        Value::Text(model::to_json(&rec.buckets)),
                        Value::Int(rec.objects_done as i64),
                        Value::Int(rec.objects_total as i64),
                        Value::Int(rec.bytes_done as i64),
                        Value::Int(rec.bytes_total as i64),
                        opt_text(rec.last_error.clone()),
                        rec.lease_until.map_or(Value::Null, |t| Value::Int(t.0)),
                        Value::Int(rec.created_at.0),
                        Value::Int(rec.updated_at.0),
                    ],
                )
                .await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::UpdateImportJobProgress {
            id,
            run_token,
            buckets,
            objects_done,
            objects_total,
            bytes_done,
            bytes_total,
            last_error,
            lease_until,
            updated_at,
        } => {
            let rows = driver
                .execute(
                    "UPDATE import_jobs SET
                       buckets_json=?2, objects_done=?3, objects_total=?4, bytes_done=?5, bytes_total=?6,
                       last_error=?7, lease_until=?8, updated_at=?9
                     WHERE id=?1 AND state='running' AND run_token=?10",
                    vec![
                        Value::Text(id.clone()),
                        Value::Text(model::to_json(&buckets)),
                        Value::Int(*objects_done as i64),
                        Value::Int(*objects_total as i64),
                        Value::Int(*bytes_done as i64),
                        Value::Int(*bytes_total as i64),
                        opt_text(last_error.clone()),
                        lease_until.map_or(Value::Null, |t| Value::Int(t.0)),
                        Value::Int(updated_at.0),
                        Value::Text(run_token.clone()),
                    ],
                )
                .await?;
            if rows != 1 {
                return Err(MetaError::PreconditionFailed);
            }
            Ok(MutationOutcome::Ack)
        }
        Mutation::SetImportJobState {
            id,
            state,
            last_error,
            lease_until,
            updated_at,
            allowed_from,
            expected_run_token,
            new_run_token,
        } => {
            if allowed_from.is_empty() {
                return Err(MetaError::PreconditionFailed);
            }
            let mut sql = String::from(
                "UPDATE import_jobs SET state=?1, last_error=?2, lease_until=?3, updated_at=?4, \
                 run_token=?5 WHERE id=?6 AND state IN (",
            );
            let mut values = vec![
                Value::Text(model::import_state_str(*state).to_owned()),
                opt_text(last_error.clone()),
                lease_until.map_or(Value::Null, |t| Value::Int(t.0)),
                Value::Int(updated_at.0),
                new_run_token
                    .as_ref()
                    .map_or(Value::Null, |s| Value::Text(s.clone())),
                Value::Text(id.clone()),
            ];
            let mut next = values.len() + 1;
            for (i, from) in allowed_from.iter().enumerate() {
                if i > 0 {
                    sql.push(',');
                }
                sql.push_str(&format!("?{next}"));
                values.push(Value::Text(model::import_state_str(*from).to_owned()));
                next += 1;
            }
            sql.push(')');
            if let Some(expected) = expected_run_token {
                sql.push_str(&format!(" AND run_token=?{next}"));
                values.push(Value::Text(expected.clone()));
            }
            let rows = driver.execute(&sql, values).await?;
            if rows != 1 {
                return Err(MetaError::PreconditionFailed);
            }
            Ok(MutationOutcome::Ack)
        }
        Mutation::PruneImportJobs { before_ms, limit } => {
            let limit = i64::from((*limit).clamp(1, MAX_IMPORT_JOB_PRUNE_BATCH));
            let rows = driver
                .execute(
                    "DELETE FROM import_jobs
                     WHERE id IN (
                         SELECT id FROM import_jobs
                         WHERE state IN ('completed','failed','cancelled') AND updated_at < ?1
                         LIMIT ?2
                     )",
                    vec![Value::Int(*before_ms), Value::Int(limit)],
                )
                .await?;
            Ok(MutationOutcome::ImportJobsPruned(rows))
        }
        Mutation::RenewReplicationClaim {
            id,
            claim_token,
            now,
            lease_secs,
        } => {
            let until = lease_secs
                .checked_mul(1000)
                .and_then(|delta| now.0.checked_add(delta))
                .filter(|_| *lease_secs > 0)
                .ok_or_else(|| {
                    MetaError::Engine("invalid replication renewal duration".to_owned())
                })?;
            if !owns_replication_claim(driver, id, claim_token, *now).await? {
                return Ok(MutationOutcome::ReplicationClaimUpdated { applied: false });
            }
            driver
                .execute(
                    "UPDATE replication_outbox SET lease_until=?2 WHERE id=?1",
                    vec![Value::Text(id.clone()), Value::Int(until)],
                )
                .await?;
            Ok(MutationOutcome::ReplicationClaimUpdated { applied: true })
        }
        Mutation::ClaimReplicationBatch {
            limit,
            now,
            lease_secs,
        } => claim_replication_batch(driver, *limit, *now, *lease_secs).await,
        Mutation::MarkReplicationDone {
            id,
            now,
            claim_token,
        } => {
            if !owns_replication_claim(driver, id, claim_token, *now).await? {
                return Ok(MutationOutcome::ReplicationClaimUpdated { applied: false });
            }

            if let Some(row) = query_one(
                driver,
                "SELECT bucket_name, key, version_id FROM replication_outbox WHERE id=?1",
                vec![Value::Text(id.clone())],
            )
            .await?
            {
                let (bucket, key, version) = (row.get_text(0), row.get_text(1), row.get_text(2));
                // `replicated_at` moves in the SAME statement as the status (schema v23) — see the
                // sqlite backend for why the status alone cannot tell a pre-fix ship from a
                // successful repair, and why this is not `updated_at`.
                driver
                    .execute(
                        "UPDATE object_versions SET replication_status=?4, replicated_at=?5 WHERE bucket_name=?1 AND key=?2 AND version_id=?3 AND replication_status IS NOT 'replica'",
                        vec![
                            Value::Text(bucket),
                            Value::Text(key),
                            Value::Text(version),
                            Value::Text(
                                repl_status_str(cairn_types::meta::ReplicationStatus::Completed)
                                    .to_owned(),
                            ),
                            Value::Int(now.0),
                        ],
                    )
                    .await?;
            }
            driver
                .execute(
                    "UPDATE replication_outbox SET claim_token=NULL, lease_until=NULL, status='completed' WHERE id=?1",
                    vec![Value::Text(id.clone())],
                )
                .await?;
            Ok(MutationOutcome::ReplicationClaimUpdated { applied: true })
        }
        Mutation::MarkReplicationFailed {
            claim_token,
            now,
            id,
            error,
            next_attempt_at,
        } => {
            if !owns_replication_claim(driver, id, claim_token, *now).await? {
                return Ok(MutationOutcome::ReplicationClaimUpdated { applied: false });
            }

            match next_attempt_at {
                Some(t) => {
                    driver
                        .execute(
                            "UPDATE replication_outbox SET claim_token=NULL, lease_until=NULL, attempts=attempts+1, last_error=?2, next_attempt_at=?3, status='pending' WHERE id=?1",
                            vec![Value::Text(id.clone()), Value::Text(error.clone()), Value::Int(t.0)],
                        )
                        .await?;
                }
                None => {
                    driver
                        .execute(
                            "UPDATE replication_outbox SET claim_token=NULL, lease_until=NULL, attempts=attempts+1, last_error=?2, status='failed' WHERE id=?1",
                            vec![Value::Text(id.clone()), Value::Text(error.clone())],
                        )
                        .await?;
                    // Terminal: stamp the version failed via a SURGICAL update keyed to the outbox
                    // row's (bucket,key,version) — never a whole-row re-upsert (mirrors cairn-meta;
                    // audit 2026-07).
                    if let Some(r) = query_one(
                        driver,
                        "SELECT bucket_name, key, version_id FROM replication_outbox WHERE id=?1",
                        vec![Value::Text(id.clone())],
                    )
                    .await?
                    {
                        driver
                            .execute(
                                "UPDATE object_versions SET replication_status=?4 WHERE bucket_name=?1 AND key=?2 AND version_id=?3 AND replication_status IS NOT 'replica'",
                                vec![
                                    Value::Text(r.get_text(0)),
                                    Value::Text(r.get_text(1)),
                                    Value::Text(r.get_text(2)),
                                    Value::Text(repl_status_str(cairn_types::meta::ReplicationStatus::Failed).to_owned()),
                                ],
                            )
                            .await?;
                    }
                }
            }
            Ok(MutationOutcome::ReplicationClaimUpdated { applied: true })
        }
        Mutation::EnqueueReplication(e) => {
            if e.operation == cairn_types::ReplicationOp::ObjectCreate
                && query_one(
                    driver,
                    "SELECT 1 FROM object_versions
                     WHERE bucket_name=?1 AND key=?2 AND version_id=?3
                       AND (cold_locator IS NOT NULL OR storage_class='cold_tier')",
                    vec![
                        Value::Text(e.bucket.as_str().to_owned()),
                        Value::Text(e.key.as_str().to_owned()),
                        Value::Text(e.version_id.as_str().to_owned()),
                    ],
                )
                .await?
                .is_some()
            {
                return Err(MetaError::InvalidBucketState);
            }
            // Idempotent (INSERT OR IGNORE on the deterministic backfill id); see the sync store.
            driver
                .execute(
                    "INSERT OR IGNORE INTO replication_outbox
                     (id, bucket_name, key, version_id, operation, rule_id, target_arn, attempts, next_attempt_at, status, last_error, priority, lease_until, enqueued_at, claim_token)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15)",
                    vec![
                        Value::Text(e.id.clone()),
                        Value::Text(e.bucket.as_str().to_owned()),
                        Value::Text(e.key.as_str().to_owned()),
                        Value::Text(e.version_id.as_str().to_owned()),
                        Value::Text(repl_op_str(e.operation).to_owned()),
                        Value::Text(e.rule_id.clone()),
                        opt_text(e.target_arn.clone()),
                        Value::Int(e.attempts as i64),
                        Value::Int(e.next_attempt_at.0),
                        Value::Text(repl_status_str(e.status).to_owned()),
                        opt_text(e.last_error.clone()),
                        Value::Int(e.priority),
                        e.lease_until.map_or(Value::Null, |t| Value::Int(t.0)),
                        Value::Int(e.enqueued_at.0),
                opt_text(e.claim_token.as_ref().map(|token| token.as_str().to_owned())),
                    ],
                )
                .await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::DeferReplication {
            claim_token,
            now,
            id,
            next_attempt_at,
            last_error,
        } => {
            if !owns_replication_claim(driver, id, claim_token, *now).await? {
                return Ok(MutationOutcome::ReplicationClaimUpdated { applied: false });
            }

            // Mirrors cairn-meta: release the claim and re-schedule without touching `attempts`
            // (a deferral/unavailability is not a failure). COALESCE keeps the prior error when no
            // new one is supplied.
            driver
                .execute(
                    "UPDATE replication_outbox \
                     SET status='pending', claim_token=NULL, lease_until=NULL, next_attempt_at=?2, \
                         last_error=COALESCE(?3, last_error) \
                     WHERE id=?1",
                    vec![
                        Value::Text(id.clone()),
                        Value::Int(next_attempt_at.0),
                        opt_text(last_error.clone()),
                    ],
                )
                .await?;
            Ok(MutationOutcome::ReplicationClaimUpdated { applied: true })
        }
        Mutation::RecoverClaimedReplication => {
            // Mirrors cairn-meta: release orphaned `claimed` rows to `pending` at startup.
            driver
                .execute(
                    "UPDATE replication_outbox SET claim_token=NULL, status='pending', lease_until=NULL WHERE status='claimed'",
                    vec![],
                )
                .await?;
            // Startup has no surviving cleanup workers either; invalidate their exact tokens.
            driver.execute("UPDATE replication_uploads SET cleanup_token=NULL, lease_until=NULL WHERE cleanup_token IS NOT NULL", vec![]).await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::PruneReplicationOutbox { before_ms } => {
            // Mirrors cairn-meta: reclaim terminal (completed/failed) rows older than the horizon;
            // pending/claimed are never pruned.
            driver
                .execute(
                    "DELETE FROM replication_outbox \
                     WHERE status IN ('completed','failed') AND enqueued_at < ?1",
                    vec![Value::Int(*before_ms)],
                )
                .await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::PruneEventsOutbox { before_ms } => {
            // Mirrors cairn-meta: reclaim terminal ('failed') webhook rows older than the horizon;
            // events_outbox has no enqueued_at, so age off next_attempt_at.
            driver
                .execute(
                    "DELETE FROM events_outbox WHERE status='failed' AND next_attempt_at < ?1",
                    vec![Value::Int(*before_ms)],
                )
                .await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::EnqueueWebhooks(entries) => {
            for e in entries {
                enqueue_webhook(driver, e).await?;
            }
            Ok(MutationOutcome::Ack)
        }
        Mutation::ClaimWebhookBatch {
            limit,
            now,
            lease_secs,
        } => claim_webhook_batch(driver, *limit, *now, *lease_secs).await,
        Mutation::MarkWebhookDone(id) => {
            // Delete the delivered/dropped entry outright (see cairn-meta) so the success path keeps
            // the outbox bounded.
            driver
                .execute(
                    "DELETE FROM events_outbox WHERE id=?1",
                    vec![Value::Text(id.clone())],
                )
                .await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::MarkWebhookFailed {
            id,
            error,
            next_attempt_at,
        } => {
            match next_attempt_at {
                Some(t) => {
                    driver
                        .execute(
                            "UPDATE events_outbox SET attempts=attempts+1, last_error=?2, next_attempt_at=?3, status='pending' WHERE id=?1",
                            vec![Value::Text(id.clone()), Value::Text(error.clone()), Value::Int(t.0)],
                        )
                        .await?;
                }
                None => {
                    driver
                        .execute(
                            "UPDATE events_outbox SET attempts=attempts+1, last_error=?2, status='failed' WHERE id=?1",
                            vec![Value::Text(id.clone()), Value::Text(error.clone())],
                        )
                        .await?;
                }
            }
            Ok(MutationOutcome::Ack)
        }
        Mutation::RecordActivity(e) => {
            insert_activity(driver, e).await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::CreateShare(s) => {
            driver
                .execute(
                    "INSERT INTO object_shares
                     (id, token_hash, bucket_name, key, version_id, expires_at, disposition, filename, created_by, created_at, revoked_at)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
                    vec![
                        Value::Text(s.id.clone()),
                        Value::Blob(s.token_hash.as_bytes().to_vec()),
                        Value::Text(s.bucket.as_str().to_owned()),
                        Value::Text(s.key.as_str().to_owned()),
                        opt_text(s.version_id.as_ref().map(|v| v.as_str().to_owned())),
                        s.expires_at.map_or(Value::Null, |t| Value::Int(t.0)),
                        Value::Text(model::disposition_str(s.disposition).to_owned()),
                        opt_text(s.filename.clone()),
                        Value::Text(s.created_by.0.clone()),
                        Value::Int(s.created_at.0),
                        s.revoked_at.map_or(Value::Null, |t| Value::Int(t.0)),
                    ],
                )
                .await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::RevokeShare { id, now } => {
            driver
                .execute(
                    "UPDATE object_shares SET revoked_at=?2 WHERE id=?1 AND revoked_at IS NULL",
                    vec![Value::Text(id.clone()), Value::Int(now.0)],
                )
                .await?;
            Ok(MutationOutcome::Ack)
        }
        Mutation::RecordRequestMetrics { rows, prune_before } => {
            // Accumulate each window/op/bucket/status bucket; the composite PK upsert sums counts,
            // bytes, and latency histogram so repeated flushes never double-insert (ARCH 26.5).
            for r in rows {
                driver
                    .execute(
                        "INSERT INTO request_metrics
                         (ts_bucket, operation, bucket_name, status_class, count,
                          bytes_in, bytes_out, lat_sum_ms,
                          lat_le_5, lat_le_20, lat_le_50, lat_le_200, lat_le_1000, lat_gt_1000)
                         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14)
                         ON CONFLICT(ts_bucket, operation, bucket_name, status_class)
                         DO UPDATE SET
                            count       = count       + excluded.count,
                            bytes_in    = bytes_in    + excluded.bytes_in,
                            bytes_out   = bytes_out   + excluded.bytes_out,
                            lat_sum_ms  = lat_sum_ms  + excluded.lat_sum_ms,
                            lat_le_5    = lat_le_5    + excluded.lat_le_5,
                            lat_le_20   = lat_le_20   + excluded.lat_le_20,
                            lat_le_50   = lat_le_50   + excluded.lat_le_50,
                            lat_le_200  = lat_le_200  + excluded.lat_le_200,
                            lat_le_1000 = lat_le_1000 + excluded.lat_le_1000,
                            lat_gt_1000 = lat_gt_1000 + excluded.lat_gt_1000",
                        vec![
                            Value::Int(r.ts_bucket),
                            Value::Text(r.operation.clone()),
                            Value::Text(r.bucket.clone()),
                            Value::Text(r.status_class.clone()),
                            Value::Int(r.count as i64),
                            Value::Int(r.bytes_in as i64),
                            Value::Int(r.bytes_out as i64),
                            Value::Int(r.lat_sum_ms as i64),
                            Value::Int(r.lat_hist[0] as i64),
                            Value::Int(r.lat_hist[1] as i64),
                            Value::Int(r.lat_hist[2] as i64),
                            Value::Int(r.lat_hist[3] as i64),
                            Value::Int(r.lat_hist[4] as i64),
                            Value::Int(r.lat_hist[5] as i64),
                        ],
                    )
                    .await?;
            }
            if let Some(before) = prune_before {
                driver
                    .execute(
                        "DELETE FROM request_metrics WHERE ts_bucket < ?1",
                        vec![Value::Int(*before)],
                    )
                    .await?;
            }
            Ok(MutationOutcome::Ack)
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredObjectLockConfiguration {
    enabled: bool,
    default_retention: Option<StoredDefaultRetention>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredDefaultRetention {
    mode: ObjectLockMode,
    period: RetentionPeriod,
}

async fn bucket_object_lock_configuration(
    driver: &dyn AsyncSqlDriver,
    bucket: &BucketName,
) -> R<Option<ObjectLockConfiguration>> {
    let doc = query_one(
        driver,
        "SELECT doc FROM bucket_config
         WHERE bucket_name=?1 AND aspect='object_lock'",
        vec![Value::Text(bucket.as_str().to_owned())],
    )
    .await?
    .map(|row| row.get_text(0));
    let Some(doc) = doc else {
        return Ok(None);
    };
    let versioning = query_one(
        driver,
        "SELECT versioning_state FROM buckets WHERE name=?1",
        vec![Value::Text(bucket.as_str().to_owned())],
    )
    .await?
    .map(|row| row.get_text(0));
    if versioning.as_deref() != Some("enabled") {
        return Err(MetaError::InvalidBucketState);
    }
    let stored: StoredObjectLockConfiguration =
        serde_json::from_str(&doc).map_err(|_| MetaError::InvalidObjectLockState)?;
    if !stored.enabled {
        return Err(MetaError::InvalidObjectLockState);
    }
    let default_retention = stored.default_retention.map(|default| DefaultRetention {
        mode: default.mode,
        period: default.period,
    });
    if let Some(default) = default_retention {
        default
            .validate()
            .map_err(|_| MetaError::InvalidObjectLockState)?;
    }
    Ok(Some(ObjectLockConfiguration {
        enabled: true,
        default_retention,
    }))
}

async fn require_object_lock_bucket(
    driver: &dyn AsyncSqlDriver,
    bucket: &BucketName,
) -> R<ObjectLockConfiguration> {
    bucket_object_lock_configuration(driver, bucket)
        .await?
        .ok_or(MetaError::InvalidBucketState)
}

async fn resolve_initial_object_lock(
    driver: &dyn AsyncSqlDriver,
    bucket: &BucketName,
    intent: ExplicitObjectLockIntent,
    now: Timestamp,
) -> R<ObjectLockState> {
    let config = bucket_object_lock_configuration(driver, bucket).await?;
    let Some(config) = config else {
        if intent.retention.is_some() || intent.legal_hold.is_some() {
            return Err(MetaError::InvalidBucketState);
        }
        return Ok(ObjectLockState::default());
    };
    if intent
        .retention
        .is_some_and(|retention| retention.retain_until <= now)
    {
        return Err(MetaError::InvalidObjectLockState);
    }
    let retention = match (intent.retention, config.default_retention) {
        (Some(retention), _) => Some(retention),
        (None, Some(default)) => Some(ObjectRetention {
            mode: default.mode,
            retain_until: default
                .retain_until(now)
                .map_err(|_| MetaError::InvalidObjectLockState)?,
        }),
        (None, None) => None,
    };
    Ok(ObjectLockState {
        retention,
        legal_hold: intent.legal_hold.unwrap_or(false),
    })
}

async fn validate_multipart_lock_intent(
    driver: &dyn AsyncSqlDriver,
    bucket: &BucketName,
    intent: ExplicitObjectLockIntent,
    now: Timestamp,
) -> R<()> {
    let config = bucket_object_lock_configuration(driver, bucket).await?;
    let Some(_) = config else {
        return if intent.retention.is_none() && intent.legal_hold.is_none() {
            Ok(())
        } else {
            Err(MetaError::InvalidBucketState)
        };
    };
    if intent
        .retention
        .is_some_and(|retention| retention.retain_until <= now)
    {
        return Err(MetaError::InvalidObjectLockState);
    }
    Ok(())
}

async fn read_object_lock_state(
    driver: &dyn AsyncSqlDriver,
    bucket: &BucketName,
    key: &ObjectKey,
    version_id: &VersionId,
) -> R<ObjectLockState> {
    let row = query_one(
        driver,
        "SELECT lock_mode, retain_until, legal_hold FROM object_locks
         WHERE bucket_name=?1 AND key=?2 AND version_id=?3",
        vec![
            Value::Text(bucket.as_str().to_owned()),
            Value::Text(key.as_str().to_owned()),
            Value::Text(version_id.as_str().to_owned()),
        ],
    )
    .await?;
    row.map_or_else(
        || Ok(ObjectLockState::default()),
        |row| {
            model::object_lock_state_from_columns(
                row.get_opt_text(0),
                row.get_opt_i64(1),
                row.get_i64(2),
            )
        },
    )
}

async fn write_object_lock_state(
    driver: &dyn AsyncSqlDriver,
    bucket: &BucketName,
    key: &ObjectKey,
    version_id: &VersionId,
    state: ObjectLockState,
) -> R<()> {
    if state == ObjectLockState::default() {
        driver
            .execute(
                "DELETE FROM object_locks
                 WHERE bucket_name=?1 AND key=?2 AND version_id=?3",
                vec![
                    Value::Text(bucket.as_str().to_owned()),
                    Value::Text(key.as_str().to_owned()),
                    Value::Text(version_id.as_str().to_owned()),
                ],
            )
            .await?;
        return Ok(());
    }
    let mode = state
        .retention
        .map(|retention| model::lock_mode_str(retention.mode).to_owned());
    let until = state.retention.map(|retention| retention.retain_until.0);
    driver
        .execute(
            "INSERT INTO object_locks
             (bucket_name, key, version_id, lock_mode, retain_until, legal_hold)
             VALUES (?1,?2,?3,?4,?5,?6)
             ON CONFLICT(bucket_name,key,version_id) DO UPDATE SET
                 lock_mode=excluded.lock_mode,
                 retain_until=excluded.retain_until,
                 legal_hold=excluded.legal_hold",
            vec![
                Value::Text(bucket.as_str().to_owned()),
                Value::Text(key.as_str().to_owned()),
                Value::Text(version_id.as_str().to_owned()),
                opt_text(mode),
                until.map_or(Value::Null, Value::Int),
                Value::Int(state.legal_hold as i64),
            ],
        )
        .await?;
    Ok(())
}

async fn ensure_object_version_exists(
    driver: &dyn AsyncSqlDriver,
    bucket: &BucketName,
    key: &ObjectKey,
    version_id: &VersionId,
) -> R<()> {
    let exists = query_one(
        driver,
        "SELECT EXISTS(
             SELECT 1 FROM object_versions
             WHERE bucket_name=?1 AND key=?2 AND version_id=?3
         )",
        vec![
            Value::Text(bucket.as_str().to_owned()),
            Value::Text(key.as_str().to_owned()),
            Value::Text(version_id.as_str().to_owned()),
        ],
    )
    .await?
    .is_some_and(|row| row.get_i64(0) != 0);
    if exists {
        Ok(())
    } else {
        Err(MetaError::ObjectVersionNotFound)
    }
}

async fn object_version_has_ttl(
    driver: &dyn AsyncSqlDriver,
    bucket: &BucketName,
    key: &ObjectKey,
    version_id: &VersionId,
) -> R<bool> {
    let row = query_one(
        driver,
        "SELECT expire_at FROM object_versions
         WHERE bucket_name=?1 AND key=?2 AND version_id=?3",
        vec![
            Value::Text(bucket.as_str().to_owned()),
            Value::Text(key.as_str().to_owned()),
            Value::Text(version_id.as_str().to_owned()),
        ],
    )
    .await?;
    Ok(row.is_some_and(|row| row.get_opt_i64(0).is_some()))
}

async fn replacement_is_protected(
    driver: &dyn AsyncSqlDriver,
    bucket: &BucketName,
    key: &ObjectKey,
    version_id: &VersionId,
    now: Timestamp,
    bypass: GovernanceBypass,
) -> R<bool> {
    // Parse any durable bucket configuration even when the exact version has no side row. This
    // makes malformed/disabled legacy Object Lock state fail all object creation paths closed.
    let _ = bucket_object_lock_configuration(driver, bucket).await?;
    let state = read_object_lock_state(driver, bucket, key, version_id).await?;
    if state.legal_hold {
        return Ok(true);
    }
    Ok(match state.retention {
        Some(retention) if retention.retain_until > now => match retention.mode {
            ObjectLockMode::Compliance => true,
            ObjectLockMode::Governance => bypass != GovernanceBypass::Authorized,
        },
        _ => false,
    })
}

fn enforce_retention_transition(
    current: Option<ObjectRetention>,
    requested: Option<ObjectRetention>,
    now: Timestamp,
    bypass: GovernanceBypass,
) -> R<()> {
    let Some(current) = current.filter(|retention| retention.retain_until > now) else {
        return Ok(());
    };
    let non_weakening = match (current.mode, requested) {
        (ObjectLockMode::Compliance, Some(next)) => {
            next.mode == ObjectLockMode::Compliance && next.retain_until >= current.retain_until
        }
        (ObjectLockMode::Governance, Some(next)) => next.retain_until >= current.retain_until,
        (_, None) => false,
    };
    if non_weakening
        || (current.mode == ObjectLockMode::Governance && bypass == GovernanceBypass::Authorized)
    {
        Ok(())
    } else {
        Err(MetaError::ObjectProtected)
    }
}

async fn replace_object_tags(
    driver: &dyn AsyncSqlDriver,
    bucket: &BucketName,
    key: &ObjectKey,
    version_id: &VersionId,
    tags: &[(String, String)],
) -> R<()> {
    driver
        .execute(
            "DELETE FROM object_tags
             WHERE bucket_name=?1 AND key=?2 AND version_id=?3",
            vec![
                Value::Text(bucket.as_str().to_owned()),
                Value::Text(key.as_str().to_owned()),
                Value::Text(version_id.as_str().to_owned()),
            ],
        )
        .await?;
    for (tag_key, tag_value) in tags {
        driver
            .execute(
                "INSERT INTO object_tags
                 (bucket_name, key, version_id, tag_key, tag_value)
                 VALUES (?1,?2,?3,?4,?5)",
                vec![
                    Value::Text(bucket.as_str().to_owned()),
                    Value::Text(key.as_str().to_owned()),
                    Value::Text(version_id.as_str().to_owned()),
                    Value::Text(tag_key.clone()),
                    Value::Text(tag_value.clone()),
                ],
            )
            .await?;
    }
    Ok(())
}

async fn multipart_initial_state(
    driver: &dyn AsyncSqlDriver,
    upload_id: &cairn_types::UploadId,
    claim_token: &MultipartClaimToken,
    bucket: &BucketName,
    key: &ObjectKey,
) -> R<Option<InitialObjectState>> {
    let row = query_one(
        driver,
        "SELECT initial_tags, lock_mode, retain_until, legal_hold, object_lock_intent_known
         FROM multipart_uploads
         WHERE id=?1 AND status='completing' AND completion_claim_token=?2
           AND bucket_name=?3 AND key=?4",
        vec![
            Value::Text(upload_id.as_str().to_owned()),
            Value::Text(claim_token.as_str().to_owned()),
            Value::Text(bucket.as_str().to_owned()),
            Value::Text(key.as_str().to_owned()),
        ],
    )
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let intent_known = row.get_i64(4);
    if intent_known == 0 {
        if bucket_object_lock_configuration(driver, bucket)
            .await?
            .is_some()
        {
            return Err(MetaError::InvalidObjectLockState);
        }
        let tags: Vec<(String, String)> = serde_json::from_str(&row.get_text(0))
            .map_err(|_| MetaError::InvalidObjectLockState)?;
        if !tags.is_empty()
            || row.get_opt_text(1).is_some()
            || row.get_opt_i64(2).is_some()
            || row.get_opt_i64(3).is_some()
        {
            return Err(MetaError::InvalidObjectLockState);
        }
        return Ok(Some(InitialObjectState::default()));
    }
    if intent_known != 1 {
        return Err(MetaError::InvalidObjectLockState);
    }
    let tags = serde_json::from_str(&row.get_text(0))
        .map_err(|_| MetaError::Engine("invalid multipart initial tags".to_owned()))?;
    let retention = match (row.get_opt_text(1), row.get_opt_i64(2)) {
        (None, None) => None,
        (Some(mode), Some(until)) => Some(ObjectRetention {
            mode: model::lock_mode_from(&mode)?,
            retain_until: Timestamp(until),
        }),
        _ => return Err(MetaError::InvalidObjectLockState),
    };
    let legal_hold = match row.get_opt_i64(3) {
        None => None,
        Some(0) => Some(false),
        Some(1) => Some(true),
        Some(_) => return Err(MetaError::InvalidObjectLockState),
    };
    Ok(Some(InitialObjectState {
        tags,
        lock_intent: ExplicitObjectLockIntent {
            retention,
            legal_hold,
        },
    }))
}

async fn put_version(
    driver: &dyn AsyncSqlDriver,
    row: &ObjectVersionRow,
    precondition: &Precondition,
    initial_state: &InitialObjectState,
    replication: &[OutboxEntry],
    strict: bool,
) -> R<MutationOutcome> {
    check_precondition(driver, &row.bucket, &row.key, precondition).await?;
    if strict {
        enforce_bucket_quota(driver, row).await?;
        enforce_user_quota(driver, row).await?;
    }
    // Quota exemption for an already-acknowledged rebuild publication must never bypass Object
    // Lock validation or protection (STO-02).
    if !row.is_delete_marker
        && replacement_is_protected(
            driver,
            &row.bucket,
            &row.key,
            &row.version_id,
            row.created_at,
            GovernanceBypass::Denied,
        )
        .await?
    {
        return Err(MetaError::ObjectProtected);
    }
    let empty_tags = Vec::new();
    let (initial_tags, lock_state) = if row.is_delete_marker {
        (&empty_tags[..], ObjectLockState::default())
    } else {
        let lock_state = resolve_initial_object_lock(
            driver,
            &row.bucket,
            initial_state.lock_intent,
            row.created_at,
        )
        .await?;
        (initial_state.tags.as_slice(), lock_state)
    };
    let bucket = row.bucket.clone();
    let key = row.key.clone();
    let version_id = row.version_id.clone();
    let superseded = upsert_version(driver, row).await?;
    if row.cold_locator.is_none() {
        replace_object_tags(driver, &bucket, &key, &version_id, initial_tags).await?;
    }
    write_object_lock_state(driver, &bucket, &key, &version_id, lock_state).await?;
    for e in replication {
        enqueue(driver, e).await?;
    }
    Ok(MutationOutcome::Put {
        superseded,
        version_id,
    })
}

/// Enforce a bucket's optional byte quota inside the commit transaction (ARCH 27.5/28.2).
///
/// If the target bucket has a non-NULL `quota_bytes`, this rejects the write — with
/// [`MetaError::QuotaExceeded`], which rolls back only this mutation's savepoint — when the
/// bucket's resulting logical bytes would exceed the quota. The existing row at the same
/// (bucket, key, version_id), if any, is excluded from the current total because the upsert
/// replaces it. Delete markers carry no logical bytes, so they never trip the quota.
async fn enforce_bucket_quota(driver: &dyn AsyncSqlDriver, row: &ObjectVersionRow) -> R<()> {
    let quota: Option<i64> = query_one(
        driver,
        "SELECT quota_bytes FROM buckets WHERE name=?1",
        vec![Value::Text(row.bucket.as_str().to_owned())],
    )
    .await?
    .and_then(|r| r.get_opt_i64(0));
    let Some(quota) = quota else {
        return Ok(());
    };
    // Current logical bytes in the bucket, read O(1) from the maintained counter (Phase 2.1/2.2)
    // instead of summing every version, minus the row this upsert will replace (if present).
    let total: i64 = query_one(
        driver,
        "SELECT logical_bytes FROM bucket_stats WHERE bucket_name=?1",
        vec![Value::Text(row.bucket.as_str().to_owned())],
    )
    .await?
    .map_or(0, |r| r.get_i64(0));
    let existing: i64 = query_one(
        driver,
        "SELECT size_logical FROM object_versions
         WHERE bucket_name=?1 AND key=?2 AND version_id=?3",
        vec![
            Value::Text(row.bucket.as_str().to_owned()),
            Value::Text(row.key.as_str().to_owned()),
            Value::Text(row.version_id.as_str().to_owned()),
        ],
    )
    .await?
    .map_or(0, |r| r.get_i64(0));
    let current = (total - existing).max(0);
    // Saturating add in u128 so a pathological size can never wrap past the quota check.
    let projected = u128::from(current as u64) + u128::from(row.size_logical);
    if projected > u128::from(quota.max(0) as u64) {
        return Err(MetaError::QuotaExceeded);
    }
    Ok(())
}

/// Enforce the owning user's optional byte quota inside the commit transaction (ARCH 27.5).
///
/// Mirrors [`enforce_bucket_quota`] but scoped to the row's `owner_id`: if that user has a
/// non-NULL `quota_bytes`, the write is rejected with [`MetaError::QuotaExceeded`] when the
/// user's resulting logical bytes — summed over `size_logical` of every `object_versions` row
/// they own across all buckets — would exceed the quota. The existing row at the same
/// (bucket, key, version_id), if any, is excluded because the upsert replaces it. Delete
/// markers carry no logical bytes, so they never trip the quota.
async fn enforce_user_quota(driver: &dyn AsyncSqlDriver, row: &ObjectVersionRow) -> R<()> {
    let quota: Option<i64> = query_one(
        driver,
        "SELECT quota_bytes FROM user_quotas WHERE user_id=?1",
        vec![Value::Text(row.owner_id.0.clone())],
    )
    .await?
    .and_then(|r| r.get_opt_i64(0));
    let Some(quota) = quota else {
        return Ok(());
    };
    // Current logical bytes owned by this user across all buckets, read O(1) from the maintained
    // counter (Phase 2.1/2.2), minus the row this upsert replaces — but only when that existing row
    // is owned by THIS user (otherwise it is not part of this user's total to begin with).
    let total: i64 = query_one(
        driver,
        "SELECT logical_bytes FROM user_stats WHERE owner_id=?1",
        vec![Value::Text(row.owner_id.0.clone())],
    )
    .await?
    .map_or(0, |r| r.get_i64(0));
    let existing: i64 = query_one(
        driver,
        "SELECT size_logical FROM object_versions
         WHERE bucket_name=?1 AND key=?2 AND version_id=?3 AND owner_id=?4",
        vec![
            Value::Text(row.bucket.as_str().to_owned()),
            Value::Text(row.key.as_str().to_owned()),
            Value::Text(row.version_id.as_str().to_owned()),
            Value::Text(row.owner_id.0.clone()),
        ],
    )
    .await?
    .map_or(0, |r| r.get_i64(0));
    let current = (total - existing).max(0);
    // Saturating add in u128 so a pathological size can never wrap past the quota check.
    let projected = u128::from(current as u64) + u128::from(row.size_logical);
    if projected > u128::from(quota.max(0) as u64) {
        return Err(MetaError::QuotaExceeded);
    }
    Ok(())
}

/// Apply a signed delta to the maintained roll-up counters (Phase 2.1, ARCH 30) for `bucket` and
/// `owner`. Byte-identical SQL to the rusqlite store's `adjust_stats`; runs in the same transaction
/// as the row change so the counters never diverge from `object_versions`.
async fn adjust_stats(
    driver: &dyn AsyncSqlDriver,
    bucket: &str,
    owner: &str,
    d_versions: i64,
    d_logical: i64,
    d_physical: i64,
) -> R<()> {
    driver
        .execute(
            "INSERT INTO bucket_stats (bucket_name, versions, logical_bytes, physical_bytes)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(bucket_name) DO UPDATE SET
                versions       = versions       + excluded.versions,
                logical_bytes  = logical_bytes  + excluded.logical_bytes,
                physical_bytes = physical_bytes + excluded.physical_bytes",
            vec![
                Value::Text(bucket.to_owned()),
                Value::Int(d_versions),
                Value::Int(d_logical),
                Value::Int(d_physical),
            ],
        )
        .await?;
    driver
        .execute(
            "INSERT INTO user_stats (owner_id, logical_bytes) VALUES (?1, ?2)
             ON CONFLICT(owner_id) DO UPDATE SET logical_bytes = logical_bytes + excluded.logical_bytes",
            vec![Value::Text(owner.to_owned()), Value::Int(d_logical)],
        )
        .await?;
    Ok(())
}

// Capture visibility by indexed key, never scanning the bucket or its historical versions.
async fn current_visibility(
    driver: &dyn AsyncSqlDriver,
    bucket: &BucketName,
    key: &ObjectKey,
) -> R<i64> {
    Ok(query_one(driver, "SELECT EXISTS(SELECT 1 FROM object_versions WHERE bucket_name=?1 AND key=?2 AND is_latest=1 AND is_delete_marker=0)", vec![Value::Text(bucket.as_str().to_owned()), Value::Text(key.as_str().to_owned())]).await?.map_or(0, |r| r.get_i64(0)))
}

async fn update_visibility(
    driver: &dyn AsyncSqlDriver,
    bucket: &BucketName,
    key: &ObjectKey,
    before: i64,
) -> R<()> {
    let delta = current_visibility(driver, bucket, key).await? - before;
    if delta != 0 {
        driver
            .execute(
                "UPDATE bucket_stats SET objects=objects+?2 WHERE bucket_name=?1",
                vec![Value::Text(bucket.as_str().to_owned()), Value::Int(delta)],
            )
            .await?;
    }
    Ok(())
}

/// Replace any existing row at (bucket,key,version_id) — capturing its blob for reclamation —
/// demote the key's other versions, and insert the new latest row.
async fn upsert_version(
    driver: &dyn AsyncSqlDriver,
    row: &ObjectVersionRow,
) -> R<Option<StoragePath>> {
    let bucket = row.bucket.clone();
    let key = row.key.clone();
    let before = current_visibility(driver, &bucket, &key).await?;
    let result = upsert_version_inner(driver, row).await?;
    update_visibility(driver, &bucket, &key, before).await?;
    if let Some(path) = &result {
        crate::storage::enqueue_object(driver, &bucket, path).await?;
    }
    Ok(result)
}

async fn upsert_version_inner(
    driver: &dyn AsyncSqlDriver,
    row: &ObjectVersionRow,
) -> R<Option<StoragePath>> {
    // Read the row this upsert replaces (if any): its blob plus owner/byte sizes so the counters
    // can be decremented for it before the replacement is inserted.
    let existing = query_one(
        driver,
        "SELECT storage_path, owner_id, size_logical, size_physical
         FROM object_versions WHERE bucket_name=?1 AND key=?2 AND version_id=?3",
        vec![
            Value::Text(row.bucket.as_str().to_owned()),
            Value::Text(row.key.as_str().to_owned()),
            Value::Text(row.version_id.as_str().to_owned()),
        ],
    )
    .await?;
    if existing.is_some() && !row.version_id.is_null() {
        crate::archive::forget_version(driver, &row.bucket, &row.key, &row.version_id).await?;
    }
    driver
        .execute(
            "DELETE FROM object_versions WHERE bucket_name=?1 AND key=?2 AND version_id=?3",
            vec![
                Value::Text(row.bucket.as_str().to_owned()),
                Value::Text(row.key.as_str().to_owned()),
                Value::Text(row.version_id.as_str().to_owned()),
            ],
        )
        .await?;
    let superseded = match existing {
        Some(r) => {
            let sp = r.get_opt_text(0);
            adjust_stats(
                driver,
                row.bucket.as_str(),
                &r.get_text(1),
                -1,
                -r.get_i64(2),
                -r.get_i64(3),
            )
            .await?;
            sp
        }
        None => None,
    };
    // Mirrors cairn-meta: a replica carries the source's (uuidv7-ordered) version id and is latest
    // only if its id is the max for the key, so an older/re-delivered replica never demotes a newer
    // version. A normal write keeps last-write-is-latest. MAX runs AFTER the same-id delete above.
    let becomes_latest = if !row.is_latest {
        // Explicit historical insertion (sidecar rebuild of a missing older version) must not
        // demote the existing current version. Live writers always pass `is_latest: true`.
        false
    } else if row.replication_status == Some(cairn_types::meta::ReplicationStatus::Replica) {
        let m = query_one(
            driver,
            "SELECT MAX(version_id) FROM object_versions WHERE bucket_name=?1 AND key=?2",
            vec![
                Value::Text(row.bucket.as_str().to_owned()),
                Value::Text(row.key.as_str().to_owned()),
            ],
        )
        .await?;
        match m.and_then(|r| r.get_opt_text(0)) {
            Some(maxv) => row.version_id.as_str() >= maxv.as_str(),
            None => true,
        }
    } else {
        true
    };
    if becomes_latest {
        demote_latest(driver, &row.bucket, &row.key).await?;
    }
    insert_version(driver, row, becomes_latest).await?;
    Ok(superseded.map(StoragePath::from_string))
}

async fn demote_latest(driver: &dyn AsyncSqlDriver, bucket: &BucketName, key: &ObjectKey) -> R<()> {
    if driver
        .execute(
            "UPDATE object_versions SET is_latest=0 WHERE bucket_name=?1 AND key=?2 AND is_latest=1",
            vec![
                Value::Text(bucket.as_str().to_owned()),
                Value::Text(key.as_str().to_owned()),
            ],
        )
        .await? != 0
    {
        crate::archive::demote(driver, bucket, key).await?;
    }
    Ok(())
}

async fn insert_version(
    driver: &dyn AsyncSqlDriver,
    row: &ObjectVersionRow,
    is_latest: bool,
) -> R<()> {
    driver
        .execute(
            "INSERT INTO object_versions
             (id, bucket_name, key, version_id, is_latest, is_delete_marker, size_logical, size_physical,
              etag, content_type, storage_path, compression, storage_class, cold_locator, owner_id,
              user_metadata, acl, checksums, sse_descriptor, replication_status, created_at, updated_at,
              content_encoding, cache_control, content_disposition, content_language, expires, internal_sha256, internal_blake3, expire_at, multipart_parts)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23,?24,?25,?26,?27,?28,?29,?30,?31)",
            vec![
                Value::Text(row.id.clone()),
                Value::Text(row.bucket.as_str().to_owned()),
                Value::Text(row.key.as_str().to_owned()),
                Value::Text(row.version_id.as_str().to_owned()),
                Value::Int(i64::from(is_latest)),
                Value::Int(i64::from(row.is_delete_marker)),
                Value::Int(row.size_logical as i64),
                Value::Int(row.size_physical as i64),
                Value::Text(row.etag.as_str().to_owned()),
                Value::Text(row.content_type.clone()),
                opt_text(row.storage_path.as_ref().map(|p| p.as_str().to_owned())),
                Value::Text(to_json(&row.compression)),
                Value::Text(storage_class_str(row.storage_class).to_owned()),
                opt_text(row.cold_locator.clone()),
                Value::Text(row.owner_id.0.clone()),
                Value::Text(to_json(&row.user_metadata)),
                opt_text(row.acl.as_ref().map(to_json)),
                Value::Text(to_json(&row.checksums)),
                opt_text(row.sse_descriptor.clone()),
                opt_text(row.replication_status.map(|s| repl_status_str(s).to_owned())),
                Value::Int(row.created_at.0),
                Value::Int(row.updated_at.0),
                opt_text(row.content_encoding.clone()),
                opt_text(row.cache_control.clone()),
                opt_text(row.content_disposition.clone()),
                opt_text(row.content_language.clone()),
                opt_text(row.expires.clone()),
                opt_text(row.internal_sha256.clone()),
                opt_text(row.internal_blake3.clone()),
                row.expire_at.map_or(Value::Null, |expires| Value::Int(expires.0)),
                opt_text(row.multipart_parts.as_ref().map(to_json)),
            ],
        )
        .await?;
    // Maintain the roll-up counters in lockstep: this new row adds one version and its bytes.
    adjust_stats(
        driver,
        row.bucket.as_str(),
        row.owner_id.0.as_str(),
        1,
        row.size_logical as i64,
        row.size_physical as i64,
    )
    .await?;
    Ok(())
}

struct DeleteVersionGuard {
    expected_row_id: Option<String>,
    expected_updated_at: Option<Timestamp>,
    require_sole_key_version: bool,
}

async fn delete_version(
    driver: &dyn AsyncSqlDriver,
    bucket: &BucketName,
    key: &ObjectKey,
    version_id: &VersionId,
    guard: DeleteVersionGuard,
    now: Timestamp,
    bypass: GovernanceBypass,
) -> R<MutationOutcome> {
    let before = current_visibility(driver, bucket, key).await?;
    let result = delete_version_inner(driver, bucket, key, version_id, guard, now, bypass).await?;
    update_visibility(driver, bucket, key, before).await?;
    Ok(result)
}

async fn delete_version_inner(
    driver: &dyn AsyncSqlDriver,
    bucket: &BucketName,
    key: &ObjectKey,
    version_id: &VersionId,
    guard: DeleteVersionGuard,
    now: Timestamp,
    bypass: GovernanceBypass,
) -> R<MutationOutcome> {
    // Lifecycle compare-and-delete guards mirror cairn-meta. The immutable row id distinguishes
    // same-version, same-timestamp sentinel replacements; updated_at remains defense in depth.
    if guard.expected_row_id.is_some() || guard.expected_updated_at.is_some() {
        let stored = query_one(
            driver,
            "SELECT id, updated_at FROM object_versions
             WHERE bucket_name=?1 AND key=?2 AND version_id=?3",
            vec![
                Value::Text(bucket.as_str().to_owned()),
                Value::Text(key.as_str().to_owned()),
                Value::Text(version_id.as_str().to_owned()),
            ],
        )
        .await?
        .map(|row| (row.get_text(0), row.get_i64(1)));
        let matches = stored.as_ref().is_some_and(|(row_id, updated_at)| {
            guard
                .expected_row_id
                .as_ref()
                .is_none_or(|expected| expected == row_id)
                && guard
                    .expected_updated_at
                    .is_none_or(|expected| expected.0 == *updated_at)
        });
        if !matches {
            return Ok(MutationOutcome::DeleteNotApplied);
        }
    }
    if guard.require_sole_key_version {
        let (version_count, guarded_marker) = query_one(
            driver,
            "SELECT COUNT(*),
                    COALESCE(MAX(CASE
                        WHEN version_id=?3 AND is_latest=1 AND is_delete_marker=1 THEN 1
                        ELSE 0
                    END), 0)
             FROM object_versions
             WHERE bucket_name=?1 AND key=?2",
            vec![
                Value::Text(bucket.as_str().to_owned()),
                Value::Text(key.as_str().to_owned()),
                Value::Text(version_id.as_str().to_owned()),
            ],
        )
        .await?
        .map(|row| (row.get_i64(0), row.get_i64(1)))
        .unwrap_or_default();
        if version_count != 1 || guarded_marker != 1 {
            return Ok(MutationOutcome::DeleteNotApplied);
        }
    }
    // Read the row's blob, latest flag, and owner/byte sizes before deleting, so we can promote a
    // successor and decrement the roll-up counters for the removed version.
    let existing = query_one(
        driver,
        "SELECT storage_path, is_latest, owner_id, size_logical, size_physical
         FROM object_versions WHERE bucket_name=?1 AND key=?2 AND version_id=?3",
        vec![
            Value::Text(bucket.as_str().to_owned()),
            Value::Text(key.as_str().to_owned()),
            Value::Text(version_id.as_str().to_owned()),
        ],
    )
    .await?;
    let Some(existing) = existing else {
        return Ok(MutationOutcome::DeleteNotApplied);
    };
    if replacement_is_protected(driver, bucket, key, version_id, now, bypass).await? {
        return Ok(MutationOutcome::DeleteProtected);
    }
    let freed = existing.get_opt_text(0).map(StoragePath::from_string);
    if let Some(path) = &freed {
        crate::storage::enqueue_object(driver, bucket, path).await?;
    }
    if !version_id.is_null() {
        crate::archive::forget_version(driver, bucket, key, version_id).await?;
    }
    let was_latest = existing.get_i64(1) != 0;
    let removed = (
        existing.get_text(2),
        existing.get_i64(3),
        existing.get_i64(4),
    );
    driver
        .execute(
            "DELETE FROM object_versions WHERE bucket_name=?1 AND key=?2 AND version_id=?3",
            vec![
                Value::Text(bucket.as_str().to_owned()),
                Value::Text(key.as_str().to_owned()),
                Value::Text(version_id.as_str().to_owned()),
            ],
        )
        .await?;
    // Drop any Object Lock side-row for the removed version (mirrors cairn-meta).
    driver
        .execute(
            "DELETE FROM object_locks WHERE bucket_name=?1 AND key=?2 AND version_id=?3",
            vec![
                Value::Text(bucket.as_str().to_owned()),
                Value::Text(key.as_str().to_owned()),
                Value::Text(version_id.as_str().to_owned()),
            ],
        )
        .await?;
    // Drop the version's tags too (mirrors cairn-meta; no FK cascade exists, and the in-memory
    // double clears them, so both SQL engines must delete them explicitly — audit 2026-07).
    driver
        .execute(
            "DELETE FROM object_tags WHERE bucket_name=?1 AND key=?2 AND version_id=?3",
            vec![
                Value::Text(bucket.as_str().to_owned()),
                Value::Text(key.as_str().to_owned()),
                Value::Text(version_id.as_str().to_owned()),
            ],
        )
        .await?;
    // The deleted row leaves the table: subtract its version and bytes from the counters.
    adjust_stats(
        driver,
        bucket.as_str(),
        &removed.0,
        -1,
        -removed.1,
        -removed.2,
    )
    .await?;
    let mut promoted = false;
    if was_latest {
        let promote: Option<(String, String)> = query_one(
            driver,
            "SELECT id,version_id FROM object_versions WHERE bucket_name=?1 AND key=?2 ORDER BY version_id DESC LIMIT 1",
            vec![
                Value::Text(bucket.as_str().to_owned()),
                Value::Text(key.as_str().to_owned()),
            ],
        )
        .await?
        .map(|r| (r.get_text(0), r.get_text(1)));
        if let Some((id, version)) = promote {
            driver
                .execute(
                    "UPDATE object_versions SET is_latest=1 WHERE id=?1",
                    vec![Value::Text(id)],
                )
                .await?;
            let version = VersionId::from_string(version);
            if !version.is_null() {
                crate::archive::sync_projection(driver, bucket, key, &version).await?;
            }
            promoted = true;
        }
    }
    Ok(MutationOutcome::Deleted {
        freed,
        promoted_latest: promoted,
    })
}

struct MultipartContext {
    bucket: String,
    principal: String,
    updated_at: i64,
}

async fn active_multipart_context(
    driver: &dyn AsyncSqlDriver,
    upload_id: &cairn_types::UploadId,
) -> R<MultipartContext> {
    query_one(
        driver,
        "SELECT bucket_name, COALESCE(initiated_by, owner_id), updated_at
         FROM multipart_uploads WHERE id=?1 AND status='active'",
        vec![Value::Text(upload_id.as_str().to_owned())],
    )
    .await?
    .map(|row| MultipartContext {
        bucket: row.get_text(0),
        principal: row.get_text(1),
        updated_at: row.get_i64(2),
    })
    .ok_or(MetaError::MultipartNotActive)
}

async fn multipart_context(
    driver: &dyn AsyncSqlDriver,
    upload_id: &cairn_types::UploadId,
) -> R<MultipartContext> {
    query_one(
        driver,
        "SELECT bucket_name, COALESCE(initiated_by, owner_id), updated_at
         FROM multipart_uploads WHERE id=?1",
        vec![Value::Text(upload_id.as_str().to_owned())],
    )
    .await?
    .map(|row| MultipartContext {
        bucket: row.get_text(0),
        principal: row.get_text(1),
        updated_at: row.get_i64(2),
    })
    .ok_or(MetaError::MultipartNotActive)
}

async fn multipart_stat(
    driver: &dyn AsyncSqlDriver,
    table: &str,
    key_column: &str,
    key: &str,
    value_column: &str,
) -> R<i64> {
    Ok(query_one(
        driver,
        &format!("SELECT {value_column} FROM {table} WHERE {key_column}=?1"),
        vec![Value::Text(key.to_owned())],
    )
    .await?
    .map_or(0, |row| row.get_i64(0)))
}

pub(crate) async fn adjust_multipart_stats(
    driver: &dyn AsyncSqlDriver,
    bucket: &str,
    principal: &str,
    active_delta: i64,
    bytes_delta: i64,
) -> R<()> {
    driver
        .execute(
            "INSERT OR IGNORE INTO multipart_bucket_stats
             (bucket_name, active_uploads, staged_bytes) VALUES (?1,0,0)",
            vec![Value::Text(bucket.to_owned())],
        )
        .await?;
    driver
        .execute(
            "UPDATE multipart_bucket_stats
             SET active_uploads=active_uploads+?2, staged_bytes=staged_bytes+?3
             WHERE bucket_name=?1",
            vec![
                Value::Text(bucket.to_owned()),
                Value::Int(active_delta),
                Value::Int(bytes_delta),
            ],
        )
        .await?;
    driver
        .execute(
            "INSERT OR IGNORE INTO multipart_principal_stats
             (principal_id, active_uploads, staged_bytes) VALUES (?1,0,0)",
            vec![Value::Text(principal.to_owned())],
        )
        .await?;
    driver
        .execute(
            "UPDATE multipart_principal_stats
             SET active_uploads=active_uploads+?2, staged_bytes=staged_bytes+?3
             WHERE principal_id=?1",
            vec![
                Value::Text(principal.to_owned()),
                Value::Int(active_delta),
                Value::Int(bytes_delta),
            ],
        )
        .await?;
    Ok(())
}

async fn enforce_multipart_reservation_quota(
    driver: &dyn AsyncSqlDriver,
    context: &MultipartContext,
    reserved_bytes: u64,
) -> R<()> {
    crate::baseline::ensure_unheld(driver).await?;

    let bucket_quota = query_one(
        driver,
        "SELECT quota_bytes FROM buckets WHERE name=?1",
        vec![Value::Text(context.bucket.clone())],
    )
    .await?
    .and_then(|row| row.get_opt_i64(0));
    if let Some(quota) = bucket_quota {
        let committed = multipart_stat(
            driver,
            "bucket_stats",
            "bucket_name",
            &context.bucket,
            "logical_bytes",
        )
        .await?;
        let staged = multipart_stat(
            driver,
            "multipart_bucket_stats",
            "bucket_name",
            &context.bucket,
            "staged_bytes",
        )
        .await?;
        let projected = u128::from(committed.max(0) as u64)
            + u128::from(staged.max(0) as u64)
            + u128::from(reserved_bytes);
        if projected > u128::from(quota.max(0) as u64) {
            return Err(MetaError::QuotaExceeded);
        }
    }

    let principal_quota = query_one(
        driver,
        "SELECT quota_bytes FROM users WHERE id=?1",
        vec![Value::Text(context.principal.clone())],
    )
    .await?
    .and_then(|row| row.get_opt_i64(0));
    if let Some(quota) = principal_quota {
        let committed = multipart_stat(
            driver,
            "user_stats",
            "owner_id",
            &context.principal,
            "logical_bytes",
        )
        .await?;
        let staged = multipart_stat(
            driver,
            "multipart_principal_stats",
            "principal_id",
            &context.principal,
            "staged_bytes",
        )
        .await?;
        let projected = u128::from(committed.max(0) as u64)
            + u128::from(staged.max(0) as u64)
            + u128::from(reserved_bytes);
        if projected > u128::from(quota.max(0) as u64) {
            return Err(MetaError::QuotaExceeded);
        }
    }
    Ok(())
}

async fn release_multipart_reservation(
    driver: &dyn AsyncSqlDriver,
    upload_id: &cairn_types::UploadId,
    attempt_id: &str,
) -> R<()> {
    crate::baseline::ensure_unheld(driver).await?;

    let row = query_one(
        driver,
        "SELECT u.bucket_name, COALESCE(u.initiated_by, u.owner_id), r.reserved_bytes
         FROM multipart_part_reservations r
         JOIN multipart_uploads u ON u.id=r.upload_id
         WHERE r.attempt_id=?1 AND r.upload_id=?2 AND NOT EXISTS (SELECT 1 FROM storage_write_intents WHERE reservation_id=r.attempt_id)",
        vec![
            Value::Text(attempt_id.to_owned()),
            Value::Text(upload_id.as_str().to_owned()),
        ],
    )
    .await?;
    let Some(row) = row else {
        return Ok(());
    };
    let bucket = row.get_text(0);
    let principal = row.get_text(1);
    let bytes = row.get_i64(2);
    driver
        .execute(
            "DELETE FROM multipart_part_reservations
             WHERE attempt_id=?1 AND upload_id=?2",
            vec![
                Value::Text(attempt_id.to_owned()),
                Value::Text(upload_id.as_str().to_owned()),
            ],
        )
        .await?;
    adjust_multipart_stats(driver, &bucket, &principal, 0, -bytes).await
}

async fn record_part(
    driver: &dyn AsyncSqlDriver,
    upload_id: &cairn_types::UploadId,
    attempt_id: &str,
    part: cairn_types::meta::PartRecord,
) -> R<MutationOutcome> {
    let context = active_multipart_context(driver, upload_id).await?;
    let reservation = query_one(
        driver,
        "SELECT part_number, reserved_bytes, created_at
         FROM multipart_part_reservations
         WHERE attempt_id=?1 AND upload_id=?2",
        vec![
            Value::Text(attempt_id.to_owned()),
            Value::Text(upload_id.as_str().to_owned()),
        ],
    )
    .await?;
    let Some(reservation) = reservation else {
        return Err(MetaError::MultipartNotActive);
    };
    let reserved_part = reservation.get_i64(0);
    let reserved_bytes = reservation.get_i64(1);
    let reserved_at = reservation.get_i64(2);
    if reserved_part != i64::from(part.part_number) || part.size != reserved_bytes as u64 {
        return Err(MetaError::QuotaExceeded);
    }

    let previous = query_one(
        driver,
        "SELECT storage_path, size FROM multipart_parts
         WHERE upload_id=?1 AND part_number=?2",
        vec![
            Value::Text(upload_id.as_str().to_owned()),
            Value::Int(i64::from(part.part_number)),
        ],
    )
    .await?;
    let cleanup = previous.map(|row| MultipartCleanup {
        id: format!("part:{attempt_id}"),
        upload_id: upload_id.clone(),
        bucket: BucketName::parse(&context.bucket).expect("stored bucket name is validated"),
        principal_id: cairn_types::UserId(context.principal.clone()),
        bytes: row.get_i64(1) as u64,
        storage_path: Some(StoragePath::from_string(row.get_text(0))),
        created_at: Timestamp(reserved_at),
    });
    if let Some(debt) = &cleanup {
        driver
            .execute(
                "INSERT INTO multipart_staging_cleanups
                 (id, upload_id, bucket_name, principal_id, bytes, storage_path, created_at, storage_protocol)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,2)",
                vec![
                    Value::Text(debt.id.clone()),
                    Value::Text(debt.upload_id.as_str().to_owned()),
                    Value::Text(debt.bucket.as_str().to_owned()),
                    Value::Text(debt.principal_id.0.clone()),
                    Value::Int(debt.bytes as i64),
                    opt_text(
                        debt.storage_path
                            .as_ref()
                            .map(|path| path.as_str().to_owned()),
                    ),
                    Value::Int(debt.created_at.0),
                ],
            )
            .await?;
        let path = debt
            .storage_path
            .as_ref()
            .ok_or_else(|| MetaError::Engine("missing superseded part path".into()))?;
        crate::storage::link_quota(driver, &debt.bucket, path, &debt.id).await?;
        driver
            .execute(
                "UPDATE multipart_parts
                 SET size=?3, etag=?4, storage_path=?5, checksum=?6, part_dek=?7
                 WHERE upload_id=?1 AND part_number=?2",
                vec![
                    Value::Text(upload_id.as_str().to_owned()),
                    Value::Int(i64::from(part.part_number)),
                    Value::Int(part.size as i64),
                    Value::Text(part.etag.clone()),
                    Value::Text(part.storage_path.as_str().to_owned()),
                    opt_text(part.checksum.as_ref().map(to_json)),
                    opt_text(part.part_dek.clone()),
                ],
            )
            .await?;
    } else {
        driver
            .execute(
                "INSERT INTO multipart_parts
                 (upload_id, part_number, size, etag, storage_path, checksum, part_dek)
                 VALUES (?1,?2,?3,?4,?5,?6,?7)",
                vec![
                    Value::Text(upload_id.as_str().to_owned()),
                    Value::Int(i64::from(part.part_number)),
                    Value::Int(part.size as i64),
                    Value::Text(part.etag.clone()),
                    Value::Text(part.storage_path.as_str().to_owned()),
                    opt_text(part.checksum.as_ref().map(to_json)),
                    opt_text(part.part_dek.clone()),
                ],
            )
            .await?;
    }
    driver
        .execute(
            "DELETE FROM multipart_part_reservations WHERE attempt_id=?1",
            vec![Value::Text(attempt_id.to_owned())],
        )
        .await?;
    adjust_multipart_stats(
        driver,
        &context.bucket,
        &context.principal,
        0,
        part.size as i64 - reserved_bytes,
    )
    .await?;
    Ok(MutationOutcome::PartRecorded { cleanup })
}

async fn release_multipart_cleanup(driver: &dyn AsyncSqlDriver, cleanup_id: &str) -> R<()> {
    crate::baseline::ensure_unheld(driver).await?;

    let row = query_one(
        driver,
        "SELECT bucket_name, principal_id, bytes
         FROM multipart_staging_cleanups WHERE id=?1 AND storage_protocol=1",
        vec![Value::Text(cleanup_id.to_owned())],
    )
    .await?;
    let Some(row) = row else {
        return Ok(());
    };
    let bucket = row.get_text(0);
    let principal = row.get_text(1);
    let bytes = row.get_i64(2);
    driver
        .execute(
            "DELETE FROM multipart_staging_cleanups WHERE id=?1 AND storage_protocol=1",
            vec![Value::Text(cleanup_id.to_owned())],
        )
        .await?;
    adjust_multipart_stats(driver, &bucket, &principal, 0, -bytes).await
}

async fn release_multipart_upload_cleanups(
    driver: &dyn AsyncSqlDriver,
    upload_id: &cairn_types::UploadId,
) -> R<()> {
    crate::baseline::ensure_unheld(driver).await?;

    let row = query_one(
        driver,
        "SELECT bucket_name, principal_id, COALESCE(SUM(bytes),0)
         FROM multipart_staging_cleanups WHERE upload_id=?1 AND storage_protocol=1
         GROUP BY bucket_name, principal_id",
        vec![Value::Text(upload_id.as_str().to_owned())],
    )
    .await?;
    let Some(row) = row else {
        return Ok(());
    };
    let bucket = row.get_text(0);
    let principal = row.get_text(1);
    let bytes = row.get_i64(2);
    driver
        .execute(
            "DELETE FROM multipart_staging_cleanups WHERE upload_id=?1 AND storage_protocol=1",
            vec![Value::Text(upload_id.as_str().to_owned())],
        )
        .await?;
    adjust_multipart_stats(driver, &bucket, &principal, 0, -bytes).await
}

async fn retire_multipart_session(
    driver: &dyn AsyncSqlDriver,
    upload_id: &cairn_types::UploadId,
) -> R<()> {
    let context = multipart_context(driver, upload_id).await?;
    let bucket = BucketName::parse(&context.bucket)
        .map_err(|_| MetaError::Engine("invalid multipart bucket".into()))?;
    crate::storage::retire_multipart(
        driver,
        upload_id.as_str(),
        &bucket,
        &context.principal,
        context.updated_at,
    )
    .await?;
    driver
        .execute(
            "DELETE FROM multipart_uploads WHERE id=?1",
            vec![Value::Text(upload_id.as_str().to_owned())],
        )
        .await?;
    adjust_multipart_stats(driver, &context.bucket, &context.principal, -1, 0).await
}

async fn recover_multipart_staging_accounting(
    driver: &dyn AsyncSqlDriver,
    limit: u32,
) -> R<MutationOutcome> {
    crate::baseline::ensure_unheld(driver).await?;

    let limit = i64::from(limit.clamp(1, 1_000));
    let reservations = driver
        .query(
            "SELECT attempt_id, upload_id FROM multipart_part_reservations AS r
             WHERE NOT EXISTS (SELECT 1 FROM storage_write_intents WHERE reservation_id=r.attempt_id)
             ORDER BY created_at, attempt_id LIMIT ?1",
            vec![Value::Int(limit)],
        )
        .await?;
    let mut released = 0u64;
    for row in reservations {
        release_multipart_reservation(
            driver,
            &cairn_types::UploadId::from_string(row.get_text(1)),
            &row.get_text(0),
        )
        .await?;
        released += 1;
    }
    let remaining = limit.saturating_sub(released as i64);
    if remaining > 0 {
        let cleanups = driver
            .query(
                "SELECT id FROM multipart_staging_cleanups WHERE storage_protocol=1
                 ORDER BY created_at, id LIMIT ?1",
                vec![Value::Int(remaining)],
            )
            .await?;
        for row in cleanups {
            release_multipart_cleanup(driver, &row.get_text(0)).await?;
            released += 1;
        }
    }
    Ok(MutationOutcome::MultipartAccountingReleased(released))
}

async fn claim_multipart(
    driver: &dyn AsyncSqlDriver,
    upload_id: &cairn_types::UploadId,
    claim_token: &MultipartClaimToken,
) -> R<MutationOutcome> {
    let status: Option<String> = query_one(
        driver,
        "SELECT status FROM multipart_uploads WHERE id=?1",
        vec![Value::Text(upload_id.as_str().to_owned())],
    )
    .await?
    .map(|r| r.get_text(0));
    let outcome = match status.as_deref() {
        Some("active") => {
            driver
                .execute(
                    "UPDATE multipart_uploads
                     SET status='completing', completion_claim_token=?2, updated_at=updated_at
                     WHERE id=?1",
                    vec![
                        Value::Text(upload_id.as_str().to_owned()),
                        Value::Text(claim_token.as_str().to_owned()),
                    ],
                )
                .await?;
            let row = query_one(
                driver,
                &format!(
                    "SELECT {} FROM multipart_uploads WHERE id=?1",
                    model::MULTIPART_COLS
                ),
                vec![Value::Text(upload_id.as_str().to_owned())],
            )
            .await?
            .ok_or_else(|| MetaError::Engine("multipart row vanished".to_owned()))?;
            let session = model::multipart_from_row(&row)?;
            cairn_types::meta::ClaimOutcome::Claimed(Box::new(session))
        }
        Some(_) => cairn_types::meta::ClaimOutcome::AlreadyClaimed,
        None => cairn_types::meta::ClaimOutcome::NotFound,
    };
    Ok(MutationOutcome::MultipartClaim(outcome))
}

/// Evaluate a conditional-write precondition against the current latest non-delete-marker
/// version, inside the transaction.
async fn check_precondition(
    driver: &dyn AsyncSqlDriver,
    bucket: &BucketName,
    key: &ObjectKey,
    pc: &Precondition,
) -> R<()> {
    if pc.is_unconditional() {
        return Ok(());
    }
    let current: Option<String> = query_one(
        driver,
        "SELECT etag FROM object_versions
         WHERE bucket_name=?1 AND key=?2 AND is_latest=1 AND is_delete_marker=0",
        vec![
            Value::Text(bucket.as_str().to_owned()),
            Value::Text(key.as_str().to_owned()),
        ],
    )
    .await?
    .map(|r| r.get_text(0));
    if let Some(want) = &pc.if_match {
        match &current {
            Some(e) if e == want.as_str() => {}
            _ => return Err(MetaError::PreconditionFailed),
        }
    }
    if let Some(inm) = &pc.if_none_match {
        match inm {
            IfNoneMatch::Any => {
                if current.is_some() {
                    return Err(MetaError::PreconditionFailed);
                }
            }
            IfNoneMatch::ETag(e) => {
                if current.as_deref() == Some(e.as_str()) {
                    return Err(MetaError::PreconditionFailed);
                }
            }
        }
    }
    Ok(())
}

async fn enqueue(driver: &dyn AsyncSqlDriver, e: &OutboxEntry) -> R<()> {
    driver
        .execute(
            "INSERT INTO replication_outbox
             (id, bucket_name, key, version_id, operation, rule_id, target_arn, attempts, next_attempt_at, status, last_error, priority, lease_until, enqueued_at, claim_token)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15)",
            vec![
                Value::Text(e.id.clone()),
                Value::Text(e.bucket.as_str().to_owned()),
                Value::Text(e.key.as_str().to_owned()),
                Value::Text(e.version_id.as_str().to_owned()),
                Value::Text(repl_op_str(e.operation).to_owned()),
                Value::Text(e.rule_id.clone()),
                opt_text(e.target_arn.clone()),
                Value::Int(e.attempts as i64),
                Value::Int(e.next_attempt_at.0),
                Value::Text(repl_status_str(e.status).to_owned()),
                opt_text(e.last_error.clone()),
                Value::Int(e.priority),
                e.lease_until.map_or(Value::Null, |t| Value::Int(t.0)),
                Value::Int(e.enqueued_at.0),
                opt_text(e.claim_token.as_ref().map(|token| token.as_str().to_owned())),
            ],
        )
        .await?;
    Ok(())
}

/// Atomically claim up to `limit` due outbox entries: an entry is due when it is `pending`, or
/// `claimed` with an expired lease, and its `next_attempt_at` has passed. Claimed entries are
/// marked `status='claimed', lease_until = now + lease_secs` and returned. This runs inside the
/// writer's transaction, so the select-and-mark is atomic against other claimers.
async fn claim_replication_batch(
    driver: &dyn AsyncSqlDriver,
    limit: u32,
    now: Timestamp,
    lease_secs: i64,
) -> R<MutationOutcome> {
    let lease_until = now.0 + lease_secs * 1000;
    let ids = claim_due_outbox_ids(driver, "replication_outbox", now, limit).await?;
    let mut claimed = Vec::with_capacity(ids.len());
    for id in &ids {
        let token = cairn_types::id::ReplicationClaimToken::generate();
        driver
            .execute(
                "UPDATE replication_outbox SET claim_token=?3, status='claimed', lease_until=?2 WHERE id=?1",
                vec![Value::Text(id.clone()), Value::Int(lease_until), Value::Text(token.as_str().to_owned())],
            )
            .await?;
        let row = query_one(
            driver,
            &format!(
                "SELECT {} FROM replication_outbox WHERE id=?1",
                model::OUTBOX_COLS
            ),
            vec![Value::Text(id.clone())],
        )
        .await?
        .ok_or_else(|| MetaError::Engine("claimed outbox row vanished".to_owned()))?;
        claimed.push(model::outbox_from_row(&row)?);
    }
    Ok(MutationOutcome::ReplicationBatch(claimed))
}

/// Select up to `limit` due ids from a replication/webhook outbox table in claim priority order
/// by reading each active status in index order and merging the two sorted candidate lists.
async fn claim_due_outbox_ids(
    driver: &dyn AsyncSqlDriver,
    table: &str,
    now: Timestamp,
    limit: u32,
) -> R<Vec<String>> {
    if !matches!(table, "replication_outbox" | "events_outbox") {
        return Err(MetaError::Engine(
            "claim_due_outbox_ids called for an unknown outbox table".to_owned(),
        ));
    }
    let mut candidates: Vec<(String, i64, i64)> = Vec::new();
    for sql in [
        format!(
            "SELECT id, priority, next_attempt_at FROM {table} \
             WHERE status='pending' AND next_attempt_at <= ?1 \
             ORDER BY priority DESC, next_attempt_at LIMIT ?2"
        ),
        format!(
            "SELECT id, priority, next_attempt_at FROM {table} \
             WHERE status='claimed' AND lease_until < ?1 AND next_attempt_at <= ?1 \
             ORDER BY priority DESC, next_attempt_at LIMIT ?2"
        ),
    ] {
        let rows = driver
            .query(&sql, vec![Value::Int(now.0), Value::Int(i64::from(limit))])
            .await?;
        for row in rows {
            candidates.push((row.get_text(0), row.get_i64(1), row.get_i64(2)));
        }
    }
    candidates.sort_by(|a, b| {
        b.1.cmp(&a.1)
            .then_with(|| a.2.cmp(&b.2))
            .then_with(|| a.0.cmp(&b.0))
    });
    candidates.truncate(limit as usize);
    Ok(candidates.into_iter().map(|(id, _, _)| id).collect())
}

async fn enqueue_webhook(driver: &dyn AsyncSqlDriver, e: &cairn_types::WebhookEntry) -> R<()> {
    driver
        .execute(
            "INSERT OR IGNORE INTO events_outbox
             (id, bucket_name, key, version_id, event_type, endpoint_id, payload, attempts, next_attempt_at, status, last_error, priority, lease_until)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",
            vec![
                Value::Text(e.id.clone()),
                Value::Text(e.bucket.as_str().to_owned()),
                Value::Text(e.key.as_str().to_owned()),
                Value::Text(e.version_id.as_str().to_owned()),
                Value::Text(model::event_kind_str(e.event).to_owned()),
                Value::Text(e.endpoint_id.clone()),
                Value::Text(e.payload.clone()),
                Value::Int(e.attempts as i64),
                Value::Int(e.next_attempt_at.0),
                Value::Text(model::webhook_status_str(e.status).to_owned()),
                opt_text(e.last_error.clone()),
                Value::Int(e.priority),
                e.lease_until.map_or(Value::Null, |t| Value::Int(t.0)),
            ],
        )
        .await?;
    Ok(())
}

/// Claim due webhook entries without a claim token/fencing generation (NV-02). This mirrors the
/// SQLite query and relies on the single-worker invariant (one sequential webhook delivery loop per
/// metadata store); claim-token fencing is required before any second loop/process/claimer.
async fn claim_webhook_batch(
    driver: &dyn AsyncSqlDriver,
    limit: u32,
    now: Timestamp,
    lease_secs: i64,
) -> R<MutationOutcome> {
    let lease_until = now.0 + lease_secs * 1000;
    let ids = claim_due_outbox_ids(driver, "events_outbox", now, limit).await?;
    let mut claimed = Vec::with_capacity(ids.len());
    for id in &ids {
        driver
            .execute(
                "UPDATE events_outbox SET status='claimed', lease_until=?2 WHERE id=?1",
                vec![Value::Text(id.clone()), Value::Int(lease_until)],
            )
            .await?;
        let row = query_one(
            driver,
            &format!(
                "SELECT {} FROM events_outbox WHERE id=?1",
                model::WEBHOOK_COLS
            ),
            vec![Value::Text(id.clone())],
        )
        .await?
        .ok_or_else(|| MetaError::Engine("claimed webhook row vanished".to_owned()))?;
        claimed.push(model::webhook_from_row(&row)?);
    }
    Ok(MutationOutcome::WebhookBatch(claimed))
}

fn config_aspect_str(a: cairn_types::bucket::ConfigAspect) -> &'static str {
    use cairn_types::bucket::ConfigAspect::*;
    match a {
        Policy => "policy",
        Acl => "acl",
        Cors => "cors",
        Lifecycle => "lifecycle",
        Replication => "replication",
        ReplicationTargets => "replication_targets",
        Tagging => "tagging",
        PublicAccessBlock => "public_access_block",
        Encryption => "encryption",
        ObjectLock => "object_lock",
        Notification => "notification",
        ObjectTtl => "object_ttl",
    }
}

/// The string form of a config aspect (shared with the read path).
pub fn aspect_str(a: cairn_types::bucket::ConfigAspect) -> &'static str {
    config_aspect_str(a)
}

async fn owns_replication_claim(
    driver: &dyn AsyncSqlDriver,
    id: &str,
    token: &cairn_types::id::ReplicationClaimToken,
    now: Timestamp,
) -> R<bool> {
    Ok(query_one(driver,
        "SELECT id FROM replication_outbox WHERE id=?1 AND status='claimed' AND claim_token=?2 AND lease_until>=?3",
        vec![Value::Text(id.to_owned()), Value::Text(token.as_str().to_owned()), Value::Int(now.0)]
    ).await?.is_some())
}

#[cfg(test)]
mod publish_object_write_lock_tests {
    use cairn_types::blob::IndexSpoolState;
    use cairn_types::bucket::VersioningState;
    use cairn_types::id::{BucketName, StoragePath, VersionId};
    use cairn_types::meta::{InitialObjectState, Mutation, MutationOutcome, Precondition};
    use cairn_types::object::{
        CompressionDescriptor, ETag, ExplicitObjectLockIntent, ObjectLockMode, ObjectLockState,
        ObjectRetention, ObjectVersionRow, StorageClass,
    };
    use cairn_types::storage::{
        StorageIntentPath, StoragePathRole, StorageToken, StorageWritePlan, StorageWriteTarget,
    };
    use cairn_types::time::Timestamp;
    use cairn_types::traits::MetadataStore;
    use cairn_types::{Bucket, ObjectKey as Key, OwnershipMode, UserId as Owner};

    #[tokio::test]
    async fn relaxed_publish_restores_object_lock_on_libsql() {
        let meta = crate::open_libsql_in_memory().await.unwrap();
        let bucket = Bucket {
            name: BucketName::parse("lock-rebuild").unwrap(),
            owner_id: Owner("owner".to_owned()),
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
        meta.submit(Mutation::BeginStorageGeneration {
            generation: generation.clone(),
        })
        .await
        .unwrap();

        let key = Key::parse("locked").unwrap();
        let attempt = StorageToken::generate();
        let id = attempt.as_str().to_owned();
        let row_id = id.clone();
        let storage_path =
            StoragePath::from_string(format!("{}/{}", bucket.name.as_str(), id.as_str()));
        let plan = StorageWritePlan {
            attempt,
            generation,
            bucket: bucket.name.clone(),
            bucket_owner: Some(bucket.owner_id.clone()),
            bucket_created_at: Some(bucket.created_at),
            bucket_incarnation_id: Some(bucket.incarnation_id.clone()),
            target: StorageWriteTarget::Object {
                key: key.clone(),
                version_id: VersionId::null(),
                row_id: id.clone(),
            },
            paths: vec![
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
            ],
        };
        let row = ObjectVersionRow {
            id,
            bucket: bucket.name.clone(),
            key: key.clone(),
            version_id: VersionId::null(),
            is_latest: true,
            is_delete_marker: false,
            size_logical: 11,
            size_physical: 11,
            etag: ETag::from_md5_hex("0".repeat(32)),
            content_type: "application/octet-stream".to_owned(),
            content_encoding: None,
            cache_control: None,
            content_disposition: None,
            content_language: None,
            expires: None,
            expire_at: None,
            storage_path: Some(storage_path),
            compression: CompressionDescriptor::Uncompressed,
            storage_class: StorageClass::Standard,
            cold_locator: None,
            owner_id: bucket.owner_id.clone(),
            user_metadata: Vec::new(),
            acl: None,
            checksums: Vec::new(),
            sse_descriptor: None,
            replication_status: None,
            internal_blake3: Some("0".repeat(64)),
            internal_sha256: None,
            replicated_at: None,
            created_at: Timestamp(1),
            updated_at: Timestamp(1),
            multipart_parts: None,
        };
        let expected = ObjectLockState {
            retention: Some(ObjectRetention {
                mode: ObjectLockMode::Governance,
                retain_until: Timestamp(100),
            }),
            legal_hold: true,
        };
        let outcome = meta
            .submit(Mutation::PublishObjectWrite {
                plan: Box::new(plan),
                operation: Box::new(Mutation::PutObjectVersion {
                    row: Box::new(row),
                    precondition: Precondition::default(),
                    initial_state: InitialObjectState {
                        tags: Vec::new(),
                        lock_intent: ExplicitObjectLockIntent {
                            retention: expected.retention,
                            legal_hold: Some(true),
                        },
                    },
                    replication: Vec::new(),
                }),
                index_spool: IndexSpoolState::NeverCreated,
                activity: None,
                webhooks: Vec::new(),
                relaxed: true,
            })
            .await
            .unwrap();
        assert!(matches!(outcome, MutationOutcome::Put { .. }));
        let actual = meta
            .get_object_lock(&bucket.name, &key, &VersionId::null())
            .await
            .unwrap();
        assert_eq!(actual, expected);

        let tags = vec![("k".to_owned(), "v".to_owned())];
        let guarded = |expected_row_id: String| Mutation::GuardObjectVersion {
            bucket: bucket.name.clone(),
            key: key.clone(),
            version_id: VersionId::null(),
            expected_row_id,
            expected_updated_at: Timestamp(1),
            operation: Box::new(Mutation::PutObjectTags {
                bucket: bucket.name.clone(),
                key: key.clone(),
                version_id: VersionId::null(),
                tags: tags.clone(),
            }),
        };
        let error = meta
            .submit(guarded("stale-row-id".to_owned()))
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            cairn_types::MetaError::ObjectVersionNotFound
        ));
        assert!(matches!(
            meta.submit(guarded(row_id)).await.unwrap(),
            MutationOutcome::Ack
        ));
        assert_eq!(
            meta.get_object_tags(&bucket.name, &key, &VersionId::null())
                .await
                .unwrap(),
            tags
        );
    }
}
