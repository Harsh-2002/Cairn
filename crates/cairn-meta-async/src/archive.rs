//! Writer-owned archive projection and replay of the durable control-plane receipt.

use crate::driver::{AsyncSqlDriver, Value};
use crate::model::{storage_class_from, storage_class_str};
use crate::storage::text;
use cairn_types::archive::{ArchiveState, ArchiveUpdate, RestoreState};
use cairn_types::storage::StorageToken;
use cairn_types::{
    BucketIncarnationId, BucketName, MetaError, MutationOutcome, ObjectKey, ObjectVersionRow,
    StorageClass, VersionId,
};

const SET_ARCHIVE: &str = "
UPDATE object_versions SET cold_locator=?7, storage_class=?8
WHERE bucket_name=?1 AND key=?3 AND version_id=?4 AND id=?5
  AND is_delete_marker=0 AND storage_path IS NOT NULL
  AND cold_locator IS ?6 AND storage_class=?10
  AND (
      SELECT CASE WHEN a.storage_class=?10
                       AND (a.object_acl IS NULL OR a.object_acl=COALESCE(object_versions.acl,'null'))
                       AND (a.object_owner IS NULL OR a.object_owner=object_versions.owner_id)
                       AND (a.is_latest IS NULL OR a.is_latest=object_versions.is_latest)
                  THEN a.cold_locator ELSE '' END FROM archive_receipts a
      WHERE a.bucket_name=?1 AND a.incarnation_id=?2 AND a.key=?3 AND a.version_id=?4
        AND a.row_id=?5
  ) IS ?6
  AND EXISTS (
      SELECT 1 FROM buckets WHERE name=?1 AND incarnation_id=?2
      AND (versioning_state='enabled' OR (?9 IS NULL AND ?11=0 AND versioning_state='suspended'))
  )
  AND (?9 IS NULL OR (
      is_latest=1
      AND EXISTS (
          SELECT 1 FROM bucket_config WHERE bucket_name=?1 AND aspect='lifecycle' AND doc=?9
      )
  ))
  AND ((?9 IS NULL AND ?11=0) OR (
      expire_at IS NULL AND replication_status IS NULL AND replicated_at IS NULL
      AND NOT EXISTS (
          SELECT 1 FROM bucket_config WHERE bucket_name=?1
          AND aspect IN ('object_lock', 'replication', 'replication_targets')
      )
      AND NOT EXISTS (
          SELECT 1 FROM object_locks WHERE bucket_name=?1 AND key=?3 AND version_id=?4
      )
      AND NOT EXISTS (
          SELECT 1 FROM replication_outbox WHERE bucket_name=?1 AND key=?3 AND version_id=?4
      )
  ))
";

const WRITE_RECEIPT: &str = "
INSERT INTO archive_receipts (
    bucket_name, incarnation_id, key, version_id, row_id, storage_path,
    size_logical, internal_sha256, internal_blake3, cold_locator, storage_class,
    object_acl, object_owner, is_latest
)
SELECT bucket_name, ?2, key, version_id, id, storage_path,
       size_logical, internal_sha256, internal_blake3, cold_locator, storage_class,
       COALESCE(acl,'null'), owner_id, is_latest
FROM object_versions WHERE bucket_name=?1 AND key=?3 AND version_id=?4 AND id=?5
ON CONFLICT (bucket_name, incarnation_id, key, version_id, row_id) DO UPDATE
SET cold_locator=excluded.cold_locator, storage_class=excluded.storage_class,
    object_acl=excluded.object_acl, object_owner=excluded.object_owner, is_latest=excluded.is_latest
WHERE archive_receipts.storage_path=excluded.storage_path
  AND archive_receipts.size_logical=excluded.size_logical
  AND archive_receipts.internal_sha256 IS excluded.internal_sha256
  AND archive_receipts.internal_blake3 IS excluded.internal_blake3
";

pub(crate) async fn set(
    driver: &dyn AsyncSqlDriver,
    update: &ArchiveUpdate,
) -> Result<MutationOutcome, MetaError> {
    let next_class = update.validate()?;
    crate::baseline::ensure_unheld(driver).await?;
    let old_class =
        if update.lifecycle.is_some() && update.expected.as_deref() != Some(update.next.as_str()) {
            StorageClass::Standard
        } else {
            StorageClass::ColdTier
        };
    let identity = vec![
        text(update.bucket.as_str()),
        text(update.incarnation.as_str()),
        text(update.key.as_str()),
        text(update.version_id.as_str()),
        text(&update.row_id),
    ];
    let mut parameters = identity.clone();
    parameters.extend([
        update.expected.as_deref().map_or(Value::Null, text),
        text(&update.next),
        text(storage_class_str(next_class)),
        update.lifecycle.as_deref().map_or(Value::Null, text),
        text(storage_class_str(old_class)),
        Value::Int(i64::from(update.reclaim_at.is_some())),
    ]);
    if driver.execute(SET_ARCHIVE, parameters).await? == 0 {
        return Ok(MutationOutcome::StorageUpdated { applied: false });
    }
    // The Writer savepoint rolls the projection back if the receipt cannot be saved.
    if driver.execute(WRITE_RECEIPT, identity).await? != 1 {
        return Err(MetaError::Integrity);
    }
    Ok(MutationOutcome::StorageUpdated { applied: true })
}

pub(crate) async fn recover(
    driver: &dyn AsyncSqlDriver,
    incarnation: Option<&BucketIncarnationId>,
    row: &ObjectVersionRow,
) -> Result<Option<ObjectVersionRow>, MetaError> {
    let stub = ArchiveState::from_row(row)?;
    let missing_receipt = if stub.is_some() {
        Err(MetaError::Integrity)
    } else {
        Ok(None)
    };
    let (Some(incarnation), Some(path)) = (incarnation, &row.storage_path) else {
        return missing_receipt;
    };
    if row.is_delete_marker || row.version_id.is_null() {
        return missing_receipt;
    }
    let receipts = driver
        .query(
            "SELECT cold_locator, storage_class,
                    storage_path=?6 AND size_logical=?7
                    AND internal_sha256 IS ?8 AND internal_blake3 IS ?9,
                    object_acl, object_owner, is_latest
             FROM archive_receipts
             WHERE bucket_name=?1 AND incarnation_id=?2 AND key=?3 AND version_id=?4 AND row_id=?5",
            vec![
                text(row.bucket.as_str()),
                text(incarnation.as_str()),
                text(row.key.as_str()),
                text(row.version_id.as_str()),
                text(&row.id),
                text(path.as_str()),
                Value::Int(i64::try_from(row.size_logical).map_err(|_| MetaError::Integrity)?),
                row.internal_sha256.as_deref().map_or(Value::Null, text),
                row.internal_blake3.as_deref().map_or(Value::Null, text),
            ],
        )
        .await?;
    let Some(receipt) = receipts.first() else {
        return missing_receipt;
    };
    let (Value::Text(locator), Value::Text(class), Value::Int(1)) =
        (receipt.value(0), receipt.value(1), receipt.value(2))
    else {
        return Err(MetaError::Integrity);
    };
    let mut projected = row.clone();
    projected.cold_locator = Some(locator.clone());
    projected.storage_class = storage_class_from(class);
    let state = ArchiveState::from_row(&projected)?.ok_or(MetaError::Integrity)?;
    let (acl, owner, is_latest) = match (receipt.value(3), receipt.value(4), receipt.value(5)) {
        (Value::Text(acl), Value::Text(owner), Value::Int(latest @ (0 | 1))) => {
            (Some(acl), Some(owner), Some(*latest == 1))
        }
        (Value::Null, Value::Null, Value::Null) => (None, None, None),
        _ => return Err(MetaError::Integrity),
    };
    if let Some(stub) = stub
        && (stub.remote_version.is_none()
            || stub.target != state.target
            || stub.remote_key != state.remote_key
            || stub.remote_version != state.remote_version
            || owner.map(String::as_str) != Some(row.owner_id.0.as_str())
            || acl.is_none()
            || is_latest.is_none())
    {
        return Err(MetaError::Integrity);
    }
    if let Some(acl) = acl {
        projected.acl = serde_json::from_str(acl).map_err(|_| MetaError::Integrity)?;
    }
    if let Some(is_latest) = is_latest {
        projected.is_latest &= is_latest;
    }
    Ok(Some(projected))
}

/// Sync authorization and visibility witnesses for the receipt of the exact live row.
pub(crate) async fn sync_projection(
    driver: &dyn AsyncSqlDriver,
    bucket: &BucketName,
    key: &ObjectKey,
    version_id: &VersionId,
) -> Result<(), MetaError> {
    driver.execute(
        "UPDATE archive_receipts SET (object_acl,object_owner,is_latest)=(
             SELECT COALESCE(o.acl,'null'),o.owner_id,o.is_latest FROM object_versions o
             WHERE o.bucket_name=?1 AND o.key=?2 AND o.version_id=?3 AND o.id=archive_receipts.row_id
         )
         WHERE bucket_name=?1 AND key=?2 AND version_id=?3
           AND incarnation_id=(SELECT incarnation_id FROM buckets WHERE name=?1)
           AND row_id=(SELECT id FROM object_versions
                       WHERE bucket_name=?1 AND key=?2 AND version_id=?3)",
        vec![text(bucket.as_str()), text(key.as_str()), text(version_id.as_str())],
    ).await?;
    Ok(())
}

/// Preserve an archive demotion independently of a newer indexed row.
pub(crate) async fn demote(
    driver: &dyn AsyncSqlDriver,
    bucket: &BucketName,
    key: &ObjectKey,
) -> Result<(), MetaError> {
    driver
        .execute(
            "UPDATE archive_receipts SET is_latest=0
         WHERE bucket_name=?1 AND key=?2 AND is_latest=1
           AND incarnation_id=(SELECT incarnation_id FROM buckets WHERE name=?1)",
            vec![text(bucket.as_str()), text(key.as_str())],
        )
        .await?;
    Ok(())
}

/// Rebase potentially precharged roll-ups before the normal insert computes its deltas.
pub(crate) async fn rebase_rollups(
    driver: &dyn AsyncSqlDriver,
    generation: &StorageToken,
    row: &ObjectVersionRow,
) -> Result<(), MetaError> {
    let bucket_params = || vec![text(row.bucket.as_str()), text(generation.as_str())];
    let owner_params = || vec![text(&row.owner_id.0), text(generation.as_str())];
    if driver
        .query(
            "SELECT 1 FROM bucket_stats WHERE bucket_name=?1 AND archive_rebuild_generation=?2",
            bucket_params(),
        )
        .await?
        .is_empty()
    {
        driver.execute(
        "INSERT INTO bucket_stats
             (bucket_name,versions,logical_bytes,physical_bytes,objects,archive_rebuild_generation)
         SELECT ?1,COUNT(*),COALESCE(SUM(size_logical),0),COALESCE(SUM(size_physical),0),
                COALESCE(SUM(is_latest=1 AND is_delete_marker=0),0),?2
         FROM object_versions WHERE bucket_name=?1
         ON CONFLICT(bucket_name) DO UPDATE SET versions=excluded.versions,
             logical_bytes=excluded.logical_bytes,physical_bytes=excluded.physical_bytes,
             objects=excluded.objects,archive_rebuild_generation=excluded.archive_rebuild_generation",
        bucket_params(),
    ).await?;
    }
    if driver
        .query(
            "SELECT 1 FROM user_stats WHERE owner_id=?1 AND archive_rebuild_generation=?2",
            owner_params(),
        )
        .await?
        .is_empty()
    {
        driver
            .execute(
                "INSERT INTO user_stats(owner_id,logical_bytes,archive_rebuild_generation)
         SELECT ?1,COALESCE(SUM(size_logical),0),?2
         FROM object_versions WHERE owner_id=?1
         ON CONFLICT(owner_id) DO UPDATE SET logical_bytes=excluded.logical_bytes,
             archive_rebuild_generation=excluded.archive_rebuild_generation",
                owner_params(),
            )
            .await?;
    }
    Ok(())
}

/// Clear restore readability in the same savepoint as reindexing an archive stub.
pub(crate) async fn reset_rebuilt_restore(
    driver: &dyn AsyncSqlDriver,
    incarnation: &BucketIncarnationId,
    row: &ObjectVersionRow,
) -> Result<(), MetaError> {
    let mut state = ArchiveState::from_row(row)?.ok_or(MetaError::Integrity)?;
    if matches!(
        state.restore,
        RestoreState::Ready { .. } | RestoreState::Temporary { .. }
    ) {
        state.restore = RestoreState::None;
        if !matches!(
            set(
                driver,
                &ArchiveUpdate {
                    bucket: row.bucket.clone(),
                    incarnation: incarnation.clone(),
                    key: row.key.clone(),
                    version_id: row.version_id.clone(),
                    row_id: row.id.clone(),
                    expected: row.cold_locator.clone(),
                    next: state.encode()?,
                    lifecycle: None,
                    reclaim_at: None,
                }
            )
            .await?,
            MutationOutcome::StorageUpdated { applied: true }
        ) {
            return Err(MetaError::Integrity);
        }
    }
    Ok(())
}

/// Remove only the receipt for the exact live row being deleted or replaced.
pub(crate) async fn forget_version(
    driver: &dyn AsyncSqlDriver,
    bucket: &BucketName,
    key: &ObjectKey,
    version_id: &VersionId,
) -> Result<(), MetaError> {
    driver
        .execute(
            "DELETE FROM archive_receipts
         WHERE bucket_name=?1 AND key=?2 AND version_id=?3
           AND incarnation_id=(SELECT incarnation_id FROM buckets WHERE name=?1)
           AND row_id=(SELECT id FROM object_versions
                       WHERE bucket_name=?1 AND key=?2 AND version_id=?3)",
            vec![
                text(bucket.as_str()),
                text(key.as_str()),
                text(version_id.as_str()),
            ],
        )
        .await?;
    Ok(())
}
