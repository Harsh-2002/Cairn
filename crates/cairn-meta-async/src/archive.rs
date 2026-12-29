//! Writer-owned archive projection and replay of the durable control-plane receipt.

use crate::driver::{AsyncSqlDriver, Value};
use crate::model::{storage_class_from, storage_class_str};
use crate::storage::text;
use cairn_types::archive::{ArchiveState, ArchiveUpdate};
use cairn_types::{
    BucketIncarnationId, MetaError, MutationOutcome, ObjectVersionRow, StorageClass,
};

const SET_ARCHIVE: &str = "
UPDATE object_versions SET cold_locator=?7, storage_class=?8
WHERE bucket_name=?1 AND key=?3 AND version_id=?4 AND id=?5
  AND is_delete_marker=0 AND storage_path IS NOT NULL
  AND cold_locator IS ?6 AND storage_class=?10
  AND (
      SELECT a.cold_locator FROM archive_receipts a
      WHERE a.bucket_name=?1 AND a.incarnation_id=?2 AND a.key=?3 AND a.version_id=?4
        AND a.row_id=?5
  ) IS ?6
  AND EXISTS (
      SELECT 1 FROM buckets WHERE name=?1 AND incarnation_id=?2
      AND (versioning_state='enabled' OR (?9 IS NULL AND versioning_state='suspended'))
  )
  AND (?9 IS NULL OR (
      is_latest=1 AND expire_at IS NULL AND replication_status IS NULL AND replicated_at IS NULL
      AND EXISTS (
          SELECT 1 FROM bucket_config WHERE bucket_name=?1 AND aspect='lifecycle' AND doc=?9
      )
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
    size_logical, internal_sha256, internal_blake3, cold_locator, storage_class
)
SELECT bucket_name, ?2, key, version_id, id, storage_path,
       size_logical, internal_sha256, internal_blake3, cold_locator, storage_class
FROM object_versions WHERE bucket_name=?1 AND key=?3 AND version_id=?4 AND id=?5
ON CONFLICT (bucket_name, incarnation_id, key, version_id, row_id) DO UPDATE
SET cold_locator=excluded.cold_locator, storage_class=excluded.storage_class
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
    // Validation permits only Standard → Standard/ColdTier lifecycle mutations and ColdTier →
    // ColdTier restores. The required *old* class is independent of the requested next class.
    let old_class = if update.lifecycle.is_some() {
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
    let (Some(incarnation), Some(path)) = (incarnation, &row.storage_path) else {
        return Ok(None);
    };
    if row.is_delete_marker || row.version_id.is_null() {
        return Ok(None);
    }
    let receipts = driver
        .query(
            "SELECT cold_locator, storage_class,
                    storage_path=?6 AND size_logical=?7
                    AND internal_sha256 IS ?8 AND internal_blake3 IS ?9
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
        return Ok(None);
    };
    let (Value::Text(locator), Value::Text(class), Value::Int(1)) =
        (receipt.value(0), receipt.value(1), receipt.value(2))
    else {
        return Err(MetaError::Integrity);
    };
    let mut projected = row.clone();
    projected.cold_locator = Some(locator.clone());
    projected.storage_class = storage_class_from(class);
    ArchiveState::from_row(&projected)?;
    Ok(Some(projected))
}
