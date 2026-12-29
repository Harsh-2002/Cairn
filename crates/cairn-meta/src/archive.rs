//! Writer-owned archive projection and replay of the durable control-plane receipt.

use crate::model::{engine_err, object_version_from_row, storage_class_from, storage_class_str};
use cairn_types::archive::{ArchiveState, ArchiveUpdate};
use cairn_types::{
    BucketIncarnationId, MetaError, MutationOutcome, ObjectVersionRow, StorageClass,
};
use rusqlite::{Connection, OptionalExtension, params};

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

pub(crate) fn set(conn: &Connection, update: &ArchiveUpdate) -> Result<MutationOutcome, MetaError> {
    let next_class = update.validate()?;
    // Validation permits only Standard → Standard/ColdTier lifecycle mutations and ColdTier →
    // ColdTier restores. The required *old* class is independent of the requested next class.
    let old_class = if update.lifecycle.is_some() {
        StorageClass::Standard
    } else {
        StorageClass::ColdTier
    };
    let identity = params![
        update.bucket.as_str(),
        update.incarnation.as_str(),
        update.key.as_str(),
        update.version_id.as_str(),
        update.row_id,
    ];
    let changed = conn
        .execute(
            SET_ARCHIVE,
            params![
                identity[0],
                identity[1],
                identity[2],
                identity[3],
                identity[4],
                update.expected,
                update.next,
                storage_class_str(next_class),
                update.lifecycle,
                storage_class_str(old_class),
            ],
        )
        .map_err(engine_err)?;
    if changed == 0 {
        return Ok(MutationOutcome::StorageUpdated { applied: false });
    }
    // The Writer savepoint rolls the projection back if the receipt cannot be saved.
    if conn.execute(WRITE_RECEIPT, identity).map_err(engine_err)? != 1 {
        return Err(MetaError::Integrity);
    }
    Ok(MutationOutcome::StorageUpdated { applied: true })
}

pub(crate) fn recover(
    conn: &Connection,
    incarnation: Option<&BucketIncarnationId>,
    row: &ObjectVersionRow,
) -> Result<Option<ObjectVersionRow>, MetaError> {
    let (Some(incarnation), Some(path)) = (incarnation, &row.storage_path) else {
        return Ok(None);
    };
    if row.is_delete_marker || row.version_id.is_null() {
        return Ok(None);
    }
    let receipt: Option<(String, String, bool)> = conn
        .query_row(
            "SELECT cold_locator, storage_class,
                    storage_path=?6 AND size_logical=?7
                    AND internal_sha256 IS ?8 AND internal_blake3 IS ?9
             FROM archive_receipts
             WHERE bucket_name=?1 AND incarnation_id=?2 AND key=?3 AND version_id=?4 AND row_id=?5",
            params![
                row.bucket.as_str(),
                incarnation.as_str(),
                row.key.as_str(),
                row.version_id.as_str(),
                row.id,
                path.as_str(),
                row.size_logical,
                row.internal_sha256,
                row.internal_blake3,
            ],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(engine_err)?;
    let Some((locator, class, matches_source)) = receipt else {
        return Ok(None);
    };
    if !matches_source {
        return Err(MetaError::Integrity);
    }
    let mut projected = row.clone();
    projected.cold_locator = Some(locator);
    projected.storage_class = storage_class_from(&class);
    ArchiveState::from_row(&projected)?;
    Ok(Some(projected))
}

/// Check the staged database's live archive projection before detaching it. Unreferenced receipts
/// can outlive intentional version deletion; they are never used to create rows on their own.
pub(crate) fn validate_journal(conn: &Connection) -> Result<(), MetaError> {
    let mut stmt = conn
        .prepare(
            "SELECT v.*, EXISTS (
                 SELECT 1 FROM archive_receipts a JOIN buckets b
                   ON b.name=a.bucket_name AND b.incarnation_id=a.incarnation_id
                 WHERE a.bucket_name=v.bucket_name AND a.key=v.key
                   AND a.version_id=v.version_id AND a.row_id=v.id
                   AND a.storage_path=v.storage_path AND a.size_logical=v.size_logical
                   AND a.internal_sha256 IS v.internal_sha256
                   AND a.internal_blake3 IS v.internal_blake3
                   AND a.cold_locator=v.cold_locator AND a.storage_class=v.storage_class
             ) AS has_archive_receipt
             FROM object_versions v
             WHERE v.cold_locator IS NOT NULL OR v.storage_class='cold_tier'",
        )
        .map_err(engine_err)?;
    let mut rows = stmt.query([]).map_err(engine_err)?;
    while let Some(row) = rows.next().map_err(engine_err)? {
        if !row
            .get::<_, bool>("has_archive_receipt")
            .map_err(engine_err)?
        {
            return Err(MetaError::Integrity);
        }
        let version = object_version_from_row(row).map_err(engine_err)?;
        if version.is_delete_marker
            || version.version_id.is_null()
            || ArchiveState::from_row(&version)?.is_none()
        {
            return Err(MetaError::Integrity);
        }
    }
    // A receipt for a live row cannot be missing its projection, including a reservation
    // (Standard with a locator). An unreferenced receipt does not project onto a replacement.
    let unprojected: bool = conn
        .query_row(
            "SELECT EXISTS (
                 SELECT 1 FROM archive_receipts a JOIN buckets b
                   ON b.name=a.bucket_name AND b.incarnation_id=a.incarnation_id
                 JOIN object_versions v ON v.bucket_name=a.bucket_name AND v.key=a.key
                   AND v.version_id=a.version_id AND v.id=a.row_id
                 WHERE v.cold_locator IS NULL
             )",
            [],
            |row| row.get(0),
        )
        .map_err(engine_err)?;
    if unprojected {
        return Err(MetaError::Integrity);
    }
    Ok(())
}

/// The offline backup caller has verified local bytes in the staged restore image. Convert
/// archived and uploading versions into ordinary local versions inside the restore savepoint.
pub(crate) fn detach(conn: &Connection) -> Result<(), MetaError> {
    conn.execute(
        "UPDATE object_versions SET cold_locator=NULL, storage_class='standard'
         WHERE cold_locator IS NOT NULL OR storage_class='cold_tier'",
        [],
    )
    .map_err(engine_err)?;
    conn.execute("DELETE FROM archive_receipts", [])
        .map_err(engine_err)?;
    Ok(())
}
