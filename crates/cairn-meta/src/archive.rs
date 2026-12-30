//! Writer-owned archive projection and replay of the durable control-plane receipt.

use crate::model::{engine_err, object_version_from_row, storage_class_from, storage_class_str};
use cairn_types::archive::{ArchiveState, ArchiveUpdate, RestoreState};
use cairn_types::storage::StorageToken;
use cairn_types::{
    BucketIncarnationId, BucketName, MetaError, MutationOutcome, ObjectKey, ObjectVersionRow,
    StorageClass, VersionId,
};
use rusqlite::{Connection, OptionalExtension, params};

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

pub(crate) fn set(conn: &Connection, update: &ArchiveUpdate) -> Result<MutationOutcome, MetaError> {
    let next_class = update.validate()?;
    crate::baseline::ensure_unheld(conn)?;
    // The first lifecycle transition begins hot. A lifecycle-fenced unchanged cold receipt
    // rechecks eligibility immediately before the original payload is replaced by a stub.
    let old_class =
        if update.lifecycle.is_some() && update.expected.as_deref() != Some(update.next.as_str()) {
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
                update.reclaim_at.is_some(),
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
    let receipt = conn
        .query_row(
            "SELECT cold_locator, storage_class,
                    storage_path=?6 AND size_logical=?7
                    AND internal_sha256 IS ?8 AND internal_blake3 IS ?9,
                    object_acl, object_owner, is_latest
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
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, bool>(2)?,
                    row.get::<_, Option<String>>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, Option<bool>>(5)?,
                ))
            },
        )
        .optional()
        .map_err(engine_err)?;
    let Some((locator, class, matches_source, acl, owner, is_latest)) = receipt else {
        return missing_receipt;
    };
    if !matches_source {
        return Err(MetaError::Integrity);
    }
    let mut projected = row.clone();
    projected.cold_locator = Some(locator);
    projected.storage_class = storage_class_from(&class);
    let state = ArchiveState::from_row(&projected)?.ok_or(MetaError::Integrity)?;
    if let Some(stub) = stub
        && (stub.remote_version.is_none()
            || stub.target != state.target
            || stub.remote_key != state.remote_key
            || stub.remote_version != state.remote_version
            || owner.as_deref() != Some(row.owner_id.0.as_str())
            || acl.is_none()
            || is_latest.is_none())
    {
        return Err(MetaError::Integrity);
    }
    if let Some(acl) = acl {
        projected.acl = serde_json::from_str(&acl).map_err(|_| MetaError::Integrity)?;
    }
    if let Some(is_latest) = is_latest {
        projected.is_latest &= is_latest;
    }
    Ok(Some(projected))
}

/// Sync mutable authorization and visibility facts only for the receipt of the exact live row.
pub(crate) fn sync_projection(
    conn: &Connection,
    bucket: &BucketName,
    key: &ObjectKey,
    version_id: &VersionId,
) -> Result<(), MetaError> {
    conn.execute(
        "UPDATE archive_receipts SET (object_acl,object_owner,is_latest)=(
             SELECT COALESCE(o.acl,'null'),o.owner_id,o.is_latest FROM object_versions o
             WHERE o.bucket_name=?1 AND o.key=?2 AND o.version_id=?3 AND o.id=archive_receipts.row_id
         )
         WHERE bucket_name=?1 AND key=?2 AND version_id=?3
           AND incarnation_id=(SELECT incarnation_id FROM buckets WHERE name=?1)
           AND row_id=(SELECT id FROM object_versions
                       WHERE bucket_name=?1 AND key=?2 AND version_id=?3)",
        params![bucket.as_str(), key.as_str(), version_id.as_str()],
    )
    .map_err(engine_err)?;
    Ok(())
}

/// Preserve a demotion even if the newer current row, including a delete marker, is later lost.
pub(crate) fn demote(
    conn: &Connection,
    bucket: &BucketName,
    key: &ObjectKey,
) -> Result<(), MetaError> {
    conn.prepare_cached(
        "UPDATE archive_receipts SET is_latest=0
         WHERE bucket_name=?1 AND key=?2 AND is_latest=1
           AND incarnation_id=(SELECT incarnation_id FROM buckets WHERE name=?1)",
    )
    .map_err(engine_err)?
    .execute(params![bucket.as_str(), key.as_str()])
    .map_err(engine_err)?;
    Ok(())
}

/// Roll-ups may already include a lost index row. Rebase affected counters once per startup
/// generation before applying normal insert deltas, so repeated losses cannot double charge.
pub(crate) fn rebase_rollups(
    conn: &Connection,
    generation: &StorageToken,
    row: &ObjectVersionRow,
) -> Result<(), MetaError> {
    if !conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM bucket_stats WHERE bucket_name=?1 AND archive_rebuild_generation=?2)",
        params![row.bucket.as_str(), generation.as_str()],
        |row| row.get::<_, bool>(0),
    ).map_err(engine_err)? {
    conn.execute(
        "INSERT INTO bucket_stats
             (bucket_name,versions,logical_bytes,physical_bytes,objects,archive_rebuild_generation)
         SELECT ?1,COUNT(*),COALESCE(SUM(size_logical),0),COALESCE(SUM(size_physical),0),
                COALESCE(SUM(is_latest=1 AND is_delete_marker=0),0),?2
         FROM object_versions WHERE bucket_name=?1
         ON CONFLICT(bucket_name) DO UPDATE SET versions=excluded.versions,
             logical_bytes=excluded.logical_bytes,physical_bytes=excluded.physical_bytes,
             objects=excluded.objects,archive_rebuild_generation=excluded.archive_rebuild_generation",
        params![row.bucket.as_str(), generation.as_str()],
    )
    .map_err(engine_err)?;
    }
    if !conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM user_stats WHERE owner_id=?1 AND archive_rebuild_generation=?2)",
        params![row.owner_id.0, generation.as_str()],
        |row| row.get::<_, bool>(0),
    ).map_err(engine_err)? {
    conn.execute(
        "INSERT INTO user_stats(owner_id,logical_bytes,archive_rebuild_generation)
         SELECT ?1,COALESCE(SUM(size_logical),0),?2
         FROM object_versions WHERE owner_id=?1
         ON CONFLICT(owner_id) DO UPDATE SET logical_bytes=excluded.logical_bytes,
             archive_rebuild_generation=excluded.archive_rebuild_generation",
        params![row.owner_id.0, generation.as_str()],
    )
    .map_err(engine_err)?;
    }
    Ok(())
}

/// Strip any restored-until projection when the only recovered file is a stub. This runs after
/// the row insert in the same savepoint, so the receipt and projection cannot diverge on retry.
pub(crate) fn reset_rebuilt_restore(
    conn: &Connection,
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
                conn,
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
            )?,
            MutationOutcome::StorageUpdated { applied: true }
        ) {
            return Err(MetaError::Integrity);
        }
    }
    Ok(())
}

/// Invalidate the exact live receipt before deleting or replacing its row. Index loss must not
/// replay a permanently deleted version, even after its exact cleanup debt has been settled.
pub(crate) fn forget_version(
    conn: &Connection,
    bucket: &BucketName,
    key: &ObjectKey,
    version_id: &VersionId,
) -> Result<(), MetaError> {
    conn.execute(
        "DELETE FROM archive_receipts
         WHERE bucket_name=?1 AND key=?2 AND version_id=?3
           AND incarnation_id=(SELECT incarnation_id FROM buckets WHERE name=?1)
           AND row_id=(SELECT id FROM object_versions
                       WHERE bucket_name=?1 AND key=?2 AND version_id=?3)",
        params![bucket.as_str(), key.as_str(), version_id.as_str()],
    )
    .map_err(engine_err)?;
    Ok(())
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
