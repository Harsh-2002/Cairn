//! Version-pinned archive placement and restore receipts. An upload reservation is still hot;
//! only a verified remote version may change the S3 storage class.

use crate::{
    Bucket, BucketIncarnationId, BucketName, MetaError, Mutation, ObjectKey, ObjectVersionRow,
    StorageClass, Timestamp, VersionId,
};
use serde::{Deserialize, Serialize};

/// A single bounded upload and readback. Multipart archival needs its own cleanup journal.
pub const MAX_ARCHIVE_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveState {
    /// Identity of the configured destination, never a URL or a credential.
    pub target: String,
    /// Fresh opaque key, never derived from a client-supplied path.
    pub remote_key: String,
    /// Set after reading back and verifying the exact remote object version.
    pub remote_version: Option<String>,
    pub restore: RestoreState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum RestoreState {
    None,
    Pending { days: u32 },
    Ready { until: Timestamp },
}

/// Compare-and-swap receipt passed to the single Writer. None for `lifecycle` denotes a
/// restore of a previously archived version, even after its transition rule was removed.
#[derive(Debug, Clone)]
pub struct ArchiveUpdate {
    pub bucket: BucketName,
    pub incarnation: BucketIncarnationId,
    pub key: ObjectKey,
    pub version_id: VersionId,
    pub row_id: String,
    pub expected: Option<String>,
    pub next: String,
    pub lifecycle: Option<String>,
}

impl ArchiveState {
    fn decode(raw: &str) -> Result<Self, MetaError> {
        if raw.len() > 4096 {
            return Err(MetaError::Integrity);
        }
        let state: Self = serde_json::from_str(raw).map_err(|_| MetaError::Integrity)?;
        if state.target.is_empty()
            || state.target.len() > 128
            || !state
                .target
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
            || !state
                .remote_key
                .strip_prefix("cairn-archive/v1/")
                .is_some_and(|suffix| {
                    suffix.len() == 32
                        && suffix
                            .bytes()
                            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
                })
            || state.remote_version.as_ref().is_some_and(|v| {
                v.is_empty()
                    || v == "null"
                    || v.len() > 1024
                    || !v.bytes().all(|b| b.is_ascii_graphic())
            })
            || (state.remote_version.is_none() && state.restore != RestoreState::None)
            || matches!(state.restore, RestoreState::Pending { days: 0 })
            || matches!(state.restore, RestoreState::Ready { until } if until.0 <= 0 || until.0 % 86_400_000 != 0)
        {
            return Err(MetaError::Integrity);
        }
        Ok(state)
    }

    fn class(&self) -> StorageClass {
        if self.remote_version.is_some() {
            StorageClass::ColdTier
        } else {
            StorageClass::Standard
        }
    }

    /// Never interpret a damaged cold record as an ordinary local read.
    pub fn from_row(row: &ObjectVersionRow) -> Result<Option<Self>, MetaError> {
        let state = row.cold_locator.as_deref().map(Self::decode).transpose()?;
        if state.as_ref().map_or(StorageClass::Standard, Self::class) != row.storage_class {
            return Err(MetaError::Integrity);
        }
        Ok(state)
    }

    #[must_use]
    pub fn readable(&self, now: Timestamp) -> bool {
        self.remote_version.is_none()
            || matches!(self.restore, RestoreState::Ready { until } if now < until)
    }

    /// Preserve the exact old serialization for the CAS, including a pending upload identity.
    pub fn update(
        &self,
        bucket: &Bucket,
        row: &ObjectVersionRow,
        lifecycle: Option<String>,
    ) -> Result<Mutation, MetaError> {
        if row.bucket != bucket.name || row.is_delete_marker {
            return Err(MetaError::Integrity);
        }
        Self::from_row(row)?;
        let change = ArchiveUpdate {
            bucket: row.bucket.clone(),
            incarnation: bucket.incarnation_id.clone(),
            key: row.key.clone(),
            version_id: row.version_id.clone(),
            row_id: row.id.clone(),
            expected: row.cold_locator.clone(),
            next: serde_json::to_string(self).map_err(|_| MetaError::Integrity)?,
            lifecycle,
        };
        change.validate()?;
        Ok(Mutation::SetArchive(Box::new(change)))
    }
}

impl ArchiveUpdate {
    /// Permit reservation → verified archive → requested → ready → renewal or another
    /// request. Nothing can change the destination or replace a verified version.
    pub fn validate(&self) -> Result<StorageClass, MetaError> {
        if self.version_id.is_null() || self.row_id.is_empty() || !self.incarnation.is_well_formed()
        {
            return Err(MetaError::Integrity);
        }
        let next = ArchiveState::decode(&self.next)?;
        let previous = self
            .expected
            .as_deref()
            .map(ArchiveState::decode)
            .transpose()?;
        let allowed = match previous {
            None => self.lifecycle.is_some() && next.remote_version.is_none(),
            Some(old) if old.target != next.target || old.remote_key != next.remote_key => false,
            Some(old) if old.remote_version.is_none() => {
                self.lifecycle.is_some()
                    && next.remote_version.is_some()
                    && next.restore == RestoreState::None
            }
            Some(old) => {
                self.lifecycle.is_none()
                    && old.remote_version == next.remote_version
                    && matches!(
                        (old.restore, next.restore),
                        (
                            RestoreState::None | RestoreState::Ready { .. },
                            RestoreState::Pending { .. }
                        ) | (
                            RestoreState::Pending { .. } | RestoreState::Ready { .. },
                            RestoreState::Ready { .. }
                        )
                    )
            }
        };
        if !allowed {
            return Err(MetaError::Integrity);
        }
        Ok(next.class())
    }
}

/// S3 counts from completion (or renewal) and rounds up to the next UTC midnight.
pub fn restore_expiry(now: Timestamp, days: u32) -> Result<Timestamp, MetaError> {
    if days == 0 {
        return Err(MetaError::Integrity);
    }
    now.0
        .div_euclid(86_400_000)
        .checked_add(i64::from(days) + 1)
        .and_then(|day| day.checked_mul(86_400_000))
        .filter(|ms| *ms > 0 && *ms <= 253_402_300_799_999)
        .map(Timestamp)
        .ok_or(MetaError::Integrity)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expiry_starts_at_completion_and_has_an_exclusive_boundary() {
        let until = restore_expiry(Timestamp(90_000_001), 2).unwrap();
        assert_eq!(until, Timestamp(4 * 86_400_000));
        let state = ArchiveState {
            target: "tier".into(),
            remote_key: format!("cairn-archive/v1/{}", "a".repeat(32)),
            remote_version: Some("opaque+/=".into()),
            restore: RestoreState::Ready { until },
        };
        assert!(state.readable(Timestamp(until.0 - 1)));
        assert!(!state.readable(until));
        assert!(restore_expiry(Timestamp(i64::MAX), 1).is_err());
        assert!(restore_expiry(Timestamp::EPOCH, 0).is_err());
    }
}
