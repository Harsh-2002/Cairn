//! Version-pinned archive placement and restore receipts. An upload reservation is still hot;
//! only a verified remote version may change the S3 storage class.

use crate::storage::{OBJECT_METADATA_MAX_BYTES, ObjectMetadataRecord, validate_storage_path};
use crate::{
    Bucket, BucketIncarnationId, BucketName, MetaError, Mutation, ObjectKey, ObjectVersionRow,
    StorageClass, Timestamp, VersionId,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// A single bounded upload and readback. Multipart archival needs its own cleanup journal.
pub const MAX_ARCHIVE_BYTES: u64 = 16 * 1024 * 1024;
/// One bounded original metadata record plus placement, incarnation and framing.
pub const MAX_STUB_BYTES: usize = OBJECT_METADATA_MAX_BYTES + 8192;
const STUB_MAGIC: &[u8; 4] = b"CRNA";
const STUB_HEADER: &[u8] = b"CairnArchive\x01";

/// The archived object's durable local authority. Only immutable placement is recorded
/// here; temporary read access must always be re-established through the Writer.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveStub {
    pub incarnation: BucketIncarnationId,
    pub placement: ArchiveState,
    pub record: ObjectMetadataRecord,
}

impl std::fmt::Debug for ArchiveStub {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArchiveStub")
            .field("incarnation", &self.incarnation)
            .finish_non_exhaustive()
    }
}

impl ArchiveStub {
    /// Build only from the committed inline record of this verified remote version.
    pub fn new(
        bucket: &Bucket,
        row: &ObjectVersionRow,
        record: ObjectMetadataRecord,
    ) -> Result<Self, MetaError> {
        let mut placement = ArchiveState::from_row(row)?.ok_or(MetaError::Integrity)?;
        placement.restore = RestoreState::None;
        let stub = Self {
            incarnation: bucket.incarnation_id.clone(),
            placement,
            record,
        };
        stub.validate()?;
        if !stub.matches(bucket, row) {
            return Err(MetaError::Integrity);
        }
        Ok(stub)
    }

    /// Only a named version with the original, committed plaintext metadata can be replaced.
    pub fn validate(&self) -> Result<(), MetaError> {
        let r = &self.record;
        r.validate_generation()?;
        validate_storage_path(&r.bucket, &r.storage_path)?;
        let Some((parent, leaf)) = r.storage_path.as_str().split_once('/') else {
            return Err(MetaError::Integrity);
        };
        if !self.incarnation.is_well_formed()
            || parent != r.bucket.as_str()
            || leaf.len() != 32
            || !leaf.bytes().all(|b| b.is_ascii_hexdigit())
            || r.row_id.is_empty()
            || r.version_id.is_null()
            || r.version_id.as_str().is_empty()
            || ObjectKey::parse(r.key.as_str()).is_err()
            || r.is_staged()
            || r.is_delete_marker
            || r.internal_blake3.is_none()
            || r.storage_class != StorageClass::Standard
            || r.size_physical != r.size_logical
            || r.size_logical > MAX_ARCHIVE_BYTES
            || r.size_logical == 0
            || r.sse_descriptor.is_some()
            || r.compression != crate::CompressionDescriptor::Uncompressed
            || r.multipart_parts.is_some()
            || r.expire_at.is_some()
            || r.lock_intent != crate::ExplicitObjectLockIntent::default()
            || self.placement.remote_version.is_none()
            || self.placement.restore != RestoreState::None
        {
            return Err(MetaError::Integrity);
        }
        self.placement.encode()?;
        r.encode()?;
        Ok(())
    }

    #[must_use]
    pub fn matches(&self, bucket: &Bucket, row: &ObjectVersionRow) -> bool {
        let Ok(Some(mut state)) = ArchiveState::from_row(row) else {
            return false;
        };
        state.restore = RestoreState::None;
        self.incarnation == bucket.incarnation_id
            && self.record.bucket == bucket.name
            && self.record.matches_row_identity(row)
            && self.placement == state
            && self.record.owner_id == row.owner_id
            && self.record.internal_blake3 == row.internal_blake3
            && row.storage_class == StorageClass::ColdTier
            && !row.is_delete_marker
            && row.sse_descriptor.is_none()
            && row.compression == crate::CompressionDescriptor::Uncompressed
            && row.multipart_parts.is_none()
            && row.expire_at.is_none()
    }

    /// The self-check detects damaged metadata. The Writer receipt, not this checksum,
    /// establishes whether the remote version belongs to the live bucket incarnation.
    pub fn encode(&self) -> Result<Vec<u8>, MetaError> {
        self.validate()?;
        let mut bytes = STUB_HEADER.to_vec();
        serde_json::to_writer(&mut bytes, self).map_err(|_| MetaError::Integrity)?;
        let digest = Sha256::digest(&bytes);
        bytes.extend_from_slice(&digest);
        bytes.extend_from_slice(STUB_MAGIC);
        if bytes.len() > MAX_STUB_BYTES || bytes.len() as u64 >= self.record.size_logical {
            return Err(MetaError::Integrity);
        }
        Ok(bytes)
    }

    /// A non-stub is not an error. A recognized but damaged record is never a payload.
    pub fn decode(bytes: &[u8]) -> Result<Option<Self>, MetaError> {
        let Some(framed) = bytes.strip_suffix(STUB_MAGIC) else {
            return Ok(None);
        };
        if bytes.len() > MAX_STUB_BYTES || framed.len() <= STUB_HEADER.len() + 32 {
            return Err(MetaError::Integrity);
        }
        let (data, digest) = framed.split_at(framed.len() - 32);
        if &Sha256::digest(data)[..] != digest {
            return Err(MetaError::Integrity);
        }
        let raw = data.strip_prefix(STUB_HEADER).ok_or(MetaError::Integrity)?;
        let stub: Self = serde_json::from_slice(raw).map_err(|_| MetaError::Integrity)?;
        stub.validate()?;
        if bytes.len() as u64 >= stub.record.size_logical {
            return Err(MetaError::Integrity);
        }
        Ok(Some(stub))
    }
}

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
    Pending {
        days: u32,
    },
    /// The worker verified a stub before materializing a temporary local copy.
    /// This claim survives a crash between the rename and publishing access.
    Restoring {
        days: u32,
    },
    /// Read access to the retained original. Expiry never authorizes its removal.
    Ready {
        until: Timestamp,
    },
    /// Read access to a copy materialized from a previously evicted version.
    Temporary {
        until: Timestamp,
    },
    /// The Writer revoked the old deadline before reclaiming its local bytes. An
    /// interrupted exchange retries from here; only a fresh restore may grant access.
    Expired,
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
    /// Only physical reclamation may revoke an expired grant. A startup check of
    /// an already cold file is not a reclamation attempt, even on the same receipt.
    pub reclaim_at: Option<Timestamp>,
}

impl ArchiveState {
    /// Encode only a bounded, valid locator; secrets never belong in this record.
    pub fn encode(&self) -> Result<String, MetaError> {
        let raw = serde_json::to_string(self).map_err(|_| MetaError::Integrity)?;
        Self::decode(&raw)?;
        Ok(raw)
    }

    pub fn decode(raw: &str) -> Result<Self, MetaError> {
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
            || matches!(
                state.restore,
                RestoreState::Pending { days: 0 } | RestoreState::Restoring { days: 0 }
            )
            || matches!(state.restore, RestoreState::Ready { until } | RestoreState::Temporary { until } if until.0 <= 0 || until.0 % 86_400_000 != 0)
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
            || matches!(self.restore, RestoreState::Ready { until } | RestoreState::Temporary { until } if now < until)
    }

    /// Preserve the exact old serialization for the CAS, including a pending upload identity.
    pub fn update(
        &self,
        bucket: &Bucket,
        row: &ObjectVersionRow,
        lifecycle: Option<String>,
    ) -> Result<Mutation, MetaError> {
        self.checked_update(bucket, row, lifecycle, None)
    }

    /// Fence both first-time expiry and a retry after an interrupted exchange.
    pub fn claim_expiry(
        &self,
        bucket: &Bucket,
        row: &ObjectVersionRow,
        now: Timestamp,
    ) -> Result<Mutation, MetaError> {
        let mut next = self.clone();
        next.restore = RestoreState::Expired;
        next.checked_update(bucket, row, None, Some(now))
    }

    fn checked_update(
        &self,
        bucket: &Bucket,
        row: &ObjectVersionRow,
        lifecycle: Option<String>,
        reclaim_at: Option<Timestamp>,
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
            reclaim_at,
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
        if let Some(now) = self.reclaim_at {
            let old = previous.ok_or(MetaError::Integrity)?;
            let due = match old.restore {
                RestoreState::Temporary { until } => until <= now,
                RestoreState::Expired => true,
                RestoreState::None
                | RestoreState::Ready { .. }
                | RestoreState::Pending { .. }
                | RestoreState::Restoring { .. } => false,
            };
            if !due
                || self.lifecycle.is_some()
                || next
                    != (ArchiveState {
                        restore: RestoreState::Expired,
                        ..old
                    })
            {
                return Err(MetaError::Integrity);
            }
            return Ok(next.class());
        }
        let allowed = match previous {
            None => self.lifecycle.is_some() && next.remote_version.is_none(),
            Some(old) if old.target != next.target || old.remote_key != next.remote_key => false,
            Some(old) if old.remote_version.is_none() => {
                self.lifecycle.is_some()
                    && next.remote_version.is_some()
                    && next.restore == RestoreState::None
            }
            // Recheck the independent receipt on startup without granting read access.
            Some(old) if old == next => {
                self.lifecycle.is_none() || old.restore == RestoreState::None
            }
            Some(old) => {
                self.lifecycle.is_none()
                    && old.remote_version == next.remote_version
                    && old.restore.permits(next.restore)
            }
        };
        if !allowed {
            return Err(MetaError::Integrity);
        }
        Ok(next.class())
    }
}

impl RestoreState {
    fn permits(self, next: Self) -> bool {
        match (self, next) {
            (Self::Pending { days }, Self::Restoring { days: requested }) => days == requested,
            (Self::Ready { .. } | Self::Temporary { .. }, Self::None)
            | (Self::None | Self::Ready { .. }, Self::Pending { .. })
            | (Self::Expired | Self::Temporary { .. }, Self::Restoring { .. })
            | (Self::Pending { .. } | Self::Ready { .. }, Self::Ready { .. })
            | (Self::Restoring { .. } | Self::Temporary { .. }, Self::Temporary { .. }) => true,
            _ => false,
        }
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
