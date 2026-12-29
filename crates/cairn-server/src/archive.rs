//! Explicit-restore archive tier. Verified remote placement and restore control state are
//! Writer-owned. Keep the original durable file until eviction and offline recovery qualify.

use crate::config::{Config, ConfigError};
use crate::stack::AppStack;
use bytes::{Bytes, BytesMut};
use cairn_blob::hash::Hashers;
use cairn_lifecycle::{LifecycleRule, parse_lifecycle, transition_due};
use cairn_replication::{HttpS3Sink, S3SinkConfig};
use cairn_types::archive::{ArchiveState, MAX_ARCHIVE_BYTES, RestoreState, restore_expiry};
use cairn_types::{
    Bucket, BucketName, ChecksumSet, Clock, CompressionDescriptor, ConfigAspect, ListQuery,
    MetaError, MutationOutcome, ObjectVersionRow, SecretString, StorageClass, VersioningState,
};
use futures_util::StreamExt;
use sha2::{Digest, Sha256};

/// An offline restore detaches archive receipts. Do not allow it to promote an absent,
/// truncated, swapped or corrupt local payload. Called before manifest publication and on
/// every restore, including when the destination has no archive credentials.
pub(crate) fn verify_snapshot(
    db: &rusqlite::Connection,
    root: &std::path::Path,
) -> Result<(), String> {
    use cairn_types::storage::{
        INLINE_TRAILER_FIXED, OBJECT_METADATA_MAX_BYTES, ObjectMetadataRecord,
    };
    use std::io::Read;
    let invalid = || "snapshot lacks a verified local archive payload or receipt".to_owned();
    let mut stmt = db
        .prepare(
            "SELECT o.bucket_name, o.key, o.version_id, o.id, o.storage_path, o.size_logical,
                o.internal_blake3, r.cold_locator
         FROM object_versions o
         JOIN buckets b ON b.name=o.bucket_name
         LEFT JOIN archive_receipts r ON r.bucket_name=o.bucket_name
           AND r.incarnation_id=b.incarnation_id AND r.key=o.key AND r.version_id=o.version_id
           AND r.row_id=o.id AND r.storage_path=o.storage_path AND r.size_logical=o.size_logical
           AND r.internal_blake3=o.internal_blake3 AND r.cold_locator=o.cold_locator
           AND r.storage_class=o.storage_class
         WHERE o.cold_locator IS NOT NULL OR o.storage_class='cold_tier'",
        )
        .map_err(|_| invalid())?;
    let rows = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, u64>(5)?,
                r.get::<_, String>(6)?,
                r.get::<_, String>(7)?,
            ))
        })
        .map_err(|_| invalid())?;
    for row in rows {
        let (bucket, key, version, row_id, path, size, digest, _receipt) =
            row.map_err(|_| invalid())?;
        let (parent, leaf) = path.split_once('/').ok_or_else(invalid)?;
        if size > MAX_ARCHIVE_BYTES
            || parent != bucket
            || BucketName::parse(parent).is_err()
            || leaf.len() != 32
            || !leaf.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(invalid());
        }
        crate::ensure_directory_no_symlink(&root.join(parent), "archive bucket")?;
        let file = cairn_blob::open_readonly_nofollow(&root.join(&path)).map_err(|_| invalid())?;
        let bound = size + (OBJECT_METADATA_MAX_BYTES + INLINE_TRAILER_FIXED) as u64;
        let mut bytes = Vec::new();
        file.take(bound + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| invalid())?;
        let suffix = bytes.get(size as usize..).ok_or_else(invalid)?;
        let (record, len) = ObjectMetadataRecord::decode_inline_suffix(suffix)
            .map_err(|_| invalid())?
            .ok_or_else(invalid)?;
        if bytes.len() as u64 > bound
            || len != size
            || record.size_logical != size
            || record.size_physical != size
            || record.storage_path.as_str() != path
            || record.is_staged()
            || record.is_delete_marker
            || record.sse_descriptor.is_some()
            || record.compression != CompressionDescriptor::Uncompressed
            || record.multipart_parts.is_some()
            || record.bucket.as_str() != bucket
            || record.key.as_str() != key
            || record.row_id != row_id
            || record.version_id.as_str() != version
            || record.internal_blake3.as_ref() != Some(&digest)
        {
            return Err(invalid());
        }
        let mut hash = Hashers::new_for_assembly(&ChecksumSet::default(), false);
        hash.update(&bytes[..size as usize]);
        if hash.finalize().internal_blake3 != Some(digest) {
            return Err(invalid());
        }
    }
    Ok(())
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Settings {
    endpoint: String,
    bucket: String,
    region: String,
    access_key: String,
    secret: SecretString,
    ca_path: Option<std::path::PathBuf>,
}

/// Treat the entire configuration as sensitive, including parse errors and URLs.
pub(crate) fn settings(config: &Config) -> Result<Option<Settings>, ConfigError> {
    let Some(raw) = &config.archive_target else {
        return Ok(None);
    };
    let invalid = || {
        ConfigError::Invalid("CAIRN_ARCHIVE_TARGET requires a verified HTTPS origin, bucket, region, access_key and secret".into())
    };
    let settings: Settings = serde_json::from_str(raw.expose_secret()).map_err(|_| invalid())?;
    let uri = settings
        .endpoint
        .parse::<http::Uri>()
        .map_err(|_| invalid())?;
    if uri.scheme_str() != Some("https")
        || uri.authority().is_none_or(|v| v.as_str().contains('@'))
        || uri.host().is_none_or(str::is_empty)
        || uri.query().is_some()
        || !matches!(uri.path(), "" | "/")
        || settings.endpoint.contains('#')
        || BucketName::parse(&settings.bucket).is_err()
        || settings.region.is_empty()
        || !settings
            .region
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        || settings.access_key.trim().is_empty()
        || settings.secret.is_empty()
    {
        return Err(invalid());
    }
    cairn_net::validate_endpoint(
        &settings.endpoint,
        &cairn_net::GuardConfig::new(config.allow_internal_endpoints),
    )
    .map_err(|_| invalid())?;
    Ok(Some(settings))
}

pub(crate) struct Archive {
    pub(crate) target: String,
    bucket: String,
    sink: HttpS3Sink,
}

/// No provider response body, URL, credentials or key names enter logs or labels.
#[derive(Debug, Clone, Copy)]
enum Failure {
    Metadata,
    Destination,
    Source,
    Remote,
    Integrity,
    Superseded,
}

impl From<MetaError> for Failure {
    fn from(_: MetaError) -> Self {
        Self::Metadata
    }
}

impl From<cairn_types::ReplicationError> for Failure {
    fn from(_: cairn_types::ReplicationError) -> Self {
        Self::Remote
    }
}

impl Archive {
    pub(crate) fn open(config: &Config) -> Result<Option<Self>, String> {
        let Some(settings) = settings(config).map_err(|e| e.to_string())? else {
            return Ok(None);
        };
        // Pin identity across credential rotation. An endpoint/bucket change must never
        // redirect an existing restore or retry, even if the same operator owns both.
        let endpoint = settings.endpoint.trim_end_matches('/').to_ascii_lowercase();
        let target = hex::encode(Sha256::digest(format!(
            "{endpoint}\n{}\n{}",
            settings.bucket, settings.region
        )));
        let sink = HttpS3Sink::new(
            S3SinkConfig {
                endpoint,
                dest_bucket: settings.bucket.clone(),
                dest_buckets: Default::default(),
                region: settings.region,
                access_key_id: settings.access_key,
                secret_access_key: settings.secret,
                ca_cert_path: settings.ca_path,
                ca_cert_pem: None,
                insecure_skip_verify: false,
                allow_internal_endpoints: config.allow_internal_endpoints,
                allow_plaintext_sse_over_http: false,
                reject_ttl_objects: true,
            },
            config.replication_sink_runtime(),
        )
        .map_err(|_| "cannot initialize CAIRN_ARCHIVE_TARGET".to_owned())?;
        Ok(Some(Self {
            target,
            bucket: settings.bucket,
            sink,
        }))
    }

    /// One task, one bounded object at a time. No extra workers, background queue, or network
    /// operations under a Writer transaction. Claim loss and restarts reuse the reserved key.
    pub(crate) async fn run(&self, stack: &AppStack, buckets: &[Bucket], clock: &dyn Clock) {
        if let Some(overlay) = &stack.overlay
            && overlay.drain().await.is_err()
        {
            tracing::warn!("archive pass deferred: index fold unavailable");
            return;
        }
        for bucket in buckets {
            if bucket.name.as_str() == self.bucket {
                continue;
            }
            if let Err(reason) = self.scan_bucket(stack, bucket, clock).await {
                tracing::warn!(?reason, "archive scan incomplete");
            }
        }
    }

    async fn scan_bucket(
        &self,
        stack: &AppStack,
        bucket: &Bucket,
        clock: &dyn Clock,
    ) -> Result<(), Failure> {
        let doc = stack
            .meta
            .get_bucket_config(&bucket.name, ConfigAspect::Lifecycle)
            .await?;
        let rules = match &doc {
            Some(xml) => parse_lifecycle(xml.0.as_bytes()).map_err(|_| Failure::Metadata)?,
            None => Vec::new(),
        };
        let can_transition = bucket.versioning == VersioningState::Enabled
            && rules.iter().any(|rule| {
                rule.enabled
                    && rule
                        .actions
                        .iter()
                        .any(|a| matches!(a, cairn_lifecycle::Action::Transition(_)))
            })
            && stack
                .meta
                .get_bucket_config(&bucket.name, ConfigAspect::Replication)
                .await?
                .is_none()
            && stack
                .meta
                .get_bucket_config(&bucket.name, ConfigAspect::ReplicationTargets)
                .await?
                .is_none()
            && stack
                .meta
                .get_bucket_config(&bucket.name, ConfigAspect::ObjectLock)
                .await?
                .is_none();
        let mut query = ListQuery {
            limit: 256,
            ..Default::default()
        };
        loop {
            let page = stack.meta.list_versions(&bucket.name, &query).await?;
            for item in page.items {
                if item.is_delete_marker || item.version_id.is_null() || item.expire_at.is_some() {
                    continue;
                }
                // Transition filters never include tags. Preselect from the listing; the
                // exact row and any tag-dependent expiration are checked before reservation.
                if item.storage_class == StorageClass::Standard
                    && (!can_transition
                        || !item.is_latest
                        || item.size > MAX_ARCHIVE_BYTES
                        || !transition_due(
                            &rules,
                            item.key.as_str(),
                            item.size,
                            &[],
                            item.last_modified,
                            clock.now(),
                        ))
                {
                    continue;
                }
                let Some(row) = stack
                    .meta
                    .get_version(&bucket.name, &item.key, &item.version_id)
                    .await?
                else {
                    continue;
                };
                if row.id != item.row_id {
                    continue;
                }
                let rule = doc
                    .as_ref()
                    .filter(|_| can_transition)
                    .map(|doc| (doc.0.as_str(), rules.as_slice()));
                match self.process(stack, bucket, &row, rule, clock).await {
                    Ok(None) => {}
                    Ok(Some(action)) => {
                        metrics::counter!("cairn_archive_operations_total", "result" => action)
                            .increment(1);
                        metrics::counter!("cairn_archive_verified_bytes_total", "action" => action)
                            .increment(row.size_logical);
                    }
                    Err(reason) => {
                        metrics::counter!("cairn_archive_operations_total", "result" => "error")
                            .increment(1);
                        tracing::warn!(?reason, "archive operation deferred; retaining source");
                    }
                }
            }
            if !page.truncated {
                break;
            }
            if page.next_cursor.is_none()
                || (query.cursor == page.next_cursor
                    && query.version_id_marker == page.next_version_id_marker)
            {
                return Err(Failure::Metadata);
            }
            query.cursor = page.next_cursor;
            query.version_id_marker = page.next_version_id_marker;
        }
        Ok(())
    }

    async fn process(
        &self,
        stack: &AppStack,
        bucket: &Bucket,
        row: &ObjectVersionRow,
        rule: Option<(&str, &[LifecycleRule])>,
        clock: &dyn Clock,
    ) -> Result<Option<&'static str>, Failure> {
        let placement = ArchiveState::from_row(row)?;
        if placement.as_ref().is_some_and(|p| p.target != self.target) {
            return Err(Failure::Destination);
        }
        if !eligible(row) {
            return Ok(None);
        }
        if let Some(mut state) = placement.clone()
            && let Some(version) = &state.remote_version
        {
            let RestoreState::Pending { days } = state.restore else {
                return Ok(None);
            };
            let restored = self
                .sink
                .archive_get(&state.remote_key, version, row.size_logical)
                .await?;
            verify(row, &restored)?;
            // The retained local generation remains the backing file. Never mark it
            // readable just because the remote returned a successful response.
            if local_payload(stack, row).await? != restored {
                return Err(Failure::Integrity);
            }
            state.restore = RestoreState::Ready {
                until: restore_expiry(clock.now(), days)?,
            };
            publish(stack, bucket, row, &state, None).await?;
            return Ok(Some("restore"));
        }
        let Some((xml, rules)) = rule else {
            return Ok(None);
        };
        if !row.is_latest
            || row.replication_status.is_some()
            || !still_due(stack, row, rules, clock).await?
        {
            return Ok(None);
        }
        let mut reserved = row.clone();
        let (mut state, retry) = match placement {
            Some(state) => (state, true),
            None => {
                let state = ArchiveState {
                    target: self.target.clone(),
                    remote_key: format!("cairn-archive/v1/{}", uuid::Uuid::new_v4().simple()),
                    remote_version: None,
                    restore: RestoreState::None,
                };
                publish(stack, bucket, row, &state, Some(xml)).await?;
                reserved.cold_locator =
                    Some(serde_json::to_string(&state).map_err(|_| Failure::Metadata)?);
                (state, false)
            }
        };
        let existing = if retry {
            self.sink.archive_head(&state.remote_key).await?
        } else {
            None
        };
        let version = match existing {
            Some(v) => v,
            None => {
                let data = local_payload(stack, row).await?;
                self.sink.archive_put(&state.remote_key, data).await?
            }
        };
        let remote = self
            .sink
            .archive_get(&state.remote_key, &version, row.size_logical)
            .await?;
        verify(row, &remote)?;
        // Expiration may have become due while a slow remote was accepting the upload.
        if !still_due(stack, row, rules, clock).await? {
            return Ok(None);
        }
        state.remote_version = Some(version);
        publish(stack, bucket, &reserved, &state, Some(xml)).await?;
        Ok(Some("transition"))
    }
}

async fn still_due(
    stack: &AppStack,
    row: &ObjectVersionRow,
    rules: &[LifecycleRule],
    clock: &dyn Clock,
) -> Result<bool, Failure> {
    let tags = if rules.iter().any(|rule| !rule.filter.tags.is_empty()) {
        stack
            .meta
            .get_object_tags(&row.bucket, &row.key, &row.version_id)
            .await?
    } else {
        Vec::new()
    };
    Ok(transition_due(
        rules,
        row.key.as_str(),
        row.size_logical,
        &tags,
        row.updated_at,
        clock.now(),
    ))
}

fn eligible(row: &ObjectVersionRow) -> bool {
    !row.is_delete_marker
        && !row.version_id.is_null()
        && row.storage_path.is_some()
        && row.sse_descriptor.is_none()
        && row.compression == CompressionDescriptor::Uncompressed
        && row.expire_at.is_none()
        && row.multipart_parts.is_none()
        && row.size_logical <= MAX_ARCHIVE_BYTES
        && row.size_logical == row.size_physical
        && row.internal_blake3.is_some()
}

fn verify(row: &ObjectVersionRow, bytes: &[u8]) -> Result<(), Failure> {
    let mut hash = Hashers::new_for_assembly(&ChecksumSet::default(), false);
    hash.update(bytes);
    if bytes.len() as u64 != row.size_logical
        || row.internal_blake3.is_none()
        || hash.finalize().internal_blake3 != row.internal_blake3
    {
        return Err(Failure::Integrity);
    }
    Ok(())
}

async fn local_payload(stack: &AppStack, row: &ObjectVersionRow) -> Result<Bytes, Failure> {
    if !eligible(row) {
        return Err(Failure::Source);
    }
    let path = row.storage_path.as_ref().ok_or(Failure::Source)?;
    let mut read = stack
        .blob
        .open_raw(
            path,
            None,
            cairn_types::blob::BlobCipher::KnownPlaintext,
            &row.compression,
            row.size_logical,
        )
        .await
        .map_err(|_| Failure::Source)?;
    let mut bytes = BytesMut::with_capacity(row.size_logical as usize);
    while let Some(chunk) = read.body.next().await {
        let chunk = chunk.map_err(|_| Failure::Source)?;
        if chunk.len() > row.size_logical as usize - bytes.len() {
            return Err(Failure::Integrity);
        }
        bytes.extend_from_slice(&chunk);
    }
    verify(row, &bytes)?;
    Ok(bytes.freeze())
}

async fn publish(
    stack: &AppStack,
    bucket: &Bucket,
    row: &ObjectVersionRow,
    state: &ArchiveState,
    lifecycle: Option<&str>,
) -> Result<(), Failure> {
    // Another PUT may have acknowledged after this pass took its listing. Serialize
    // only the projection with that key's fold, never the network transfer.
    let _stripe = if let Some(overlay) = &stack.overlay {
        let stripe = overlay.stripe(&bucket.name, &row.key).await;
        overlay.wait_key(bucket, &row.key).await?;
        Some(stripe)
    } else {
        None
    };
    let mutation = state.update(bucket, row, lifecycle.map(str::to_owned))?;
    match stack.meta.submit(mutation).await? {
        MutationOutcome::StorageUpdated { applied: true } => Ok(()),
        MutationOutcome::StorageUpdated { applied: false } => Err(Failure::Superseded),
        _ => Err(Failure::Metadata),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target(endpoint: &str) -> Config {
        let document = serde_json::json!({
            "endpoint": endpoint, "region": "us-east-1", "bucket": "archive-dest",
            "access_key": "fixture", "secret": "do-not-echo-this-value"
        });
        Config {
            archive_target: Some(document.to_string().into()),
            ..Config::default()
        }
    }

    #[test]
    fn archive_config_requires_a_guarded_tls_origin_and_redacts_rejections() {
        assert!(settings(&Config::default()).unwrap().is_none());
        assert!(
            settings(&target("https://archive.example.com"))
                .unwrap()
                .is_some()
        );
        for endpoint in [
            "http://archive.example.com",
            "https://archive.example.com/path",
            "https://127.0.0.1",
            "https://user:password@archive.example.com",
            "https://archive.example.com/?key=fixture",
        ] {
            let Err(error) = settings(&target(endpoint)) else {
                panic!("accepted {endpoint}")
            };
            assert!(!error.to_string().contains("do-not-echo"));
            assert!(!error.to_string().contains(endpoint));
        }
    }
}
