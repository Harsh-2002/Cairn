//! Conditional writes and exact-version reads for the archive worker.

use bytes::{Bytes, BytesMut};
use cairn_types::archive::MAX_ARCHIVE_BYTES;
use cairn_types::error::ReplicationError;
use cairn_types::id::BucketName;
use http::{HeaderMap, Method, Response, StatusCode};
use http_body_util::BodyExt;
use hyper::body::{Body, Incoming};

use super::{HttpS3Sink, RequestTarget, SignedPayload, classify_status};

const ARCHIVE_KEY_PREFIX: &str = "cairn-archive/v1/";
const VERSION_HEADER: &str = "x-amz-version-id";
// Match the persisted ArchiveState version ID limits without interpreting its contents.
const MAX_VERSION_BYTES: usize = 1024;

impl HttpS3Sink {
    /// Conditionally create a generated archive key and return the destination's new version ID.
    ///
    /// # Errors
    /// Requires a fixed archive bucket, verified HTTPS, and a body of at most 16 MiB. Returns an
    /// error unless the destination acknowledges the write with a non-null version ID.
    pub async fn archive_put(&self, key: &str, body: Bytes) -> Result<String, ReplicationError> {
        archive_size_limit(body.len() as u64)?;
        let headers = [("if-none-match".to_owned(), "*".to_owned())];
        self.archive_deadline(async {
            let response = self
                .send_archive_request(&Method::PUT, key, body, &[], &headers)
                .await?;
            require_ok(response.status())?;
            let version = response_version(response.headers())?.to_owned();
            // A successful PutObject has no body. Do not accept a success-looking error
            // document, or a response whose framing never completes.
            read_archive_body(response.into_body(), 0).await?;
            Ok(version)
        })
        .await
    }

    /// Read the exact opaque destination version of a generated archive key.
    ///
    /// # Errors
    /// Fails on a destination or transport error, a mismatched version, or a response body larger
    /// than `max_bytes`. The caller's read limit cannot exceed 16 MiB.
    pub async fn archive_get(
        &self,
        key: &str,
        version: &str,
        max_bytes: u64,
    ) -> Result<Bytes, ReplicationError> {
        archive_size_limit(max_bytes)?;
        validate_version(version)?;
        self.archive_deadline(async {
            let response = self
                .send_archive_request(
                    &Method::GET,
                    key,
                    Bytes::new(),
                    &[("versionId", version)],
                    &[],
                )
                .await?;
            require_ok(response.status())?;
            if response_version(response.headers())? != version {
                return Err(terminal("archive destination returned a different version"));
            }
            if response.headers().contains_key(http::header::CONTENT_RANGE) {
                return Err(terminal("archive destination returned partial content"));
            }
            read_archive_body(response.into_body(), max_bytes).await
        })
        .await
    }

    /// Find the current destination version after a potentially lost archive PUT acknowledgement.
    ///
    /// # Errors
    /// Returns `None` only for HTTP 404. A success must carry a non-null version ID; otherwise
    /// returns an error. The current version is only a candidate for exact-version read-back.
    pub async fn archive_head(&self, key: &str) -> Result<Option<String>, ReplicationError> {
        self.archive_deadline(async {
            let response = self
                .send_archive_request(&Method::HEAD, key, Bytes::new(), &[], &[])
                .await?;
            if response.status() == StatusCode::NOT_FOUND {
                return Ok(None);
            }
            require_ok(response.status())?;
            Ok(Some(response_version(response.headers())?.to_owned()))
        })
        .await
    }

    async fn archive_deadline<T>(
        &self,
        delivery: impl Future<Output = Result<T, ReplicationError>>,
    ) -> Result<T, ReplicationError> {
        tokio::time::timeout(self.runtime.delivery_timeout, delivery)
            .await
            .map_err(|_| {
                ReplicationError::Unavailable("archive destination deadline expired".to_owned())
            })?
    }

    async fn send_archive_request(
        &self,
        method: &Method,
        key: &str,
        body: Bytes,
        query: &[(&str, &str)],
        headers: &[(String, String)],
    ) -> Result<Response<Incoming>, ReplicationError> {
        if self.scheme != "https" || self.config.insecure_skip_verify {
            return Err(terminal("archive destination requires verified HTTPS"));
        }
        let bucket = &self.config.dest_bucket;
        if !self.config.dest_buckets.is_empty()
            || self.rule_dest_buckets.is_some()
            || BucketName::parse(bucket).is_err()
        {
            return Err(terminal("archive destination requires one fixed bucket"));
        }
        if !key.strip_prefix(ARCHIVE_KEY_PREFIX).is_some_and(|id| {
            id.len() == 32
                && id
                    .bytes()
                    .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
        }) {
            return Err(terminal("invalid generated archive key"));
        }
        let request = self
            .build_signed_payload_request(
                method,
                RequestTarget { bucket, key, query },
                SignedPayload::bytes(body),
                None,
                headers,
            )
            .map_err(|_| terminal("could not build archive request"))?;

        // Use the guarded client directly. No redirect or caller-controlled endpoint, header
        // forwarding, or remote diagnostics.
        self.client.request(request).await.map_err(|_| {
            ReplicationError::Unavailable("archive destination transport failed".to_owned())
        })
    }
}

fn terminal(message: &str) -> ReplicationError {
    ReplicationError::Terminal(message.to_owned())
}

fn require_ok(status: StatusCode) -> Result<(), ReplicationError> {
    if status == StatusCode::OK {
        Ok(())
    } else {
        // Do not read error bodies or echo status text/headers from a destination.
        Err(classify_status(status.as_u16(), ""))
    }
}

fn validate_version(version: &str) -> Result<(), ReplicationError> {
    if version.is_empty()
        || version == "null"
        || version.len() > MAX_VERSION_BYTES
        || !version.bytes().all(|byte| byte.is_ascii_graphic())
    {
        return Err(terminal("invalid archive version ID"));
    }
    Ok(())
}

fn response_version(headers: &HeaderMap) -> Result<&str, ReplicationError> {
    let values = headers.get_all(VERSION_HEADER);
    let mut versions = values.iter();
    let version = versions
        .next()
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| terminal("archive destination did not return a valid version ID"))?;
    if versions.next().is_some() {
        return Err(terminal(
            "archive destination returned multiple version IDs",
        ));
    }
    validate_version(version)?;
    Ok(version)
}

fn archive_size_limit(bytes: u64) -> Result<(), ReplicationError> {
    if bytes > MAX_ARCHIVE_BYTES {
        return Err(terminal("archive I/O limit exceeds 16 MiB"));
    }
    Ok(())
}

async fn read_archive_body(mut body: Incoming, max_bytes: u64) -> Result<Bytes, ReplicationError> {
    let advertised = body.size_hint().exact();
    let capacity = advertised.unwrap_or(max_bytes);
    if capacity > max_bytes {
        return Err(terminal("archive response exceeded its byte limit"));
    }
    let mut content = BytesMut::new();
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|_| {
            ReplicationError::Unavailable("archive response body read failed".to_owned())
        })?;
        if let Ok(data) = frame.into_data() {
            if data.len() as u64 > capacity - content.len() as u64 {
                return Err(terminal("archive response exceeded its byte limit"));
            }
            if content.is_empty() && !data.is_empty() {
                // Allocate once, no more than the advertised length or the caller's hard limit.
                content = BytesMut::with_capacity(capacity as usize);
            }
            content.extend_from_slice(&data);
        }
    }
    if advertised.is_some_and(|length| length != content.len() as u64) {
        return Err(terminal(
            "archive response length did not match its framing",
        ));
    }
    Ok(content.freeze())
}

#[cfg(test)]
mod tests;
