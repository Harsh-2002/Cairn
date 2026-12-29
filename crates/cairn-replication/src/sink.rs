//! [`HttpS3Sink`] — a production [`ReplicationSink`] that ships objects to a remote
//! S3-compatible endpoint over HTTP(S) with SigV4-signed requests (ARCH 20.2).
//!
//! The engine drives this sink exactly like the test double: [`put_object`](HttpS3Sink::put_object)
//! `PUT`s the replicated body to `{endpoint}/{dest_bucket}/{key}`, carrying the content type,
//! the user metadata as `x-amz-meta-*` headers, and the `x-amz-meta-cairn-replica: true`
//! loop-prevention marker (so a destination that itself replicates back to us recognizes the
//! object as a replica and never re-ships it). [`delete_marker`](HttpS3Sink::delete_marker)
//! `DELETE`s the same path.
//!
//! Every request is signed with SigV4 using `cairn_auth`'s signing primitives
//! (`signing_key`/`canonical_request`/`string_to_sign`/`compute_signature`), with
//! `x-amz-content-sha256` set to the SHA-256 of the exact logical range. Hashing and sending
//! reopen the same immutable source version in two bounded passes. Small objects use one PUT;
//! larger objects use sequential multipart requests. One process-wide weighted budget accounts
//! for source decoding and control buffers through [`ReplicationSinkRuntime`].
//!
//! One wall-clock delivery deadline covers request upload, response head, and the bounded response
//! drain. Non-success diagnostics retain at most [`MAX_RESPONSE_DIAGNOSTIC_BYTES`] including an
//! explicit truncation marker, so a stalled or hostile destination cannot pin or OOM a worker.
//!
//! ## Error classification
//! Network failures and `5xx` responses are [`ReplicationError::Unavailable`]; `4xx` responses
//! are [`ReplicationError::Terminal`] except `408 Request Timeout` and `429 Too Many Requests`,
//! which are transient and therefore retryable. The engine's outbox machinery turns a retryable
//! failure into a backed-off re-attempt and a terminal one into operator-visible failure.
//!
//! ## Transport
//! The sink uses a `hyper-util` legacy client over a `hyper-rustls` [`HttpsConnector`] built with
//! `.https_or_http()`, so the **same** client serves both `http://` and `https://` endpoints:
//! plaintext endpoints connect directly, TLS endpoints negotiate rustls (aws-lc-rs provider).
//! There is no longer an https-rejection at construction (ARCH 20.2).
//!
//! ## TLS trust
//! Which root anchors a `https://` endpoint is verified against is per-target
//! ([`S3SinkConfig::ca_cert_path`] and [`S3SinkConfig::insecure_skip_verify`]):
//! * a custom **CA path** builds a [`RootCertStore`](rustls::RootCertStore) from that PEM bundle
//!   and trusts exactly those anchors — the way to replicate to a peer with a private CA;
//! * **`insecure_skip_verify`** installs a no-op [`ServerCertVerifier`] that accepts any
//!   certificate and logs a loud warning — for testing against a self-signed endpoint only;
//! * otherwise the built-in **webpki roots** are used, as before.
//!
//! `hyper-rustls` has no `.dangerous()` shortcut, so both non-default cases go through
//! [`HttpsConnectorBuilder::with_tls_config`](hyper_rustls::HttpsConnectorBuilder::with_tls_config)
//! with a hand-built [`ClientConfig`](rustls::ClientConfig).
//!
//! ## Per-source destination routing
//! A single sink can replicate many source buckets to many destination buckets. [`S3SinkConfig`]
//! carries a `source -> dest` [`HashMap`](std::collections::HashMap) plus a `dest_bucket` default;
//! [`HttpS3Sink::dest_for`] resolves the destination bucket for a given source bucket, falling
//! back to the default when the source has no explicit mapping. The [`BucketRoutedSink`] entry
//! points carry the source bucket so the destination is chosen per request. Constructing a sink
//! with an empty map and a single `dest_bucket` reproduces the original node->node behaviour.
//!
//! [`HttpsConnector`]: hyper_rustls::HttpsConnector
//! [`BucketRoutedSink`]: crate::BucketRoutedSink

use base64::Engine as _;
use cairn_auth::{canonical_request, compute_signature, sha256_hex, signing_key, string_to_sign};
use cairn_types::SecretString;
use cairn_types::blob::ReadBufferLease;
use cairn_types::error::ReplicationError;
use cairn_types::id::{BucketName, ObjectKey, VersionId};
use cairn_types::object::{ChecksumAlgorithm, MultipartPartRecord, StorageClass};
use cairn_types::replication::ReplicatedObject;
use cairn_types::time::Timestamp;
use cairn_types::traits::Clock;
use futures_util::StreamExt;
use http::{Method, Request, Uri};
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::Incoming;
use hyper_rustls::HttpsConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::aws_lc_rs;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

mod archive;

/// The S3 service name in the SigV4 credential scope.
const SERVICE: &str = "s3";
/// The loop-prevention metadata key (sent as `x-amz-meta-cairn-replica`).
const REPLICA_MARKER_KEY: &str = "cairn-replica";
/// The source version-id metadata key (sent as `x-amz-meta-cairn-replica-version-id`). The
/// destination preserves this exact version id so a version has the same identity on every node and
/// re-delivery is an idempotent upsert (AWS S3 CRR semantics, ARCH 20.4).
const REPLICA_VERSION_ID_KEY: &str = "cairn-replica-version-id";
/// The source ACL metadata key (sent as `x-amz-meta-cairn-replica-acl`), carrying the object's ACL
/// as base64 of its JSON so the destination version reproduces the source's grants (ARCH 20.4). Sent
/// only when the rule replicates an ACL; base64 keeps the JSON's structural characters out of the
/// header value. The destination applies it fail-open (a malformed value is ignored, never a 4xx).
const REPLICA_ACL_KEY: &str = "cairn-replica-acl";

/// Objects up to this logical size use a single streaming PUT; larger objects use multipart.
pub const SINGLE_PUT_MAX_BYTES: u64 = 64 * 1024 * 1024;
/// Default process-wide budget for source decoder, queued-frame and wire buffers.
pub const DEFAULT_REPLICATION_BUFFER_BUDGET_BYTES: u64 = 2 * 1024 * 1024 * 1024;
/// Upper bound on the configured shared buffer allowance (128 GiB).
pub const MAX_REPLICATION_BUFFER_BUDGET_BYTES: u64 = 128 * 1024 * 1024 * 1024;
/// Default wall-clock deadline for one destination delivery, including request upload, response
/// head, and the bounded response-body drain.
pub const DEFAULT_REPLICATION_DELIVERY_TIMEOUT_SECS: u64 = 3_600;
/// Upper validation bound for a destination delivery deadline. Even an operator typo cannot let a
/// configured peer retain a worker for longer than one day.
pub const MAX_REPLICATION_DELIVERY_TIMEOUT_SECS: u64 = 86_400;
/// Maximum bytes retained from a non-success response for operator diagnostics, including the
/// truncation marker. The peer controls this body, so this is a security boundary rather than a
/// display preference.
pub const MAX_RESPONSE_DIAGNOSTIC_BYTES: usize = 8 * 1024;
const DIAGNOSTIC_TRUNCATED_SUFFIX: &str = " …[truncated]";
const DIAGNOSTIC_READ_ERROR_SUFFIX: &str = " …[body read failed]";
const DIAGNOSTIC_SUFFIX_RESERVE: usize = 32;

/// Process-wide resources shared by every production replication sink.
///
/// Cloning this value preserves the same weighted byte semaphore. The server constructs exactly one
/// instance and threads clones through every env, named, and stored-target sink, so worker count and
/// destination fan-out cannot multiply the configured memory allowance. The delivery timeout is
/// carried alongside the budget to make it a required part of every construction path.
#[derive(Clone)]
pub struct ReplicationSinkRuntime {
    buffer_budget: Arc<Semaphore>,
    buffer_budget_bytes: u64,
    delivery_timeout: Duration,
}

impl std::fmt::Debug for ReplicationSinkRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReplicationSinkRuntime")
            .field("buffer_budget_bytes", &self.buffer_budget_bytes)
            .field("delivery_timeout", &self.delivery_timeout)
            .finish_non_exhaustive()
    }
}

impl ReplicationSinkRuntime {
    /// Build the shared runtime limits.
    ///
    /// # Errors
    /// Returns [`ReplicationError::Terminal`] when either limit is zero, exceeds its documented
    /// ceiling, or cannot be represented by Tokio's semaphore on this target architecture.
    pub fn new(
        buffer_budget_bytes: u64,
        delivery_timeout: Duration,
    ) -> Result<Self, ReplicationError> {
        if !(1..=MAX_REPLICATION_BUFFER_BUDGET_BYTES).contains(&buffer_budget_bytes) {
            return Err(ReplicationError::Terminal(format!(
                "replication buffer budget must be between 1 and \
                 {MAX_REPLICATION_BUFFER_BUDGET_BYTES} bytes"
            )));
        }
        let permits = usize::try_from(buffer_budget_bytes).map_err(|_| {
            ReplicationError::Terminal(
                "replication buffer budget does not fit this target architecture".to_owned(),
            )
        })?;
        if permits > Semaphore::MAX_PERMITS {
            return Err(ReplicationError::Terminal(format!(
                "replication buffer budget exceeds this runtime's {}-byte semaphore ceiling",
                Semaphore::MAX_PERMITS
            )));
        }
        if delivery_timeout.is_zero()
            || delivery_timeout > Duration::from_secs(MAX_REPLICATION_DELIVERY_TIMEOUT_SECS)
        {
            return Err(ReplicationError::Terminal(format!(
                "replication delivery timeout must be between 1ns and \
                 {MAX_REPLICATION_DELIVERY_TIMEOUT_SECS} seconds"
            )));
        }
        Ok(Self {
            buffer_budget: Arc::new(Semaphore::new(permits)),
            buffer_budget_bytes,
            delivery_timeout,
        })
    }

    /// Reserve the declared source-buffer allowance before reading any source byte. Tokio's semaphore is
    /// weighted and fair; the owned permit releases on every success, error, timeout, or task
    /// cancellation path.
    async fn reserve_buffer(
        &self,
        object_bytes: u64,
    ) -> Result<Option<OwnedSemaphorePermit>, ReplicationError> {
        if object_bytes > self.buffer_budget_bytes {
            return Err(ReplicationError::Terminal(format!(
                "source read buffers need {object_bytes} bytes, larger than the configured \
                 {}-byte process-wide replication buffer budget",
                self.buffer_budget_bytes
            )));
        }
        if object_bytes == 0 {
            return Ok(None);
        }
        // One source reader is bounded well below u32 by the trusted CRNB index/block ceilings.
        let permits = u32::try_from(object_bytes).map_err(|_| {
            ReplicationError::Terminal(
                "source buffer allowance cannot be represented by the replication byte budget"
                    .to_owned(),
            )
        })?;
        self.buffer_budget
            .clone()
            .acquire_many_owned(permits)
            .await
            .map(Some)
            .map_err(|_| {
                ReplicationError::Retryable(
                    "process-wide replication buffer budget closed".to_owned(),
                )
            })
    }
}

/// Connection parameters for a remote S3-compatible replication destination.
#[derive(Debug, Clone)]
pub struct S3SinkConfig {
    /// The endpoint base URL, e.g. `http://s3.us-east-1.example.com:9000` or
    /// `https://s3.example.com`. Path-style addressing is used: requests target
    /// `{endpoint}/{dest_bucket}/{key}`. Both `http://` and `https://` are supported.
    pub endpoint: String,
    /// The default destination bucket (path-style), used for any source bucket not present in
    /// [`dest_buckets`](Self::dest_buckets). With an empty map this is the single fixed
    /// destination (the original node->node behaviour).
    pub dest_bucket: String,
    /// Per-source-bucket destination overrides (`source bucket name -> dest bucket name`),
    /// resolved from each bucket's stored replication rule. A source bucket absent from the map
    /// replicates to [`dest_bucket`](Self::dest_bucket).
    pub dest_buckets: HashMap<String, String>,
    /// The SigV4 signing region.
    pub region: String,
    /// The destination access-key id.
    pub access_key_id: String,
    /// The destination secret access key.
    pub secret_access_key: SecretString,
    /// An optional PEM bundle of CA certificates to trust for a `https://` endpoint, instead of
    /// the built-in webpki roots. Use this to replicate to a peer that presents a certificate
    /// signed by a private CA. Ignored for `http://` endpoints. Mutually exclusive with
    /// [`insecure_skip_verify`](Self::insecure_skip_verify).
    pub ca_cert_path: Option<PathBuf>,
    /// An optional CA certificate **as PEM text** (rather than a file path) to trust for a
    /// `https://` endpoint. Used by per-bucket replication targets configured through the console,
    /// where the operator pastes the peer's CA/self-signed certificate. Takes precedence over
    /// [`ca_cert_path`](Self::ca_cert_path); mutually exclusive with `insecure_skip_verify`.
    pub ca_cert_pem: Option<String>,
    /// When true, the server certificate of a `https://` endpoint is **not** verified: any
    /// certificate is accepted. This is dangerous and defeats TLS authentication; it exists only
    /// for testing against a self-signed endpoint and emits a loud warning when used.
    pub insecure_skip_verify: bool,
    /// When true, the SSRF guard is disabled for this sink — the endpoint may resolve to a loopback,
    /// private, or link-local address. Sourced from the server-global `CAIRN_ALLOW_INTERNAL_ENDPOINTS`
    /// and needed to replicate to an on-prem peer on a private network. Default (`false`) refuses
    /// internal addresses so a target can't be pointed at the node's own loopback or the metadata
    /// service. See [`cairn_net`].
    pub allow_internal_endpoints: bool,
    /// Whether an object the CLIENT asked us to encrypt (SSE-S3 / SSE-KMS) may be shipped — as
    /// **plaintext**, which is what replication ships — to an `http://` endpoint.
    ///
    /// Sourced from `CAIRN_REPLICATION_ALLOW_PLAINTEXT_SSE_OVER_HTTP`. Default `false`: such an
    /// object is refused with [`ReplicationError::Unavailable`], so it is rescheduled (no attempt
    /// budget consumed) and ships by itself once the endpoint moves to `https://` or the operator
    /// opts in. Transparent at-rest encryption (`SseMode::AtRest`) is NOT gated — it is an operator
    /// storage property, not a client contract.
    ///
    /// This gate exists because resolving the source DEK is *new*: before it, a client-encrypted
    /// object either never replicated or replicated as raw ciphertext, so its plaintext had never
    /// been on an unauthenticated link. Turning that on silently would be a security regression
    /// introduced by a correctness fix.
    pub allow_plaintext_sse_over_http: bool,
    /// Refuse to replicate an object carrying an active TTL (per-target fail-closed mode).
    pub reject_ttl_objects: bool,
}

/// A production replication sink issuing SigV4-signed S3 requests to a remote endpoint over
/// HTTP or HTTPS. Implements [`BucketRoutedSink`](crate::BucketRoutedSink), choosing the
/// destination bucket per request from the source bucket.
pub struct HttpS3Sink {
    config: S3SinkConfig,
    /// Optional strict per-rule destination map (`(source bucket, rule id) -> dest bucket`).
    /// `Some` binds every legacy/env-routed entry to the exact destination named by its matching
    /// rule at enqueue time and fails closed for an unknown/missing rule, instead of falling back
    /// to a bucket-wide or default destination. `None` preserves fixed-target source-bucket routing.
    rule_dest_buckets: Option<HashMap<(String, String), String>>,
    /// Process-wide buffer admission and the per-delivery deadline. Every sink in the process must
    /// receive a clone of the same value; making it constructor-required prevents a target path
    /// from silently creating an independent budget.
    runtime: ReplicationSinkRuntime,
    /// The scheme of the endpoint (`http` or `https`), parsed once at construction. Reused when
    /// building each request URI so the connector dials the right transport.
    scheme: String,
    /// The scheme/authority of the endpoint, parsed once at construction (e.g. `s3.example.com:9000`).
    authority: String,
    /// The HTTP(S) client. The TLS-or-plaintext connector serves both schemes, and its HTTP layer
    /// rejects blocked literal hosts and resolves hostnames through the SSRF-guarded resolver.
    client: Client<HttpsConnector<cairn_net::GuardedHttpConnector>, WireBody>,
    /// The clock supplying the SigV4 request time; injected so signing is deterministic in tests.
    clock: Arc<dyn Clock>,
}

impl std::fmt::Debug for HttpS3Sink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpS3Sink")
            .field("endpoint", &self.config.endpoint)
            .field("dest_bucket", &self.config.dest_bucket)
            .field("dest_buckets", &self.config.dest_buckets)
            .field("region", &self.config.region)
            .field("access_key_id", &self.config.access_key_id)
            .field("runtime", &self.runtime)
            .finish_non_exhaustive()
    }
}

impl HttpS3Sink {
    /// Construct a sink from the destination connection parameters, using the operating-system
    /// wall clock for request signing.
    ///
    /// # Errors
    /// Returns [`ReplicationError::Terminal`] if the endpoint URL is malformed or names a scheme
    /// other than `http`/`https`; a misconfiguration is a permanent, operator-actionable problem,
    /// not a transient one.
    pub fn new(
        config: S3SinkConfig,
        runtime: ReplicationSinkRuntime,
    ) -> Result<Self, ReplicationError> {
        Self::with_clock(config, runtime, Arc::new(SystemClock))
    }

    /// Construct a sink with an injected [`Clock`]. Tests pass a fixed clock so the signed
    /// request is byte-for-byte deterministic.
    ///
    /// # Errors
    /// As [`HttpS3Sink::new`].
    pub fn with_clock(
        config: S3SinkConfig,
        runtime: ReplicationSinkRuntime,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, ReplicationError> {
        let uri: Uri = config
            .endpoint
            .parse()
            .map_err(|e| ReplicationError::Terminal(format!("invalid endpoint URL: {e}")))?;
        let scheme = match uri.scheme_str() {
            // Both schemes are served by the same TLS-or-plaintext connector below.
            Some(s @ ("http" | "https")) => s.to_owned(),
            other => {
                return Err(ReplicationError::Terminal(format!(
                    "unsupported endpoint scheme: {other:?}"
                )));
            }
        };
        let authority = uri
            .authority()
            .map(ToString::to_string)
            .ok_or_else(|| ReplicationError::Terminal("endpoint URL has no host".to_owned()))?;

        // One connector serves both transports: `.https_or_http()` dials plaintext for `http://`
        // and negotiates rustls for `https://`. `enable_http1()` matches the HTTP/1.1 protocol the
        // legacy client speaks. The TLS trust source is per-target (CA path / skip-verify /
        // webpki); see `build_tls_connector`. The HTTP layer dials through the SSRF-guarded connector
        // so a target that names or resolves to a loopback/private/metadata address is refused at
        // connect time (ARCH 27), unless the operator set `allow_internal_endpoints`.
        let builder = build_tls_connector_builder(&config)?;
        let guard = cairn_net::GuardConfig::new(config.allow_internal_endpoints);
        let https = builder
            .https_or_http()
            .enable_http1()
            .wrap_connector(cairn_net::guarded_http_connector(guard));
        let client = Client::builder(TokioExecutor::new()).build(https);

        Ok(Self {
            config,
            rule_dest_buckets: None,
            runtime,
            scheme,
            authority,
            client,
            clock,
        })
    }

    /// Bind this sink to exact per-rule destinations. Once set, every routed entry resolves its
    /// `(source bucket, rule id)` pair and fails closed when the rule is missing instead of using
    /// the source-bucket or default destination.
    #[must_use]
    pub fn with_rule_destinations(
        mut self,
        destinations: HashMap<(String, String), String>,
    ) -> Self {
        self.rule_dest_buckets = Some(destinations);
        self
    }

    /// Resolve the destination bucket for one outbox entry by its source bucket and stamped rule
    /// id. Under strict rule routing a missing rule is `Unavailable` (config read/parse failure or
    /// stale entry) so work stays owed/retries rather than shipping to the wrong destination.
    fn dest_for_rule(
        &self,
        source_bucket: &str,
        rule_id: &str,
    ) -> Result<String, ReplicationError> {
        match &self.rule_dest_buckets {
            Some(destinations) => destinations
                .get(&(source_bucket.to_owned(), rule_id.to_owned()))
                .cloned()
                .ok_or_else(|| {
                    ReplicationError::Unavailable(format!(
                        "no replication destination for rule {rule_id:?} of source bucket \
                         {source_bucket:?}"
                    ))
                }),
            None => Ok(self.dest_for(source_bucket).to_owned()),
        }
    }

    /// Whether a saved remote multipart destination still matches this sink's endpoint and a
    /// currently configured destination bucket, used by a router to pick the owning cleanup sink.
    #[must_use]
    pub fn matches_remote_cleanup_destination(
        &self,
        destination: &cairn_types::replication_upload::RemoteMultipartDestination,
    ) -> bool {
        self.destination_matches(destination)
    }

    /// Whether an existing remote multipart destination still matches this sink's configured
    /// endpoint and a current route (fixed target or any strict per-rule destination for the bucket).
    fn destination_matches(
        &self,
        destination: &cairn_types::replication_upload::RemoteMultipartDestination,
    ) -> bool {
        if destination.endpoint != self.config.endpoint {
            return false;
        }
        match &self.rule_dest_buckets {
            Some(destinations) => destinations.iter().any(|((bucket, _), dest)| {
                bucket == destination.bucket.as_str() && dest == &destination.destination_bucket
            }),
            None => destination.destination_bucket == self.dest_for(destination.bucket.as_str()),
        }
    }

    /// Resolve the destination bucket for a source bucket: the per-source override if one is
    /// configured, otherwise the default [`dest_bucket`](S3SinkConfig::dest_bucket).
    #[must_use]
    pub fn dest_for(&self, source_bucket: &str) -> &str {
        self.config
            .dest_buckets
            .get(source_bucket)
            .map_or(self.config.dest_bucket.as_str(), String::as_str)
    }

    /// Build the canonical, percent-encoded request path `/{dest_bucket}/{key}` (S3 path-style).
    fn request_path(&self, dest_bucket: &str, key: &str) -> String {
        let mut path = String::from("/");
        path.push_str(&uri_encode_path(dest_bucket));
        path.push('/');
        path.push_str(&uri_encode_path(key));
        path
    }

    /// Sign and send one request to `dest_bucket`, classifying the outcome into the sink error
    /// taxonomy.
    async fn send_signed(
        &self,
        method: &Method,
        dest_bucket: &str,
        key: &str,
        body: bytes::Bytes,
        content_type: Option<&str>,
        user_headers: &[(String, String)],
    ) -> Result<(), ReplicationError> {
        let request =
            self.build_signed_request(method, dest_bucket, key, body, content_type, user_headers)?;

        // One wall-clock deadline encloses the upload, waiting for the response head, and the
        // bounded body drain. A peer that trickles bytes cannot reset it, and cancellation drops
        // the request body while the caller's RAII buffer reservation is still guaranteed to
        // release on return.
        let delivery = async {
            // A connection/transport failure means the destination node is unreachable: classify it
            // `Unavailable` so the entry retries without burning the terminal attempt budget (a
            // target that is down for hours then returns must auto-resume, not exhaust to terminal).
            let response = self
                .client
                .request(request)
                .await
                .map_err(|e| ReplicationError::Unavailable(format!("transport error: {e}")))?;

            let status = response.status();
            // PUT/DELETE success bodies are normally empty, but still drain them under the same
            // strict cap and deadline so a compromised peer cannot retain the connection or worker.
            let detail = read_bounded_diagnostic(response.into_body()).await;
            if status.is_success() {
                Ok(())
            } else {
                Err(classify_status(status.as_u16(), &detail))
            }
        };
        tokio::time::timeout(self.runtime.delivery_timeout, delivery)
            .await
            .map_err(|_| {
                ReplicationError::Unavailable(format!(
                    "destination delivery exceeded the {:?} deadline",
                    self.runtime.delivery_timeout
                ))
            })?
    }

    /// GET the replica of `key` from the destination bucket resolved for `source_bucket` and feed
    /// its body to `on_chunk` **as it arrives**, returning the total number of bytes read.
    ///
    /// This exists for the **operator audit** (`cairn replication audit --verify`), not for the
    /// drain path: replication never reads back what it wrote. It is the only way to answer "is the
    /// replica the right bytes?", because the corrupt-replica population left by the pre-release-X
    /// plaintext seam is invisible to any cheaper probe — the replica has exactly the right *length*
    /// (the engine requested `[0, size_logical)`, the plaintext length) and a multipart source lands
    /// as a single-part PUT, so neither `Content-Length` nor the ETag distinguishes a good replica
    /// from a garbage one. Only the bytes do.
    ///
    /// **The body is never resident.** The only question the audit asks of it is "does it hash to
    /// the source plaintext MD5?", and a digest is incremental — so this streams frame by frame into
    /// the caller's hasher and keeps a running byte count. Memory is O(1) regardless of object size;
    /// buffering an object of up to `max_bytes` in order to hash it would have made an audit the
    /// most likely thing on the node to OOM it, which is precisely what an audit must never be.
    /// `max_bytes` therefore bounds the **total bytes read**, not a buffer: a hostile or absurdly
    /// large body still terminates instead of streaming forever.
    ///
    /// # Errors
    /// [`ReplicationError::Unavailable`] on a transport failure or a 5xx/408/429;
    /// [`ReplicationError::NotFound`] on a 404 (an absent replica);
    /// [`ReplicationError::Terminal`] on any other non-2xx or when the body exceeds `max_bytes`.
    pub async fn stream_object(
        &self,
        source_bucket: &str,
        key: &str,
        max_bytes: u64,
        on_chunk: &mut (dyn FnMut(&[u8]) + Send),
    ) -> Result<u64, ReplicationError> {
        let delivery = self.stream_object_with_deadline(source_bucket, key, max_bytes, on_chunk);
        tokio::time::timeout(self.runtime.delivery_timeout, delivery)
            .await
            .map_err(|_| {
                ReplicationError::Unavailable(format!(
                    "destination delivery exceeded the {:?} deadline",
                    self.runtime.delivery_timeout
                ))
            })?
    }

    /// Inner read-back operation. The caller wraps this whole future in the one delivery deadline;
    /// keeping the timer outside this function makes it impossible for response progress to reset
    /// the wall-clock bound.
    async fn stream_object_with_deadline(
        &self,
        source_bucket: &str,
        key: &str,
        max_bytes: u64,
        on_chunk: &mut (dyn FnMut(&[u8]) + Send),
    ) -> Result<u64, ReplicationError> {
        let dest_bucket = self.dest_for(source_bucket).to_owned();
        let request = self.build_signed_request(
            &Method::GET,
            &dest_bucket,
            key,
            bytes::Bytes::new(),
            None,
            &[],
        )?;
        let response = self
            .client
            .request(request)
            .await
            .map_err(|e| ReplicationError::Unavailable(format!("transport error: {e}")))?;

        let status = response.status();
        let mut body = response.into_body();
        if !status.is_success() {
            let detail = read_bounded_diagnostic(body).await;
            return Err(classify_status(status.as_u16(), &detail));
        }

        // Frame loop, nothing retained: each frame is handed to the caller's digest and dropped.
        // The running total is checked BEFORE the frame is consumed, so the cap bounds what this
        // reads even when the destination's `Content-Length` lies (or is absent, on a chunked
        // response) — the header is never trusted for the bound.
        let mut read: u64 = 0;
        loop {
            let frame = match body.frame().await {
                Some(Ok(f)) => f,
                Some(Err(e)) => {
                    return Err(ReplicationError::Unavailable(format!(
                        "reading replica body: {e}"
                    )));
                }
                None => break,
            };
            if let Ok(data) = frame.into_data() {
                read = read.saturating_add(data.len() as u64);
                if read > max_bytes {
                    return Err(ReplicationError::Terminal(format!(
                        "replica body exceeds the {max_bytes}-byte verify read cap"
                    )));
                }
                on_chunk(&data);
            }
        }
        Ok(read)
    }

    /// Build the SigV4-signed wire request shared by every verb the sink issues.
    fn build_signed_request(
        &self,
        method: &Method,
        dest_bucket: &str,
        key: &str,
        body: bytes::Bytes,
        content_type: Option<&str>,
        user_headers: &[(String, String)],
    ) -> Result<Request<WireBody>, ReplicationError> {
        self.build_signed_payload_request(
            method,
            RequestTarget {
                bucket: dest_bucket,
                key,
                query: &[],
            },
            SignedPayload::bytes(body),
            content_type,
            user_headers,
        )
    }

    fn build_signed_payload_request(
        &self,
        method: &Method,
        target: RequestTarget<'_>,
        payload: SignedPayload,
        content_type: Option<&str>,
        user_headers: &[(String, String)],
    ) -> Result<Request<WireBody>, ReplicationError> {
        let now = self.clock.now();
        let amz_date = format_amz_datetime(now);
        let scope_date = &amz_date[..8];
        let payload_hash = payload.hash;
        let path = self.request_path(target.bucket, target.key);
        let mut query = target
            .query
            .iter()
            .map(|(key, value)| {
                (
                    uri_encode_path(key).replace('/', "%2F"),
                    uri_encode_path(value).replace('/', "%2F"),
                )
            })
            .collect::<Vec<_>>();
        query.sort();
        let query = query
            .iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect::<Vec<_>>()
            .join("&");

        // Assemble the headers that participate in (and accompany) the request. `host`,
        // `x-amz-content-sha256`, and `x-amz-date` are always signed; the content type and any
        // user-metadata headers join them. Names are lowercased for canonicalization.
        let mut signed: Vec<(String, String)> = vec![
            ("host".to_owned(), self.authority.clone()),
            ("x-amz-content-sha256".to_owned(), payload_hash.clone()),
            ("x-amz-date".to_owned(), amz_date.clone()),
        ];
        if let Some(ct) = content_type {
            signed.push(("content-type".to_owned(), ct.to_owned()));
        }
        for (name, value) in user_headers {
            signed.push((name.to_ascii_lowercase(), value.clone()));
        }
        signed.sort_by(|a, b| a.0.cmp(&b.0));

        let signed_names = signed
            .iter()
            .map(|(n, _)| n.as_str())
            .collect::<Vec<_>>()
            .join(";");

        let canonical = canonical_request(
            method.as_str(),
            &path,
            &query,
            &signed,
            &signed_names,
            &payload_hash,
        );
        let scope = format!("{scope_date}/{}/{SERVICE}/aws4_request", self.config.region);
        let sts = string_to_sign(&amz_date, &scope, &canonical);
        let key_bytes = signing_key(
            self.config.secret_access_key.expose_secret(),
            scope_date,
            &self.config.region,
            SERVICE,
        );
        let signature = compute_signature(&key_bytes, &sts);
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_names}, \
             Signature={signature}",
            self.config.access_key_id
        );

        // Build the wire request. The endpoint scheme and authority are reused; only the path
        // varies. The scheme (`http`/`https`) selects the transport the connector dials.
        let suffix = if query.is_empty() {
            String::new()
        } else {
            format!("?{query}")
        };
        let uri = format!("{}://{}{path}{suffix}", self.scheme, self.authority);
        let mut builder = Request::builder()
            .method(method.clone())
            .uri(&uri)
            .header(http::header::HOST, &self.authority)
            .header("x-amz-date", &amz_date)
            .header("x-amz-content-sha256", &payload_hash)
            .header(http::header::AUTHORIZATION, &authorization)
            .header(http::header::CONTENT_LENGTH, payload.len);
        if let Some(ct) = content_type {
            builder = builder.header(http::header::CONTENT_TYPE, ct);
        }
        for (name, value) in user_headers {
            builder = builder.header(name.as_str(), value);
        }
        builder
            .body(payload.body)
            .map_err(|e| ReplicationError::Terminal(format!("failed to build request: {e}")))
    }
}

/// Build an [`HttpS3Sink`] from an opened remote target (ARCH 20.5). The target supplies the
/// endpoint, region, destination bucket, and the unsealed credentials; `ca_path` /
/// `insecure_skip_verify` carry the per-target TLS-trust knobs. The resulting sink ships every
/// source bucket to the target's single `dest_bucket` (no per-source override map).
///
/// # Errors
/// Returns [`ReplicationError::Terminal`] if the endpoint URL is malformed or the TLS knobs
/// conflict (see [`HttpS3Sink::new`]).
pub fn sink_for_target(
    open: &crate::OpenTarget,
    allow_internal_endpoints: bool,
    allow_plaintext_sse_over_http: bool,
    runtime: ReplicationSinkRuntime,
) -> Result<HttpS3Sink, ReplicationError> {
    HttpS3Sink::new(
        S3SinkConfig {
            endpoint: open.endpoint.clone(),
            dest_bucket: open.dest_bucket.clone(),
            dest_buckets: HashMap::new(),
            region: open.region.clone(),
            access_key_id: open.access_key_id.clone(),
            secret_access_key: open.secret.clone(),
            ca_cert_path: None,
            ca_cert_pem: open.ca_cert_pem.clone(),
            insecure_skip_verify: open.insecure_skip_verify,
            allow_internal_endpoints,
            allow_plaintext_sse_over_http,
            reject_ttl_objects: open.reject_ttl_objects,
        },
        runtime,
    )
}

/// Build the `hyper-rustls` connector builder for a sink, selecting the TLS trust source from the
/// per-target knobs (ARCH 20.2):
///
/// * [`ca_cert_path`](S3SinkConfig::ca_cert_path) — trust exactly the CA anchors in that PEM file;
/// * [`insecure_skip_verify`](S3SinkConfig::insecure_skip_verify) — accept any certificate (logs a
///   loud warning);
/// * otherwise — the built-in webpki roots, the safe default.
///
/// The two non-default cases go through `with_tls_config` because `hyper-rustls` exposes no
/// `.dangerous()` shortcut. The returned builder is in the `WantsSchemes` state, identical to what
/// `with_webpki_roots()` produces, so the caller finishes it the same way for every variant.
fn build_tls_connector_builder(
    config: &S3SinkConfig,
) -> Result<
    hyper_rustls::HttpsConnectorBuilder<hyper_rustls::builderstates::WantsSchemes>,
    ReplicationError,
> {
    let base = hyper_rustls::HttpsConnectorBuilder::new();
    let custom_ca = config.ca_cert_pem.is_some() || config.ca_cert_path.is_some();
    if custom_ca && config.insecure_skip_verify {
        return Err(ReplicationError::Terminal(
            "a CA certificate and insecure_skip_verify are mutually exclusive".to_owned(),
        ));
    }
    if config.insecure_skip_verify {
        // A loud, operator-visible warning: skip-verify defeats TLS authentication entirely.
        tracing::warn!(
            endpoint = %config.endpoint,
            "replication TLS certificate verification DISABLED (insecure_skip_verify); the \
             destination's identity is NOT authenticated — use only for testing"
        );
        let verifier = Arc::new(NoVerification::new());
        let tls = ClientConfig::builder()
            .dangerous()
            .with_custom_certificate_verifier(verifier)
            .with_no_client_auth();
        return Ok(base.with_tls_config(tls));
    }
    // A pasted PEM certificate takes precedence over a file path; otherwise trust the built-in roots.
    let roots = if let Some(pem) = &config.ca_cert_pem {
        Some(load_roots_from_pem(
            pem.as_bytes(),
            "configured CA certificate",
        )?)
    } else if let Some(ca_path) = &config.ca_cert_path {
        Some(load_root_store(ca_path)?)
    } else {
        None
    };
    match roots {
        Some(roots) => {
            let tls = ClientConfig::builder()
                .with_root_certificates(roots)
                .with_no_client_auth();
            Ok(base.with_tls_config(tls))
        }
        None => Ok(base.with_webpki_roots()),
    }
}

/// Read a PEM bundle of CA certificates from `path` into a fresh [`RootCertStore`]. A missing or
/// unreadable file, or a bundle that yields no usable certificates, is a permanent misconfiguration
/// (terminal), not a transient failure.
fn load_root_store(path: &Path) -> Result<RootCertStore, ReplicationError> {
    let pem = std::fs::read(path).map_err(|e| {
        ReplicationError::Terminal(format!("reading CA bundle {}: {e}", path.display()))
    })?;
    load_roots_from_pem(&pem, &format!("CA bundle {}", path.display()))
}

/// Build a [`RootCertStore`] from PEM certificate text. `source` is a human-readable label used in
/// error messages (a file path or "configured CA certificate").
fn load_roots_from_pem(pem: &[u8], source: &str) -> Result<RootCertStore, ReplicationError> {
    let mut reader = std::io::BufReader::new(pem);
    let mut roots = RootCertStore::empty();
    let mut added = 0usize;
    for cert in rustls_pemfile::certs(&mut reader) {
        let cert =
            cert.map_err(|e| ReplicationError::Terminal(format!("parsing {source}: {e}")))?;
        roots
            .add(cert)
            .map_err(|e| ReplicationError::Terminal(format!("adding CA from {source}: {e}")))?;
        added += 1;
    }
    if added == 0 {
        return Err(ReplicationError::Terminal(format!(
            "{source} contained no certificates"
        )));
    }
    Ok(roots)
}

/// Read just enough of a destination response body to produce a useful diagnostic. The body is
/// controlled by the peer and may be chunked or endless, so stop at a fixed prefix and drop the
/// remainder. The encompassing delivery timeout lives at the call site and covers this entire
/// drain, including a peer that sends no frames or trickles forever.
async fn read_bounded_diagnostic(mut body: Incoming) -> String {
    let prefix_limit = MAX_RESPONSE_DIAGNOSTIC_BYTES.saturating_sub(DIAGNOSTIC_SUFFIX_RESERVE);
    let mut bytes = Vec::with_capacity(prefix_limit);
    let mut suffix = None;

    while let Some(frame) = body.frame().await {
        let frame = match frame {
            Ok(frame) => frame,
            Err(_) => {
                suffix = Some(DIAGNOSTIC_READ_ERROR_SUFFIX);
                break;
            }
        };
        let Ok(data) = frame.into_data() else {
            continue;
        };
        let remaining = prefix_limit.saturating_sub(bytes.len());
        if data.len() >= remaining {
            bytes.extend_from_slice(&data[..remaining]);
            // Treat an exactly-full prefix as truncated. Confirming EOF would let a chunked peer
            // pin the worker after it has already supplied all useful diagnostic bytes.
            suffix = Some(DIAGNOSTIC_TRUNCATED_SUFFIX);
            break;
        }
        bytes.extend_from_slice(&data);
    }

    let mut detail = String::from_utf8_lossy(&bytes).into_owned();
    // Invalid UTF-8 expands to the three-byte replacement character. Re-apply the byte ceiling to
    // the rendered string so malformed input cannot exceed the diagnostic budget after decoding.
    if detail.len() > prefix_limit {
        truncate_string_bytes(&mut detail, prefix_limit);
        suffix = Some(DIAGNOSTIC_TRUNCATED_SUFFIX);
    }
    if let Some(suffix) = suffix {
        let max_prefix = MAX_RESPONSE_DIAGNOSTIC_BYTES.saturating_sub(suffix.len());
        truncate_string_bytes(&mut detail, max_prefix);
        detail.push_str(suffix);
    }
    debug_assert!(detail.len() <= MAX_RESPONSE_DIAGNOSTIC_BYTES);
    detail
}

fn truncate_string_bytes(value: &mut String, max_bytes: usize) {
    if value.len() <= max_bytes {
        return;
    }
    let mut end = max_bytes;
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    value.truncate(end);
}

/// A [`ServerCertVerifier`] that accepts every certificate and signature without checking
/// anything. It backs [`insecure_skip_verify`](S3SinkConfig::insecure_skip_verify); installing it
/// is what makes TLS authentication a no-op, so it is constructed only on that explicit, warned
/// opt-in. Signature schemes are delegated to the aws-lc-rs provider (the one the sink's
/// `ClientConfig::builder()` uses) so the handshake still advertises a real, accepted set.
#[derive(Debug)]
struct NoVerification {
    schemes: Vec<SignatureScheme>,
}

impl NoVerification {
    fn new() -> Self {
        Self {
            schemes: aws_lc_rs::default_provider()
                .signature_verification_algorithms
                .supported_schemes(),
        }
    }
}

impl ServerCertVerifier for NoVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.schemes.clone()
    }
}

/// Classify a non-2xx HTTP status into the sink error taxonomy: `5xx` and the transient `408`/`429`
/// mean the destination is unavailable/overloaded (retry without consuming the attempt budget);
/// every other `4xx` is a per-request rejection and is terminal.
///
/// `404` gets its own **terminal** variant. The message below embeds the destination's response
/// body, so a caller asking "did the replica simply never land?" by string-matching `"404"` would
/// also match any other 4xx whose XML body happens to contain those digits — a request id, a key
/// name, a byte count. The status is the fact; carry it structurally.
fn classify_status(code: u16, detail: &str) -> ReplicationError {
    let msg = if detail.trim().is_empty() {
        format!("destination returned HTTP {code}")
    } else {
        format!("destination returned HTTP {code}: {}", detail.trim())
    };
    if code >= 500 || code == 408 || code == 429 {
        ReplicationError::Unavailable(msg)
    } else if code == 404 {
        ReplicationError::NotFound(msg)
    } else {
        ReplicationError::Terminal(msg)
    }
}

/// Whether an object uses the multipart delivery path: an explicit source part layout always
/// replays multipart (regardless of size), while layout-less objects above the single-PUT cap do.
fn uses_multipart(object: &ReplicatedObject<'_>) -> bool {
    object.size != 0 && (object.size > SINGLE_PUT_MAX_BYTES || object.multipart_parts.is_some())
}

impl HttpS3Sink {
    /// PUT a replicated object into the destination bucket resolved for `source_bucket`.
    async fn put_object_routed(
        &self,
        source_bucket: &str,
        rule_id: &str,
        object: ReplicatedObject<'_>,
    ) -> Result<(), ReplicationError> {
        if object.expire_at.is_some() && self.config.reject_ttl_objects {
            return Err(ReplicationError::Terminal(format!(
                "target refuses TTL-bearing object {:?} (ttl_replication=reject)",
                object.key.as_str()
            )));
        }
        // Refuse to put a CLIENT-encrypted object's decrypted body on an unauthenticated link,
        // before a byte is read (so nothing is buffered and nothing is dialled). See
        // `S3SinkConfig::allow_plaintext_sse_over_http`.
        //
        // `Unavailable`, NOT `Terminal`: this is an operator-fixable *configuration* condition, and
        // `Unavailable` reschedules at a bounded cadence without consuming the attempt budget — so
        // the moment the endpoint becomes `https://` (or the opt-in is set) the queued objects ship
        // by themselves, with no operator retry and no bucket stamped permanently failed. The
        // message names the real cause; an operator reading "target unavailable" would go look at a
        // destination that is perfectly healthy.
        if object.client_encrypted
            && self.scheme == "http"
            && !self.config.allow_plaintext_sse_over_http
        {
            return Err(ReplicationError::Unavailable(format!(
                "refusing to replicate client-encrypted object {:?} to a plaintext http:// \
                 endpoint: replication ships the DECRYPTED body, and this object was encrypted \
                 because the client requested SSE. Use an https:// endpoint, or set \
                 CAIRN_REPLICATION_ALLOW_PLAINTEXT_SSE_OVER_HTTP=true to accept sending decrypted \
                 bodies over an unencrypted link",
                object.key.as_str()
            )));
        }

        let dest_bucket = self.dest_for_rule(source_bucket, rule_id)?;

        // Account live buffers before opening either hash or upload pass. Admission never uses
        // object size; a many-gigabyte source can transfer through a small bounded reader. A
        // layout-bearing multipart object takes the multipart path (and its 16 MiB completion XML
        // allocation) even when its size is under SINGLE_PUT_MAX_BYTES, so it must reserve the
        // same 32 MiB control allowance (RUN-09).
        let multipart = uses_multipart(&object);
        let buffer_reservation = self
            .runtime
            .reserve_buffer(object.source.buffer_bytes.saturating_add(if multipart {
                32 * 1024 * 1024
            } else {
                0
            }))
            .await?;
        let lease = ReadBufferLease::new(Arc::new(buffer_reservation));

        // User metadata becomes `x-amz-meta-*`, plus the loop-prevention marker. The marker is
        // appended unconditionally so a destination that mirrors back recognizes the replica.
        let mut user_headers: Vec<(String, String)> =
            Vec::with_capacity(object.user_metadata.len() + 1);
        for (k, v) in &object.user_metadata {
            user_headers.push((format!("x-amz-meta-{}", k.to_ascii_lowercase()), v.clone()));
        }
        user_headers.push((
            format!("x-amz-meta-{REPLICA_MARKER_KEY}"),
            "true".to_owned(),
        ));
        // Carry the source version id so the destination preserves it (version-id identity +
        // idempotent re-delivery).
        user_headers.push((
            format!("x-amz-meta-{REPLICA_VERSION_ID_KEY}"),
            object.version_id.as_str().to_owned(),
        ));
        // Carry the object's ACL (base64 of its JSON) when the rule replicates one, so the
        // destination reproduces the source's grants. Absent when there is no ACL (and never on the
        // delete-marker path). Serialization cannot realistically fail for an `Acl`; if it somehow
        // did we simply omit the header (the destination then keeps its default ownership).
        if let Some(acl) = &object.acl
            && let Ok(json) = serde_json::to_vec(acl)
        {
            user_headers.push((
                format!("x-amz-meta-{REPLICA_ACL_KEY}"),
                base64::engine::general_purpose::STANDARD.encode(json),
            ));
        }

        // Replicate the stored system response headers so the destination serves identical headers —
        // most sharply Content-Encoding: a gzip'd object replicated without it returns raw gzip bytes
        // that a client won't auto-decompress (audit 2026-07; AWS CRR preserves these).
        for (name, val) in [
            ("content-encoding", &object.content_encoding),
            ("cache-control", &object.cache_control),
            ("content-disposition", &object.content_disposition),
            ("content-language", &object.content_language),
            ("expires", &object.expires),
        ] {
            if let Some(v) = val {
                user_headers.push((name.to_owned(), v.clone()));
            }
        }
        if let Some(expires) = object.expire_at {
            user_headers.push((
                "x-amz-meta-object-expires".to_owned(),
                cairn_xml::format_iso8601(expires),
            ));
        }
        // Storage class (STANDARD is the default and is omitted, matching AWS).
        if !matches!(object.storage_class, StorageClass::Standard) {
            user_headers.push((
                "x-amz-storage-class".to_owned(),
                storage_class_token(object.storage_class).to_owned(),
            ));
        }
        // Supplementary flexible checksums, re-emitted so a checksum-mode GET of the replica matches
        // the source (audit 2026-07; AWS CRR preserves additional checksums). A COMPOSITE multipart
        // checksum-of-checksums (a base64 body + `-<digits>` part-count suffix) is SKIPPED: the
        // replica lands as a single-part PUT, so re-emitting the source's `-N` value would be
        // rejected or mis-stored by the destination (composite multipart checksums). Only whole-object
        // FULL_OBJECT values replicate; a composite object simply carries no supplementary checksum on
        // the replica. Stored values use base64 STANDARD, so the only hyphen is the composite suffix.
        for c in &object.checksums {
            if is_composite_checksum_value(&c.value) {
                continue;
            }
            user_headers.push((
                checksum_header_name(c.algorithm).to_owned(),
                c.value.clone(),
            ));
        }

        // Replicate the object's tag set via the standard `x-amz-tagging` header (form-urlencoded
        // `k=v&k=v`), so the destination version carries the same tags the source rule filtered on.
        // `uri_encode_path` percent-encodes the structural `&`/`=` which the destination's
        // `form_pct_decode` reverses.
        if !object.tags.is_empty() {
            let tagging = object
                .tags
                .iter()
                .map(|(k, v)| format!("{}={}", uri_encode_path(k), uri_encode_path(v)))
                .collect::<Vec<_>>()
                .join("&");
            user_headers.push(("x-amz-tagging".to_owned(), tagging));
        }

        if !multipart {
            let payload = signed_range(
                &object.source,
                cairn_types::blob::ByteRange {
                    offset: 0,
                    length: object.size,
                },
                &lease,
            )
            .await?;
            let request = self.build_signed_payload_request(
                &Method::PUT,
                RequestTarget {
                    bucket: &dest_bucket,
                    key: object.key.as_str(),
                    query: &[],
                },
                payload,
                Some(&object.content_type),
                &user_headers,
            )?;
            self.exchange(request).await?;
            Ok(())
        } else {
            self.put_multipart(&dest_bucket, &object, &user_headers, &lease)
                .await
        }
    }

    /// Every exchange is inside the caller's single whole-delivery deadline.
    async fn exchange(
        &self,
        request: Request<WireBody>,
    ) -> Result<(http::HeaderMap, String), ReplicationError> {
        let response = self
            .client
            .request(request)
            .await
            .map_err(|e| ReplicationError::Unavailable(format!("transport error: {e}")))?;
        let (head, body) = response.into_parts();
        let detail = read_bounded_diagnostic(body).await;
        if !head.status.is_success() {
            return Err(classify_status(head.status.as_u16(), &detail));
        }
        Ok((head.headers, detail))
    }

    async fn put_multipart(
        &self,
        bucket: &str,
        object: &ReplicatedObject<'_>,
        headers: &[(String, String)],
        lease: &ReadBufferLease,
    ) -> Result<(), ReplicationError> {
        let journal = object.journal.ok_or_else(|| {
            ReplicationError::Unavailable(
                "multipart replication requires durable upload journaling".to_owned(),
            )
        })?;
        // A completed source object's exact layout is authoritative. Replaying it keeps the
        // replica's part numbers, `?partNumber` bytes, ObjectParts, and composite ETag aligned.
        // A malformed layout is terminal: fabricating transfer geometry would silently serve
        // different bytes at the same part number.
        let source_layout = object.multipart_parts;
        if let Some(parts) = source_layout {
            validate_replication_layout(parts, object.size)?;
        }
        let part_size = multipart_part_size(object.size)?;
        let planned: Vec<(u16, u64)> = match source_layout {
            Some(parts) => parts
                .iter()
                .map(|part| (part.part_number, part.size))
                .collect(),
            None => {
                let mut planned = Vec::new();
                let mut offset = 0;
                let mut part_number = 1u16;
                while offset < object.size {
                    let length = part_size.min(object.size - offset);
                    planned.push((part_number, length));
                    offset += length;
                    part_number += 1;
                }
                planned
            }
        };
        // S3 multipart supports full-object CRCs. A source SHA whole-object value remains pinned
        // in Cairn receiver intent; generic S3 chooses its native checksum for that transfer.
        let full_crc = object.checksums.iter().find(|value| {
            !is_composite_checksum_value(&value.value)
                && matches!(
                    value.algorithm,
                    ChecksumAlgorithm::Crc32
                        | ChecksumAlgorithm::Crc32c
                        | ChecksumAlgorithm::Crc64Nvme
                )
        });
        let mut initiation_headers = headers.to_vec();
        let mut completion_headers = Vec::new();
        if let Some(value) = full_crc {
            let algorithm = match value.algorithm {
                ChecksumAlgorithm::Crc32 => "CRC32",
                ChecksumAlgorithm::Crc32c => "CRC32C",
                _ => "CRC64NVME",
            };
            initiation_headers.push(("x-amz-checksum-algorithm".to_owned(), algorithm.to_owned()));
            initiation_headers.push(("x-amz-checksum-type".to_owned(), "FULL_OBJECT".to_owned()));
            completion_headers.push(("x-amz-checksum-type".to_owned(), "FULL_OBJECT".to_owned()));
            completion_headers.push((
                checksum_header_name(value.algorithm).to_owned(),
                value.value.clone(),
            ));
        }
        let request = self.build_signed_payload_request(
            &Method::POST,
            RequestTarget {
                bucket,
                key: object.key.as_str(),
                query: &[("uploads", "")],
            },
            SignedPayload::bytes(bytes::Bytes::new()),
            Some(&object.content_type),
            &initiation_headers,
        )?;
        let attempt = journal.begin(&self.config.endpoint, bucket).await?;
        let (_, body) = match self.exchange(request).await {
            Ok(response) => response,
            Err(error @ (ReplicationError::Terminal(_) | ReplicationError::NotFound(_))) => {
                // A definitive rejected initiation created no upload. Ambiguous transport/status
                // failures keep the unknown-receipt incident for destination lifecycle cleanup.
                journal.retire(&attempt).await?;
                return Err(error);
            }
            Err(error) => return Err(error),
        };
        let upload_id = multipart_result_field(&body, "InitiateMultipartUploadResult", "UploadId")?;
        // Persist even a late receipt before parts; ownership loss leaves it for durable cleanup.
        journal.record_upload_id(&attempt, &upload_id).await?;
        let transfer = async {
            // Fixed capacity and checked appends keep even hostile opaque ETags inside admission.
            let mut parts = String::with_capacity(MAX_COMPLETE_XML_BYTES);
            parts.push_str("<CompleteMultipartUpload>");
            let mut offset = 0;
            for (part_number, length) in &planned {
                let payload = signed_range(
                    &object.source,
                    cairn_types::blob::ByteRange {
                        offset,
                        length: *length,
                    },
                    lease,
                )
                .await?;
                let number = part_number.to_string();
                let request = self.build_signed_payload_request(
                    &Method::PUT,
                    RequestTarget {
                        bucket,
                        key: object.key.as_str(),
                        query: &[("partNumber", &number), ("uploadId", &upload_id)],
                    },
                    payload,
                    None,
                    &[],
                )?;
                let (headers, _) = self.exchange(request).await?;
                let etag = headers
                    .get(http::header::ETAG)
                    .and_then(|value| value.to_str().ok())
                    .filter(|value| !value.is_empty() && value.len() <= 1024)
                    .ok_or_else(|| {
                        ReplicationError::Retryable(
                            "multipart part response lacks a valid ETag".to_owned(),
                        )
                    })?;
                append_completed_part(&mut parts, *part_number, etag)?;
                offset += *length;
            }
            if offset != object.size {
                return Err(ReplicationError::Terminal(
                    "multipart layout does not cover the object".to_owned(),
                ));
            }
            parts.push_str("</CompleteMultipartUpload>");
            let request = self.build_signed_payload_request(
                &Method::POST,
                RequestTarget {
                    bucket,
                    key: object.key.as_str(),
                    query: &[("uploadId", &upload_id)],
                },
                SignedPayload::bytes(bytes::Bytes::from(parts)),
                Some("application/xml"),
                &completion_headers,
            )?;
            let (_, body) = self.exchange(request).await?;
            multipart_result_field(&body, "CompleteMultipartUploadResult", "ETag")?;
            Ok(())
        }
        .await;
        if transfer.is_ok()
            || self
                .abort_upload(bucket, object.key.as_str(), &upload_id)
                .await
                .is_ok()
        {
            journal.retire(&attempt).await?;
        }
        transfer
    }

    async fn abort_upload(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
    ) -> Result<(), ReplicationError> {
        let headers = [(
            format!("x-amz-meta-{REPLICA_MARKER_KEY}"),
            "true".to_owned(),
        )];
        let request = self.build_signed_payload_request(
            &Method::DELETE,
            RequestTarget {
                bucket,
                key,
                query: &[("uploadId", upload_id)],
            },
            SignedPayload::bytes(bytes::Bytes::new()),
            None,
            &headers,
        )?;
        match self.exchange(request).await {
            Err(ReplicationError::NotFound(_)) => return Ok(()),
            Err(error) => return Err(error),
            Ok(_) => {}
        }
        // An in-flight UploadPart can finish after S3 acknowledges an abort. Keep the durable
        // receipt until a bounded listing confirms removal; a later cleanup pass retries abort.
        let request = self.build_signed_payload_request(
            &Method::GET,
            RequestTarget {
                bucket,
                key,
                query: &[("max-parts", "1"), ("uploadId", upload_id)],
            },
            SignedPayload::bytes(bytes::Bytes::new()),
            None,
            &headers,
        )?;
        match self.exchange(request).await {
            Err(ReplicationError::NotFound(_)) => Ok(()),
            Err(error) => Err(error),
            Ok((_, body)) => confirm_empty_parts(&body),
        }
    }

    /// DELETE a key in the destination bucket resolved for `source_bucket`.
    async fn delete_marker_routed(
        &self,
        source_bucket: &str,
        rule_id: &str,
        key: &ObjectKey,
        version: &VersionId,
    ) -> Result<(), ReplicationError> {
        let dest_bucket = self.dest_for_rule(source_bucket, rule_id)?;
        // Stamp the loop-prevention marker so the destination (a) authorizes this as a
        // `ReplicateDelete` for a dedicated replication user and (b) records the propagated marker
        // as a replica rather than re-replicating it (ARCH 20.4), mirroring the PUT path. The
        // source version id is carried so the destination preserves the marker's identity.
        let headers = [
            (
                format!("x-amz-meta-{REPLICA_MARKER_KEY}"),
                "true".to_owned(),
            ),
            (
                format!("x-amz-meta-{REPLICA_VERSION_ID_KEY}"),
                version.as_str().to_owned(),
            ),
        ];
        self.send_signed(
            &Method::DELETE,
            &dest_bucket,
            key.as_str(),
            bytes::Bytes::new(),
            None,
            &headers,
        )
        .await
    }
}

#[async_trait::async_trait]
impl crate::route::BucketRoutedSink for HttpS3Sink {
    async fn abort_multipart(
        &self,
        upload: &cairn_types::replication_upload::RemoteMultipartUpload,
    ) -> Result<(), ReplicationError> {
        let destination = &upload.destination;
        if !self.destination_matches(destination) {
            return Err(ReplicationError::Unavailable(
                "multipart cleanup destination changed; restore the original target route"
                    .to_owned(),
            ));
        }
        let upload_id = upload.upload_id.as_deref().ok_or_else(|| {
            ReplicationError::Unavailable(
                "multipart initiation receipt unknown; destination lifecycle cleanup required"
                    .to_owned(),
            )
        })?;
        tokio::time::timeout(
            self.runtime.delivery_timeout,
            self.abort_upload(
                &destination.destination_bucket,
                destination.key.as_str(),
                upload_id,
            ),
        )
        .await
        .map_err(|_| {
            ReplicationError::Unavailable("multipart cleanup deadline exceeded".to_owned())
        })?
    }

    async fn put_object(
        &self,
        source_bucket: &BucketName,
        rule_id: &str,
        object: ReplicatedObject<'_>,
    ) -> Result<(), ReplicationError> {
        tokio::time::timeout(
            self.runtime.delivery_timeout,
            self.put_object_routed(source_bucket.as_str(), rule_id, object),
        )
        .await
        .map_err(|_| {
            ReplicationError::Unavailable(format!(
                "destination delivery exceeded the {:?} deadline",
                self.runtime.delivery_timeout
            ))
        })?
    }

    async fn delete_marker(
        &self,
        source_bucket: &BucketName,
        rule_id: &str,
        key: &ObjectKey,
        version: &VersionId,
    ) -> Result<(), ReplicationError> {
        self.delete_marker_routed(source_bucket.as_str(), rule_id, key, version)
            .await
    }
}

/// The S3 storage-class token for a stored class (mirrors the codec's `storage_class_str`).
fn storage_class_token(sc: StorageClass) -> &'static str {
    match sc {
        StorageClass::Standard => "STANDARD",
        StorageClass::ColdTier => "GLACIER",
    }
}

/// Whether a stored checksum value is a COMPOSITE multipart checksum-of-checksums — a base64 body
/// followed by a literal `-<digits>` part-count suffix (e.g. `AAAAAA==-2`). Mirrors the protocol
/// layer's `is_composite_value`. Stored values use base64 STANDARD (no `-` in that alphabet), so the
/// only hyphen a stored value carries is this composite suffix. Such a value must NOT be re-emitted on
/// a single-part replica PUT (the destination would reject or mis-store it).
fn is_composite_checksum_value(value: &str) -> bool {
    match value.rsplit_once('-') {
        Some((body, count)) => {
            !body.is_empty() && !count.is_empty() && count.bytes().all(|b| b.is_ascii_digit())
        }
        None => false,
    }
}

/// The `x-amz-checksum-{algo}` header name for a supplementary checksum (mirrors the protocol layer).
fn checksum_header_name(algo: ChecksumAlgorithm) -> &'static str {
    match algo {
        ChecksumAlgorithm::Crc32 => "x-amz-checksum-crc32",
        ChecksumAlgorithm::Crc32c => "x-amz-checksum-crc32c",
        ChecksumAlgorithm::Crc64Nvme => "x-amz-checksum-crc64nvme",
        ChecksumAlgorithm::Sha1 => "x-amz-checksum-sha1",
        ChecksumAlgorithm::Sha256 => "x-amz-checksum-sha256",
    }
}

/// Percent-encode a path segment per SigV4 canonical-URI rules: unreserved characters and `/`
/// pass through; everything else is `%`-escaped in uppercase hex. The destination bucket and key
/// are joined into the path by the caller, so `/` is preserved here.
fn uri_encode_path(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' | b'/' => {
                out.push(b as char);
            }
            _ => {
                out.push('%');
                out.push(hex_upper(b >> 4));
                out.push(hex_upper(b & 0x0f));
            }
        }
    }
    out
}

/// One uppercase hex digit for a nibble in `0..=15`.
fn hex_upper(nibble: u8) -> char {
    match nibble {
        0..=9 => (b'0' + nibble) as char,
        _ => (b'A' + (nibble - 10)) as char,
    }
}

/// Format a [`Timestamp`] as the SigV4 `x-amz-date` basic-ISO instant `YYYYMMDDTHHMMSSZ` (UTC).
fn format_amz_datetime(ts: Timestamp) -> String {
    let secs = ts.as_secs();
    let days = secs.div_euclid(86_400);
    let tod = secs.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    let hour = tod / 3600;
    let minute = (tod % 3600) / 60;
    let second = tod % 60;
    format!("{year:04}{month:02}{day:02}T{hour:02}{minute:02}{second:02}Z")
}

/// Civil date `(year, month, day)` from days since the Unix epoch, by Howard Hinnant's
/// `civil_from_days` algorithm (the inverse of the lifecycle parser's `days_from_civil`).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// The production [`Clock`] backed by the operating-system wall clock. Mirrors
/// `cairn_crypto::SystemClock`, replicated here so the sink has a default time source without
/// depending on a sibling crate outside the trait spine.
#[derive(Debug, Clone, Copy, Default)]
struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Timestamp {
        use std::time::{SystemTime, UNIX_EPOCH};
        let millis = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(d) => i64::try_from(d.as_millis()).unwrap_or(i64::MAX),
            Err(e) => i64::try_from(e.duration().as_millis())
                .map(|m| -m)
                .unwrap_or(i64::MIN),
        };
        Timestamp(millis)
    }
}

type WireBody = UnsyncBoxBody<bytes::Bytes, ReplicationError>;

struct RequestTarget<'a> {
    bucket: &'a str,
    key: &'a str,
    query: &'a [(&'a str, &'a str)],
}

struct SignedPayload {
    body: WireBody,
    len: u64,
    hash: String,
}
impl SignedPayload {
    fn bytes(bytes: bytes::Bytes) -> Self {
        Self {
            hash: sha256_hex(&bytes),
            len: bytes.len() as u64,
            body: Full::new(bytes)
                .map_err(|never| match never {})
                .boxed_unsync(),
        }
    }
}

const MAX_COMPLETE_XML_BYTES: usize = 16 * 1024 * 1024;

fn append_completed_part(
    parts: &mut String,
    number: u16,
    etag: &str,
) -> Result<(), ReplicationError> {
    let part = format!(
        "<Part><PartNumber>{number}</PartNumber><ETag>{}</ETag></Part>",
        quick_xml::escape::escape(etag)
    );
    if parts
        .len()
        .saturating_add(part.len())
        .saturating_add("</CompleteMultipartUpload>".len())
        > MAX_COMPLETE_XML_BYTES
    {
        return Err(ReplicationError::Terminal(
            "multipart completion XML exceeds its memory bound".to_owned(),
        ));
    }
    parts.push_str(&part);
    Ok(())
}

/// Validate a source object's recorded multipart layout before replaying it. A malformed layout
/// is terminal rather than silently falling back to different transfer boundaries.
fn validate_replication_layout(
    parts: &[MultipartPartRecord],
    size: u64,
) -> Result<(), ReplicationError> {
    const MAX_PART_BYTES: u64 = 5 * 1024 * 1024 * 1024;
    const MIN_NON_FINAL_PART_BYTES: u64 = 5 * 1024 * 1024;
    if size == 0 || parts.is_empty() {
        return Err(ReplicationError::Terminal(
            "multipart layout is empty or the object is empty".to_owned(),
        ));
    }
    let mut previous = 0u16;
    let mut total = 0u64;
    for (index, part) in parts.iter().enumerate() {
        if part.part_number == 0 || part.part_number > 10_000 || part.part_number <= previous {
            return Err(ReplicationError::Terminal(
                "multipart layout part numbers are not strictly ascending in 1..=10000".to_owned(),
            ));
        }
        if part.size > MAX_PART_BYTES {
            return Err(ReplicationError::Terminal(
                "multipart layout part exceeds 5 GiB".to_owned(),
            ));
        }
        if index + 1 < parts.len() && part.size < MIN_NON_FINAL_PART_BYTES {
            return Err(ReplicationError::Terminal(
                "multipart layout non-final part is smaller than 5 MiB".to_owned(),
            ));
        }
        total = total.checked_add(part.size).ok_or_else(|| {
            ReplicationError::Terminal("multipart layout size overflows".to_owned())
        })?;
        previous = part.part_number;
    }
    if total != size {
        return Err(ReplicationError::Terminal(
            "multipart layout sizes do not sum to the object size".to_owned(),
        ));
    }
    Ok(())
}

/// S3 has at most 10,000 parts, each at most 5 GiB. Round the larger of 64 MiB and
/// ceil(size/10000) to MiB without overflow; the final part alone can be smaller.
pub fn multipart_part_size(size: u64) -> Result<u64, ReplicationError> {
    const MIB: u64 = 1024 * 1024;
    let minimum = size.div_ceil(10_000).max(SINGLE_PUT_MAX_BYTES);
    let part = minimum
        .div_ceil(MIB)
        .checked_mul(MIB)
        .filter(|part| *part <= 5 * 1024 * MIB)
        .ok_or_else(|| {
            ReplicationError::Terminal("object exceeds S3 multipart geometry".to_owned())
        })?;
    Ok(part)
}

async fn signed_range(
    source: &cairn_types::replication::ReplicationSource<'_>,
    range: cairn_types::blob::ByteRange,
    lease: &ReadBufferLease,
) -> Result<SignedPayload, ReplicationError> {
    let mut stream = (source.open)(range, lease.clone()).await?;
    let mut hasher = Sha256::new();
    let mut seen = 0u64;
    while let Some(chunk) = stream.next().await {
        let bytes = chunk.map_err(crate::map_blob_err)?;
        seen = seen.saturating_add(bytes.len() as u64);
        if bytes.len() as u64 > source.max_frame_bytes || seen > range.length {
            return Err(ReplicationError::Terminal(
                "source exceeds signed range or frame bound".to_owned(),
            ));
        }
        hasher.update(&bytes);
    }
    if seen != range.length {
        return Err(ReplicationError::Terminal(
            "source ended before signed range".to_owned(),
        ));
    }
    // Drop the hash reader before reopening, so only one decoder/channel occupies the budget.
    drop(stream);
    let hash = hex::encode(hasher.finalize());
    let stream = (source.open)(range, lease.clone()).await?;
    let max_frame = source.max_frame_bytes;
    let stream = futures_util::stream::unfold(
        (stream, range.length, false),
        move |(mut stream, remaining, done)| async move {
            if done {
                return None;
            }
            match stream.next().await {
                Some(Ok(bytes))
                    if bytes.len() as u64 <= remaining && bytes.len() as u64 <= max_frame =>
                {
                    let left = remaining - bytes.len() as u64;
                    Some((Ok(hyper::body::Frame::data(bytes)), (stream, left, false)))
                }
                Some(Ok(_)) => Some((
                    Err(ReplicationError::Terminal(
                        "source exceeds upload range or frame bound".to_owned(),
                    )),
                    (stream, 0, true),
                )),
                Some(Err(error)) => Some((Err(crate::map_blob_err(error)), (stream, 0, true))),
                None if remaining != 0 => Some((
                    Err(ReplicationError::Terminal(
                        "source ended before upload range".to_owned(),
                    )),
                    (stream, 0, true),
                )),
                None => None,
            }
        },
    );
    Ok(SignedPayload {
        body: StreamBody::new(stream).boxed_unsync(),
        len: range.length,
        hash,
    })
}

/// Retire only a complete, untruncated listing with no parts or embedded error.
fn confirm_empty_parts(xml: &str) -> Result<(), ReplicationError> {
    if multipart_result_field(xml, "ListPartsResult", "IsTruncated")?.trim() != "false" {
        return Err(ReplicationError::Retryable(
            "multipart cleanup listing is truncated".to_owned(),
        ));
    }
    let mut reader = quick_xml::Reader::from_str(xml);
    loop {
        match reader.read_event().map_err(|_| {
            ReplicationError::Retryable("invalid multipart cleanup listing".to_owned())
        })? {
            quick_xml::events::Event::Start(event) | quick_xml::events::Event::Empty(event)
                if matches!(event.local_name().as_ref(), b"Part" | b"Error") =>
            {
                return Err(ReplicationError::Retryable(
                    "multipart parts remain after abort; cleanup retained".to_owned(),
                ));
            }
            quick_xml::events::Event::Eof => return Ok(()),
            _ => {}
        }
    }
}

/// A successful HTTP status is insufficient: S3 can embed Error inside HTTP 200.
/// Require one complete expected XML result and one nonempty direct child.
fn multipart_result_field(
    xml: &str,
    expected_root: &str,
    field: &str,
) -> Result<String, ReplicationError> {
    use quick_xml::events::Event;
    let malformed =
        || ReplicationError::Retryable("invalid or truncated multipart response".to_owned());
    let mut reader = quick_xml::Reader::from_str(xml);
    let mut root = None;
    let mut depth = 0usize;
    let mut result = None;
    let mut closed = false;
    loop {
        match reader.read_event().map_err(|_| malformed())? {
            Event::Start(event) => {
                if depth == 0 {
                    if root.is_some() {
                        return Err(malformed());
                    }
                    root = Some(String::from_utf8_lossy(event.local_name().as_ref()).into_owned());
                }
                depth += 1;
                if depth == 2 && event.local_name().as_ref() == field.as_bytes() {
                    if result.is_some() {
                        return Err(malformed());
                    }
                    let text = reader.read_text(event.name()).map_err(|_| malformed())?;
                    let text = text.decode().map_err(|_| malformed())?;
                    result = Some(
                        quick_xml::escape::unescape(&text)
                            .map_err(|_| malformed())?
                            .into_owned(),
                    );
                    depth -= 1;
                }
            }
            Event::End(_) => {
                depth = depth.checked_sub(1).ok_or_else(malformed)?;
                if depth == 0 {
                    closed = true;
                }
            }
            Event::DocType(_) => return Err(malformed()),
            Event::Empty(_) | Event::CData(_) if depth == 0 => return Err(malformed()),
            Event::Decl(_) if root.is_some() => return Err(malformed()),
            Event::Eof => break,
            Event::Text(text)
                if depth == 0 && !text.as_ref().iter().all(u8::is_ascii_whitespace) =>
            {
                return Err(malformed());
            }
            _ => {}
        }
    }
    if root.as_deref() == Some("Error") {
        return Err(ReplicationError::Retryable(
            "destination returned embedded multipart Error".to_owned(),
        ));
    }
    if !closed || depth != 0 || root.as_deref() != Some(expected_root) {
        return Err(malformed());
    }
    result
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(malformed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_amz_datetime_against_known_instant() {
        // 2015-08-30T12:36:00Z — the AWS get-vanilla vector's instant.
        let ts = Timestamp::from_secs(1_440_938_160);
        assert_eq!(format_amz_datetime(ts), "20150830T123600Z");
    }

    #[test]
    fn formats_epoch() {
        assert_eq!(
            format_amz_datetime(Timestamp::from_secs(0)),
            "19700101T000000Z"
        );
    }

    #[test]
    fn uri_encodes_reserved_characters() {
        assert_eq!(uri_encode_path("a/b c"), "a/b%20c");
        assert_eq!(uri_encode_path("plain-key_1.txt"), "plain-key_1.txt");
        assert_eq!(uri_encode_path("p+q"), "p%2Bq");
    }

    #[test]
    fn classify_status_partitions_unavailable_and_terminal() {
        // 5xx and the transient 408/429 mean the destination is unavailable/overloaded — retried
        // without consuming the terminal attempt budget.
        assert!(matches!(
            classify_status(500, ""),
            ReplicationError::Unavailable(_)
        ));
        assert!(matches!(
            classify_status(503, "slow down"),
            ReplicationError::Unavailable(_)
        ));
        assert!(matches!(
            classify_status(429, ""),
            ReplicationError::Unavailable(_)
        ));
        assert!(matches!(
            classify_status(408, ""),
            ReplicationError::Unavailable(_)
        ));
        assert!(matches!(
            classify_status(403, "AccessDenied"),
            ReplicationError::Terminal(_)
        ));
        // 404 is terminal too, but structurally distinct: "the destination has no such object" is
        // what the operator audit reports as `absent` rather than `corrupt`.
        assert!(matches!(
            classify_status(404, ""),
            ReplicationError::NotFound(_)
        ));
        assert!(matches!(
            classify_status(400, ""),
            ReplicationError::Terminal(_)
        ));
    }

    /// The absent-replica signal must come from the STATUS, never from the message text. The
    /// terminal message quotes the destination's response body verbatim, and an S3 error body
    /// routinely carries digit strings (request ids, key names, sizes) — a `msg.contains("404")`
    /// probe therefore reports "the replica never landed" for an object the destination is actively
    /// refusing to serve, which is the opposite conclusion.
    #[test]
    fn a_non_404_body_mentioning_404_is_not_classified_absent() {
        let body = "<Error><Code>AccessDenied</Code><RequestId>tx404abc</RequestId>\
                    <Message>object 404.log is not readable</Message></Error>";
        let err = classify_status(403, body);
        assert!(
            matches!(err, ReplicationError::Terminal(_)),
            "a 403 whose body mentions 404 must stay Terminal, got {err:?}"
        );
        assert!(
            err.to_string().contains("404"),
            "the message still quotes the body — which is exactly why matching on it is unsound"
        );
        // And a real 404 is recognised regardless of what its body says.
        assert!(matches!(
            classify_status(404, "<Error><Code>NoSuchKey</Code></Error>"),
            ReplicationError::NotFound(_)
        ));
    }

    #[test]
    fn opaque_etags_cannot_grow_completion_xml_beyond_admission() {
        let mut xml = String::with_capacity(MAX_COMPLETE_XML_BYTES);
        let etag = "\"".repeat(1024);
        let capacity = xml.capacity();
        let mut rejected = false;
        for number in 1..=10_000 {
            if append_completed_part(&mut xml, number, &etag).is_err() {
                rejected = true;
                break;
            }
        }
        assert!(rejected);
        assert!(xml.len() < MAX_COMPLETE_XML_BYTES);
        assert_eq!(
            xml.capacity(),
            capacity,
            "the control buffer must never grow"
        );
    }

    #[tokio::test]
    async fn signed_ranges_validate_both_passes_and_length() {
        let make = |bytes: &'static [u8]| cairn_types::replication::ReplicationSource {
            buffer_bytes: 64,
            max_frame_bytes: 64,
            open: Box::new(move |_, _lease| {
                Box::pin(async move {
                    Ok(Box::pin(futures_util::stream::once(async move {
                        Ok(bytes::Bytes::from_static(bytes))
                    })) as cairn_types::BlobStream)
                })
            }),
        };
        for (bytes, length, succeeds) in [
            (b"hello".as_slice(), 5, true),
            (b"short", 6, false),
            (b"too long", 3, false),
        ] {
            let payload = signed_range(
                &make(bytes),
                cairn_types::blob::ByteRange { offset: 0, length },
                &ReadBufferLease::new(Arc::new(())),
            )
            .await;
            if succeeds {
                let payload = payload.unwrap();
                assert_eq!(payload.hash, sha256_hex(bytes));
                assert_eq!(payload.body.collect().await.unwrap().to_bytes(), bytes);
            } else {
                assert!(matches!(payload, Err(ReplicationError::Terminal(_))));
            }
        }
    }

    #[test]
    fn multipart_geometry_and_embedded_errors() {
        assert_eq!(
            multipart_part_size(2 * 1024 * 1024 * 1024 + 1).unwrap(),
            SINGLE_PUT_MAX_BYTES
        );
        assert_eq!(
            multipart_part_size(5 * 1024_u64.pow(4)).unwrap(),
            525 * 1024 * 1024
        );
        assert!(multipart_part_size(u64::MAX).is_err());
        assert_eq!(multipart_result_field("<InitiateMultipartUploadResult><UploadId>a&amp;b</UploadId></InitiateMultipartUploadResult>", "InitiateMultipartUploadResult", "UploadId").unwrap(), "a&b");
        for xml in [
            "<Error><Code>InternalError</Code></Error>",
            "<CompleteMultipartUploadResult><ETag>x",
            "<CompleteMultipartUploadResult><ETag>x</ETag><ETag>y</ETag></CompleteMultipartUploadResult>",
        ] {
            assert!(multipart_result_field(xml, "CompleteMultipartUploadResult", "ETag").is_err());
        }
    }

    #[tokio::test]
    async fn cloned_runtime_caps_many_workers_by_aggregate_bytes() {
        use std::sync::atomic::{AtomicU64, Ordering};

        let runtime =
            ReplicationSinkRuntime::new(10, Duration::from_secs(1)).expect("small test budget");
        let active = Arc::new(AtomicU64::new(0));
        let peak = Arc::new(AtomicU64::new(0));
        let mut workers = Vec::new();
        for _ in 0..32 {
            let runtime = runtime.clone();
            let active = Arc::clone(&active);
            let peak = Arc::clone(&peak);
            workers.push(tokio::spawn(async move {
                let permit = runtime
                    .reserve_buffer(3)
                    .await
                    .expect("budget remains open");
                let now = active.fetch_add(3, Ordering::SeqCst) + 3;
                peak.fetch_max(now, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(5)).await;
                active.fetch_sub(3, Ordering::SeqCst);
                drop(permit);
            }));
        }
        for worker in workers {
            worker.await.expect("worker completes");
        }
        let observed = peak.load(Ordering::SeqCst);
        assert!(
            observed <= 10,
            "32 workers sharing one runtime retained {observed} bytes against a 10-byte budget"
        );
        assert!(
            observed >= 6,
            "the test must exercise weighted concurrency, observed only {observed} bytes"
        );
    }

    fn cfg_for(endpoint: &str) -> S3SinkConfig {
        S3SinkConfig {
            endpoint: endpoint.to_owned(),
            dest_bucket: "dest".to_owned(),
            dest_buckets: HashMap::new(),
            region: "us-east-1".to_owned(),
            access_key_id: "AKID".to_owned(),
            secret_access_key: "secret".into(),
            ca_cert_path: None,
            ca_cert_pem: None,
            insecure_skip_verify: false,
            allow_internal_endpoints: false,
            allow_plaintext_sse_over_http: false,
            reject_ttl_objects: false,
        }
    }

    fn runtime() -> ReplicationSinkRuntime {
        ReplicationSinkRuntime::new(
            DEFAULT_REPLICATION_BUFFER_BUDGET_BYTES,
            Duration::from_secs(DEFAULT_REPLICATION_DELIVERY_TIMEOUT_SECS),
        )
        .expect("valid test runtime")
    }

    #[test]
    fn builds_for_https_endpoint() {
        // An https:// endpoint must construct cleanly now that the TLS connector is wired in
        // (the former terminal https-rejection is gone).
        let sink = HttpS3Sink::new(cfg_for("https://s3.example.com"), runtime())
            .expect("https sink builds");
        assert_eq!(sink.scheme, "https");
        assert_eq!(sink.authority, "s3.example.com");
    }

    #[test]
    fn builds_for_http_endpoint() {
        // The same connector still serves plaintext http:// endpoints.
        let sink = HttpS3Sink::new(cfg_for("http://s3.example.com:9000"), runtime())
            .expect("http sink builds");
        assert_eq!(sink.scheme, "http");
        assert_eq!(sink.authority, "s3.example.com:9000");
    }

    #[test]
    fn rejects_malformed_endpoint() {
        assert!(HttpS3Sink::new(cfg_for("not a url"), runtime()).is_err());
    }

    #[test]
    fn rejects_unsupported_scheme() {
        let err = HttpS3Sink::new(cfg_for("ftp://s3.example.com"), runtime()).unwrap_err();
        assert!(matches!(err, ReplicationError::Terminal(_)));
    }

    #[test]
    fn dest_for_resolves_per_source_with_default_fallback() {
        let mut dest_buckets = HashMap::new();
        dest_buckets.insert("logs-src".to_owned(), "logs-dst".to_owned());
        dest_buckets.insert("media-src".to_owned(), "media-dst".to_owned());
        let cfg = S3SinkConfig {
            endpoint: "http://s3.example.com".to_owned(),
            dest_bucket: "fallback-dst".to_owned(),
            dest_buckets,
            region: "us-east-1".to_owned(),
            access_key_id: "AKID".to_owned(),
            secret_access_key: "secret".into(),
            ca_cert_path: None,
            ca_cert_pem: None,
            insecure_skip_verify: false,
            allow_internal_endpoints: false,
            allow_plaintext_sse_over_http: false,
            reject_ttl_objects: false,
        };
        let sink = HttpS3Sink::new(cfg, runtime()).unwrap();
        // Mapped sources resolve to their explicit destinations.
        assert_eq!(sink.dest_for("logs-src"), "logs-dst");
        assert_eq!(sink.dest_for("media-src"), "media-dst");
        // An unmapped source falls back to the default destination bucket.
        assert_eq!(sink.dest_for("other-src"), "fallback-dst");
    }

    #[test]
    fn request_path_uses_resolved_dest_bucket() {
        let sink = HttpS3Sink::new(cfg_for("http://s3.example.com"), runtime()).unwrap();
        assert_eq!(sink.request_path("dst", "a/b c"), "/dst/a/b%20c");
    }

    /// A self-signed CA certificate (PEM), used to exercise the custom-CA trust path. Generated
    /// once with `openssl req -x509` (CN=cairn-test-ca, 100-year validity) so the test is
    /// hermetic and needs no tooling at run time.
    const TEST_CA_PEM: &str = "-----BEGIN CERTIFICATE-----\n\
MIIDEzCCAfugAwIBAgIUe4M5AXhgFTWt7qnOtCOt72yDEfMwDQYJKoZIhvcNAQEL\n\
BQAwGDEWMBQGA1UEAwwNY2Fpcm4tdGVzdC1jYTAgFw0yNjA2MDcxMTMyMjVaGA8y\n\
MTI2MDUxNDExMzIyNVowGDEWMBQGA1UEAwwNY2Fpcm4tdGVzdC1jYTCCASIwDQYJ\n\
KoZIhvcNAQEBBQADggEPADCCAQoCggEBAM8wfaaCovY1pSPYotW+aXm4JvDQauQv\n\
UkwLZTNkyuG3/7N+jzSZIC1BS+tPej+ekQjm8us3zp0f4FDTEBsxc1pX144arIAT\n\
coJn1mH1mKNgGF/Nj+y35mWWIH7DRFja1Wf4rl12P4qRo705n406k6mRtwp6o++m\n\
kkW4VuO0X5GfSsx0ZGkZ2MAo2wTSyBKHgxv7tqzHNYrZdFmUNFs1K1eDP1kW61+Q\n\
Vj5eRHbOMOsKaDRyXmFs+6I1jMJa+4XlYxJ8BMFhIruX5PYcRyOjSUaPGI3y/Twm\n\
GJb6l3R0TTD82AP+TOdkAB1O/ivPZuaL/5tlpxb3R4EN5im28q4jZh0CAwEAAaNT\n\
MFEwHQYDVR0OBBYEFMALcto1SS3baEY/CfRjatZ5eIX4MB8GA1UdIwQYMBaAFMAL\n\
cto1SS3baEY/CfRjatZ5eIX4MA8GA1UdEwEB/wQFMAMBAf8wDQYJKoZIhvcNAQEL\n\
BQADggEBALXMpLBStTKTWhAD8cbLWazTknzSkPAblHLpg6i11lqXl/F/KZ6kFXlw\n\
YsOAWDXJ/sRVjIYHw6383+wv2fDe5HFmZfiRAVrCgGciN6nEuj7uMIBBMWushgwB\n\
lKW7AYk2V0jamYhThbAyqUmu4JEvfJY7jQfv3S6kjVPLQtPe8N5qSMML44oC+bi2\n\
V+IAp6sZrU2TNVgeOnP18BtJWFoKmHXgSs5eJtDcmw41llD1CCUnVjSfUGPmHNSb\n\
hO1QwFPernIBHXfT8PObpNX2wryLTH1rMSJwHt50++2EPnR0Npi85smSQ4GglyTw\n\
+/7AJl5aMXyWTz4YhkL9aoTvLfbWrz8=\n\
-----END CERTIFICATE-----\n";

    /// An https endpoint with `insecure_skip_verify` builds: the connector is constructed through
    /// the `with_tls_config` path with the no-op verifier installed (no `.dangerous()` shortcut on
    /// hyper-rustls), so a sink against a self-signed endpoint comes up.
    #[test]
    fn builds_https_with_insecure_skip_verify() {
        let mut cfg = cfg_for("https://self-signed.example.com");
        cfg.insecure_skip_verify = true;
        let sink = HttpS3Sink::new(cfg, runtime()).expect("insecure-skip-verify https sink builds");
        assert_eq!(sink.scheme, "https");
        assert_eq!(sink.authority, "self-signed.example.com");
    }

    /// A custom CA path is honoured: the PEM bundle is read and a sink built against it. A bundle
    /// that contains no certificates is rejected, and a path that conflicts with skip-verify is
    /// rejected, so the trust source is unambiguous.
    #[test]
    fn builds_https_with_custom_ca_path() {
        let dir = tempfile::tempdir().unwrap();
        let ca = dir.path().join("ca.pem");
        std::fs::write(&ca, TEST_CA_PEM).unwrap();

        // The bundle parses into a non-empty root store.
        let roots = load_root_store(&ca).expect("CA bundle loads");
        assert_eq!(roots.len(), 1, "exactly the one test CA is trusted");

        // And a sink against an https endpoint with that CA constructs.
        let mut cfg = cfg_for("https://peer.example.com");
        cfg.ca_cert_path = Some(ca);
        let sink = HttpS3Sink::new(cfg, runtime()).expect("custom-CA https sink builds");
        assert_eq!(sink.scheme, "https");
    }

    /// A CA bundle with no certificates in it is a misconfiguration, not a transient failure.
    #[test]
    fn empty_ca_bundle_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let ca = dir.path().join("empty.pem");
        std::fs::write(&ca, "not a certificate\n").unwrap();
        let err = load_root_store(&ca).unwrap_err();
        assert!(matches!(err, ReplicationError::Terminal(_)));
    }

    /// A missing CA file is terminal (the path is wrong; retrying will not fix it).
    #[test]
    fn missing_ca_file_is_rejected() {
        let err = load_root_store(Path::new("/no/such/ca.pem")).unwrap_err();
        assert!(matches!(err, ReplicationError::Terminal(_)));
        // ...and surfaces through sink construction too.
        let mut cfg = cfg_for("https://peer.example.com");
        cfg.ca_cert_path = Some(PathBuf::from("/no/such/ca.pem"));
        assert!(HttpS3Sink::new(cfg, runtime()).is_err());
    }

    /// Setting both a CA path and skip-verify is contradictory and rejected at construction.
    #[test]
    fn ca_path_and_skip_verify_conflict_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let ca = dir.path().join("ca.pem");
        std::fs::write(&ca, TEST_CA_PEM).unwrap();
        let mut cfg = cfg_for("https://peer.example.com");
        cfg.ca_cert_path = Some(ca);
        cfg.insecure_skip_verify = true;
        let err = HttpS3Sink::new(cfg, runtime()).unwrap_err();
        assert!(matches!(err, ReplicationError::Terminal(_)));
    }

    /// The no-op verifier accepts any certificate and signature, and advertises a non-empty,
    /// provider-backed scheme set (so the handshake offers a real list).
    #[test]
    fn no_verification_accepts_everything() {
        let v = NoVerification::new();
        assert!(!v.supported_verify_schemes().is_empty());
        // verify_server_cert returns Ok for an arbitrary (here empty) certificate.
        let cert = CertificateDer::from(vec![0u8; 4]);
        let name = ServerName::try_from("example.com").unwrap();
        assert!(
            v.verify_server_cert(&cert, &[], &name, &[], UnixTime::now())
                .is_ok()
        );
    }

    /// The plaintext `http://` path is unaffected by the trust knobs (they apply only to TLS), so
    /// the default single-target node->node path keeps building exactly as before.
    #[test]
    fn http_endpoint_unaffected_by_trust_defaults() {
        let sink =
            HttpS3Sink::new(cfg_for("http://s3.example.com:9000"), runtime()).expect("http builds");
        assert_eq!(sink.scheme, "http");
    }

    /// Audit RUN-04: under strict rule routing (the single-target env replication path), two
    /// plain-destination rules for one source bucket each resolve their own stamped rule id to their
    /// own destination bucket; a missing rule fails closed as retryable `Unavailable` instead of
    /// falling back to the default destination.
    #[test]
    fn strict_rule_destinations_route_exact_rule_and_fail_closed_on_missing() {
        let mut destinations = HashMap::new();
        destinations.insert(
            ("logs".to_owned(), "rule-a".to_owned()),
            "dest-a".to_owned(),
        );
        destinations.insert(
            ("logs".to_owned(), "rule-b".to_owned()),
            "dest-b".to_owned(),
        );
        let sink = HttpS3Sink::new(cfg_for("https://s3.example.com"), runtime())
            .expect("sink builds")
            .with_rule_destinations(destinations);
        assert_eq!(sink.dest_for_rule("logs", "rule-a").unwrap(), "dest-a");
        assert_eq!(sink.dest_for_rule("logs", "rule-b").unwrap(), "dest-b");
        let error = sink
            .dest_for_rule("logs", "rule-missing")
            .expect_err("unconfigured rule must fail closed");
        assert!(
            matches!(error, ReplicationError::Unavailable(_)),
            "missing route must be retryable/owed, got {error:?}"
        );
        // A source with no configured rule never silently inherits the sink config's default bucket.
        assert!(sink.dest_for_rule("other", "rule-a").is_err());

        // Without strict rule routes the legacy fixed-target behaviour is unchanged.
        let fixed = HttpS3Sink::new(cfg_for("https://s3.example.com"), runtime()).unwrap();
        assert_eq!(fixed.dest_for_rule("logs", "rule-a").unwrap(), "dest");
    }
}
