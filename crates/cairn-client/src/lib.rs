//! The remote-administration CLI client (ARCH 24.2).
//!
//! This module is a thin HTTP client over the running server's API endpoint:
//!
//!  * the **management JSON API** under `/api/v1` (ARCH 22) — admin-gated, authenticated with a
//!    first-party Bearer token `Authorization: Bearer <access>.<secret>` (ARCH 14.4); and
//!  * the **S3 data plane** at `/{bucket}/{key}` for object get/put/delete, which accepts the same
//!    explicit Bearer token (the authenticator chain treats `Bearer …` uniformly across both
//!    surfaces), so object operations need no SigV4 signing here.
//!
//! It carries no privileged logic of its own: every command maps to one (occasionally two) HTTP
//! calls, prints a concise human summary by default or the raw JSON under `--json`, and exits
//! non-zero on any non-2xx response, reporting the HTTP status, known error categories, and
//! validated Cairn request IDs on stderr.
//!
//! The wire response shapes are mirrored here as minimal `Deserialize` structs rather than reused
//! from `cairn_control::wire`, whose `wire` module is private to that crate; mirroring keeps this
//! client decoupled and avoids widening another crate's surface.

use clap::{ArgGroup, Args, Parser, Subcommand};
use std::io::{IsTerminal, Read, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use bytes::Bytes;
use http::{Method, Request};
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::Frame;
use hyper_rustls::HttpsConnector;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

mod mcp;
mod wire;

pub use wire::RequestCommand;

/// The published release tag or the qualified version of a development build.
pub const CAIRN_VERSION: &str = include_str!(concat!(env!("OUT_DIR"), "/version.txt"));

/// Arguments for a remote-only Cairn client.
#[derive(Debug, Parser)]
#[command(name = "cairn", version = CAIRN_VERSION, about = "Cairn storage client")]
pub struct Cli {
    /// Connection and output options.
    #[command(flatten)]
    pub opts: RemoteOpts,
    /// Command to run against a Cairn node.
    #[command(subcommand)]
    pub command: RemoteCommand,
}

/// The default API endpoint (native administration and S3).
pub const DEFAULT_ENDPOINT: &str = "http://127.0.0.1:7373";

// ---------------------------------------------------------------------------------------
// Subcommand tree
// ---------------------------------------------------------------------------------------

/// Connection + output options shared by every remote subcommand. Each is sourced from a flag or,
/// when absent, the corresponding `CAIRN_*` environment variable.
#[derive(Debug, Clone, Args)]
pub struct RemoteOpts {
    /// The API endpoint used for both administration and S3 operations.
    #[arg(long = "api-endpoint", env = "CAIRN_API_ENDPOINT", default_value = DEFAULT_ENDPOINT, global = true)]
    pub api_endpoint: String,
    /// The access-key identifier, passed as one exact string.
    #[arg(long, env = "CAIRN_ACCESS_KEY", global = true)]
    pub access_key: Option<String>,
    /// The secret key, passed as one exact string.
    #[arg(long, env = "CAIRN_SECRET_KEY", hide_env_values = true, global = true)]
    pub secret_key: Option<cairn_types::SecretString>,
    /// Emit machine-readable JSON for CLI commands. MCP always uses JSON-RPC.
    #[arg(long, global = true)]
    pub json: bool,
}

/// The remote-administration command groups.
#[derive(Debug, Subcommand)]
pub enum RemoteCommand {
    /// Bucket operations.
    Bucket {
        #[command(subcommand)]
        cmd: BucketCmd,
    },
    /// User operations.
    User {
        #[command(subcommand)]
        cmd: UserCmd,
    },
    /// Replication operations.
    Replication {
        #[command(subcommand)]
        cmd: ReplicationCmd,
    },
    /// Object operations (over the S3 data plane, authenticated with the same Bearer token).
    Object {
        #[command(subcommand)]
        cmd: ObjectCmd,
    },
    /// Send a path-style S3 request.
    #[command(subcommand)]
    S3(RequestCommand),
    /// Send a native management request.
    #[command(subcommand)]
    Api(RequestCommand),
    /// Object sharing: persistent share links + interoperable presigned URLs (ARCH 15.8).
    Share {
        #[command(subcommand)]
        cmd: ShareCmd,
    },
    /// Import buckets + objects from another S3-compatible store into this node (ARCH 27.7).
    Import {
        #[command(subcommand)]
        cmd: ImportCmd,
    },
    /// OpenID Connect settings and provider discovery.
    Oidc {
        /// Emit machine-readable JSON (also available as --json).
        #[arg(short, long, global = true, value_parser = ["json"])]
        output: Option<String>,
        #[command(subcommand)]
        cmd: OidcCmd,
    },
    /// Serve Model Context Protocol tools over standard input and output.
    Mcp,
    /// Print the store overview (`GET /api/v1/overview`).
    Overview,
}

#[derive(Debug, Subcommand)]
pub enum OidcCmd {
    /// Show effective settings without displaying the client secret.
    Status,
    /// Update settings and revoke existing Cairn OIDC sessions.
    ///
    /// Settings managed by CAIRN_OIDC_* are read-only here (HTTP 409 Conflict).
    Set(OidcSetArgs),
    /// Check provider discovery and signing keys without saving settings.
    Test {
        /// Test this issuer instead of the configured issuer.
        #[arg(long, value_name = "URL")]
        issuer: Option<String>,
    },
}

#[derive(Debug, Args)]
#[command(group(ArgGroup::new("changes").required(true).multiple(true)))]
pub struct OidcSetArgs {
    /// Enable or disable OIDC sign-in.
    #[arg(long, value_name = "true|false", group = "changes")]
    enabled: Option<bool>,
    /// Provider name shown on the login page.
    #[arg(long, group = "changes")]
    display_name: Option<String>,
    /// Provider issuer URL.
    #[arg(long, value_name = "URL", group = "changes")]
    issuer: Option<String>,
    /// Client ID registered with the provider.
    #[arg(long, group = "changes")]
    client_id: Option<String>,
    /// Read the UTF-8 client secret from a file, or use '-' for piped stdin.
    ///
    /// One trailing LF or CRLF is removed. Omit this option or pass empty input to keep
    /// the saved secret.
    #[arg(long, value_name = "PATH", group = "changes")]
    client_secret_file: Option<PathBuf>,
    /// Comma-separated list of scopes.
    #[arg(long, group = "changes")]
    scopes: Option<String>,
    /// Name of the ID token claim containing group membership.
    #[arg(long, group = "changes")]
    group_claim: Option<String>,
    /// Comma-separated list of permitted groups; pass an empty value to clear the list.
    #[arg(long, group = "changes")]
    allowed_groups: Option<String>,
    /// Expected settings revision. Defaults to the revision fetched before saving.
    #[arg(long)]
    revision: Option<u64>,
}

#[derive(Debug, Subcommand)]
pub enum ImportCmd {
    /// Start an import job from a remote S3 source, then tail its progress.
    Run {
        /// The source S3 endpoint base URL.
        #[arg(long)]
        source_endpoint: String,
        /// The SigV4 signing region for the source.
        #[arg(long, default_value = "us-east-1")]
        region: String,
        /// The source admin access-key id.
        #[arg(long)]
        source_key: String,
        /// The source admin secret (or set `CAIRN_IMPORT_SOURCE_SECRET`).
        #[arg(long, env = "CAIRN_IMPORT_SOURCE_SECRET")]
        source_secret: cairn_types::SecretString,
        /// A bucket to import, as `SRC` or `SRC:DEST` (repeatable). Omit to import every source bucket.
        #[arg(long = "bucket", value_name = "SRC[:DEST]")]
        buckets: Vec<String>,
        /// Object-copy concurrency (defaults to the server's setting).
        #[arg(long)]
        workers: Option<u32>,
        /// Path to a PEM CA bundle to trust for an `https` source.
        #[arg(long)]
        ca_cert: Option<std::path::PathBuf>,
        /// Accept any TLS certificate from the source (testing only).
        #[arg(long)]
        insecure_skip_verify: bool,
        /// Print the request that would be sent without creating a job.
        #[arg(long)]
        dry_run: bool,
        /// Create the job and return immediately instead of tailing progress.
        #[arg(long)]
        detach: bool,
    },
    /// List import jobs.
    Ls,
    /// Show one import job's status.
    Status {
        /// The job id.
        id: String,
    },
    /// Cancel an import job.
    Cancel {
        /// The job id.
        id: String,
    },
    /// Resume a failed or cancelled import job.
    Resume {
        /// The job id.
        id: String,
    },
}

#[derive(Debug, Clone, Copy, clap::ValueEnum)]
pub enum ShareDelivery {
    Api,
    ConsoleDownload,
}

#[derive(Debug, Subcommand)]
pub enum ShareCmd {
    /// Create a persistent, revocable share link for an object.
    Create {
        /// The bucket.
        bucket: String,
        /// The object key.
        key: String,
        /// Validity, e.g. `24h`, `7d`, `3600s`. Defaults to 24h; use `--forever` for no expiry.
        #[arg(long)]
        expires: Option<String>,
        /// Never expire (works until revoked).
        #[arg(long, conflicts_with = "expires")]
        forever: bool,
        /// Serve the share through the API or as a console download.
        #[arg(long, value_enum, default_value = "api")]
        delivery: ShareDelivery,
        /// Force download instead of viewing inline.
        #[arg(long)]
        download: bool,
        /// Suggested filename when saving the object (defaults to its basename).
        #[arg(long)]
        filename: Option<String>,
        /// Pin to a specific version id (default: always the current version).
        #[arg(long)]
        version: Option<String>,
    },
    /// Mint an interoperable S3 presigned URL (download by default; `--upload` for PUT).
    Presign {
        /// The bucket.
        bucket: String,
        /// The object key.
        key: String,
        /// Validity, e.g. `1h`, `12h` (max 12 hours).
        #[arg(long)]
        expires: String,
        /// Make an upload (PUT) link instead of a download (GET) link.
        #[arg(long)]
        upload: bool,
        /// Pin the content type for an upload link.
        #[arg(long)]
        content_type: Option<String>,
    },
    /// List a bucket's shares, or one object's.
    List {
        /// The bucket.
        bucket: String,
        /// Restrict to one object key.
        #[arg(long)]
        key: Option<String>,
    },
    /// Revoke a share by its stable, non-secret id.
    Revoke {
        /// The bucket.
        bucket: String,
        /// The share id returned at creation and by list.
        id: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum BucketCmd {
    /// List buckets.
    Ls,
    /// Create a bucket.
    Create {
        /// The bucket name.
        name: String,
    },
    /// Delete a bucket (force-empties it first, then removes it).
    Rm {
        /// The bucket name.
        name: String,
    },
    /// Force-empty a bucket. The management API's delete both empties and removes the bucket, so
    /// this is an alias for `rm` (there is no empty-but-keep endpoint).
    ForceEmpty {
        /// The bucket name.
        name: String,
    },
    /// Bucket configuration.
    Config {
        #[command(subcommand)]
        cmd: BucketConfigCmd,
    },
    /// Per-object TTL settings.
    Ttl {
        #[command(subcommand)]
        cmd: BucketTtlCmd,
    },
}

#[derive(Debug, Subcommand)]
pub enum BucketTtlCmd {
    /// Show the bucket's object-TTL setting.
    Show {
        /// The bucket name.
        name: String,
    },
    /// Enable or disable the bucket's object-TTL setting.
    Set {
        /// The bucket name.
        name: String,
        /// Maximum TTL in days (default 365; allowed 1..=3650).
        #[arg(long)]
        max_days: Option<u64>,
        /// Disable object TTL for the bucket.
        #[arg(long, conflicts_with = "max_days")]
        disable: bool,
    },
}

#[derive(Debug, Subcommand)]
pub enum BucketConfigCmd {
    /// Read a configuration aspect (one of: policy, cors, lifecycle, replication, tagging,
    /// object_ttl).
    Get {
        /// The bucket name.
        name: String,
        /// The aspect to read.
        aspect: String,
    },
    /// Set a configuration aspect from a JSON file body.
    Set {
        /// The bucket name.
        name: String,
        /// The aspect to write.
        aspect: String,
        /// The JSON document to send as the aspect body.
        #[arg(long)]
        file: PathBuf,
    },
}

#[derive(Debug, Subcommand)]
pub enum UserCmd {
    /// List users.
    Ls,
    /// Create a user and print its one-time credentials.
    Create {
        /// The display name.
        name: String,
        /// Attach a canned replication identity policy scoped to this destination bucket.
        #[arg(long)]
        replication_policy_bucket: Option<String>,
    },
    /// Rotate a user's Bearer credentials, printing the fresh secret once.
    Rotate {
        /// The user id.
        id: String,
    },
    /// Permanently delete a user, revoking all of its access immediately. Refused for the root
    /// administrator, the last administrator, yourself, and a user that still owns buckets.
    Rm {
        /// The user id.
        id: String,
    },
    /// Set or clear a user's byte quota.
    Quota {
        /// The user id.
        id: String,
        /// The new quota in bytes, or the literal `none` to remove the limit.
        value: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum ReplicationCmd {
    /// Replication target operations.
    Target {
        #[command(subcommand)]
        cmd: ReplicationTargetCmd,
    },
    /// Show per-bucket replication status.
    Status {
        /// The source bucket.
        bucket: String,
    },
    /// Requeue this bucket's failed replication entries.
    Retry {
        /// The source bucket.
        bucket: String,
    },
    /// Backfill existing objects to the destination (existing-object replication / resync).
    ///
    /// TRAP: this does nothing unless an enabled rule sets `ExistingObjectReplication` — edit the
    /// rule first. It also enumerates CURRENT versions only. With `--force` the bucket's already
    /// terminal (`completed`/`failed`) outbox entries are requeued first, which is REQUIRED for a
    /// second repair pass inside `CAIRN_REPLICATION_RETENTION_SECS` — without it the idempotent
    /// enqueue silently no-ops and the resync repairs nothing.
    Resync {
        /// The source bucket.
        bucket: String,
        /// Requeue already-terminal entries so versions that replicated (wrongly) are re-shipped.
        #[arg(long)]
        force: bool,
        /// With `--force`, requeue every terminal entry rather than only the encrypted ones.
        ///
        /// `requires = "force"`: on its own this flag does nothing at all (the requeue only happens
        /// under `--force`), and a resync that quietly did the narrow thing while the operator
        /// believed they had widened it is exactly the failure mode this command exists to avoid.
        #[arg(long, requires = "force")]
        all_versions: bool,
    },
}

#[derive(Debug, Subcommand)]
pub enum ReplicationTargetCmd {
    /// Add a replication target to a bucket.
    Add {
        /// The source bucket.
        bucket: String,
        /// The destination endpoint base URL (distinct from the connection `--api-endpoint`).
        #[arg(long = "target-endpoint")]
        endpoint: String,
        /// The SigV4 signing region for the destination.
        #[arg(long)]
        region: String,
        /// The destination bucket.
        #[arg(long)]
        dest_bucket: String,
        /// The destination access-key id.
        #[arg(long)]
        access_key: String,
        /// The destination secret access key.
        #[arg(long)]
        secret: cairn_types::SecretString,
    },
}

#[derive(Debug, Subcommand)]
pub enum ObjectCmd {
    /// List one page of objects through the native management API (administrator).
    #[command(visible_alias = "list")]
    Ls {
        /// The bucket.
        bucket: String,
        /// Restrict to keys under this prefix.
        #[arg(long)]
        prefix: Option<String>,
        /// Continue with the cursor returned by the previous page.
        #[arg(long)]
        cursor: Option<String>,
        /// Maximum entries to return.
        #[arg(long, value_parser = clap::value_parser!(u16).range(1..=1000))]
        limit: Option<u16>,
    },
    /// Inspect the object's length, type, ETag and version without downloading it.
    Stat {
        /// The bucket.
        bucket: String,
        /// The object key.
        key: String,
        /// Inspect this exact version.
        #[arg(long)]
        version_id: Option<String>,
    },
    /// Download an object to stdout or a file.
    Get {
        /// The bucket.
        bucket: String,
        /// The object key.
        key: String,
        /// Write to this file instead of stdout.
        #[arg(short = 'o', long)]
        output: Option<PathBuf>,
        /// Download this exact version.
        #[arg(long)]
        version_id: Option<String>,
    },
    /// Upload a file as an object.
    Put {
        /// The bucket.
        bucket: String,
        /// The object key.
        key: String,
        /// The local file to upload.
        #[arg(long)]
        file: PathBuf,
        /// Record this media type instead of application/octet-stream.
        #[arg(long)]
        content_type: Option<String>,
    },
    /// Delete an object.
    #[command(visible_alias = "delete")]
    Rm {
        /// The bucket.
        bucket: String,
        /// The object key.
        key: String,
        /// Delete this exact version instead of targeting the current object.
        #[arg(long)]
        version_id: Option<String>,
    },
}

// ---------------------------------------------------------------------------------------
// Wire DTOs (minimal mirrors of cairn_control::wire response shapes)
// ---------------------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct ErrorResp {
    error: String,
    request_id: Option<String>,
}

#[derive(Deserialize, Serialize)]
struct OidcFields {
    enabled: bool,
    display_name: String,
    issuer: String,
    client_id: String,
    scopes: Vec<String>,
    group_claim: String,
    allowed_groups: Vec<String>,
}

// Allowlist the response fields even for JSON output; never forward a raw settings body.
#[derive(Deserialize, Serialize)]
struct OidcSettings {
    #[serde(flatten)]
    fields: OidcFields,
    source: String,
    editable: bool,
    has_client_secret: bool,
    callback_url: String,
    revision: u64,
}

#[derive(Serialize)]
struct OidcUpdate<'a> {
    #[serde(flatten)]
    fields: OidcFields,
    revision: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    client_secret: Option<&'a str>,
}

#[derive(Deserialize, Serialize)]
struct OidcDiscovery {
    ok: bool,
    issuer: String,
    authorization_endpoint: String,
    token_endpoint: String,
    jwks_uri: String,
    scopes_supported: Option<Vec<String>>,
}

#[derive(Debug, Deserialize)]
struct BucketListEntry {
    name: String,
    versioning: String,
    #[serde(default)]
    owner_id: String,
}

#[derive(Debug, Deserialize)]
struct BucketListResp {
    buckets: Vec<BucketListEntry>,
}

#[derive(Debug, Deserialize)]
struct CreateBucketResp {
    name: String,
}

#[derive(Debug, Deserialize)]
struct ObjectEntry {
    key: String,
    size: u64,
    #[serde(default)]
    etag: String,
}

#[derive(Debug, Deserialize)]
struct ObjectListResp {
    objects: Vec<ObjectEntry>,
    #[serde(default)]
    common_prefixes: Vec<String>,
    next: Option<String>,
}

#[derive(Debug, Deserialize)]
struct UserListEntry {
    id: String,
    display_name: String,
    access_key_id: String,
    role: String,
    is_active: bool,
}

#[derive(Debug, Deserialize)]
struct UserListResp {
    users: Vec<UserListEntry>,
}

#[derive(Debug, Deserialize)]
struct CreateUserResp {
    id: String,
    bearer_access_key_id: String,
    bearer_secret: cairn_types::SecretString,
    s3_access_key_id: String,
    s3_secret_key: cairn_types::SecretString,
}

#[derive(Debug, Deserialize)]
struct RotateCredentialsResp {
    bearer_access_key_id: String,
    bearer_secret: cairn_types::SecretString,
}

#[derive(Debug, Deserialize)]
struct CreateReplicationTargetResp {
    arn: String,
}

#[derive(Debug, Deserialize)]
struct ReplicationStatusError {
    key: String,
    #[serde(default)]
    error: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ReplicationStatusResp {
    bucket: String,
    pending: u64,
    failed: u64,
    #[serde(default)]
    recent_errors: Vec<ReplicationStatusError>,
}

#[derive(Debug, Deserialize)]
struct ReplicationRetryResp {
    requeued: bool,
    failed_observed: u64,
}

#[derive(Debug, Deserialize)]
struct ReplicationResyncResp {
    started: bool,
    #[serde(default)]
    forced: bool,
    /// The SCOPE the force ran with. Decoded because `forced: true` alone does not tell the operator
    /// whether `--all-versions` was actually honoured — and the difference is whether every terminal
    /// entry in the bucket is re-shipped or only the encrypted keys. Printing `forced=true` without
    /// it is the same ambiguity as not echoing the scope at all.
    #[serde(default)]
    only_encrypted: bool,
    /// Echoed so the CLI can shout when the backfill will enqueue nothing (see the resync doc
    /// comment in `cairn-control`: this is the trap operators hit first).
    #[serde(default)]
    existing_object_replication: bool,
}

#[derive(Debug, Deserialize)]
struct OverviewResp {
    buckets: u64,
    objects: u64,
    versions: u64,
    logical_bytes: u64,
    physical_bytes: u64,
    compression_ratio: f64,
}

// ---------------------------------------------------------------------------------------
// Config resolution and URL/header construction (the unit-tested core)
// ---------------------------------------------------------------------------------------

/// The resolved client configuration: normalized control/data endpoints (no trailing slash), the
/// Bearer token, and the output mode. Built once from [`RemoteOpts`].
#[derive(Debug, Clone)]
struct ClientConfig {
    /// The management endpoint base URL without a trailing slash.
    endpoint: String,
    /// The full Bearer token value (`<access>.<secret>`), or `None` when credentials are absent.
    token: Option<cairn_types::SecretString>,
    /// Whether to emit raw JSON.
    json: bool,
}

impl ClientConfig {
    /// Resolve the options into a client config: trim the endpoint's trailing slash and, when both
    /// halves are present, join the access key and secret into the Bearer token.
    fn resolve(opts: &RemoteOpts) -> Self {
        let endpoint = opts.api_endpoint.trim_end_matches('/').to_owned();
        let token = bearer_token(
            opts.access_key.as_deref(),
            opts.secret_key
                .as_ref()
                .map(cairn_types::SecretString::expose_secret),
        )
        .map(cairn_types::SecretString::from);
        Self {
            endpoint,
            token,
            json: opts.json,
        }
    }

    /// Build the absolute URL for a management-API subpath (which must start with `/`).
    fn api_url(&self, subpath: &str) -> String {
        format!("{}/api/v1{subpath}", self.endpoint)
    }

    /// Build the absolute URL for an S3 data-plane object at `/{bucket}/{key}`.
    fn object_url(&self, bucket: &str, key: &str) -> String {
        format!(
            "{}/{}/{}",
            self.endpoint,
            pct_encode_segment(bucket),
            pct_encode_path(key)
        )
    }

    fn checked_object_url(
        &self,
        bucket: &str,
        key: &str,
        version_id: Option<&str>,
    ) -> Result<String, String> {
        cairn_types::BucketName::parse(bucket).map_err(|_| "invalid bucket name")?;
        cairn_types::ObjectKey::parse(key).map_err(|_| "invalid object key")?;
        let mut url = self.object_url(bucket, key);
        if let Some(version_id) = version_id {
            if version_id.is_empty() || version_id.len() > 1024 {
                return Err("invalid object version ID".into());
            }
            url.push_str("?versionId=");
            url.push_str(&encode_query(version_id));
        }
        Ok(url)
    }
}

/// Build the Bearer token value from the two credential halves. Returns `None` unless *both* are
/// present, so an incomplete pair never produces a half-formed header.
fn bearer_token(access: Option<&str>, secret: Option<&str>) -> Option<String> {
    match (access, secret) {
        (Some(a), Some(s)) if !a.is_empty() && !s.is_empty() => {
            Some(cairn_auth::encode_bearer_token(a, s))
        }
        _ => None,
    }
}

/// Build the `Authorization: Bearer …` header value from a token.
fn authorization_value(token: &str) -> String {
    format!("Bearer {token}")
}

/// Percent-encode one path segment (a bucket or key component), keeping the unreserved set; `/` is
/// encoded so a single segment cannot inject a path separator.
// --- import-job response mirrors (a subset of the server DTOs; serde ignores extra fields) ---

#[derive(Debug, Deserialize)]
struct CreateImportResp {
    id: String,
}

#[derive(Debug, Deserialize)]
struct ImportJobEntry {
    id: String,
    source_endpoint: String,
    state: String,
    objects_done: u64,
    objects_total: u64,
    bytes_done: u64,
}

#[derive(Debug, Deserialize)]
struct ImportListResp {
    jobs: Vec<ImportJobEntry>,
}

#[derive(Debug, Deserialize)]
struct ImportBucketProgressWire {
    source_bucket: String,
    dest_bucket: String,
    state: String,
    objects_done: u64,
    objects_total: u64,
    last_error: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ImportJobDetail {
    #[serde(flatten)]
    entry: ImportJobEntry,
    buckets: Vec<ImportBucketProgressWire>,
    last_error: Option<String>,
}

/// Parse a `--bucket` value: `SRC` or `SRC:DEST`. An empty or missing dest defaults to the source.
fn parse_bucket_map(s: &str) -> (String, String) {
    match s.split_once(':') {
        Some((src, dst)) if !dst.is_empty() => (src.to_owned(), dst.to_owned()),
        _ => {
            let src = s.trim_end_matches(':').to_owned();
            (src.clone(), src)
        }
    }
}

fn pct_encode_segment(s: &str) -> String {
    pct_encode(s, false)
}

/// Percent-encode an object key for the wire, keeping the unreserved set and `/` (the S3 data plane
/// is path-style, so embedded slashes are real key separators).
fn pct_encode_path(s: &str) -> String {
    pct_encode(s, true)
}

fn pct_encode(s: &str, keep_slash: bool) -> String {
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            b'/' if keep_slash => out.push('/'),
            _ => {
                out.push('%');
                out.push(hex_upper(b >> 4));
                out.push(hex_upper(b & 0x0f));
            }
        }
    }
    out
}

fn hex_upper(nibble: u8) -> char {
    match nibble {
        0..=9 => (b'0' + nibble) as char,
        _ => (b'A' + (nibble - 10)) as char,
    }
}

/// Map a management-API config aspect to its `GET /buckets/{name}/config` JSON field. The contract
/// returns every aspect under one document, so `config get` reads that document and projects the
/// requested field. Returns `None` for an unknown aspect.
fn config_aspect_field(aspect: &str) -> Option<&'static str> {
    match aspect {
        "policy" => Some("policy"),
        "cors" => Some("cors"),
        "lifecycle" => Some("lifecycle"),
        "tagging" => Some("tagging"),
        "replication" => Some("replication"),
        "object_ttl" => Some("object_ttl"),
        _ => None,
    }
}

/// Map a config aspect to its `PUT` management-API subpath under the bucket. Only `policy` is
/// settable through a dedicated endpoint in the current contract.
fn config_set_subpath(name: &str, aspect: &str) -> Option<String> {
    match aspect {
        "policy" => Some(format!("/buckets/{}/policy", pct_encode_segment(name))),
        "object_ttl" => Some(format!("/buckets/{}/object-ttl", pct_encode_segment(name))),
        _ => None,
    }
}

// ---------------------------------------------------------------------------------------
// HTTP transport
// ---------------------------------------------------------------------------------------

type ClientBody = UnsyncBoxBody<Bytes, std::io::Error>;
type HttpClient = Client<HttpsConnector<HttpConnector>, ClientBody>;

fn full_body(body: Bytes) -> ClientBody {
    Full::new(body)
        .map_err(|never: std::convert::Infallible| match never {})
        .boxed_unsync()
}

/// Stream a local file through Hyper without buffering the whole upload in memory (CON-11).
fn file_body(file: std::fs::File) -> ClientBody {
    use std::io::Read;
    let stream = futures_util::stream::unfold(Some(file), |state| async move {
        let mut file = state?;
        let mut chunk = vec![0u8; 64 * 1024];
        match file.read(&mut chunk) {
            Ok(0) => None,
            Ok(n) => {
                chunk.truncate(n);
                Some((
                    Ok::<_, std::io::Error>(Frame::data(Bytes::from(chunk))),
                    Some(file),
                ))
            }
            Err(error) => Some((Err(error), None)),
        }
    });
    StreamBody::new(stream).boxed_unsync()
}

/// A completed HTTP response: status plus the fully-buffered body.
struct HttpResponse {
    status: u16,
    request_id: Option<String>,
    body: Bytes,
}

/// Build the shared HTTP client. One connector serves both transports: `https_or_http()` dials
/// plaintext for `http://` and negotiates rustls for `https://`, matching the replication sink's
/// construction so the binary reuses the HTTP stack it already links.
fn build_client() -> HttpClient {
    // `webpki-roots` is the trust source enabled for `hyper-rustls` in the workspace; it bundles the
    // Mozilla root set, which is the right default for a CLI dialing a TLS endpoint. Plaintext
    // `http://` endpoints (the common loopback case) bypass TLS entirely via `https_or_http()`.
    let https = hyper_rustls::HttpsConnectorBuilder::new()
        .with_webpki_roots()
        .https_or_http()
        .enable_http1()
        .build();
    Client::builder(TokioExecutor::new()).build(https)
}

/// Send one streaming request, returning the response head/body for the caller to consume.
async fn send_raw(
    client: &HttpClient,
    cfg: &ClientConfig,
    method: Method,
    url: &str,
    content_type: Option<&str>,
    content_length: Option<u64>,
    body: ClientBody,
) -> Result<hyper::Response<hyper::body::Incoming>, String> {
    let mut builder = request_builder(cfg, method, url);
    if let Some(ct) = content_type {
        builder = builder.header(http::header::CONTENT_TYPE, ct);
    }
    if let Some(length) = content_length {
        builder = builder.header(http::header::CONTENT_LENGTH, length.to_string());
    }
    let req = builder
        .body(body)
        .map_err(|_| "Could not build the Cairn request")?;
    client
        .request(req)
        .await
        .map_err(|error| transport_failure(&error).to_owned())
}

fn transport_failure(error: &hyper_util::client::legacy::Error) -> &'static str {
    if error.is_connect() {
        "Could not connect to Cairn; check the configured endpoint, network, and TLS"
    } else {
        "Did not receive an HTTP response from Cairn; check server logs and verify writes before retrying"
    }
}

fn request_builder(cfg: &ClientConfig, method: Method, url: &str) -> http::request::Builder {
    let mut builder = Request::builder().method(method).uri(url);
    if let Some(token) = &cfg.token {
        let mut value = http::HeaderValue::from_str(&authorization_value(token.expose_secret()))
            .expect("encoded Cairn credentials are valid HTTP header values");
        value.set_sensitive(true);
        builder = builder.header(http::header::AUTHORIZATION, value);
    }
    builder
}

/// Send one request and buffer the full response body. The Bearer header is attached when a token
/// is configured.
async fn send(
    client: &HttpClient,
    cfg: &ClientConfig,
    method: Method,
    url: &str,
    content_type: Option<&str>,
    body: Bytes,
) -> Result<HttpResponse, String> {
    let length = body.len() as u64;
    let resp = send_raw(
        client,
        cfg,
        method,
        url,
        content_type,
        Some(length),
        full_body(body),
    )
    .await?;
    collect_api_response(resp).await
}

async fn collect_api_response(
    response: http::Response<hyper::body::Incoming>,
) -> Result<HttpResponse, String> {
    let status = response.status();
    let request_id = wire::response_request_id(response.headers()).map(str::to_owned);
    let body = response.into_body();
    let body = if status.is_success() {
        body.collect().await.map(|b| b.to_bytes()).map_err(|_| {
            with_request_id(
                "Could not read the Cairn response body".into(),
                request_id.as_deref(),
            )
        })?
    } else {
        collect_diagnostic_body(body).await
    };
    Ok(HttpResponse {
        status: status.as_u16(),
        request_id,
        body,
    })
}

/// Error details are best-effort; preserve the HTTP status if the body is incomplete.
async fn collect_diagnostic_body(mut body: hyper::body::Incoming) -> Bytes {
    const MAX_ERROR_BODY: usize = 64 * 1024;
    const ERROR_BODY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);
    tokio::time::timeout(ERROR_BODY_TIMEOUT, async move {
        let mut out = Vec::new();
        while let Some(frame) = body.frame().await {
            let Ok(frame) = frame else {
                return Bytes::new();
            };
            if let Ok(data) = frame.into_data() {
                if data.len() > MAX_ERROR_BODY - out.len() {
                    return Bytes::new();
                }
                out.extend_from_slice(&data);
            }
        }
        Bytes::from(out)
    })
    .await
    .unwrap_or_default()
}

fn with_request_id(mut message: String, request_id: Option<&str>) -> String {
    if let Some(id) = request_id {
        message.push_str(" (request ID ");
        message.push_str(id);
        message.push(')');
    }
    message
}

fn response_failure(
    operation: &str,
    status: u16,
    diagnostic: Option<&'static str>,
    request_id: Option<&str>,
) -> String {
    let status_text = http::StatusCode::from_u16(status)
        .ok()
        .and_then(|code| code.canonical_reason());
    let mut message = match status_text {
        Some(reason) => format!("{operation} failed: HTTP {status} {reason}"),
        None => format!("{operation} failed: HTTP {status}"),
    };
    if let Some(diagnostic) = diagnostic {
        message.push_str(": ");
        message.push_str(diagnostic);
    }
    with_request_id(message, request_id)
}

/// Classify exact management error messages; never format the server's input as text.
fn api_diagnostic(status: u16, error: &str) -> Option<&'static str> {
    const SAFE_MESSAGES: &[(u16, &str)] = &[
        (400, "invalid OIDC settings document"),
        (400, "invalid OIDC discovery test document"),
        (400, "OIDC issuer and client_id are required"),
        (
            400,
            "OIDC display_name must contain at most 128 printable characters",
        ),
        (
            400,
            "OIDC client_id must be non-empty when enabled and at most 512 printable characters",
        ),
        (
            400,
            "OIDC scopes must contain unique tokens, including openid",
        ),
        (
            400,
            "OIDC group_claim must contain 1–128 printable characters",
        ),
        (
            400,
            "OIDC allowed_groups must contain unique names and cannot be empty when enabled",
        ),
        (400, "OIDC client_secret is required when enabled"),
        (400, "OIDC client_secret exceeds 4096 bytes"),
        (
            400,
            "saved OIDC client_secret cannot be opened; supply a replacement",
        ),
        (400, "policy must be valid UTF-8 JSON"),
        (409, "bucket already exists"),
        (409, "bucket is not empty"),
        (409, "bucket contains Object Lock protected object versions"),
        (409, "user changed concurrently; retry"),
    ];
    let message = match (status, error) {
        (
            400,
            "invalid OIDC issuer"
            | "OIDC issuer must be an absolute HTTPS URL without a query or fragment (loopback HTTP is allowed)",
        ) => {
            "Use an absolute HTTPS issuer URL without a query or fragment; loopback HTTP is also allowed"
        }
        (403, "forbidden") => "Check that the configured credentials have administrator access",
        (
            409,
            "OIDC settings are managed by CAIRN_OIDC_* environment variables"
            | "settings are managed by CAIRN_OIDC_*",
        ) => OIDC_ENV_MANAGED,
        (409, "OIDC settings changed; reload and retry" | "revision mismatch") => {
            "Run 'cairn oidc status' and retry with the current revision"
        }
        (
            502,
            "OIDC provider discovery or signing keys could not be validated"
            | "provider discovery failed",
        ) => "OIDC provider discovery failed; check the issuer URL and signing keys",
        (503, "OIDC settings are unavailable") => {
            "OIDC settings are unavailable; check server logs"
        }
        _ => {
            return SAFE_MESSAGES.iter().copied().find_map(|(code, message)| {
                (code == status && message == error).then_some(message)
            });
        }
    };
    Some(message)
}

fn format_api_error(resp: &HttpResponse) -> String {
    let error = serde_json::from_slice::<ErrorResp>(&resp.body).ok();
    let diagnostic = error
        .as_ref()
        .and_then(|error| api_diagnostic(resp.status, &error.error));
    let request_id = resp
        .request_id
        .as_deref()
        .or_else(|| wire::validated_request_id(error.as_ref()?.request_id.as_deref()?));
    response_failure("Management request", resp.status, diagnostic, request_id)
}

/// Decode a successful JSON body into `T`, mapping a decode failure to a printable error.
fn decode<T: for<'de> Deserialize<'de>>(resp: &HttpResponse) -> Result<T, String> {
    serde_json::from_slice(&resp.body).map_err(|_| {
        with_request_id(
            "Cairn returned a malformed JSON response".into(),
            resp.request_id.as_deref(),
        )
    })
}

/// Pretty-print a JSON byte body, falling back to the raw bytes if it is not valid JSON.
fn print_json_body(body: &[u8]) {
    match serde_json::from_slice::<serde_json::Value>(body) {
        Ok(v) => println!(
            "{}",
            serde_json::to_string_pretty(&v)
                .unwrap_or_else(|_| String::from_utf8_lossy(body).into_owned())
        ),
        Err(_) => println!("{}", String::from_utf8_lossy(body)),
    }
}

// ---------------------------------------------------------------------------------------
// Entry point + dispatch
// ---------------------------------------------------------------------------------------

/// Run a remote-admin command. Spins a small current-thread tokio runtime (the CLI is one-shot, so
/// a multi-thread pool would be wasteful) and drives the single async request to completion.
pub fn run(opts: &RemoteOpts, command: RemoteCommand) -> ExitCode {
    if let Err(error) = reject_retired_environment() {
        eprintln!("{error}");
        return ExitCode::FAILURE;
    }
    if matches!(command, RemoteCommand::Mcp) {
        return mcp::run(opts);
    }
    let mut cfg = ClientConfig::resolve(opts);
    cfg.json |= matches!(
        command,
        RemoteCommand::Oidc {
            output: Some(_),
            ..
        }
    );
    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("failed to start runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    rt.block_on(async move {
        let client = build_client();
        match dispatch(&client, &cfg, command).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("{e}");
                ExitCode::FAILURE
            }
        }
    })
}

/// Reject retired endpoint variables shared by the node and client entry points.
///
/// # Errors
/// Returns the replacement name when a retired variable is present.
pub fn reject_retired_environment() -> Result<(), String> {
    for (old, new) in [
        ("CAIRN_LISTEN_ADDR", "CAIRN_API_ADDR"),
        ("CAIRN_WEB_ADDR", "CAIRN_CONSOLE_ADDR"),
        ("CAIRN_PUBLIC_BASE_URL", "CAIRN_API_PUBLIC_URL"),
        ("CAIRN_ENDPOINT", "CAIRN_API_ENDPOINT"),
        ("CAIRN_S3_ENDPOINT", "CAIRN_API_ENDPOINT"),
    ] {
        if std::env::var_os(old).is_some() {
            return Err(format!("{old} has been removed; use {new}"));
        }
    }
    Ok(())
}

async fn dispatch(
    client: &HttpClient,
    cfg: &ClientConfig,
    command: RemoteCommand,
) -> Result<(), String> {
    match command {
        RemoteCommand::Bucket { cmd } => bucket(client, cfg, cmd).await,
        RemoteCommand::User { cmd } => user(client, cfg, cmd).await,
        RemoteCommand::Replication { cmd } => replication(client, cfg, cmd).await,
        RemoteCommand::Object { cmd } => object(client, cfg, cmd).await,
        RemoteCommand::S3(cmd) => wire::run(client, cfg, wire::Surface::S3, cmd).await,
        RemoteCommand::Api(cmd) => wire::run(client, cfg, wire::Surface::Api, cmd).await,
        RemoteCommand::Share { cmd } => share(client, cfg, cmd).await,
        RemoteCommand::Import { cmd } => import(client, cfg, cmd).await,
        RemoteCommand::Oidc { cmd, .. } => oidc(client, cfg, cmd).await,
        RemoteCommand::Overview => overview(client, cfg).await,
        RemoteCommand::Mcp => {
            unreachable!("stdio MCP is dispatched before creating the CLI runtime")
        }
    }
}

// ---------------------------------------------------------------------------------------
// Bucket commands
// ---------------------------------------------------------------------------------------

async fn bucket(client: &HttpClient, cfg: &ClientConfig, cmd: BucketCmd) -> Result<(), String> {
    match cmd {
        BucketCmd::Ls => {
            let resp = api_get(client, cfg, "/buckets").await?;
            if cfg.json {
                print_json_body(&resp.body);
                return Ok(());
            }
            let list: BucketListResp = decode(&resp)?;
            if list.buckets.is_empty() {
                println!("(no buckets)");
            } else {
                for b in &list.buckets {
                    println!("{}\t{}\t{}", b.name, b.versioning, b.owner_id);
                }
            }
            Ok(())
        }
        BucketCmd::Create { name } => {
            let body = serde_json::json!({ "name": name }).to_string();
            let resp = api_send(
                client,
                cfg,
                Method::POST,
                "/buckets",
                Some(Bytes::from(body)),
            )
            .await?;
            if cfg.json {
                print_json_body(&resp.body);
            } else {
                let created: CreateBucketResp = decode(&resp)?;
                println!("created bucket {}", created.name);
            }
            Ok(())
        }
        BucketCmd::Rm { name } | BucketCmd::ForceEmpty { name } => {
            let subpath = format!("/buckets/{}", pct_encode_segment(&name));
            let resp = api_send(client, cfg, Method::DELETE, &subpath, None).await?;
            if cfg.json {
                print_json_body(if resp.body.is_empty() {
                    br#"{"deleted":true}"#
                } else {
                    &resp.body
                });
            } else {
                println!("deleted bucket {name}");
            }
            Ok(())
        }
        BucketCmd::Config { cmd } => bucket_config(client, cfg, cmd).await,
        BucketCmd::Ttl { cmd } => bucket_ttl(client, cfg, cmd).await,
    }
}

async fn bucket_config(
    client: &HttpClient,
    cfg: &ClientConfig,
    cmd: BucketConfigCmd,
) -> Result<(), String> {
    match cmd {
        BucketConfigCmd::Get { name, aspect } => {
            let field = config_aspect_field(&aspect).ok_or_else(|| {
                format!("unknown config aspect '{aspect}' (expected one of: policy, cors, lifecycle, replication, tagging, object_ttl)")
            })?;
            let subpath = format!("/buckets/{}/config", pct_encode_segment(&name));
            let resp = api_get(client, cfg, &subpath).await?;
            let doc: serde_json::Value = decode(&resp)?;
            let value = doc.get(field).cloned().unwrap_or(serde_json::Value::Null);
            if cfg.json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&value).unwrap_or_else(|_| "null".to_owned())
                );
            } else if value.is_null() {
                println!("{aspect}: (unset)");
            } else {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&value).unwrap_or_else(|_| value.to_string())
                );
            }
            Ok(())
        }
        BucketConfigCmd::Set { name, aspect, file } => {
            let subpath = config_set_subpath(&name, &aspect).ok_or_else(|| {
                format!(
                    "setting config aspect '{aspect}' is not supported by the management API \
                     (only 'policy' and 'object_ttl' can be set)"
                )
            })?;
            let body = std::fs::read(&file)
                .map_err(|e| format!("Could not read the bucket configuration file: {e}"))?;
            let resp =
                api_send(client, cfg, Method::PUT, &subpath, Some(Bytes::from(body))).await?;
            if cfg.json {
                print_json_body(if resp.body.is_empty() {
                    br#"{"updated":true}"#
                } else {
                    &resp.body
                });
            } else {
                println!("set {aspect} on bucket {name}");
            }
            Ok(())
        }
    }
}

async fn bucket_ttl(
    client: &HttpClient,
    cfg: &ClientConfig,
    cmd: BucketTtlCmd,
) -> Result<(), String> {
    match cmd {
        BucketTtlCmd::Show { name } => {
            let subpath = format!("/buckets/{}/config", pct_encode_segment(&name));
            let resp = api_get(client, cfg, &subpath).await?;
            let doc: serde_json::Value = decode(&resp)?;
            let value = doc
                .get("object_ttl")
                .cloned()
                .unwrap_or(serde_json::Value::Null);
            if cfg.json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&value).unwrap_or_else(|_| "null".to_owned())
                );
            } else if value.is_null() {
                println!("object TTL: disabled");
            } else {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&value).unwrap_or_else(|_| value.to_string())
                );
            }
            Ok(())
        }
        BucketTtlCmd::Set {
            name,
            max_days,
            disable,
        } => {
            let body = if disable {
                serde_json::json!({ "enabled": false })
            } else {
                let days = max_days.unwrap_or(365);
                if !(1..=3_650).contains(&days) {
                    return Err("max_days must be between 1 and 3650".to_owned());
                }
                serde_json::json!({
                    "enabled": true,
                    "max_ttl_secs": days.saturating_mul(86_400),
                })
            }
            .to_string();
            let subpath = format!("/buckets/{}/object-ttl", pct_encode_segment(&name));
            let resp =
                api_send(client, cfg, Method::PUT, &subpath, Some(Bytes::from(body))).await?;
            if cfg.json {
                print_json_body(if resp.body.is_empty() {
                    br#"{"updated":true}"#
                } else {
                    &resp.body
                });
            } else if disable {
                println!("object TTL disabled on bucket {name}");
            } else {
                println!("object TTL enabled on bucket {name}");
            }
            Ok(())
        }
    }
}

// ---------------------------------------------------------------------------------------
// User commands
// ---------------------------------------------------------------------------------------

/// Newly issued credentials are returned once as command output. Keep that output on stdout
/// and never include the HTTP body, decode details, or write error in a diagnostic.
async fn issue_user_credentials<T: for<'de> Deserialize<'de>>(
    client: &HttpClient,
    cfg: &ClientConfig,
    subpath: &str,
    body: Option<Bytes>,
    render: impl FnOnce(&mut std::io::StdoutLock<'_>, T) -> std::io::Result<()>,
) -> Result<(), String> {
    const WRITE_FAILED: &str = "could not write issued credentials to stdout";
    let response = api_request(client, cfg, Method::POST, subpath, body)
        .await
        .map_err(|_| "credential request failed".to_owned())?;
    if !(200..300).contains(&response.status) {
        return Err(format!(
            "credential request failed (HTTP {})",
            response.status
        ));
    }
    let credentials = serde_json::from_slice(&response.body)
        .map_err(|_| "malformed credential response".to_owned())?;
    let mut output = std::io::stdout().lock();
    if cfg.json {
        // Preserve the management response's JSON fields for existing automation.
        let value: serde_json::Value = serde_json::from_slice(&response.body)
            .map_err(|_| "malformed credential response".to_owned())?;
        serde_json::to_writer_pretty(&mut output, &value).map_err(|_| WRITE_FAILED.to_owned())?;
        output
            .write_all(b"\n")
            .map_err(|_| WRITE_FAILED.to_owned())?;
    } else {
        render(&mut output, credentials).map_err(|_| WRITE_FAILED.to_owned())?;
    }
    output.flush().map_err(|_| WRITE_FAILED.to_owned())
}

fn write_bearer_credentials(
    output: &mut impl Write,
    access_key: &str,
    secret: &cairn_types::SecretString,
) -> std::io::Result<()> {
    writeln!(output, "  Bearer access key:  {access_key}")?;
    writeln!(output, "  Bearer secret:      {}", secret.expose_secret())?;
    writeln!(
        output,
        "  Bearer token:       {access_key}.{}",
        secret.expose_secret()
    )
}

async fn user(client: &HttpClient, cfg: &ClientConfig, cmd: UserCmd) -> Result<(), String> {
    match cmd {
        UserCmd::Ls => {
            let resp = api_get(client, cfg, "/users").await?;
            if cfg.json {
                print_json_body(&resp.body);
                return Ok(());
            }
            let list: UserListResp = decode(&resp)?;
            if list.users.is_empty() {
                println!("(no users)");
            } else {
                for u in &list.users {
                    println!(
                        "{}\t{}\t{}\t{}\t{}",
                        u.id,
                        u.display_name,
                        u.role,
                        if u.is_active { "active" } else { "inactive" },
                        u.access_key_id
                    );
                }
            }
            Ok(())
        }
        UserCmd::Create {
            name,
            replication_policy_bucket,
        } => {
            let mut body = serde_json::json!({ "display_name": name, "role": "member" });
            if let Some(b) = replication_policy_bucket {
                body["replication_policy_bucket"] = serde_json::Value::String(b);
            }
            issue_user_credentials(
                client,
                cfg,
                "/users",
                Some(Bytes::from(body.to_string())),
                |output, created: CreateUserResp| {
                    writeln!(
                        output,
                        "Created user {}. Save these credentials now — shown only once.\n",
                        created.id
                    )?;
                    write_bearer_credentials(
                        output,
                        &created.bearer_access_key_id,
                        &created.bearer_secret,
                    )?;
                    writeln!(output, "  S3 access key id:   {}", created.s3_access_key_id)?;
                    writeln!(
                        output,
                        "  S3 secret key:      {}",
                        created.s3_secret_key.expose_secret()
                    )
                },
            )
            .await
        }
        UserCmd::Rotate { id } => {
            let subpath = format!("/users/{}/rotate-credentials", pct_encode_segment(&id));
            issue_user_credentials(
                client,
                cfg,
                &subpath,
                None,
                |output, rotated: RotateCredentialsResp| {
                    writeln!(
                        output,
                        "Rotated. The new Bearer secret is shown only once.\n"
                    )?;
                    write_bearer_credentials(
                        output,
                        &rotated.bearer_access_key_id,
                        &rotated.bearer_secret,
                    )
                },
            )
            .await
        }
        UserCmd::Quota { id, value } => {
            let quota_bytes = parse_quota(&value)?;
            let body = serde_json::json!({ "quota_bytes": quota_bytes });
            let subpath = format!("/users/{}/quota", pct_encode_segment(&id));
            let resp = api_send(
                client,
                cfg,
                Method::PUT,
                &subpath,
                Some(Bytes::from(body.to_string())),
            )
            .await?;
            if cfg.json {
                print_json_body(if resp.body.is_empty() {
                    br#"{"updated":true}"#
                } else {
                    &resp.body
                });
            } else {
                match quota_bytes {
                    Some(n) => println!("set quota for user {id} to {n} bytes"),
                    None => println!("removed quota for user {id}"),
                }
            }
            Ok(())
        }
        UserCmd::Rm { id } => {
            let subpath = format!("/users/{}", pct_encode_segment(&id));
            let resp = api_send(client, cfg, Method::DELETE, &subpath, None).await?;
            if cfg.json {
                print_json_body(if resp.body.is_empty() {
                    br#"{"deleted":true}"#
                } else {
                    &resp.body
                });
            } else {
                println!("deleted user {id}");
            }
            Ok(())
        }
    }
}

/// Parse a quota argument: a non-negative integer of bytes, or the literal `none` for no limit.
fn parse_quota(value: &str) -> Result<Option<u64>, String> {
    if value.eq_ignore_ascii_case("none") {
        return Ok(None);
    }
    value
        .parse::<u64>()
        .map(Some)
        .map_err(|_| "invalid quota: expected a byte count or 'none'".to_owned())
}

// ---------------------------------------------------------------------------------------
// Replication commands
// ---------------------------------------------------------------------------------------

/// Render a byte count in a compact human form.
fn human_bytes(n: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut v = n as f64;
    let mut u = 0;
    while v >= 1024.0 && u < UNITS.len() - 1 {
        v /= 1024.0;
        u += 1;
    }
    if u == 0 {
        format!("{n} B")
    } else {
        format!("{v:.1} {}", UNITS[u])
    }
}

async fn import(client: &HttpClient, cfg: &ClientConfig, cmd: ImportCmd) -> Result<(), String> {
    match cmd {
        ImportCmd::Run {
            source_endpoint,
            region,
            source_key,
            source_secret,
            buckets,
            workers,
            ca_cert,
            insecure_skip_verify,
            dry_run,
            detach,
        } => {
            let bucket_maps: Vec<serde_json::Value> = buckets
                .iter()
                .map(|b| {
                    let (s, d) = parse_bucket_map(b);
                    serde_json::json!({ "source": s, "dest": d })
                })
                .collect();
            let ca_cert_pem = match &ca_cert {
                Some(p) => Some(
                    std::fs::read_to_string(p)
                        .map_err(|e| format!("Could not read the source CA certificate: {e}"))?,
                ),
                None => None,
            };
            let mut body = serde_json::json!({
                "source_endpoint": source_endpoint,
                "source_region": region,
                "access_key": source_key,
                "secret": source_secret,
                "buckets": bucket_maps,
                "insecure_skip_verify": insecure_skip_verify,
            });
            if let Some(w) = workers {
                body["workers"] = serde_json::json!(w);
            }
            if let Some(pem) = ca_cert_pem {
                body["ca_cert"] = serde_json::json!(pem);
            }
            if dry_run {
                // Redact the secret in the printed request.
                let mut shown = body.clone();
                shown["secret"] = serde_json::json!("<redacted>");
                println!("dry run — would POST /api/v1/imports:");
                print_json_body(shown.to_string().as_bytes());
                return Ok(());
            }
            let resp = api_send(
                client,
                cfg,
                Method::POST,
                "/imports",
                Some(Bytes::from(body.to_string())),
            )
            .await?;
            let created: CreateImportResp = decode(&resp)?;
            if cfg.json {
                print_json_body(&resp.body);
            } else {
                println!("started import job {}", created.id);
            }
            if detach {
                return Ok(());
            }
            poll_import(client, cfg, &created.id).await
        }
        ImportCmd::Ls => {
            let resp = api_get(client, cfg, "/imports").await?;
            if cfg.json {
                print_json_body(&resp.body);
                return Ok(());
            }
            let list: ImportListResp = decode(&resp)?;
            if list.jobs.is_empty() {
                println!("no import jobs");
            }
            for j in &list.jobs {
                println!(
                    "{}  {:<10} {}  {}/{} objects  {}",
                    j.id,
                    j.state,
                    j.source_endpoint,
                    j.objects_done,
                    j.objects_total,
                    human_bytes(j.bytes_done)
                );
            }
            Ok(())
        }
        ImportCmd::Status { id } => {
            let resp = api_get(
                client,
                cfg,
                &format!("/imports/{}", pct_encode_segment(&id)),
            )
            .await?;
            if cfg.json {
                print_json_body(&resp.body);
                return Ok(());
            }
            let d: ImportJobDetail = decode(&resp)?;
            println!(
                "job {}  state={}  {}/{} objects  {}",
                d.entry.id,
                d.entry.state,
                d.entry.objects_done,
                d.entry.objects_total,
                human_bytes(d.entry.bytes_done)
            );
            for b in &d.buckets {
                println!(
                    "  {} -> {}  {:<10} {}/{} objects{}",
                    b.source_bucket,
                    b.dest_bucket,
                    b.state,
                    b.objects_done,
                    b.objects_total,
                    b.last_error
                        .as_deref()
                        .map(|e| format!("  (error: {e})"))
                        .unwrap_or_default()
                );
            }
            if let Some(e) = &d.last_error {
                println!("  error: {e}");
            }
            Ok(())
        }
        ImportCmd::Cancel { id } => {
            api_send(
                client,
                cfg,
                Method::DELETE,
                &format!("/imports/{}", pct_encode_segment(&id)),
                None,
            )
            .await?;
            println!("cancelled import job {id}");
            Ok(())
        }
        ImportCmd::Resume { id } => {
            api_send(
                client,
                cfg,
                Method::POST,
                &format!("/imports/{}/resume", pct_encode_segment(&id)),
                None,
            )
            .await?;
            println!("resumed import job {id}");
            Ok(())
        }
    }
}

/// Poll a job's status every couple of seconds, printing a progress line, until it reaches a
/// terminal state. A failed job is surfaced as an error.
async fn poll_import(client: &HttpClient, cfg: &ClientConfig, id: &str) -> Result<(), String> {
    loop {
        let resp = api_get(client, cfg, &format!("/imports/{}", pct_encode_segment(id))).await?;
        let d: ImportJobDetail = decode(&resp)?;
        println!(
            "  {:<10} {}/{} objects  {}",
            d.entry.state,
            d.entry.objects_done,
            d.entry.objects_total,
            human_bytes(d.entry.bytes_done)
        );
        match d.entry.state.as_str() {
            "completed" | "cancelled" => return Ok(()),
            "failed" => {
                return Err(with_request_id(
                    "Import failed; run 'cairn import status' for job details".to_owned(),
                    resp.request_id.as_deref(),
                ));
            }
            _ => tokio::time::sleep(std::time::Duration::from_secs(2)).await,
        }
    }
}

async fn replication(
    client: &HttpClient,
    cfg: &ClientConfig,
    cmd: ReplicationCmd,
) -> Result<(), String> {
    match cmd {
        ReplicationCmd::Target {
            cmd:
                ReplicationTargetCmd::Add {
                    bucket,
                    endpoint,
                    region,
                    dest_bucket,
                    access_key,
                    secret,
                },
        } => {
            let body = serde_json::json!({
                "endpoint": endpoint,
                "region": region,
                "dest_bucket": dest_bucket,
                "access_key": access_key,
                "secret": secret,
            });
            let subpath = format!(
                "/buckets/{}/replication/targets",
                pct_encode_segment(&bucket)
            );
            let resp = api_send(
                client,
                cfg,
                Method::POST,
                &subpath,
                Some(Bytes::from(body.to_string())),
            )
            .await?;
            if cfg.json {
                print_json_body(&resp.body);
            } else {
                let created: CreateReplicationTargetResp = decode(&resp)?;
                println!("added replication target {}", created.arn);
            }
            Ok(())
        }
        ReplicationCmd::Status { bucket } => {
            let subpath = format!(
                "/buckets/{}/replication/status",
                pct_encode_segment(&bucket)
            );
            let resp = api_get(client, cfg, &subpath).await?;
            if cfg.json {
                print_json_body(&resp.body);
                return Ok(());
            }
            let status: ReplicationStatusResp = decode(&resp)?;
            println!(
                "bucket {}: pending={} failed={}",
                status.bucket, status.pending, status.failed
            );
            for e in &status.recent_errors {
                println!(
                    "  {} — {}",
                    e.key,
                    e.error.as_deref().unwrap_or("(no error recorded)")
                );
            }
            Ok(())
        }
        ReplicationCmd::Retry { bucket } => {
            let subpath = format!("/buckets/{}/replication/retry", pct_encode_segment(&bucket));
            let resp = api_send(client, cfg, Method::POST, &subpath, None).await?;
            if cfg.json {
                print_json_body(&resp.body);
            } else {
                let retried: ReplicationRetryResp = decode(&resp)?;
                println!(
                    "requeued={} (failed entries observed: {})",
                    retried.requeued, retried.failed_observed
                );
            }
            Ok(())
        }
        ReplicationCmd::Resync {
            bucket,
            force,
            all_versions,
        } => {
            let mut subpath = format!(
                "/buckets/{}/replication/resync",
                pct_encode_segment(&bucket)
            );
            if force {
                subpath.push_str("?force=true");
                if all_versions {
                    subpath.push_str("&only_encrypted=false");
                }
            }
            let resp = api_send(client, cfg, Method::POST, &subpath, None).await?;
            if cfg.json {
                print_json_body(&resp.body);
            } else {
                let started: ReplicationResyncResp = decode(&resp)?;
                // The SCOPE is confirmed back, not just the fact of forcing: `forced=true` alone
                // leaves the operator unable to tell whether `--all-versions` was honoured, and the
                // two scopes differ by the entire plaintext population of the bucket. The server's
                // echo is authoritative — never re-print the flag we sent.
                println!(
                    "started={} forced={}{}",
                    started.started,
                    started.forced,
                    if started.forced {
                        if started.only_encrypted {
                            " scope=encrypted-keys-only"
                        } else {
                            " scope=all-versions"
                        }
                    } else {
                        ""
                    }
                );
                if force && all_versions && started.forced && started.only_encrypted {
                    println!(
                        "WARNING: --all-versions was NOT honoured — the server scoped the requeue \
                         to encrypted keys only (an older node ignores `only_encrypted`)."
                    );
                }
                if !started.existing_object_replication {
                    println!(
                        "WARNING: no enabled rule sets ExistingObjectReplication — this backfill \
                         will enqueue NOTHING. Edit the replication rule first."
                    );
                }
                println!(
                    "note: the backfill enumerates CURRENT versions only; non-current versions are \
                     not repaired."
                );
            }
            Ok(())
        }
    }
}

// ---------------------------------------------------------------------------------------
// Object commands (S3 data plane)
// ---------------------------------------------------------------------------------------

async fn object(client: &HttpClient, cfg: &ClientConfig, cmd: ObjectCmd) -> Result<(), String> {
    match cmd {
        ObjectCmd::Ls {
            bucket,
            prefix,
            cursor,
            limit,
        } => {
            // Object listing is served by the management API, which folds delimiters and pages.
            let mut subpath = format!(
                "/buckets/{}/objects?limit={}",
                pct_encode_segment(&bucket),
                limit.unwrap_or(1000)
            );
            if let Some(p) = &prefix {
                subpath.push_str("&prefix=");
                subpath.push_str(&encode_query(p));
            }
            if let Some(cursor) = cursor {
                subpath.push_str("&cursor=");
                subpath.push_str(&encode_query(&cursor));
            }
            let resp = api_get(client, cfg, &subpath).await?;
            if cfg.json {
                print_json_body(&resp.body);
                return Ok(());
            }
            let list: ObjectListResp = decode(&resp)?;
            for p in &list.common_prefixes {
                println!("{p}");
            }
            for o in &list.objects {
                println!("{}\t{}\t{}", o.key, o.size, o.etag);
            }
            if list.objects.is_empty() && list.common_prefixes.is_empty() {
                println!("(no objects)");
            }
            if let Some(next) = list.next {
                eprintln!("Next cursor: {next:?} (pass it to --cursor)");
            }
            Ok(())
        }
        ObjectCmd::Stat {
            bucket,
            key,
            version_id,
        } => {
            let url = cfg.checked_object_url(&bucket, &key, version_id.as_deref())?;
            let response = send_raw(
                client,
                cfg,
                Method::HEAD,
                &url,
                None,
                None,
                full_body(Bytes::new()),
            )
            .await?;
            if !response.status().is_success() {
                return Err(wire::format_s3_error("Object stat", response).await);
            }
            let stat = wire::ObjectStat::from_headers(response.headers())?;
            if cfg.json {
                println!(
                    "{}",
                    serde_json::to_string(&stat).map_err(|e| e.to_string())?
                );
            } else {
                println!("Size: {} bytes", stat.size);
                if let Some(etag) = stat.etag {
                    println!("ETag: {etag}");
                }
                if let Some(content_type) = stat.content_type {
                    println!("Content-Type: {content_type}");
                }
                if let Some(version) = stat.version_id {
                    println!("Version: {version}");
                }
            }
            Ok(())
        }
        ObjectCmd::Get {
            bucket,
            key,
            output,
            version_id,
        } => {
            let url = cfg.checked_object_url(&bucket, &key, version_id.as_deref())?;
            let resp = send_raw(
                client,
                cfg,
                Method::GET,
                &url,
                None,
                None,
                full_body(Bytes::new()),
            )
            .await?;
            if !resp.status().is_success() {
                return Err(wire::format_s3_error("Object download", resp).await);
            }
            let request_id = wire::response_request_id(resp.headers()).map(str::to_owned);
            let written = wire::write_body(resp.into_body(), output.as_deref())
                .await
                .map_err(|error| with_request_id(error, request_id.as_deref()))?;
            if output.is_some() && !cfg.json {
                eprintln!("Downloaded {written} bytes");
            }
            Ok(())
        }
        ObjectCmd::Put {
            bucket,
            key,
            file,
            content_type,
        } => {
            let url = cfg.checked_object_url(&bucket, &key, None)?;
            let (opened, len) = wire::open_upload(&file)?;
            let resp = send_raw(
                client,
                cfg,
                Method::PUT,
                &url,
                Some(
                    content_type
                        .as_deref()
                        .unwrap_or("application/octet-stream"),
                ),
                Some(len),
                file_body(opened),
            )
            .await?;
            if !resp.status().is_success() {
                return Err(wire::format_s3_error("Object upload", resp).await);
            }
            let version = wire::header_text(resp.headers(), "x-amz-version-id");
            let etag = wire::header_text(resp.headers(), "etag");
            if cfg.json {
                let mut result = serde_json::json!({"uploaded": true, "bytes": len});
                if let Some(version) = version {
                    result["version_id"] = version.into();
                }
                if let Some(etag) = etag {
                    result["etag"] = etag.into();
                }
                println!("{result}");
            } else {
                println!("uploaded {len} bytes to {bucket}/{key}");
                if let Some(version) = version {
                    println!("Version: {version}");
                }
            }
            Ok(())
        }
        ObjectCmd::Rm {
            bucket,
            key,
            version_id,
        } => {
            let url = cfg.checked_object_url(&bucket, &key, version_id.as_deref())?;
            let resp = send_raw(
                client,
                cfg,
                Method::DELETE,
                &url,
                None,
                None,
                full_body(Bytes::new()),
            )
            .await?;
            if !resp.status().is_success() {
                return Err(wire::format_s3_error("Object deletion", resp).await);
            }
            let version = wire::header_text(resp.headers(), "x-amz-version-id");
            let marker = wire::header_text(resp.headers(), "x-amz-delete-marker") == Some("true");
            if cfg.json {
                let mut result = serde_json::json!({"deleted": true});
                if let Some(version) = version {
                    result["version_id"] = version.into();
                }
                if marker {
                    result["delete_marker"] = true.into();
                }
                println!("{result}");
            } else {
                if marker && version_id.is_none() {
                    println!("created delete marker for {bucket}/{key}");
                } else {
                    println!("deleted {bucket}/{key}");
                }
                if let Some(version) = version {
                    println!("Version: {version}");
                }
            }
            Ok(())
        }
    }
}

// ---------------------------------------------------------------------------------------
// Share
// ---------------------------------------------------------------------------------------

async fn share(client: &HttpClient, cfg: &ClientConfig, cmd: ShareCmd) -> Result<(), String> {
    match cmd {
        ShareCmd::Create {
            bucket,
            key,
            expires,
            forever,
            delivery,
            download,
            filename,
            version,
        } => {
            let expires_in_secs = if forever {
                serde_json::Value::Null
            } else {
                let secs = match &expires {
                    Some(e) => {
                        parse_duration(e).ok_or_else(|| format!("invalid --expires: {e}"))?
                    }
                    None => 86_400,
                };
                serde_json::Value::from(secs)
            };
            let body = serde_json::json!({
                "key": key,
                "expires_in_secs": expires_in_secs,
                "delivery": if matches!(delivery, ShareDelivery::ConsoleDownload) { "console_download" } else { "api" },
                "disposition": if download || matches!(delivery, ShareDelivery::ConsoleDownload) { "attachment" } else { "inline" },
                "filename": filename,
                "version_id": version,
            })
            .to_string();
            let resp = api_send(
                client,
                cfg,
                Method::POST,
                &format!("/buckets/{bucket}/objects/shares"),
                Some(Bytes::from(body)),
            )
            .await?;
            print_share_url(&resp, cfg)
        }
        ShareCmd::Presign {
            bucket,
            key,
            expires,
            upload,
            content_type,
        } => {
            let secs =
                parse_duration(&expires).ok_or_else(|| format!("invalid --expires: {expires}"))?;
            if !(1..=43_200).contains(&secs) {
                return Err("--expires must be between 1s and 12h for a presigned URL".to_owned());
            }
            let body = serde_json::json!({
                "key": key,
                "method": if upload { "PUT" } else { "GET" },
                "expires_in_secs": secs,
                "content_type": content_type,
            })
            .to_string();
            let resp = api_send(
                client,
                cfg,
                Method::POST,
                &format!("/buckets/{bucket}/objects/presign"),
                Some(Bytes::from(body)),
            )
            .await?;
            print_share_url(&resp, cfg)
        }
        ShareCmd::List { bucket, key } => {
            let subpath = match &key {
                Some(k) => format!("/buckets/{bucket}/objects/shares?key={}", encode_query(k)),
                None => format!("/buckets/{bucket}/objects/shares"),
            };
            let resp = api_get(client, cfg, &subpath).await?;
            if cfg.json {
                print_json_body(&resp.body);
            } else {
                let v: serde_json::Value =
                    serde_json::from_slice(&resp.body).map_err(|e| e.to_string())?;
                let shares = v.get("shares").and_then(|s| s.as_array());
                match shares {
                    Some(s) if !s.is_empty() => {
                        for sh in s {
                            let g = |k: &str| sh.get(k).and_then(|x| x.as_str()).unwrap_or("");
                            println!("{:8}  {}  {}", g("status"), g("id"), g("key"));
                        }
                    }
                    _ => println!("no shares"),
                }
            }
            Ok(())
        }
        ShareCmd::Revoke { bucket, id } => {
            api_send(
                client,
                cfg,
                Method::DELETE,
                &format!("/buckets/{bucket}/objects/shares/{id}"),
                None,
            )
            .await?;
            if cfg.json {
                println!(r#"{{"revoked":true}}"#);
            } else {
                println!("revoked");
            }
            Ok(())
        }
    }
}

/// Print the `url` from a share/presign response (or the raw JSON with `--json`).
fn print_share_url(resp: &HttpResponse, cfg: &ClientConfig) -> Result<(), String> {
    if cfg.json {
        print_json_body(&resp.body);
        return Ok(());
    }
    let v: serde_json::Value = serde_json::from_slice(&resp.body).map_err(|e| e.to_string())?;
    if let Some(url) = v.get("url").and_then(|u| u.as_str()) {
        if !(url.starts_with("https://") || url.starts_with("http://")) {
            return Err("server returned a non-absolute share URL".into());
        }
        println!("{url}");
    }
    Ok(())
}

/// Parse a duration like `24h`, `7d`, `30m`, `3600s`, or bare seconds → seconds.
fn parse_duration(s: &str) -> Option<i64> {
    let s = s.trim();
    let (num, mult) = if let Some(n) = s.strip_suffix('d') {
        (n, 86_400)
    } else if let Some(n) = s.strip_suffix('h') {
        (n, 3_600)
    } else if let Some(n) = s.strip_suffix('m') {
        (n, 60)
    } else if let Some(n) = s.strip_suffix('s') {
        (n, 1)
    } else {
        (s, 1)
    };
    let v: i64 = num.trim().parse().ok()?;
    if v < 0 {
        return None;
    }
    v.checked_mul(mult)
}

/// Percent-encode a query value (the unreserved set passes through).
fn encode_query(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

// ---------------------------------------------------------------------------------------
// OpenID Connect
// ---------------------------------------------------------------------------------------

const OIDC_SETTINGS_PATH: &str = "/settings/oidc";
const OIDC_ENV_MANAGED: &str = "OIDC settings are managed by CAIRN_OIDC_* on the server; change the environment and restart Cairn";

async fn oidc(client: &HttpClient, cfg: &ClientConfig, cmd: OidcCmd) -> Result<(), String> {
    let settings = match cmd {
        OidcCmd::Status => oidc_settings(client, cfg).await?,
        OidcCmd::Set(args) => oidc_set(client, cfg, args).await?,
        OidcCmd::Test { issuer } => {
            let discovery = oidc_test(client, cfg, issuer.as_deref()).await?;
            if cfg.json {
                return print_oidc_json(&discovery);
            }
            println!("Issuer:                 {}", discovery.issuer);
            println!(
                "Authorization endpoint: {}",
                discovery.authorization_endpoint
            );
            println!("Token endpoint:         {}", discovery.token_endpoint);
            println!("JWKS URI:               {}", discovery.jwks_uri);
            if let Some(scopes) = discovery.scopes_supported {
                println!("Supported scopes:       {}", scopes.join(", "));
            }
            return Ok(());
        }
    };
    if cfg.json {
        return print_oidc_json(&settings);
    }
    println!("Enabled:        {}", settings.fields.enabled);
    println!("Source:         {}", settings.source);
    println!("Editable:       {}", settings.editable);
    println!("Display name:   {}", settings.fields.display_name);
    println!("Issuer:         {}", settings.fields.issuer);
    println!("Client ID:      {}", settings.fields.client_id);
    println!("Client secret:  write-only (never printed)");
    println!("Scopes:         {}", settings.fields.scopes.join(", "));
    println!("Group claim:    {}", settings.fields.group_claim);
    println!(
        "Allowed groups: {}",
        settings.fields.allowed_groups.join(", ")
    );
    println!("Callback URL:   {}", settings.callback_url);
    println!("Revision:       {}", settings.revision);
    Ok(())
}

fn print_oidc_json(value: &impl Serialize) -> Result<(), String> {
    let json = serde_json::to_string_pretty(value)
        .map_err(|_| "could not format OIDC response as JSON".to_owned())?;
    println!("{json}");
    Ok(())
}

async fn oidc_settings(client: &HttpClient, cfg: &ClientConfig) -> Result<OidcSettings, String> {
    let resp = api_get(client, cfg, OIDC_SETTINGS_PATH).await?;
    decode_oidc(&resp)
}

async fn oidc_set(
    client: &HttpClient,
    cfg: &ClientConfig,
    args: OidcSetArgs,
) -> Result<OidcSettings, String> {
    let current = oidc_settings(client, cfg).await?;
    if current.source == "environment" {
        return Err(OIDC_ENV_MANAGED.to_owned());
    }
    if !current.editable {
        return Err("OIDC settings are read-only on the server".to_owned());
    }

    let fields = current.fields;
    let secret = args
        .client_secret_file
        .as_deref()
        .map(read_oidc_secret)
        .transpose()?;
    let client_secret = secret
        .as_deref()
        .filter(|secret| !secret.is_empty())
        .map(|secret| {
            std::str::from_utf8(secret).map_err(|_| "the client secret must be UTF-8".to_owned())
        })
        .transpose()?;
    let update = OidcUpdate {
        fields: OidcFields {
            enabled: args.enabled.unwrap_or(fields.enabled),
            display_name: args.display_name.unwrap_or(fields.display_name),
            issuer: args.issuer.unwrap_or(fields.issuer),
            client_id: args.client_id.unwrap_or(fields.client_id),
            scopes: args.scopes.map_or(fields.scopes, oidc_list),
            group_claim: args.group_claim.unwrap_or(fields.group_claim),
            allowed_groups: args.allowed_groups.map_or(fields.allowed_groups, oidc_list),
        },
        revision: args.revision.unwrap_or(current.revision),
        client_secret,
    };
    let mut body = OidcRequestBody(Zeroizing::new(Vec::new()));
    serde_json::to_writer(&mut *body.0, &update)
        .map_err(|_| "could not encode OIDC settings".to_owned())?;
    drop(secret);
    let response = api_send(
        client,
        cfg,
        Method::PUT,
        OIDC_SETTINGS_PATH,
        Some(Bytes::from_owner(body)),
    )
    .await?;
    decode_oidc(&response)
}

// Let the HTTP body own a buffer that is scrubbed when the last reference is dropped.
struct OidcRequestBody(Zeroizing<Vec<u8>>);

impl AsRef<[u8]> for OidcRequestBody {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

fn oidc_list(value: String) -> Vec<String> {
    if value.trim().is_empty() {
        return Vec::new();
    }
    value
        .split(',')
        .map(|item| item.trim().to_owned())
        .collect()
}

fn read_oidc_secret(path: &Path) -> Result<Zeroizing<Vec<u8>>, String> {
    // Bound the local read independently of the API's validation.
    const MAX_INPUT_BYTES: usize = 64 * 1024;
    let input: Box<dyn Read> = if path == Path::new("-") {
        let stdin = std::io::stdin();
        if stdin.is_terminal() {
            return Err("pipe the client secret to stdin or provide a secret file".to_owned());
        }
        Box::new(stdin)
    } else {
        Box::new(
            std::fs::File::open(path)
                .map_err(|error| format!("cannot open client secret file: {error}"))?,
        )
    };
    let mut secret = Zeroizing::new(Vec::new());
    input
        .take(MAX_INPUT_BYTES as u64 + 1)
        .read_to_end(&mut secret)
        .map_err(|error| format!("cannot read client secret: {error}"))?;
    if secret.len() > MAX_INPUT_BYTES {
        return Err("client secret input exceeds 64 KiB".to_owned());
    }
    let trimmed = secret
        .strip_suffix(b"\r\n")
        .or_else(|| secret.strip_suffix(b"\n"));
    if let Some(trimmed) = trimmed {
        let len = trimmed.len();
        secret.truncate(len);
    }
    Ok(secret)
}

async fn oidc_test(
    client: &HttpClient,
    cfg: &ClientConfig,
    issuer: Option<&str>,
) -> Result<OidcDiscovery, String> {
    let body = match issuer {
        Some(issuer) => serde_json::json!({ "issuer": issuer }).to_string(),
        None => "{}".to_owned(),
    };
    let resp = api_send(
        client,
        cfg,
        Method::POST,
        "/settings/oidc/test",
        Some(Bytes::from(body)),
    )
    .await?;
    let discovery: OidcDiscovery = decode_oidc(&resp)?;
    if !discovery.ok {
        return Err(with_request_id(
            "OIDC provider discovery failed".to_owned(),
            resp.request_id.as_deref(),
        ));
    }
    Ok(discovery)
}

fn decode_oidc<T: for<'de> Deserialize<'de>>(response: &HttpResponse) -> Result<T, String> {
    serde_json::from_slice(&response.body).map_err(|_| {
        with_request_id(
            "malformed OIDC server response".to_owned(),
            response.request_id.as_deref(),
        )
    })
}

// ---------------------------------------------------------------------------------------
// Overview
// ---------------------------------------------------------------------------------------

async fn overview(client: &HttpClient, cfg: &ClientConfig) -> Result<(), String> {
    let resp = api_get(client, cfg, "/overview").await?;
    if cfg.json {
        print_json_body(&resp.body);
        return Ok(());
    }
    let o: OverviewResp = decode(&resp)?;
    println!("buckets:           {}", o.buckets);
    println!("objects:           {}", o.objects);
    println!("versions:          {}", o.versions);
    println!("logical bytes:     {}", o.logical_bytes);
    println!("physical bytes:    {}", o.physical_bytes);
    println!("compression ratio: {:.3}", o.compression_ratio);
    Ok(())
}

// ---------------------------------------------------------------------------------------
// Management-API request helpers (status-checked)
// ---------------------------------------------------------------------------------------

/// Issue a `GET` to a management-API subpath, returning the response only on a 2xx status (mapping
/// any non-2xx to the structured error string).
async fn api_get(
    client: &HttpClient,
    cfg: &ClientConfig,
    subpath: &str,
) -> Result<HttpResponse, String> {
    api_send(client, cfg, Method::GET, subpath, None).await
}

/// Issue a request to a management-API subpath with an optional JSON body, returning the response
/// only on a 2xx status.
async fn api_send(
    client: &HttpClient,
    cfg: &ClientConfig,
    method: Method,
    subpath: &str,
    body: Option<Bytes>,
) -> Result<HttpResponse, String> {
    let resp = api_request(client, cfg, method, subpath, body).await?;
    if (200..300).contains(&resp.status) {
        Ok(resp)
    } else {
        Err(format_api_error(&resp))
    }
}

/// Issue a management request whose caller needs to handle specific HTTP statuses.
async fn api_request(
    client: &HttpClient,
    cfg: &ClientConfig,
    method: Method,
    subpath: &str,
    body: Option<Bytes>,
) -> Result<HttpResponse, String> {
    let url = cfg.api_url(subpath);
    let (ct, payload) = match body {
        Some(b) => (Some("application/json"), b),
        None => (None, Bytes::new()),
    };
    send(client, cfg, method, &url, ct, payload).await
}

// ---------------------------------------------------------------------------------------
// Tests (argument parsing, request construction, and loopback HTTP peers)
// ---------------------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn opts(endpoint: &str, ak: Option<&str>, sk: Option<&str>, json: bool) -> RemoteOpts {
        RemoteOpts {
            api_endpoint: endpoint.to_owned(),
            access_key: ak.map(str::to_owned),
            secret_key: sk.map(cairn_types::SecretString::from),
            json,
        }
    }

    struct OidcExchange {
        method: Method,
        path: &'static str,
        request: Option<Value>,
        status: u16,
        response: Value,
    }

    impl OidcExchange {
        fn settings(response: Value) -> Self {
            Self {
                method: Method::GET,
                path: "/api/v1/settings/oidc",
                request: None,
                status: 200,
                response,
            }
        }

        fn save(request: Value, status: u16, response: Value) -> Self {
            Self {
                method: Method::PUT,
                path: "/api/v1/settings/oidc",
                request: Some(request),
                status,
                response,
            }
        }
    }

    async fn mock_oidc<const N: usize>(
        exchanges: [OidcExchange; N],
    ) -> (ClientConfig, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let cfg = ClientConfig::resolve(&opts(&endpoint, Some("admin"), Some("test-key"), true));
        let peer = tokio::spawn(async move {
            for exchange in exchanges {
                let (socket, _) =
                    tokio::time::timeout(std::time::Duration::from_secs(5), listener.accept())
                        .await
                        .expect("expected a CLI request")
                        .unwrap();
                let exchange = &exchange;
                let service = hyper::service::service_fn(
                    move |request: Request<hyper::body::Incoming>| async move {
                        assert_eq!(request.method(), exchange.method);
                        assert_eq!(request.uri().path(), exchange.path);
                        assert_eq!(
                            request.headers()[http::header::AUTHORIZATION],
                            "Bearer admin.test-key"
                        );
                        if exchange.request.is_some() {
                            assert_eq!(
                                request.headers()[http::header::CONTENT_TYPE],
                                "application/json"
                            );
                        }
                        let body = request.into_body().collect().await.unwrap().to_bytes();
                        if let Some(expected) = &exchange.request {
                            let body: Value = serde_json::from_slice(&body).unwrap();
                            assert_eq!(&body, expected);
                        } else {
                            assert!(body.is_empty());
                        }
                        Ok::<_, std::convert::Infallible>(
                            http::Response::builder()
                                .status(exchange.status)
                                .body(Full::new(Bytes::from(exchange.response.to_string())))
                                .unwrap(),
                        )
                    },
                );
                hyper::server::conn::http1::Builder::new()
                    .keep_alive(false)
                    .serve_connection(hyper_util::rt::TokioIo::new(socket), service)
                    .await
                    .unwrap();
            }
        });
        (cfg, peer)
    }

    fn oidc_status_fixture() -> Value {
        json!({
            "enabled": true,
            "source": "database",
            "editable": true,
            "display_name": "Pocket ID",
            "issuer": "https://id.test",
            "client_id": "cairn",
            "has_client_secret": true,
            "scopes": ["openid", "groups"],
            "group_claim": "groups",
            "allowed_groups": ["admins"],
            "callback_url": "https://console.test/api/v1/session/oidc/callback",
            "revision": 12
        })
    }

    fn oidc_set_args(flags: &[&str]) -> OidcSetArgs {
        use clap::Parser;
        let cli = crate::Cli::try_parse_from(
            ["cairn", "oidc", "set"]
                .into_iter()
                .chain(flags.iter().copied()),
        )
        .expect("OIDC set flags parse");
        let RemoteCommand::Oidc {
            cmd: OidcCmd::Set(args),
            ..
        } = cli.command
        else {
            panic!("expected OIDC set");
        };
        args
    }

    #[tokio::test]
    async fn oidc_status_and_set_preserve_wire_fields_without_exposing_secrets() {
        let current = oidc_status_fixture();
        let mut unexpected = current.clone();
        unexpected["client_secret"] = json!("unexpected-secret");
        let update = json!({
            "enabled": false,
            "display_name": "New name",
            "issuer": "https://new-id.test",
            "client_id": "cairn",
            "scopes": ["openid", "email"],
            "group_claim": "roles",
            "allowed_groups": [],
            "revision": 12
        });
        let mut updated = current.clone();
        updated
            .as_object_mut()
            .unwrap()
            .extend(update.as_object().unwrap().clone());
        updated["revision"] = json!(13);
        let mut updated_reply = updated.clone();
        updated_reply["client_secret_sealed"] = json!("unexpected-sealed-secret");
        let (cfg, peer) = mock_oidc([
            OidcExchange::settings(unexpected),
            OidcExchange::settings(current.clone()),
            OidcExchange::save(update, 200, updated_reply),
        ])
        .await;
        let client = build_client();
        let status = oidc_settings(&client, &cfg).await.unwrap();
        assert_eq!(serde_json::to_value(status).unwrap(), current);

        let args = oidc_set_args(&[
            "--enabled",
            "false",
            "--display-name",
            "New name",
            "--issuer",
            "https://new-id.test",
            "--scopes",
            "openid, email",
            "--group-claim",
            "roles",
            "--allowed-groups",
            "",
        ]);
        let result = oidc_set(&client, &cfg, args).await.unwrap();
        assert_eq!(serde_json::to_value(result).unwrap(), updated);
        peer.await.unwrap();
    }

    #[tokio::test]
    async fn oidc_secret_file_and_explicit_revision_do_not_leak_a_rejected_request() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("oidc-secret");
        std::fs::write(&path, b" test-secret \r\n").unwrap();
        let current = oidc_status_fixture();
        let update = json!({
            "enabled": true,
            "display_name": "Pocket ID",
            "issuer": "https://id.test",
            "client_id": "new-client",
            "client_secret": " test-secret ",
            "scopes": ["openid", "groups"],
            "group_claim": "groups",
            "allowed_groups": ["admins"],
            "revision": 11
        });
        let (cfg, peer) = mock_oidc([
            OidcExchange::settings(current),
            OidcExchange::save(
                update,
                400,
                json!({"error": "invalid input: test-secret", "request_id": "test-secret"}),
            ),
        ])
        .await;
        let args = oidc_set_args(&[
            "--client-id",
            "new-client",
            "--client-secret-file",
            path.to_str().unwrap(),
            "--revision",
            "11",
        ]);
        let Err(error) = oidc_set(&build_client(), &cfg, args).await else {
            panic!("the rejected save must fail");
        };
        assert!(error.contains("HTTP 400"));
        assert!(!error.contains("test-secret"));
        peer.await.unwrap();
    }

    #[tokio::test]
    async fn oidc_set_distinguishes_environment_management_and_revision_conflicts() {
        let mut env = oidc_status_fixture();
        env["source"] = json!("environment");
        env["editable"] = json!(false);
        let (cfg, peer) = mock_oidc([OidcExchange::settings(env)]).await;
        let client = build_client();
        let args = oidc_set_args(&["--client-secret-file", "/must-not-be-read"]);
        assert_eq!(
            oidc_set(&client, &cfg, args).await.err().as_deref(),
            Some(OIDC_ENV_MANAGED)
        );
        peer.await.unwrap();

        let current = oidc_status_fixture();
        for (message, expected_error) in [
            ("settings are managed by CAIRN_OIDC_*", OIDC_ENV_MANAGED),
            ("revision mismatch", "current revision"),
        ] {
            let update = json!({
                "enabled": false,
                "display_name": "Pocket ID",
                "issuer": "https://id.test",
                "client_id": "cairn",
                "scopes": ["openid", "groups"],
                "group_claim": "groups",
                "allowed_groups": ["admins"],
                "revision": 12
            });
            let (cfg, peer) = mock_oidc([
                OidcExchange::settings(current.clone()),
                OidcExchange::save(
                    update,
                    409,
                    json!({"error": message, "request_id": "req-409"}),
                ),
            ])
            .await;
            let args = oidc_set_args(&["--enabled", "false"]);
            let Err(error) = oidc_set(&client, &cfg, args).await else {
                panic!("a conflict must fail");
            };
            assert!(error.contains(expected_error), "unexpected error: {error}");
            peer.await.unwrap();
        }
    }

    #[tokio::test]
    async fn oidc_test_posts_optional_issuer_and_surfaces_provider_failure() {
        let request_id = "1234567890ab42cdcdef1234567890ab";
        let discovery = json!({
            "ok": true,
            "issuer": "https://id.test",
            "authorization_endpoint": "https://id.test/authorize",
            "token_endpoint": "https://id.test/token",
            "jwks_uri": "https://id.test/jwks",
            "scopes_supported": ["openid", "groups"]
        });
        let (cfg, peer) = mock_oidc([
            OidcExchange {
                method: Method::POST,
                path: "/api/v1/settings/oidc/test",
                request: Some(json!({})),
                status: 200,
                response: discovery.clone(),
            },
            OidcExchange {
                method: Method::POST,
                path: "/api/v1/settings/oidc/test",
                request: Some(json!({"issuer": "https://other-id.test"})),
                status: 502,
                response: json!({"error": "provider discovery failed", "request_id": request_id}),
            },
        ])
        .await;
        let client = build_client();
        let result = oidc_test(&client, &cfg, None).await.unwrap();
        assert_eq!(serde_json::to_value(result).unwrap(), discovery);
        let Err(error) = oidc_test(&client, &cfg, Some("https://other-id.test")).await else {
            panic!("provider failure must fail the command");
        };
        assert!(error.contains("502"));
        assert!(error.contains("provider discovery failed"));
        assert!(error.contains(&format!("(request ID {request_id})")));
        peer.await.unwrap();
    }

    #[test]
    fn help_hides_secret_environment_values() {
        let command = RemoteOpts::augment_args(clap::Command::new("remote"));
        let secret = command
            .get_arguments()
            .find(|arg| arg.get_id() == "secret_key")
            .expect("secret-key option");
        assert!(secret.is_hide_env_values_set());
    }

    #[test]
    fn bearer_token_requires_both_halves() {
        assert_eq!(bearer_token(Some("a"), Some("s")), Some("a.s".to_owned()));
        assert_eq!(bearer_token(Some("a"), None), None);
        assert_eq!(bearer_token(None, Some("s")), None);
        assert_eq!(bearer_token(Some(""), Some("s")), None);
        assert_eq!(bearer_token(Some("a"), Some("")), None);
    }

    #[test]
    fn authorization_header_is_scheme_prefixed() {
        assert_eq!(
            authorization_value("cairn_abc.secret"),
            "Bearer cairn_abc.secret"
        );
    }

    #[test]
    fn config_resolve_trims_trailing_slash_and_builds_token() {
        let cfg = ClientConfig::resolve(&opts("http://h:7373/", Some("ak"), Some("sk"), true));
        assert_eq!(cfg.endpoint, "http://h:7373");
        assert_eq!(
            cfg.token
                .as_ref()
                .map(cairn_types::SecretString::expose_secret),
            Some("ak.sk")
        );
        assert!(cfg.json);
    }

    #[test]
    fn config_resolve_without_creds_has_no_token() {
        let cfg = ClientConfig::resolve(&opts("http://127.0.0.1:7373", None, None, false));
        assert!(cfg.token.is_none());
        assert!(!cfg.json);
    }

    #[test]
    fn api_url_inserts_versioned_prefix() {
        let cfg = ClientConfig::resolve(&opts(DEFAULT_ENDPOINT, None, None, false));
        assert_eq!(
            cfg.api_url("/buckets"),
            "http://127.0.0.1:7373/api/v1/buckets"
        );
        assert_eq!(
            cfg.api_url("/users/u1/quota"),
            "http://127.0.0.1:7373/api/v1/users/u1/quota"
        );
    }

    #[test]
    fn parse_duration_units() {
        assert_eq!(parse_duration("1h"), Some(3600));
        assert_eq!(parse_duration("7d"), Some(604_800));
        assert_eq!(parse_duration("30m"), Some(1800));
        assert_eq!(parse_duration("3600s"), Some(3600));
        assert_eq!(parse_duration("42"), Some(42)); // bare seconds
        assert_eq!(parse_duration("-1h"), None);
        assert_eq!(parse_duration("abc"), None);
        // CON-11: checked arithmetic rejects overflow instead of wrapping negative.
        assert_eq!(parse_duration("9223372036854775807d"), None);
        assert_eq!(parse_duration(&format!("{}s", i64::MAX)), Some(i64::MAX));
    }

    #[tokio::test]
    async fn streaming_file_body_yields_exact_bytes() {
        let path = std::env::temp_dir().join(format!(
            "cairn-cli-body-{}-{}.bin",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        let data: Vec<u8> = (0..(150 * 1024)).map(|i| (i % 251) as u8).collect();
        std::fs::write(&path, &data).unwrap();
        let file = std::fs::File::open(&path).unwrap();
        let body = file_body(file);
        let collected = body.collect().await.unwrap().to_bytes();
        assert_eq!(collected.as_ref(), data.as_slice());
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn object_url_is_path_style_and_encodes() {
        let cfg = ClientConfig::resolve(&opts("https://s3.example.com", None, None, false));
        assert_eq!(
            cfg.object_url("photos", "a/b c.jpg"),
            "https://s3.example.com/photos/a/b%20c.jpg"
        );
        // A bucket segment never carries an embedded separator.
        assert_eq!(
            cfg.object_url("my/bucket", "k"),
            "https://s3.example.com/my%2Fbucket/k"
        );
    }

    #[test]
    fn pct_encoding_keeps_slash_only_for_keys() {
        assert_eq!(pct_encode_path("a/b+c"), "a/b%2Bc");
        assert_eq!(pct_encode_segment("a/b+c"), "a%2Fb%2Bc");
        assert_eq!(pct_encode_path("plain-Key_1.2~"), "plain-Key_1.2~");
    }

    #[test]
    fn quota_parses_bytes_and_none() {
        assert_eq!(parse_quota("1024").unwrap(), Some(1024));
        assert_eq!(parse_quota("none").unwrap(), None);
        assert_eq!(parse_quota("NONE").unwrap(), None);
        assert!(parse_quota("-5").is_err());
        assert!(parse_quota("big").is_err());
    }

    #[test]
    fn config_aspect_field_maps_known_aspects() {
        assert_eq!(config_aspect_field("policy"), Some("policy"));
        assert_eq!(config_aspect_field("cors"), Some("cors"));
        assert_eq!(config_aspect_field("lifecycle"), Some("lifecycle"));
        assert_eq!(config_aspect_field("tagging"), Some("tagging"));
        assert_eq!(config_aspect_field("replication"), Some("replication"));
        assert_eq!(config_aspect_field("object_ttl"), Some("object_ttl"));
        assert_eq!(config_aspect_field("bogus"), None);
    }

    #[test]
    fn config_set_subpath_only_policy_and_object_ttl_supported() {
        assert_eq!(
            config_set_subpath("b", "policy").as_deref(),
            Some("/buckets/b/policy")
        );
        assert_eq!(
            config_set_subpath("b", "object_ttl").as_deref(),
            Some("/buckets/b/object-ttl")
        );
        assert_eq!(config_set_subpath("b", "cors"), None);
    }

    #[test]
    fn format_api_error_uses_status_and_cairn_request_id_without_reflected_text() {
        let request_id = "1234567890abcdef1234567890abcdef";
        let resp = HttpResponse {
            status: 404,
            request_id: Some(request_id.to_owned()),
            body: Bytes::from_static(
                br#"{"error":"private-path\nforged line","request_id":"private-token"}"#,
            ),
        };
        assert_eq!(
            format_api_error(&resp),
            format!("Management request failed: HTTP 404 Not Found (request ID {request_id})")
        );
    }

    #[test]
    fn format_api_error_omits_unstructured_upstream_body() {
        let resp = HttpResponse {
            status: 502,
            request_id: None,
            body: Bytes::from(
                "proxy echoed https://user:password@example.test/private?token=secret",
            ),
        };
        assert_eq!(
            format_api_error(&resp),
            "Management request failed: HTTP 502 Bad Gateway"
        );
    }

    #[test]
    fn api_error_allowlist_matches_complete_message_and_status() {
        let header_id = "1234567890abcdef1234567890abcdef";
        let body_id = "abcdef1234567890abcdef1234567890";
        let message = "OIDC provider discovery or signing keys could not be validated";
        let resp = HttpResponse {
            status: 502,
            request_id: Some(header_id.to_owned()),
            body: Bytes::from(
                json!({"error": message, "request_id": body_id, "extra": "private-data"})
                    .to_string(),
            ),
        };
        assert_eq!(
            format_api_error(&resp),
            format!(
                "Management request failed: HTTP 502 Bad Gateway: OIDC provider discovery failed; check the issuer URL and signing keys (request ID {header_id})"
            )
        );

        let resp = HttpResponse {
            status: 400,
            ..resp
        };
        assert_eq!(
            format_api_error(&resp),
            format!("Management request failed: HTTP 400 Bad Request (request ID {header_id})")
        );

        let reflected = "https://user:secret@private.test/issuer?token=secret\nforged line";
        let resp = HttpResponse {
            status: 502,
            request_id: None,
            body: Bytes::from(
                json!({"error": format!("{message}: {reflected}"), "request_id": reflected})
                    .to_string(),
            ),
        };
        assert_eq!(
            format_api_error(&resp),
            "Management request failed: HTTP 502 Bad Gateway"
        );
    }

    #[tokio::test]
    async fn raw_api_request_preserves_status_and_request_id_when_error_body_stalls() {
        use std::time::Duration;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let request_id = "1234567890abcdef1234567890abcdef";
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let cfg = ClientConfig::resolve(&opts(&endpoint, Some("admin"), Some("test-key"), false));
        let peer = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            socket.read_exact(&mut [0]).await.unwrap();
            // Send a recognizable JSON prefix, but leave the declared response body incomplete.
            let body_prefix = r#"{"error":"bucket is not empty"}"#;
            let response = format!(
                "HTTP/1.1 409 Conflict\r\nContent-Length: {}\r\nx-amz-request-id: {request_id}\r\n\r\n{body_prefix}",
                body_prefix.len() + 1
            );
            socket.write_all(response.as_bytes()).await.unwrap();
            std::future::pending::<()>().await;
            drop(socket);
        });
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            wire::run(
                &build_client(),
                &cfg,
                wire::Surface::Api,
                wire::RequestCommand::Request {
                    method: Method::GET,
                    path: "/overview".to_owned(),
                    header: Vec::new(),
                    file: None,
                    output: None,
                    show_headers: false,
                },
            ),
        )
        .await;
        peer.abort();
        assert!(peer.await.unwrap_err().is_cancelled());
        assert_eq!(
            result
                .expect("the stalled error body delayed the request indefinitely")
                .unwrap_err(),
            format!("Management request failed: HTTP 409 Conflict (request ID {request_id})")
        );
    }

    #[tokio::test]
    async fn management_transport_error_omits_target_details() {
        use std::time::Duration;
        use tokio::io::AsyncReadExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let cfg =
            ClientConfig::resolve(&opts(&endpoint, Some("admin"), Some("private-token"), true));
        let url = format!("{endpoint}/private-bucket/private-key?versionId=private-version");
        // Close the connection after the request arrives without sending an HTTP response.
        let peer = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request_byte = [0u8; 1];
            socket.read_exact(&mut request_byte).await.unwrap();
        });
        let client = build_client();
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            send_raw(
                &client,
                &cfg,
                Method::GET,
                &url,
                None,
                None,
                full_body(Bytes::new()),
            ),
        )
        .await
        .expect("transport regression exceeded its deadline");
        peer.await.unwrap();
        let error = result.unwrap_err();
        assert!(error.contains("Did not receive an HTTP response from Cairn"));
        assert!(!error.contains("private-"));
        assert!(!error.contains(&endpoint));
    }

    #[test]
    fn parse_bucket_map_handles_src_and_src_dest() {
        assert_eq!(
            parse_bucket_map("photos"),
            ("photos".to_owned(), "photos".to_owned())
        );
        assert_eq!(
            parse_bucket_map("photos:gallery"),
            ("photos".to_owned(), "gallery".to_owned())
        );
        // A trailing colon with no dest falls back to the source name.
        assert_eq!(
            parse_bucket_map("photos:"),
            ("photos".to_owned(), "photos".to_owned())
        );
    }

    #[test]
    fn human_bytes_scales_units() {
        assert_eq!(human_bytes(512), "512 B");
        assert_eq!(human_bytes(1024), "1.0 KiB");
        assert_eq!(human_bytes(1024 * 1024 * 5), "5.0 MiB");
    }
}
