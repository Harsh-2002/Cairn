// TypeScript mirrors of the management-API DTOs (crates/cairn-control/src/wire.rs).

import type { PolicyDoc } from "./policy";

export interface OverviewResp {
  buckets: number;
  objects: number;
  versions: number;
  logical_bytes: number;
  physical_bytes: number;
  compression_ratio: number;
}

export interface SystemResp {
  version: string;
  uptime_secs: number;
  api_addr: string;
  console_addr: string;
  api_public_url: string | null;
  console_public_url: string | null;
  tls: boolean;
  data_dir: string;
  disk_total_bytes: number | null;
  disk_free_bytes: number | null;
  latest_version: string | null;
  update_available: boolean;
  release_url: string | null;
}

/** Public, unauthenticated: whether the login screen should offer single sign-on. */
export interface OidcStatus {
  enabled: boolean;
  display_name: string;
}

/** The OIDC sign-in configuration. The client secret is write-only: only `has_client_secret` is returned. */
export interface OidcSettings {
  enabled: boolean;
  /** `environment` settings come from `CAIRN_OIDC_*` and cannot be edited here. */
  source: "environment" | "database";
  editable: boolean;
  display_name: string;
  issuer: string;
  client_id: string;
  has_client_secret: boolean;
  scopes: string[];
  group_claim: string;
  allowed_groups: string[];
  callback_url: string;
  revision: number;
}

export interface OidcSettingsUpdate {
  enabled: boolean;
  display_name: string;
  issuer: string;
  client_id: string;
  /** Omitted or empty keeps the saved secret. */
  client_secret?: string;
  scopes: string[];
  group_claim: string;
  allowed_groups: string[];
  revision: number;
}

export interface OidcTestResult {
  ok: boolean;
  issuer: string;
  authorization_endpoint: string;
  token_endpoint: string;
  jwks_uri: string;
  scopes_supported?: string[];
}

export interface BucketUsageEntry {
  name: string;
  objects: number;
  logical_bytes: number;
  physical_bytes: number;
}

export interface OverviewBucketsResp {
  buckets: BucketUsageEntry[];
}

export interface BucketListEntry {
  name: string;
  owner_id: string;
  created_at_ms: number;
  versioning: string;
}

export interface BucketListResp {
  buckets: BucketListEntry[];
}

export interface BucketDetailResp {
  name: string;
  versioning: string;
  ownership_mode: string;
  region: string;
  object_count: number;
  logical_bytes: number;
  compression: unknown;
}

export interface ObjectEntry {
  key: string;
  size: number;
  etag: string;
  last_modified_ms: number;
}

export interface ListObjectsResp {
  objects: ObjectEntry[];
  /** Key groups folded at the requested delimiter (the "folders"). */
  common_prefixes: string[];
  next: string | null;
}

export type ShareDisposition = "inline" | "attachment";
export type ShareStatus = "active" | "expired" | "revoked";

/** A persistent object-share (ARCH 15.8). */
export interface ShareRecord {
  /** Stable, non-secret management identifier. The bearer token is returned only at mint. */
  id: string;
  bucket: string;
  key: string;
  version_id: string | null;
  expires_at_ms: number | null; // null = forever
  created_at_ms: number;
  created_by: string;
  disposition: ShareDisposition;
  filename: string | null;
  status: ShareStatus; // server-derived
}

export interface CreateShareReq {
  delivery?: "api" | "console_download";
  key: string;
  expires_in_secs?: number | null; // null/absent = forever
  disposition?: ShareDisposition;
  filename?: string | null;
  version_id?: string | null;
}

export interface CreateShareResp {
  /** Stable identifier used for subsequent get/revoke operations. */
  id: string;
  /** Bearer capability returned exactly once; never present in list/get responses. */
  token: string;
  url: string; // absolute URL for the selected delivery endpoint
  expires_at_ms: number | null;
}

export interface ShareListResp {
  shares: ShareRecord[];
}

/** Presigned-URL minting request (interoperable S3 link). */
export interface PresignSession {
  access_key_id: string;
  session_token: string;
  expires_at_ms: number;
}

export interface PresignReq {
  key: string;
  method?: "GET" | "HEAD" | "PUT" | "POST" | "DELETE";
  expires_in_secs: number; // 1..=43200 (backing temporary-session ceiling)
  query?: [string, string][];
  headers?: [string, string][];
  origin?: string;
  session?: Pick<PresignSession, "access_key_id" | "session_token">;
  version_id?: string | null;
  response_content_disposition?: string | null;
  response_content_type?: string | null;
  content_type?: string | null; // PUT: pin the content type
}

export interface PresignResp {
  url: string; // absolute
  expires_at_ms: number;
  absolute: true;
  session: PresignSession;
}

export interface BucketConfigResp {
  versioning: string;
  ownership_mode: string;
  quota_bytes: number | null;
  policy: unknown | null;
  cors: unknown | null;
  tagging: unknown | null;
  lifecycle: unknown | null;
  acl: unknown | null;
  public_access_block: unknown | null;
  /** SSE document ({"algorithm":"AES256","required":true}) or null when off. `required` mandates
   * encryption: a client PUT that would store a plaintext object is refused. */
  encryption: { algorithm?: string; required?: boolean } | null;
  /** Per-object TTL opt-in; null when disabled. */
  object_ttl: { enabled: boolean; max_ttl_secs: number } | null;
}

// --- Webhook event notifications (ARCH 20.6) ---

/** One webhook endpoint as the management API returns it: the secret is reduced to a flag. */
export interface WebhookEndpointView {
  id: string;
  url: string;
  events: string[];
  prefix: string | null;
  suffix: string | null;
  has_secret: boolean;
}

export interface NotificationsResp {
  endpoints: WebhookEndpointView[];
}

/** One endpoint in the PUT body (the secret, when set, is written but never read back). */
export interface WebhookEndpointInput {
  id: string;
  url: string;
  events: string[];
  prefix?: string | null;
  suffix?: string | null;
  secret?: string | null;
}

export interface NotificationConfigInput {
  endpoints: WebhookEndpointInput[];
}

// --- STS temporary session credentials (ARCH 14.6) ---

export interface MintSessionReq {
  duration_secs: number;
  /** A standard identity-policy JSON object (the session's entire effective permission set). */
  policy: unknown;
}

export interface MintSessionResp {
  access_key_id: string;
  secret_access_key: string;
  session_token: string;
  expiration_epoch_secs: number;
}

export interface SessionView {
  access_key_id: string;
  parent_user_id: string;
  scoped: boolean;
  created_at_ms: number;
  expires_at_ms: number;
}

export interface ListSessionsResp {
  sessions: SessionView[];
}

export interface UserSummary {
  id: string;
  display_name: string;
  access_key_id: string;
  role: string;
  is_active: boolean;
}

export interface UserListResp {
  users: UserSummary[];
}

/** One-time credentials returned by user creation; never shown again. */
export interface CreateUserResp {
  id: string;
  bearer_access_key_id: string;
  bearer_secret: string;
  s3_access_key_id: string;
  s3_secret_key: string;
}

export interface UserDetailResp {
  id: string;
  display_name: string;
  access_key_id: string;
  sigv4_access_key_id: string | null;
  role: string;
  is_active: boolean;
  quota_bytes: number | null;
  policy: PolicyDoc | null;
}

export interface RotateCredentialsResp {
  bearer_access_key_id: string;
  bearer_secret: string;
}

export interface UserPolicyResp {
  policy: PolicyDoc | null;
}

export interface ActivityEntry {
  action: string;
  bucket: string | null;
  key: string | null;
  actor: string | null;
  at_ms: number;
}

export interface ActivityResp {
  entries: ActivityEntry[];
}

export interface FailedReplicationEntry {
  id: string;
  target_arn: string | null;
  bucket: string;
  key: string;
  version_id: string;
  error: string | null;
  attempts: number;
  next_attempt_at_ms: number;
}

export interface FailedReplicationResp {
  entries: FailedReplicationEntry[];
}

export interface ReplicationConfiguration {
  xml: string;
  rules: ReplicationRule[];
  editable: boolean;
}

export interface ReplicationRule {
  id: string;
  enabled: boolean;
  tags: { key: string; value: string }[];
  dest_bucket: string;
  prefix: string;
  /** Replicate objects that already existed when the rule was created (enables "Resync existing"). */
  existing_objects: boolean;
  /** Propagate delete markers to the destination. */
  delete_markers: boolean;
}

/** A per-bucket remote replication target (the secret is never returned). */
export interface ReplicationTarget {
  arn: string;
  endpoint: string;
  region: string;
  dest_bucket: string;
  access_key_id: string;
  /** TLS certificate verification is skipped for this destination (testing only). */
  insecure_skip_verify: boolean;
  /** TTL-bearing objects are refused instead of replicated without destination enforcement. */
  reject_ttl_objects: boolean;
  /** A custom CA certificate is trusted for this destination's TLS. */
  has_ca_cert: boolean;
}

export interface ReplicationTargetListResp {
  targets: ReplicationTarget[];
}

/** Body for registering a remote target; the secret is sealed server-side. */
export interface CreateReplicationTargetReq {
  endpoint: string;
  region: string;
  dest_bucket: string;
  access_key: string;
  secret: string;
  /** CA certificate (PEM) to trust for an https:// endpoint with a private/self-signed CA. */
  ca_cert?: string;
  /** Skip TLS certificate verification (testing only; mutually exclusive with ca_cert). */
  insecure_skip_verify?: boolean;
  /** Fail closed instead of replicating a TTL-bearing object to this target. */
  reject_ttl_objects?: boolean;
}

export interface ReplicationStatusError {
  key: string;
  version_id: string;
  error: string;
}

export interface ReplicationTargetCount {
  target_arn: string | null;
  pending: number;
  claimed: number;
  failed: number;
}

export interface ReplicationStatusResp {
  bucket: string;
  pending: number;
  claimed: number;
  failed: number;
  lag_seconds: number;
  by_target: ReplicationTargetCount[];
  recent_errors: ReplicationStatusError[];
}

export interface ReplicationRetryResp {
  requeued: boolean;
  failed_observed: number;
}

export interface ReplicationResyncResp {
  started: boolean;
}

// --- S3 import jobs (ARCH 27.7): migrate buckets + objects in from another S3 store ---

/** One source→destination bucket mapping in a create-import request. */
export interface ImportBucketMap {
  source: string;
  dest: string;
}

/** Create an import job. The secret is sealed server-side and never returned. */
export interface CreateImportReq {
  source_endpoint: string;
  source_region: string;
  access_key: string;
  secret: string;
  /** Buckets to import; empty = every bucket the source credentials can see. */
  buckets: ImportBucketMap[];
  workers?: number;
  /** CA certificate (PEM) to trust for an https:// source with a private/self-signed CA. */
  ca_cert?: string;
  /** Skip TLS verification (testing only; mutually exclusive with ca_cert). */
  insecure_skip_verify?: boolean;
}

export interface CreateImportResp {
  id: string;
}

/** Probe a source's credentials to list its buckets (the "Fetch buckets" step).
 * Carries the same connection fields as CreateImportReq minus the selection; the
 * secret is used transiently server-side and never stored or echoed. */
export interface ProbeSourceReq {
  source_endpoint: string;
  source_region: string;
  access_key: string;
  secret: string;
  ca_cert?: string;
  insecure_skip_verify?: boolean;
}

export interface ProbeSourceResp {
  /** The source bucket names, in the order the source returned them. */
  buckets: string[];
}

export type ImportState =
  | "pending"
  | "running"
  | "completed"
  | "failed"
  | "cancelled";

export interface ImportBucketProgress {
  source_bucket: string;
  dest_bucket: string;
  state: ImportState;
  objects_done: number;
  objects_failed?: number;
  objects_total: number;
  bytes_done: number;
  bytes_total: number;
  last_error: string | null;
}

export interface ImportJobEntry {
  id: string;
  source_endpoint: string;
  source_region: string;
  access_key_id: string;
  has_ca_cert: boolean;
  insecure_skip_verify: boolean;
  workers: number;
  state: ImportState;
  objects_done: number;
  objects_total: number;
  bytes_done: number;
  bytes_total: number;
  /** A job-level error/status message, if any (shown inline in the job list). */
  last_error: string | null;
  created_at_ms: number;
  updated_at_ms: number;
}

export interface ImportJobDetail extends ImportJobEntry {
  buckets: ImportBucketProgress[];
}

export interface ImportListResp {
  jobs: ImportJobEntry[];
  next_cursor: string | null;
}

// Usage-analytics metrics (the Metrics view). Mirrors the management API's
// /metrics/requests aggregation and the bulk prefix-delete response.

/** One timeline bucket: a sample window of request activity. */
export interface MetricPoint {
  ts_ms: number;
  count: number;
  errors: number;
  bytes_in: number;
  bytes_out: number;
  latency_avg_ms: number;
}

/** Per-S3-operation roll-up over the whole window. */
export interface MetricOp {
  operation: string;
  count: number;
  bytes: number;
  latency_avg_ms: number;
}

/** Per-bucket roll-up over the whole window. */
export interface MetricBucket {
  bucket: string;
  count: number;
  bytes: number;
}

/** Response-status-class roll-up ("2xx", "3xx", "4xx", "5xx"). */
export interface MetricStatus {
  status_class: string;
  count: number;
}

export interface RequestMetricsResp {
  window_secs: number;
  total: number;
  total_errors: number;
  total_bytes_in: number;
  total_bytes_out: number;
  latency_avg_ms: number;
  latency_p95_ms: number;
  peak_window_count: number;
  active_buckets: number;
  timeline: MetricPoint[];
  by_operation: MetricOp[];
  top_buckets: MetricBucket[];
  /** Top buckets ranked by bytes transferred — distinct from top_buckets (by count). */
  top_buckets_by_bytes: MetricBucket[];
  by_status: MetricStatus[];
}

export interface DeletePrefixError {
  key: string;
  version_id: string;
  message: string;
}

export interface DeletePrefixResp {
  deleted: number;
  errors: DeletePrefixError[];
  more: boolean;
}

export type MetricsRange = "1d" | "1w" | "2w" | "1m";

// Object tagging, surfaced node-wide in the Tags view. Mirrors the management
// API's /tags summary + /tags/objects drill-down.

/** One distinct tag (key=value) and how many objects carry it. */
export interface TagSummaryItem {
  tag_key: string;
  tag_value: string;
  object_count: number;
}

export interface TagSummaryResp {
  tags: TagSummaryItem[];
}

/** An object carrying a selected tag. */
export interface TagObjectItem {
  bucket: string;
  key: string;
  version_id: string;
  size: number;
  last_modified_ms: number;
}

export interface TagObjectsResp {
  objects: TagObjectItem[];
}

/** Resolved URL configuration, not a network reachability check. */
export interface EndpointStatus {
  api_url: string | null;
  console_url: string | null;
  console_enabled: boolean;
  issues: { code: string; setting: string; message: string }[];
}
