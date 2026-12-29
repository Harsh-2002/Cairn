// Object data plane. Raw S3 bytes live on the distinct, untrusted data origin, never on the
// cookie-authenticated console origin. Before each request the management API uses a durable,
// bucket-scoped temporary session to mint an exact SigV4 presigned URL. The browser keeps only the
// session's public id + opaque token in memory; neither the administrator's secret nor the
// temporary signing secret enters JavaScript.

import { api, ApiError } from "./api";
import { downloadFilename, type ObjectDownload } from "./download";
import {
  parseReplication,
  replicationXml,
  requireEditableReplication,
} from "./replication-config";
import type { PresignSession, ReplicationConfiguration } from "./types";

function s3headers(extra?: Record<string, string>): Record<string, string> {
  return { ...extra };
}

const TRANSFER_URL_TTL_SECS = 300;
const transferSessions = new Map<string, PresignSession>();

function isBrowserDotSegment(segment: string): boolean {
  let candidate = segment;
  for (let pass = 0; pass <= 2; pass += 1) {
    if (candidate === "." || candidate === "..") return true;
    try {
      const decoded = decodeURIComponent(candidate);
      if (decoded === candidate) return false;
      candidate = decoded;
    } catch {
      return false;
    }
  }
  return candidate === "." || candidate === "..";
}

function parseDataPath(input: string): {
  bucket: string;
  key: string;
  query: [string, string][];
} {
  const q = input.indexOf("?");
  const encodedPath = (q < 0 ? input : input.slice(0, q)).replace(/^\/+/, "");
  const encodedQuery = q < 0 ? "" : input.slice(q + 1);
  const slash = encodedPath.indexOf("/");
  const bucketPart = slash < 0 ? encodedPath : encodedPath.slice(0, slash);
  const keyPart = slash < 0 ? "" : encodedPath.slice(slash + 1);
  try {
    const key = keyPart
      ? keyPart
          .split("/")
          .map((segment) => decodeURIComponent(segment))
          .join("/")
      : "";
    if (key.split("/").some(isBrowserDotSegment)) {
      throw new ApiError(
        "The web console cannot transfer keys containing “.” or “..” path segments because browsers normalize them. Use an S3 client or the Cairn CLI for this key.",
        400,
        "UnsupportedConsoleKey",
      );
    }
    return {
      bucket: decodeURIComponent(bucketPart),
      key,
      query: Array.from(new URLSearchParams(encodedQuery).entries()),
    };
  } catch (error) {
    if (error instanceof ApiError) throw error;
    throw new ApiError("invalid S3 request path", 400);
  }
}

async function presignedDataRequest(
  input: string,
  init: RequestInit = {},
): Promise<{ url: string; headers: Headers }> {
  const { bucket, key, query } = parseDataPath(input);
  if (!bucket) throw new ApiError("a bucket is required", 400);
  const headers = new Headers(init.headers);
  const cached = transferSessions.get(bucket);
  const reusable =
    cached && cached.expires_at_ms > Date.now() + (TRANSFER_URL_TTL_SECS + 5) * 1000
      ? {
          access_key_id: cached.access_key_id,
          session_token: cached.session_token,
        }
      : undefined;
  const response = await api.presignShare(bucket, {
    key,
    method: (init.method?.toUpperCase() ?? "GET") as
      | "GET"
      | "HEAD"
      | "PUT"
      | "POST"
      | "DELETE",
    expires_in_secs: TRANSFER_URL_TTL_SECS,
    query,
    headers: Array.from(headers.entries()),
    origin: window.location.origin,
    session: reusable,
  });
  transferSessions.set(bucket, response.session);
  return { url: response.url, headers };
}

async function dataFetch(input: string, init: RequestInit = {}): Promise<Response> {
  const signed = await presignedDataRequest(input, init);
  return fetch(signed.url, {
    ...init,
    headers: signed.headers,
    credentials: "omit",
    referrerPolicy: "no-referrer",
  });
}

/**
 * Build an {@link ApiError} from a failed S3 response, preserving the server's `<Code>` and
 * `<Message>` from the XML error body so the shared error humanizer can explain it. `action` is a
 * short fallback description used only when the body carries no message. Reading the body here is
 * safe because callers throw this on the not-ok branch before consuming it elsewhere.
 */
async function s3Error(res: Response, action: string): Promise<ApiError> {
  let code: string | undefined;
  let message: string | undefined;
  try {
    const xml = await res.text();
    code = /<Code>([^<]+)<\/Code>/.exec(xml)?.[1];
    message = /<Message>([^<]+)<\/Message>/.exec(xml)?.[1]?.trim() || undefined;
  } catch {
    /* no/!XML body — fall back to the action + status */
  }
  return new ApiError(message ?? `${action} failed (${res.status})`, res.status, code);
}

export function objectPath(bucket: string, key: string): string {
  const k = String(key)
    .split("/")
    .map((seg) =>
      // encodeURIComponent leaves dots unescaped, so a "." or ".." key segment would let the
      // browser normalize the URL and escape the bucket prefix (audit #31). Percent-encode the
      // dots of a pure-dot segment so it round-trips as a literal key segment, not navigation.
      seg === "." || seg === ".." ? seg.replace(/\./g, "%2E") : encodeURIComponent(seg),
    )
    .join("/");
  return `/${encodeURIComponent(bucket)}/${k}`;
}

export async function putObject(
  bucket: string,
  key: string,
  file: File,
): Promise<void> {
  // Encryption is a bucket setting, not an upload option: the server applies
  // the bucket's default SSE-S3 configuration to every header-less upload.
  const headers = s3headers({
    "Content-Type": file.type || "application/octet-stream",
  });
  const res = await dataFetch(objectPath(bucket, key), {
    method: "PUT",
    headers,
    body: file,
  });
  if (!res.ok) throw await s3Error(res, "upload");
}

export interface UploadProgress {
  loaded: number;
  total: number;
  /** Smoothed transfer rate in BYTES per second. */
  bytesPerSec: number;
}

// Upload with live progress. fetch() gives no upload-progress events, so this
// uses XMLHttpRequest (whose upload.onprogress reports loaded/total). The rate
// is the byte delta over the wall-clock delta between events, lightly smoothed.
export async function putObjectWithProgress(
  bucket: string,
  key: string,
  file: File,
  onProgress: (p: UploadProgress) => void,
  signal?: AbortSignal,
): Promise<void> {
  const headers = s3headers({
    "Content-Type": file.type || "application/octet-stream",
  });
  const signed = await presignedDataRequest(objectPath(bucket, key), {
    method: "PUT",
    headers,
  });
  return new Promise((resolve, reject) => {
    const xhr = new XMLHttpRequest();
    xhr.open("PUT", signed.url);
    xhr.withCredentials = false;
    xhr.setRequestHeader(
      "Content-Type",
      file.type || "application/octet-stream",
    );

    let lastLoaded = 0;
    let lastTime = performance.now();
    let rate = 0;
    xhr.upload.onprogress = (e) => {
      if (!e.lengthComputable) return;
      const now = performance.now();
      const dt = (now - lastTime) / 1000;
      // Recompute the rate at most ~6×/s so it's stable, not jumpy.
      if (dt >= 0.15) {
        const inst = (e.loaded - lastLoaded) / dt;
        rate = rate === 0 ? inst : rate * 0.6 + inst * 0.4;
        lastLoaded = e.loaded;
        lastTime = now;
      }
      onProgress({ loaded: e.loaded, total: e.total, bytesPerSec: rate });
    };
    xhr.onload = () => {
      if (xhr.status >= 200 && xhr.status < 300) resolve();
      else {
        // Pull the S3 <Code>/<Message> out of the error body so the humanizer can explain it.
        const xml = xhr.responseText || "";
        const code = /<Code>([^<]+)<\/Code>/.exec(xml)?.[1];
        const message = /<Message>([^<]+)<\/Message>/.exec(xml)?.[1]?.trim();
        reject(
          new ApiError(
            message || `upload failed (${xhr.status})`,
            xhr.status,
            code,
          ),
        );
      }
    };
    xhr.onerror = () =>
      reject(
        new ApiError(
          "The upload couldn't reach the server. Check your connection and try again.",
          0,
        ),
      );
    xhr.onabort = () => reject(new ApiError("Upload cancelled.", 0));
    if (signal) {
      if (signal.aborted) {
        xhr.abort();
        return;
      }
      signal.addEventListener("abort", () => xhr.abort(), { once: true });
    }
    xhr.send(file);
  });
}

export async function getObjectDownload(
  bucket: string,
  key: string,
  versionId?: string,
): Promise<ObjectDownload> {
  const q = versionId ? `?versionId=${encodeURIComponent(versionId)}` : "";
  const res = await dataFetch(objectPath(bucket, key) + q, { headers: s3headers() });
  if (!res.ok)
    throw await s3Error(res, "download");
  return { blob: await res.blob(), filename: downloadFilename(res.headers.get("Content-Disposition"), key) };
}

/**
 * A short-lived data-origin object URL for INLINE preview, carrying response-header overrides that
 * make it safe to hand to a script-inert element (`<img>`/`<video>`/`<audio>`) or a forced-type
 * `<iframe>` (PDF). `mime` sets `response-content-type` so an object stored as
 * `application/octet-stream` still renders as the right type; the server also stamps
 * `x-content-type-options: nosniff`, so a mistyped/HTML object served as e.g. `application/pdf` is
 * handed to the PDF viewer, never the HTML parser (audit #13). Reuses {@link objectPath} for the
 * audit-#31 dot-segment escaping. Authorization is bound into the presigned URL; the console cookie
 * is neither sent to nor honoured by the data listener.
 */
export async function previewUrl(
  bucket: string,
  key: string,
  opts: { mime?: string; disposition?: "inline" | "attachment"; versionId?: string } = {},
): Promise<string> {
  const params = new URLSearchParams();
  if (opts.versionId) params.set("versionId", opts.versionId);
  if (opts.mime) params.set("response-content-type", opts.mime);
  params.set("response-content-disposition", opts.disposition ?? "inline");
  return (
    await presignedDataRequest(
      `${objectPath(bucket, key)}?${params.toString()}`,
    )
  ).url;
}

export interface TextSlice {
  text: string;
  /** True when the object is larger than what we fetched. */
  truncated: boolean;
  /** Full object size in bytes, or null if the server didn't report it. */
  totalBytes: number | null;
}

/**
 * Fetch the first `maxBytes` of an object as UTF-8 text for inline text/code/markdown/csv preview.
 * A Range request keeps a huge log out of the DOM. The bytes are rendered as inert text by the caller
 * — never navigated to, never innerHTML — so they can't become active content (audit #13).
 */
export async function objectExpiry(
  bucket: string,
  key: string,
  versionId?: string,
): Promise<string | null> {
  const q = versionId ? `?versionId=${encodeURIComponent(versionId)}` : "";
  const res = await dataFetch(objectPath(bucket, key) + q, { method: "HEAD" });
  if (!res.ok) return null;
  return res.headers.get("x-amz-meta-object-expires");
}

export async function getObjectPreviewBytes(
  bucket: string,
  key: string,
  maxBytes: number,
  opts: { versionId?: string; signal?: AbortSignal } = {},
): Promise<ArrayBuffer> {
  const q = opts.versionId ? `?versionId=${encodeURIComponent(opts.versionId)}` : "";
  const res = await dataFetch(objectPath(bucket, key) + q, { signal: opts.signal });
  if (!res.ok) throw await s3Error(res, "load preview");
  if (!res.body) throw new Error("Preview body is unavailable.");
  const reader = res.body.getReader();
  const output = new Uint8Array(maxBytes);
  let offset = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) return output.buffer.slice(0, offset);
      if (offset + value.length > maxBytes) throw new Error("This file is too large to preview.");
      output.set(value, offset);
      offset += value.length;
    }
  } finally {
    await reader.cancel().catch(() => undefined);
    reader.releaseLock();
  }
}

export async function getObjectText(
  bucket: string,
  key: string,
  opts: { versionId?: string; maxBytes?: number } = {},
): Promise<TextSlice> {
  const max = opts.maxBytes ?? 2 * 1024 * 1024;
  const q = opts.versionId ? `?versionId=${encodeURIComponent(opts.versionId)}` : "";
  const res = await dataFetch(objectPath(bucket, key) + q, {
    headers: s3headers({ Range: `bytes=0-${max - 1}` }),
  });
  // A zero-byte object (or an otherwise-unsatisfiable range) comes back 416 — treat as empty.
  if (res.status === 416) return { text: "", truncated: false, totalBytes: 0 };
  if (!res.ok) throw await s3Error(res, "load preview");
  let totalBytes: number | null = null;
  const cr = res.headers.get("Content-Range"); // "bytes 0-N/TOTAL"
  const m = cr ? /\/(\d+)\s*$/.exec(cr) : null;
  if (m) totalBytes = Number(m[1]);
  const buf = await res.arrayBuffer();
  const text = new TextDecoder("utf-8", { fatal: false }).decode(buf);
  const truncated = totalBytes !== null ? totalBytes > buf.byteLength : buf.byteLength >= max;
  return { text, truncated, totalBytes };
}

export async function deleteObject(
  bucket: string,
  key: string,
  versionId?: string,
): Promise<void> {
  const q = versionId ? `?versionId=${encodeURIComponent(versionId)}` : "";
  const res = await dataFetch(objectPath(bucket, key) + q, {
    method: "DELETE",
    headers: s3headers(),
  });
  if (!res.ok && res.status !== 204)
    throw await s3Error(res, "delete");
}

// Create an empty "folder" marker: a zero-byte object whose key ends in "/".
// S3 has no real folders; a prefix marker makes an empty folder browsable.
export async function createFolder(
  bucket: string,
  prefix: string,
): Promise<void> {
  const key = prefix.endsWith("/") ? prefix : `${prefix}/`;
  const res = await dataFetch(objectPath(bucket, key), {
    method: "PUT",
    headers: s3headers({ "Content-Type": "application/x-directory" }),
    body: new Blob([]),
  });
  if (!res.ok)
    throw await s3Error(res, "create folder");
}

// Server-side copy (used for copy/move/rename): PUT the destination with an
// x-amz-copy-source header naming the source. A "move" is copy + delete.
export async function copyObject(
  bucket: string,
  srcKey: string,
  destKey: string,
): Promise<void> {
  const source = objectPath(bucket, srcKey); // "/bucket/encoded/key"
  const res = await dataFetch(objectPath(bucket, destKey), {
    method: "PUT",
    headers: s3headers({ "x-amz-copy-source": source }),
  });
  if (!res.ok)
    throw await s3Error(res, "copy");
}

// --- XML helpers ----------------------------------------------------------------

function xmlEscape(s: string): string {
  return s
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&apos;");
}

function parseXml(text: string): Document {
  return new DOMParser().parseFromString(text, "application/xml");
}

function childText(el: Element, tag: string): string {
  return el.getElementsByTagName(tag)[0]?.textContent ?? "";
}

// --- Object versions (?versions) ------------------------------------------------

export interface ObjectVersion {
  key: string;
  versionId: string;
  size: number;
  lastModifiedMs: number;
  isLatest: boolean;
  isDeleteMarker: boolean;
}

export interface VersionListing {
  versions: ObjectVersion[];
  commonPrefixes: string[];
}

export async function listObjectVersions(
  bucket: string,
  prefix = "",
  delimiter = "/",
): Promise<VersionListing> {
  let url = `/${encodeURIComponent(bucket)}?versions`;
  if (prefix) url += `&prefix=${encodeURIComponent(prefix)}`;
  if (delimiter) url += `&delimiter=${encodeURIComponent(delimiter)}`;
  const res = await dataFetch(url, { headers: s3headers() });
  if (!res.ok)
    throw await s3Error(res, "list versions");
  const doc = parseXml(await res.text());

  const read = (el: Element, isMarker: boolean): ObjectVersion => ({
    key: childText(el, "Key"),
    versionId: childText(el, "VersionId"),
    size: isMarker ? 0 : Number(childText(el, "Size") || 0),
    lastModifiedMs: Date.parse(childText(el, "LastModified")) || 0,
    isLatest: childText(el, "IsLatest") === "true",
    isDeleteMarker: isMarker,
  });

  const versions: ObjectVersion[] = [
    ...Array.from(doc.getElementsByTagName("Version")).map((el) =>
      read(el, false),
    ),
    ...Array.from(doc.getElementsByTagName("DeleteMarker")).map((el) =>
      read(el, true),
    ),
  ].sort(
    (a, b) =>
      a.key.localeCompare(b.key) || b.lastModifiedMs - a.lastModifiedMs,
  );

  const commonPrefixes = Array.from(
    doc.getElementsByTagName("CommonPrefixes"),
  ).map((el) => childText(el, "Prefix"));

  return { versions, commonPrefixes };
}

// --- Multipart uploads (?uploads) -----------------------------------------------

export interface MultipartUpload {
  key: string;
  uploadId: string;
  initiatedMs: number; // Date.parse(<Initiated>); may be NaN — the view guards it
  ownerId: string; // <Owner><ID>; "" if absent
}

export interface MultipartUploadListing {
  uploads: MultipartUpload[];
  isTruncated: boolean;
  nextKeyMarker: string;
  nextUploadIdMarker: string;
}

// List a bucket's in-progress multipart uploads. No delimiter is sent (the backend hardcodes None,
// so no CommonPrefixes ever come back). key-marker + upload-id-marker page together — the backend
// ignores the id-marker unless the key-marker is present, so only send it alongside.
export async function listMultipartUploads(
  bucket: string,
  opts: {
    prefix?: string;
    keyMarker?: string;
    uploadIdMarker?: string;
    maxUploads?: number;
  } = {},
): Promise<MultipartUploadListing> {
  let url = `/${encodeURIComponent(bucket)}?uploads`;
  if (opts.prefix) url += `&prefix=${encodeURIComponent(opts.prefix)}`;
  if (opts.maxUploads) url += `&max-uploads=${opts.maxUploads}`;
  if (opts.keyMarker) {
    url += `&key-marker=${encodeURIComponent(opts.keyMarker)}`;
    if (opts.uploadIdMarker)
      url += `&upload-id-marker=${encodeURIComponent(opts.uploadIdMarker)}`;
  }
  const res = await dataFetch(url, { headers: s3headers() });
  if (!res.ok)
    throw await s3Error(res, "list uploads");
  const doc = parseXml(await res.text());
  // Read ID from the nested <Owner> (the <Upload> also carries an <Initiator><ID>).
  const uploads = Array.from(doc.getElementsByTagName("Upload")).map((el) => {
    const owner = el.getElementsByTagName("Owner")[0];
    return {
      key: childText(el, "Key"),
      uploadId: childText(el, "UploadId"),
      initiatedMs: Date.parse(childText(el, "Initiated")),
      ownerId: owner ? childText(owner, "ID") : "",
    };
  });
  return {
    uploads,
    isTruncated: childText(doc.documentElement, "IsTruncated") === "true",
    nextKeyMarker: childText(doc.documentElement, "NextKeyMarker"),
    nextUploadIdMarker: childText(doc.documentElement, "NextUploadIdMarker"),
  };
}

// Abort an in-progress multipart upload, discarding its staged parts. Success is 204.
export async function abortMultipartUpload(
  bucket: string,
  key: string,
  uploadId: string,
): Promise<void> {
  const res = await dataFetch(
    objectPath(bucket, key) + `?uploadId=${encodeURIComponent(uploadId)}`,
    { method: "DELETE", headers: s3headers() },
  );
  if (!res.ok && res.status !== 204)
    throw await s3Error(res, "abort upload");
}

// --- Object tagging (?tagging) --------------------------------------------------

export interface ObjectTag {
  key: string;
  value: string;
}

export async function getObjectTagging(
  bucket: string,
  key: string,
): Promise<ObjectTag[]> {
  const res = await dataFetch(objectPath(bucket, key) + "?tagging", {
    headers: s3headers(),
  });
  if (res.status === 404) return [];
  if (!res.ok)
    throw await s3Error(res, "load tags");
  const doc = parseXml(await res.text());
  return Array.from(doc.getElementsByTagName("Tag")).map((el) => ({
    key: childText(el, "Key"),
    value: childText(el, "Value"),
  }));
}

export async function putObjectTagging(
  bucket: string,
  key: string,
  tags: ObjectTag[],
): Promise<void> {
  const body =
    `<Tagging><TagSet>` +
    tags
      .map(
        (t) =>
          `<Tag><Key>${xmlEscape(t.key)}</Key><Value>${xmlEscape(t.value)}</Value></Tag>`,
      )
      .join("") +
    `</TagSet></Tagging>`;
  const res = await dataFetch(objectPath(bucket, key) + "?tagging", {
    method: "PUT",
    headers: s3headers({ "Content-Type": "application/xml" }),
    body,
  });
  if (!res.ok && res.status !== 204)
    throw await s3Error(res, "save tags");
}

export async function deleteObjectTagging(
  bucket: string,
  key: string,
): Promise<void> {
  const res = await dataFetch(objectPath(bucket, key) + "?tagging", {
    method: "DELETE",
    headers: s3headers(),
  });
  if (!res.ok && res.status !== 204)
    throw await s3Error(res, "clear tags");
}

// --- Bulk delete (?delete) ------------------------------------------------------

export interface BulkDeleteResult {
  deleted: number;
  errors: { key: string; message: string }[];
}

export async function bulkDelete(
  bucket: string,
  keys: string[],
): Promise<BulkDeleteResult> {
  const body =
    `<Delete>` +
    keys.map((k) => `<Object><Key>${xmlEscape(k)}</Key></Object>`).join("") +
    `</Delete>`;
  const res = await dataFetch(`/${encodeURIComponent(bucket)}?delete`, {
    method: "POST",
    headers: s3headers({ "Content-Type": "application/xml" }),
    body,
  });
  if (!res.ok)
    throw await s3Error(res, "bulk delete");
  const doc = parseXml(await res.text());
  const deleted = doc.getElementsByTagName("Deleted").length;
  const errors = Array.from(doc.getElementsByTagName("Error")).map((el) => ({
    key: childText(el, "Key"),
    message: childText(el, "Message") || childText(el, "Code"),
  }));
  return { deleted, errors };
}

// --- Public Access Block (?publicAccessBlock) -----------------------------------

export interface PublicAccessBlock {
  blockPublicAcls: boolean;
  ignorePublicAcls: boolean;
  blockPublicPolicy: boolean;
  restrictPublicBuckets: boolean;
}

export async function getPublicAccessBlock(
  bucket: string,
): Promise<PublicAccessBlock | null> {
  const res = await dataFetch(`/${encodeURIComponent(bucket)}?publicAccessBlock`, {
    headers: s3headers(),
  });
  if (res.status === 404) return null;
  if (!res.ok)
    throw await s3Error(res, "load access block");
  const doc = parseXml(await res.text());
  const flag = (tag: string) =>
    (doc.getElementsByTagName(tag)[0]?.textContent ?? "").trim() === "true";
  return {
    blockPublicAcls: flag("BlockPublicAcls"),
    ignorePublicAcls: flag("IgnorePublicAcls"),
    blockPublicPolicy: flag("BlockPublicPolicy"),
    restrictPublicBuckets: flag("RestrictPublicBuckets"),
  };
}

export async function putPublicAccessBlock(
  bucket: string,
  b: PublicAccessBlock,
): Promise<void> {
  const body =
    `<PublicAccessBlockConfiguration>` +
    `<BlockPublicAcls>${b.blockPublicAcls}</BlockPublicAcls>` +
    `<IgnorePublicAcls>${b.ignorePublicAcls}</IgnorePublicAcls>` +
    `<BlockPublicPolicy>${b.blockPublicPolicy}</BlockPublicPolicy>` +
    `<RestrictPublicBuckets>${b.restrictPublicBuckets}</RestrictPublicBuckets>` +
    `</PublicAccessBlockConfiguration>`;
  const res = await dataFetch(`/${encodeURIComponent(bucket)}?publicAccessBlock`, {
    method: "PUT",
    headers: s3headers({ "Content-Type": "application/xml" }),
    body,
  });
  if (!res.ok && res.status !== 204)
    throw await s3Error(res, "save access block");
}

// --- Object Ownership (?ownershipControls) --------------------------------------

// `mode` is the S3 ObjectOwnership value: BucketOwnerEnforced | BucketOwnerPreferred | ObjectWriter.
export async function putOwnershipControls(
  bucket: string,
  mode: string,
): Promise<void> {
  const body = `<OwnershipControls><Rule><ObjectOwnership>${mode}</ObjectOwnership></Rule></OwnershipControls>`;
  const res = await dataFetch(`/${encodeURIComponent(bucket)}?ownershipControls`, {
    method: "PUT",
    headers: s3headers({ "Content-Type": "application/xml" }),
    body,
  });
  if (!res.ok && res.status !== 204)
    throw await s3Error(res, "save ownership");
}

// --- Bucket tagging (?tagging on the bucket) ------------------------------------

export async function getBucketTagging(bucket: string): Promise<ObjectTag[]> {
  const res = await dataFetch(`/${encodeURIComponent(bucket)}?tagging`, {
    headers: s3headers(),
  });
  if (res.status === 404) return [];
  if (!res.ok)
    throw await s3Error(res, "load bucket tags");
  const doc = parseXml(await res.text());
  return Array.from(doc.getElementsByTagName("Tag")).map((el) => ({
    key: childText(el, "Key"),
    value: childText(el, "Value"),
  }));
}

export async function putBucketTagging(
  bucket: string,
  tags: ObjectTag[],
): Promise<void> {
  const body =
    `<Tagging><TagSet>` +
    tags
      .map(
        (t) =>
          `<Tag><Key>${xmlEscape(t.key)}</Key><Value>${xmlEscape(t.value)}</Value></Tag>`,
      )
      .join("") +
    `</TagSet></Tagging>`;
  const res = await dataFetch(`/${encodeURIComponent(bucket)}?tagging`, {
    method: "PUT",
    headers: s3headers({ "Content-Type": "application/xml" }),
    body,
  });
  if (!res.ok && res.status !== 204)
    throw await s3Error(res, "save bucket tags");
}

export async function deleteBucketTagging(bucket: string): Promise<void> {
  const res = await dataFetch(`/${encodeURIComponent(bucket)}?tagging`, {
    method: "DELETE",
    headers: s3headers(),
  });
  if (!res.ok && res.status !== 204)
    throw await s3Error(res, "clear bucket tags");
}

// Per-bucket replication rule via the S3 subresource (?replication). `dest_bucket` carries the
// rule's raw `<Destination><Bucket>` — for a console-set rule this is the remote target ARN
// (`arn:cairn:replication:…`); a legacy `arn:aws:s3:::name` is returned with the prefix stripped.
// Match it against the bucket's registered targets to render the destination. Null when unset.
export async function getReplication(
  bucket: string,
): Promise<ReplicationConfiguration | null> {
  const res = await dataFetch(`/${encodeURIComponent(bucket)}?replication`, {
    headers: s3headers(),
  });
  if (!res.ok) {
    const error = await s3Error(res, "load replication");
    if (
      res.status === 404 &&
      error.code === "ReplicationConfigurationNotFoundError"
    ) return null;
    throw error;
  }
  return parseReplication(await res.text());
}

// `destination` is the remote **target ARN** (`arn:cairn:replication:…`) the rule ships to, not a
// bare bucket name: the engine matches each outbox entry to a registered target by that ARN (stamped
// at enqueue), so a rule naming only a bucket links to no target and every object lands in the failed
// queue. Register the target first (`addReplicationTarget`), then name its ARN here.
export async function putReplication(
  bucket: string,
  destination: string,
  prefix = "",
  opts: {
    existingObjects?: boolean;
    deleteMarkers?: boolean;
    expected: ReplicationConfiguration | null;
  },
): Promise<void> {
  const current = await getReplication(bucket);
  requireEditableReplication(current, opts.expected);
  const xml = replicationXml(
    current, destination, prefix, !!opts.existingObjects, !!opts.deleteMarkers,
  );
  const res = await dataFetch(`/${encodeURIComponent(bucket)}?replication`, {
    method: "PUT",
    headers: s3headers({ "Content-Type": "application/xml" }),
    body: xml,
  });
  if (!res.ok && res.status !== 204)
    throw await s3Error(res, "set replication");
}

export async function deleteReplication(
  bucket: string,
  expected: ReplicationConfiguration | null,
): Promise<void> {
  const current = await getReplication(bucket);
  requireEditableReplication(current, expected);
  const res = await dataFetch(`/${encodeURIComponent(bucket)}?replication`, {
    method: "DELETE",
    headers: s3headers(),
  });
  if (!res.ok && res.status !== 204)
    throw await s3Error(res, "clear replication");
}

// --- Object Lock / WORM (S3 ?object-lock, ?retention, ?legal-hold; ARCH 16.5) ---

export type LockMode = "GOVERNANCE" | "COMPLIANCE";

export interface BucketObjectLock {
  enabled: boolean;
  /** The bucket default retention, when configured. */
  defaultMode?: LockMode;
  defaultDays?: number;
  defaultYears?: number;
}

export interface ObjectRetention {
  mode: LockMode;
  /** ISO-8601 retain-until instant. */
  retainUntil: string;
}

/** Read a bucket's Object Lock configuration. Returns `{enabled:false}` when not configured. */
export async function getObjectLockConfig(
  bucket: string,
): Promise<BucketObjectLock> {
  const res = await dataFetch(`/${encodeURIComponent(bucket)}?object-lock`, {
    headers: s3headers(),
  });
  if (res.status === 404 || res.status === 400) return { enabled: false };
  if (!res.ok)
    throw await s3Error(res, "load object lock");
  const doc = parseXml(await res.text());
  const text = (tag: string) =>
    (doc.getElementsByTagName(tag)[0]?.textContent ?? "").trim();
  const enabled = text("ObjectLockEnabled") === "Enabled";
  const mode = text("Mode");
  const days = text("Days");
  const years = text("Years");
  return {
    enabled,
    defaultMode: mode ? (mode as LockMode) : undefined,
    defaultDays: days ? Number(days) : undefined,
    defaultYears: years ? Number(years) : undefined,
  };
}

/** Set a bucket's Object Lock default retention (the bucket must already be lock-enabled). */
export async function putObjectLockConfig(
  bucket: string,
  cfg: BucketObjectLock,
): Promise<void> {
  let rule = "";
  if (cfg.defaultMode && (cfg.defaultDays || cfg.defaultYears)) {
    const period = cfg.defaultYears
      ? `<Years>${cfg.defaultYears}</Years>`
      : `<Days>${cfg.defaultDays}</Days>`;
    rule = `<Rule><DefaultRetention><Mode>${cfg.defaultMode}</Mode>${period}</DefaultRetention></Rule>`;
  }
  const xml =
    `<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled>` +
    `${rule}</ObjectLockConfiguration>`;
  const res = await dataFetch(`/${encodeURIComponent(bucket)}?object-lock`, {
    method: "PUT",
    headers: s3headers({ "Content-Type": "application/xml" }),
    body: xml,
  });
  if (!res.ok && res.status !== 204)
    throw await s3Error(res, "set object lock");
}

function versionQuery(versionId?: string): string {
  return versionId ? `&versionId=${encodeURIComponent(versionId)}` : "";
}

export async function getObjectRetention(
  bucket: string,
  key: string,
  versionId?: string,
): Promise<ObjectRetention | null> {
  const res = await dataFetch(
    objectPath(bucket, key) + `?retention${versionQuery(versionId)}`,
    { headers: s3headers() },
  );
  if (res.status === 404) return null;
  if (!res.ok)
    throw await s3Error(res, "load retention");
  const doc = parseXml(await res.text());
  const mode = (
    doc.getElementsByTagName("Mode")[0]?.textContent ?? ""
  ).trim();
  const until = (
    doc.getElementsByTagName("RetainUntilDate")[0]?.textContent ?? ""
  ).trim();
  if (!mode || !until) return null;
  return { mode: mode as LockMode, retainUntil: until };
}

export async function putObjectRetention(
  bucket: string,
  key: string,
  retention: ObjectRetention,
  opts: { bypassGovernance?: boolean; versionId?: string } = {},
): Promise<void> {
  const xml =
    `<Retention><Mode>${retention.mode}</Mode>` +
    `<RetainUntilDate>${retention.retainUntil}</RetainUntilDate></Retention>`;
  const headers: Record<string, string> = { "Content-Type": "application/xml" };
  if (opts.bypassGovernance)
    headers["x-amz-bypass-governance-retention"] = "true";
  const res = await dataFetch(
    objectPath(bucket, key) + `?retention${versionQuery(opts.versionId)}`,
    { method: "PUT", headers: s3headers(headers), body: xml },
  );
  if (!res.ok && res.status !== 200)
    throw await s3Error(res, "set retention");
}

export async function getObjectLegalHold(
  bucket: string,
  key: string,
  versionId?: string,
): Promise<boolean> {
  const res = await dataFetch(
    objectPath(bucket, key) + `?legal-hold${versionQuery(versionId)}`,
    { headers: s3headers() },
  );
  if (res.status === 404) return false;
  if (!res.ok)
    throw await s3Error(res, "load legal hold");
  const doc = parseXml(await res.text());
  return (
    (doc.getElementsByTagName("Status")[0]?.textContent ?? "").trim() === "ON"
  );
}

export async function putObjectLegalHold(
  bucket: string,
  key: string,
  on: boolean,
  versionId?: string,
): Promise<void> {
  const xml = `<LegalHold><Status>${on ? "ON" : "OFF"}</Status></LegalHold>`;
  const res = await dataFetch(
    objectPath(bucket, key) + `?legal-hold${versionQuery(versionId)}`,
    {
      method: "PUT",
      headers: s3headers({ "Content-Type": "application/xml" }),
      body: xml,
    },
  );
  if (!res.ok && res.status !== 200)
    throw await s3Error(res, "set legal hold");
}

// --- CORS (S3 ?cors) ---

export interface CorsRule {
  allowedOrigins: string[];
  allowedMethods: string[];
  allowedHeaders: string[];
  exposeHeaders: string[];
  maxAgeSeconds?: number;
}

const textsOf = (parent: Element, tag: string): string[] =>
  Array.from(parent.getElementsByTagName(tag))
    .map((e) => (e.textContent ?? "").trim())
    .filter(Boolean);

export async function getCors(bucket: string): Promise<CorsRule[]> {
  const res = await dataFetch(`/${encodeURIComponent(bucket)}?cors`, {
    headers: s3headers(),
  });
  if (res.status === 404) return [];
  if (!res.ok)
    throw await s3Error(res, "load CORS");
  const doc = parseXml(await res.text());
  return Array.from(doc.getElementsByTagName("CORSRule")).map((r) => {
    const max = (r.getElementsByTagName("MaxAgeSeconds")[0]?.textContent ?? "").trim();
    return {
      allowedOrigins: textsOf(r, "AllowedOrigin"),
      allowedMethods: textsOf(r, "AllowedMethod"),
      allowedHeaders: textsOf(r, "AllowedHeader"),
      exposeHeaders: textsOf(r, "ExposeHeader"),
      maxAgeSeconds: max ? Number(max) : undefined,
    };
  });
}

export async function putCors(bucket: string, rules: CorsRule[]): Promise<void> {
  const body =
    `<CORSConfiguration>` +
    rules
      .map(
        (r) =>
          `<CORSRule>` +
          r.allowedOrigins
            .map((o) => `<AllowedOrigin>${xmlEscape(o)}</AllowedOrigin>`)
            .join("") +
          r.allowedMethods
            .map((m) => `<AllowedMethod>${xmlEscape(m)}</AllowedMethod>`)
            .join("") +
          r.allowedHeaders
            .map((h) => `<AllowedHeader>${xmlEscape(h)}</AllowedHeader>`)
            .join("") +
          r.exposeHeaders
            .map((h) => `<ExposeHeader>${xmlEscape(h)}</ExposeHeader>`)
            .join("") +
          (r.maxAgeSeconds !== undefined
            ? `<MaxAgeSeconds>${r.maxAgeSeconds}</MaxAgeSeconds>`
            : "") +
          `</CORSRule>`,
      )
      .join("") +
    `</CORSConfiguration>`;
  const res = await dataFetch(`/${encodeURIComponent(bucket)}?cors`, {
    method: "PUT",
    headers: s3headers({ "Content-Type": "application/xml" }),
    body,
  });
  if (!res.ok && res.status !== 204)
    throw await s3Error(res, "set CORS");
}

export async function deleteCors(bucket: string): Promise<void> {
  const res = await dataFetch(`/${encodeURIComponent(bucket)}?cors`, {
    method: "DELETE",
    headers: s3headers(),
  });
  if (!res.ok && res.status !== 204)
    throw await s3Error(res, "delete CORS");
}

// --- Lifecycle (S3 ?lifecycle) — expiration / noncurrent / abort-incomplete only;
//     storage-class transition is not implemented by Cairn (the server rejects it). ---

export interface LifecycleTag {
  key: string;
  value: string;
}

export interface LifecycleRule {
  id: string;
  enabled: boolean;
  prefix: string;
  tags: LifecycleTag[];
  expirationDays?: number;
  noncurrentDays?: number;
  abortDays?: number;
}

function intOf(parent: Element, path: string[]): number | undefined {
  let el: Element | undefined = parent;
  for (const tag of path) {
    el = el?.getElementsByTagName(tag)[0] ?? undefined;
    if (!el) return undefined;
  }
  const v = (el.textContent ?? "").trim();
  return v ? Number(v) : undefined;
}

export async function getLifecycle(bucket: string): Promise<LifecycleRule[]> {
  const res = await dataFetch(`/${encodeURIComponent(bucket)}?lifecycle`, {
    headers: s3headers(),
  });
  if (res.status === 404) return [];
  if (!res.ok)
    throw await s3Error(res, "load lifecycle");
  const doc = parseXml(await res.text());
  return Array.from(doc.getElementsByTagName("Rule")).map((r, i) => ({
    id: (r.getElementsByTagName("ID")[0]?.textContent ?? `rule-${i + 1}`).trim(),
    enabled:
      (r.getElementsByTagName("Status")[0]?.textContent ?? "").trim() ===
      "Enabled",
    prefix: (
      r.getElementsByTagName("Prefix")[0]?.textContent ?? ""
    ).trim(),
    tags: Array.from(r.getElementsByTagName("Tag"))
      .map((tag) => ({
        key: (tag.getElementsByTagName("Key")[0]?.textContent ?? "").trim(),
        value: (tag.getElementsByTagName("Value")[0]?.textContent ?? "").trim(),
      }))
      .filter((tag) => tag.key && tag.value),
    expirationDays: intOf(r, ["Expiration", "Days"]),
    noncurrentDays: intOf(r, ["NoncurrentVersionExpiration", "NoncurrentDays"]),
    abortDays: intOf(r, [
      "AbortIncompleteMultipartUpload",
      "DaysAfterInitiation",
    ]),
  }));
}

export async function putLifecycle(
  bucket: string,
  rules: LifecycleRule[],
): Promise<void> {
  const body =
    `<LifecycleConfiguration>` +
    rules
      .map((r) => {
        let actions = "";
        if (r.expirationDays)
          actions += `<Expiration><Days>${r.expirationDays}</Days></Expiration>`;
        if (r.noncurrentDays)
          actions += `<NoncurrentVersionExpiration><NoncurrentDays>${r.noncurrentDays}</NoncurrentDays></NoncurrentVersionExpiration>`;
        if (r.abortDays)
          actions += `<AbortIncompleteMultipartUpload><DaysAfterInitiation>${r.abortDays}</DaysAfterInitiation></AbortIncompleteMultipartUpload>`;
        const tags = r.tags.filter((tag) => tag.key.trim() && tag.value.trim());
        const prefix = r.prefix.trim()
          ? `<Prefix>${xmlEscape(r.prefix)}</Prefix>`
          : "";
        const filter = tags.length
          ? `<Filter><And>${prefix}${tags
              .map(
                (tag) =>
                  `<Tag><Key>${xmlEscape(tag.key)}</Key><Value>${xmlEscape(tag.value)}</Value></Tag>`,
              )
              .join("")}</And></Filter>`
          : `<Filter><Prefix>${xmlEscape(r.prefix)}</Prefix></Filter>`;
        return (
          `<Rule><ID>${xmlEscape(r.id)}</ID>` +
          `<Status>${r.enabled ? "Enabled" : "Disabled"}</Status>` +
          filter +
          actions +
          `</Rule>`
        );
      })
      .join("") +
    `</LifecycleConfiguration>`;
  const res = await dataFetch(`/${encodeURIComponent(bucket)}?lifecycle`, {
    method: "PUT",
    headers: s3headers({ "Content-Type": "application/xml" }),
    body,
  });
  if (!res.ok && res.status !== 204)
    throw await s3Error(res, "set lifecycle");
}

export async function deleteLifecycle(bucket: string): Promise<void> {
  const res = await dataFetch(`/${encodeURIComponent(bucket)}?lifecycle`, {
    method: "DELETE",
    headers: s3headers(),
  });
  if (!res.ok && res.status !== 204)
    throw await s3Error(res, "delete lifecycle");
}
