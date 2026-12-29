//! `cairn-xml` — the S3-compatible XML request/response codec (ARCH 13.4, 21.4).
//!
//! This crate is the single place where Cairn translates its domain types to and from the
//! XML wire shapes S3 clients expect. Generators return owned `String`s (UTF-8, no BOM,
//! each prefixed with the `<?xml ... ?>` declaration); parsers take `&[u8]` request bodies
//! and yield [`cairn_types::Error`], folding every malformed input to [`MalformedXml`]
//! so the protocol layer's error translator stays total.
//!
//! ETags are rendered quoted (the one quoting point S3 requires); all character data is
//! escaped through quick-xml. Timestamps render as ISO-8601 UTC with millisecond precision
//! via a small hand-rolled formatter (no `chrono`).
//!
//! [`MalformedXml`]: cairn_types::Error::MalformedXml

#![forbid(unsafe_code)]

use cairn_types::{
    Bucket, ChecksumAlgorithm, ChecksumValue, ETag, ListPage, MultipartSession,
    ObjectLockConfiguration, ObjectLockMode, ObjectRetention, ObjectSummary, PartRecord,
    RetentionPeriod, StorageClass, Timestamp, VersioningState,
};
use quick_xml::Writer;
use quick_xml::events::{BytesDecl, BytesText, Event};
use std::io::Cursor;

mod parse;
mod timefmt;

pub use parse::{
    CorsRule, ServerSideEncryptionRule, parse_access_control_policy, parse_complete_multipart,
    parse_cors_configuration, parse_delete, parse_restore_request,
    parse_server_side_encryption_configuration,
};
pub use parse::{
    ListedVersion, ListedVersions, parse_list_all_my_buckets, parse_list_object_versions,
    parse_list_objects_v2,
};
pub use parse::{
    MAX_TAGS_BUCKET, MAX_TAGS_OBJECT, parse_ownership_controls,
    parse_public_access_block_configuration, parse_tagging, parse_versioning_configuration,
    validate_tags,
};
pub use parse::{
    parse_legal_hold, parse_lock_mode, parse_object_lock_configuration, parse_retention,
};
pub use timefmt::{format_iso8601, parse_iso8601};

// ===========================================================================================
// Small writer helpers
// ===========================================================================================

/// A `Writer` over an in-memory buffer, primed with the XML declaration.
fn new_doc() -> Writer<Cursor<Vec<u8>>> {
    let mut w = Writer::new(Cursor::new(Vec::new()));
    // `<?xml version="1.0" encoding="UTF-8"?>`. quick-xml writes no trailing newline.
    w.write_event(Event::Decl(BytesDecl::new("1.0", Some("UTF-8"), None)))
        .expect("writing to an in-memory buffer is infallible");
    w
}

/// Finish a document, returning its UTF-8 string. The buffer only ever contains bytes we
/// produced from `&str`s, so it is valid UTF-8 by construction.
fn finish(w: Writer<Cursor<Vec<u8>>>) -> String {
    let bytes = w.into_inner().into_inner();
    String::from_utf8(bytes).expect("generated XML is valid UTF-8 by construction")
}

/// Write a leaf element `<name>escaped-text</name>`.
/// Replace characters the XML 1.0 Char production forbids — C0 controls except tab/LF/CR, and
/// U+FFFE/U+FFFF — with the Unicode replacement character, so a generator can NEVER emit a
/// non-well-formed document regardless of input. Stored object keys are rejected at parse time, but a
/// *rejected* key echoed back in a `DeleteResult <Error><Key>` (decoded from e.g. `&#x1;` in the
/// request) reaches the writer raw (audit 2026-07). Borrows when nothing needs changing (the common
/// case), so normal output pays only a scan.
fn xml_safe(text: &str) -> std::borrow::Cow<'_, str> {
    let illegal = |c: char| {
        ((c as u32) < 0x20 && !matches!(c, '\t' | '\n' | '\r'))
            || matches!(c, '\u{FFFE}' | '\u{FFFF}')
    };
    if text.chars().any(illegal) {
        std::borrow::Cow::Owned(
            text.chars()
                .map(|c| if illegal(c) { '\u{FFFD}' } else { c })
                .collect(),
        )
    } else {
        std::borrow::Cow::Borrowed(text)
    }
}

fn leaf(w: &mut Writer<Cursor<Vec<u8>>>, name: &str, text: &str) {
    w.create_element(name)
        .write_text_content(BytesText::new(&xml_safe(text)))
        .expect("writing to an in-memory buffer is infallible");
}

/// The `encoding-type` a listing request asked for.
///
/// S3 defines exactly one value. A listing that carries it MUST do both halves together: echo
/// `<EncodingType>url</EncodingType>` **and** percent-encode every key-derived field. Clients key
/// off the echo — botocore only URL-decodes a response that echoes the element — so emitting one
/// half without the other corrupts keys in whichever direction is missing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EncodingType {
    /// `encoding-type=url` — percent-encoded key-derived fields.
    Url,
}

impl EncodingType {
    /// Parse an `encoding-type` query value. S3 accepts only `url`, case-insensitively; `None`
    /// means the value is not one S3 defines (the caller's `InvalidArgument`), NOT that the
    /// parameter was absent — an absent parameter never reaches here.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        value.eq_ignore_ascii_case("url").then_some(Self::Url)
    }

    /// The wire spelling echoed back in `<EncodingType>`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Url => "url",
        }
    }
}

/// Percent-encode one key-derived field for an `encoding-type=url` listing.
///
/// The literal set is the RFC 3986 unreserved characters plus `/`: S3 leaves the key separator
/// alone, so an encoded key still reads as a path (`enc/%C3%A9t%C3%A9/`). Everything else — space,
/// `+`, `%`, `&`, and every non-ASCII byte of the UTF-8 form — is percent-encoded with uppercase
/// hex. This is also the escape hatch for characters XML cannot carry: once encoded, `xml_safe`
/// has nothing left to replace.
fn percent_encode(text: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(text.len());
    for &b in text.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~' | b'/') {
            out.push(char::from(b));
        } else {
            out.push('%');
            out.push(char::from(HEX[(b >> 4) as usize]));
            out.push(char::from(HEX[(b & 0x0f) as usize]));
        }
    }
    out
}

/// Write a key-derived leaf, percent-encoded when the request asked for `encoding-type=url`.
/// Use this for exactly the fields S3 documents as encoded — `Key`, `Prefix` (including a
/// `CommonPrefixes` entry), `Delimiter`, `Marker`/`KeyMarker`, `NextMarker`/`NextKeyMarker`,
/// `StartAfter` — and plain [`leaf`] for opaque values (continuation tokens, version ids).
fn leaf_enc(
    w: &mut Writer<Cursor<Vec<u8>>>,
    name: &str,
    text: &str,
    encoding: Option<EncodingType>,
) {
    match encoding {
        Some(EncodingType::Url) => leaf(w, name, &percent_encode(text)),
        None => leaf(w, name, text),
    }
}

/// Echo `<EncodingType>` when — and only when — the listing's fields were encoded.
fn encoding_type_leaf(w: &mut Writer<Cursor<Vec<u8>>>, encoding: Option<EncodingType>) {
    if let Some(e) = encoding {
        leaf(w, "EncodingType", e.as_str());
    }
}

/// Write a quoted-ETag leaf: `<name>"value"</name>` (quotes are part of the text content,
/// escaped along with the rest).
fn etag_leaf(w: &mut Writer<Cursor<Vec<u8>>>, name: &str, etag: &ETag) {
    let quoted = format!("\"{}\"", etag.as_str());
    leaf(w, name, &quoted);
}

/// Render a [`StorageClass`] to its S3 token.
#[must_use]
pub fn storage_class_str(sc: StorageClass) -> &'static str {
    match sc {
        StorageClass::Standard => "STANDARD",
        StorageClass::ColdTier => "GLACIER",
    }
}

/// Write a standard `<Owner><ID/><DisplayName/></Owner>` block.
fn owner(w: &mut Writer<Cursor<Vec<u8>>>, id: &str, display: &str) {
    w.create_element("Owner")
        .write_inner_content(|w| {
            leaf(w, "ID", id);
            leaf(w, "DisplayName", display);
            Ok(())
        })
        .expect("writing to an in-memory buffer is infallible");
}

// ===========================================================================================
// Error document
// ===========================================================================================

/// The S3 `<Error>` document carrying the error code, human message, the resource path, and
/// the request id (which also appears as a response header and trace span, ARCH 13.4).
#[must_use]
pub fn error_document(code: &str, message: &str, resource: &str, request_id: &str) -> String {
    let mut w = new_doc();
    w.create_element("Error")
        .write_inner_content(|w| {
            leaf(w, "Code", code);
            leaf(w, "Message", message);
            leaf(w, "Resource", resource);
            leaf(w, "RequestId", request_id);
            Ok(())
        })
        .expect("infallible");
    finish(w)
}

// ===========================================================================================
// AWS-STS wire surface (ARCH 14) — AssumeRole / GetSessionToken / error
// ===========================================================================================

/// The AWS-STS XML namespace. Every STS response document declares it as the default namespace so
/// the SDK credential providers (which parse by local element name under this namespace) accept it.
const STS_NAMESPACE: &str = "https://sts.amazonaws.com/doc/2011-06-15/";

/// Write the shared `<Credentials>` block (`AccessKeyId`/`SecretAccessKey`/`SessionToken`/
/// `Expiration`). `expiration` renders as ISO-8601 UTC — the form the SDK parses to schedule a
/// refresh.
fn sts_credentials(
    w: &mut Writer<Cursor<Vec<u8>>>,
    access_key_id: &str,
    secret_access_key: &str,
    session_token: &str,
    expiration: Timestamp,
) {
    w.create_element("Credentials")
        .write_inner_content(|w| {
            leaf(w, "AccessKeyId", access_key_id);
            leaf(w, "SecretAccessKey", secret_access_key);
            leaf(w, "SessionToken", session_token);
            leaf(w, "Expiration", &timefmt::format_iso8601(expiration));
            Ok(())
        })
        .expect("writing to an in-memory buffer is infallible");
}

/// The `GetSessionTokenResponse` document (ARCH 14): the minted temporary credential the SDK
/// consumes through the standard credential-provider chain.
#[must_use]
pub fn get_session_token_response(
    access_key_id: &str,
    secret_access_key: &str,
    session_token: &str,
    expiration: Timestamp,
    request_id: &str,
) -> String {
    let mut w = new_doc();
    w.create_element("GetSessionTokenResponse")
        .with_attribute(("xmlns", STS_NAMESPACE))
        .write_inner_content(|w| {
            w.create_element("GetSessionTokenResult")
                .write_inner_content(|w| {
                    sts_credentials(
                        w,
                        access_key_id,
                        secret_access_key,
                        session_token,
                        expiration,
                    );
                    Ok(())
                })?;
            w.create_element("ResponseMetadata")
                .write_inner_content(|w| {
                    leaf(w, "RequestId", request_id);
                    Ok(())
                })?;
            Ok(())
        })
        .expect("infallible");
    finish(w)
}

/// The `AssumeRoleResponse` document (ARCH 14): the minted temporary credential plus the echoed
/// `AssumedRoleUser` (Cairn has no IAM roles, so `assumed_role_id`/`assumed_role_arn` are derived
/// from the request for SDK/Terraform contract fidelity, not resolved against a real role).
#[must_use]
pub fn assume_role_response(
    access_key_id: &str,
    secret_access_key: &str,
    session_token: &str,
    expiration: Timestamp,
    assumed_role_id: &str,
    assumed_role_arn: &str,
    request_id: &str,
) -> String {
    let mut w = new_doc();
    w.create_element("AssumeRoleResponse")
        .with_attribute(("xmlns", STS_NAMESPACE))
        .write_inner_content(|w| {
            w.create_element("AssumeRoleResult")
                .write_inner_content(|w| {
                    sts_credentials(
                        w,
                        access_key_id,
                        secret_access_key,
                        session_token,
                        expiration,
                    );
                    w.create_element("AssumedRoleUser")
                        .write_inner_content(|w| {
                            leaf(w, "AssumedRoleId", assumed_role_id);
                            leaf(w, "Arn", assumed_role_arn);
                            Ok(())
                        })?;
                    Ok(())
                })?;
            w.create_element("ResponseMetadata")
                .write_inner_content(|w| {
                    leaf(w, "RequestId", request_id);
                    Ok(())
                })?;
            Ok(())
        })
        .expect("infallible");
    finish(w)
}

/// The AWS-STS `<ErrorResponse>` document (the query-protocol error shape, distinct from the S3
/// `<Error>`): `<Type>` is always `Sender` (every STS failure Cairn returns is a 4xx client error),
/// with the STS error `Code`, human `Message`, and the request id.
#[must_use]
pub fn sts_error_document(code: &str, message: &str, request_id: &str) -> String {
    let mut w = new_doc();
    w.create_element("ErrorResponse")
        .with_attribute(("xmlns", STS_NAMESPACE))
        .write_inner_content(|w| {
            w.create_element("Error").write_inner_content(|w| {
                leaf(w, "Type", "Sender");
                leaf(w, "Code", code);
                leaf(w, "Message", message);
                Ok(())
            })?;
            leaf(w, "RequestId", request_id);
            Ok(())
        })
        .expect("infallible");
    finish(w)
}

// ===========================================================================================
// Object listing — ListObjectsV2 / V1 / Versions
// ===========================================================================================

/// `ListBucketResult` in the V2 (continuation-token) form.
///
/// `start_after` is the request's `start-after` value, which S3 echoes verbatim; the continuation
/// token is opaque and is never encoded, even under `encoding-type=url`.
// The listing writers mirror the S3 request parameters one-for-one; a params struct would only
// move the same list one level out.
#[allow(clippy::too_many_arguments)]
#[must_use]
pub fn list_objects_v2(
    bucket: &str,
    prefix: Option<&str>,
    delimiter: Option<&str>,
    max_keys: u32,
    page: &ListPage<ObjectSummary>,
    continuation_token: Option<&str>,
    start_after: Option<&str>,
    encoding: Option<EncodingType>,
) -> String {
    let mut w = new_doc();
    w.create_element("ListBucketResult")
        .with_attribute(("xmlns", "http://s3.amazonaws.com/doc/2006-03-01/"))
        .write_inner_content(|w| {
            leaf(w, "Name", bucket);
            leaf_enc(w, "Prefix", prefix.unwrap_or(""), encoding);
            if let Some(d) = delimiter {
                leaf_enc(w, "Delimiter", d, encoding);
            }
            leaf(w, "MaxKeys", &max_keys.to_string());
            encoding_type_leaf(w, encoding);
            // KeyCount is the number of Contents + CommonPrefixes returned.
            let key_count = page.items.len() + page.common_prefixes.len();
            leaf(w, "KeyCount", &key_count.to_string());
            leaf(
                w,
                "IsTruncated",
                if page.truncated { "true" } else { "false" },
            );
            if let Some(ct) = continuation_token {
                leaf(w, "ContinuationToken", ct);
            }
            if let Some(next) = &page.next_cursor {
                leaf(w, "NextContinuationToken", next);
            }
            // S3 echoes StartAfter so a client can see which resume point the page answered.
            if let Some(sa) = start_after {
                leaf_enc(w, "StartAfter", sa, encoding);
            }
            for item in &page.items {
                write_contents(w, item, encoding);
            }
            write_common_prefixes(w, &page.common_prefixes, encoding);
            Ok(())
        })
        .expect("infallible");
    finish(w)
}

/// `ListBucketResult` in the V1 (marker) form.
#[must_use]
pub fn list_objects_v1(
    bucket: &str,
    prefix: Option<&str>,
    delimiter: Option<&str>,
    max_keys: u32,
    page: &ListPage<ObjectSummary>,
    marker: Option<&str>,
    encoding: Option<EncodingType>,
) -> String {
    let mut w = new_doc();
    w.create_element("ListBucketResult")
        .with_attribute(("xmlns", "http://s3.amazonaws.com/doc/2006-03-01/"))
        .write_inner_content(|w| {
            leaf(w, "Name", bucket);
            leaf_enc(w, "Prefix", prefix.unwrap_or(""), encoding);
            leaf_enc(w, "Marker", marker.unwrap_or(""), encoding);
            if let Some(d) = delimiter {
                leaf_enc(w, "Delimiter", d, encoding);
            }
            leaf(w, "MaxKeys", &max_keys.to_string());
            encoding_type_leaf(w, encoding);
            leaf(
                w,
                "IsTruncated",
                if page.truncated { "true" } else { "false" },
            );
            // In the V1 form, NextMarker is only meaningful when a delimiter is present, but
            // S3 emits it whenever the result is truncated; mirror that. It is a plain object
            // key (not an opaque token), so it is encoded along with the other key fields.
            if page.truncated
                && let Some(next) = &page.next_cursor
            {
                leaf_enc(w, "NextMarker", next, encoding);
            }
            for item in &page.items {
                write_contents(w, item, encoding);
            }
            write_common_prefixes(w, &page.common_prefixes, encoding);
            Ok(())
        })
        .expect("infallible");
    finish(w)
}

/// `ListVersionsResult`, distinguishing `Version` from `DeleteMarker` entries.
// See `list_objects_v2` on the argument count.
#[allow(clippy::too_many_arguments)]
#[must_use]
pub fn list_object_versions(
    bucket: &str,
    prefix: Option<&str>,
    delimiter: Option<&str>,
    max_keys: u32,
    page: &ListPage<ObjectSummary>,
    key_marker: Option<&str>,
    version_id_marker: Option<&str>,
    encoding: Option<EncodingType>,
) -> String {
    let mut w = new_doc();
    w.create_element("ListVersionsResult")
        .with_attribute(("xmlns", "http://s3.amazonaws.com/doc/2006-03-01/"))
        .write_inner_content(|w| {
            leaf(w, "Name", bucket);
            leaf_enc(w, "Prefix", prefix.unwrap_or(""), encoding);
            leaf_enc(w, "KeyMarker", key_marker.unwrap_or(""), encoding);
            // The version-id markers are opaque ids, not keys: S3 does not encode them.
            leaf(w, "VersionIdMarker", version_id_marker.unwrap_or(""));
            if let Some(d) = delimiter {
                leaf_enc(w, "Delimiter", d, encoding);
            }
            leaf(w, "MaxKeys", &max_keys.to_string());
            encoding_type_leaf(w, encoding);
            leaf(
                w,
                "IsTruncated",
                if page.truncated { "true" } else { "false" },
            );
            if page.truncated {
                if let Some(next) = &page.next_cursor {
                    leaf_enc(w, "NextKeyMarker", next, encoding);
                }
                if let Some(nvid) = &page.next_version_id_marker {
                    leaf(w, "NextVersionIdMarker", nvid);
                }
            }
            for item in &page.items {
                write_version_entry(w, item, encoding);
            }
            write_common_prefixes(w, &page.common_prefixes, encoding);
            Ok(())
        })
        .expect("infallible");
    finish(w)
}

/// `<Contents>` entry for a plain object listing.
fn write_contents(
    w: &mut Writer<Cursor<Vec<u8>>>,
    item: &ObjectSummary,
    encoding: Option<EncodingType>,
) {
    let owner_id = item.owner_id.to_string();
    w.create_element("Contents")
        .write_inner_content(|w| {
            leaf_enc(w, "Key", item.key.as_str(), encoding);
            leaf(w, "LastModified", &format_iso8601(item.last_modified));
            etag_leaf(w, "ETag", &item.etag);
            leaf(w, "Size", &item.size.to_string());
            leaf(w, "StorageClass", storage_class_str(item.storage_class));
            owner(w, &owner_id, &owner_id);
            Ok(())
        })
        .expect("infallible");
}

/// A `<Version>` or `<DeleteMarker>` entry for a versions listing.
fn write_version_entry(
    w: &mut Writer<Cursor<Vec<u8>>>,
    item: &ObjectSummary,
    encoding: Option<EncodingType>,
) {
    let owner_id = item.owner_id.to_string();
    let tag = if item.is_delete_marker {
        "DeleteMarker"
    } else {
        "Version"
    };
    let is_delete_marker = item.is_delete_marker;
    let etag = item.etag.clone();
    let storage_class = item.storage_class;
    let size = item.size;
    w.create_element(tag)
        .write_inner_content(|w| {
            leaf_enc(w, "Key", item.key.as_str(), encoding);
            leaf(w, "VersionId", item.version_id.as_str());
            leaf(w, "IsLatest", if item.is_latest { "true" } else { "false" });
            leaf(w, "LastModified", &format_iso8601(item.last_modified));
            if !is_delete_marker {
                etag_leaf(w, "ETag", &etag);
                leaf(w, "Size", &size.to_string());
                leaf(w, "StorageClass", storage_class_str(storage_class));
            }
            owner(w, &owner_id, &owner_id);
            Ok(())
        })
        .expect("infallible");
}

/// `<CommonPrefixes><Prefix/></CommonPrefixes>` for each grouped prefix.
fn write_common_prefixes(
    w: &mut Writer<Cursor<Vec<u8>>>,
    prefixes: &[String],
    encoding: Option<EncodingType>,
) {
    for p in prefixes {
        w.create_element("CommonPrefixes")
            .write_inner_content(|w| {
                leaf_enc(w, "Prefix", p, encoding);
                Ok(())
            })
            .expect("infallible");
    }
}

// ===========================================================================================
// ListAllMyBuckets
// ===========================================================================================

/// `ListAllMyBucketsResult` — the service-level bucket enumeration.
#[must_use]
pub fn list_buckets(owner_id: &str, owner_display: &str, buckets: &[Bucket]) -> String {
    let mut w = new_doc();
    w.create_element("ListAllMyBucketsResult")
        .with_attribute(("xmlns", "http://s3.amazonaws.com/doc/2006-03-01/"))
        .write_inner_content(|w| {
            owner(w, owner_id, owner_display);
            w.create_element("Buckets").write_inner_content(|w| {
                for b in buckets {
                    w.create_element("Bucket").write_inner_content(|w| {
                        leaf(w, "Name", b.name.as_str());
                        leaf(w, "CreationDate", &format_iso8601(b.created_at));
                        Ok(())
                    })?;
                }
                Ok(())
            })?;
            Ok(())
        })
        .expect("infallible");
    finish(w)
}

// ===========================================================================================
// Multipart
// ===========================================================================================

/// `InitiateMultipartUploadResult`.
#[must_use]
pub fn initiate_multipart_result(bucket: &str, key: &str, upload_id: &str) -> String {
    let mut w = new_doc();
    w.create_element("InitiateMultipartUploadResult")
        .with_attribute(("xmlns", "http://s3.amazonaws.com/doc/2006-03-01/"))
        .write_inner_content(|w| {
            leaf(w, "Bucket", bucket);
            leaf(w, "Key", key);
            leaf(w, "UploadId", upload_id);
            Ok(())
        })
        .expect("infallible");
    finish(w)
}

/// `CompleteMultipartUploadResult` (the ETag is rendered quoted). When the completed object carries
/// a supplementary object-level `checksum`, its algorithm element (e.g. `<ChecksumCRC32>`) and the
/// derived `<ChecksumType>` (COMPOSITE/FULL_OBJECT, supplied by the caller) are emitted too, so a
/// modern SDK reads the same checksum it will later validate on GET.
#[must_use]
pub fn complete_multipart_result(
    location: &str,
    bucket: &str,
    key: &str,
    etag: &ETag,
    checksum: Option<&ChecksumValue>,
    checksum_type: Option<&str>,
) -> String {
    let mut w = new_doc();
    w.create_element("CompleteMultipartUploadResult")
        .with_attribute(("xmlns", "http://s3.amazonaws.com/doc/2006-03-01/"))
        .write_inner_content(|w| {
            leaf(w, "Location", location);
            leaf(w, "Bucket", bucket);
            leaf(w, "Key", key);
            etag_leaf(w, "ETag", etag);
            if let Some(c) = checksum {
                leaf(w, checksum_element(c.algorithm), &c.value);
                if let Some(t) = checksum_type {
                    leaf(w, "ChecksumType", t);
                }
            }
            Ok(())
        })
        .expect("infallible");
    finish(w)
}

/// `ListPartsResult`.
#[must_use]
pub fn list_parts_result(
    bucket: &str,
    key: &str,
    upload_id: &str,
    page: &ListPage<PartRecord>,
    owner_id: &str,
    part_number_marker: u16,
    max_parts: u32,
) -> String {
    let mut w = new_doc();
    w.create_element("ListPartsResult")
        .with_attribute(("xmlns", "http://s3.amazonaws.com/doc/2006-03-01/"))
        .write_inner_content(|w| {
            leaf(w, "Bucket", bucket);
            leaf(w, "Key", key);
            leaf(w, "UploadId", upload_id);
            owner(w, owner_id, owner_id);
            leaf(w, "StorageClass", "STANDARD");
            leaf(w, "PartNumberMarker", &part_number_marker.to_string());
            if let Some(next) = &page.next_cursor {
                leaf(w, "NextPartNumberMarker", next);
            }
            leaf(w, "MaxParts", &max_parts.to_string());
            leaf(
                w,
                "IsTruncated",
                if page.truncated { "true" } else { "false" },
            );
            for part in &page.items {
                w.create_element("Part").write_inner_content(|w| {
                    leaf(w, "PartNumber", &part.part_number.to_string());
                    // The part ETag is stored as bare hex; render it quoted.
                    leaf(w, "ETag", &format!("\"{}\"", part.etag));
                    leaf(w, "Size", &part.size.to_string());
                    Ok(())
                })?;
            }
            Ok(())
        })
        .expect("infallible");
    finish(w)
}

/// `ListMultipartUploadsResult`.
// See `list_objects_v2` on the argument count.
#[allow(clippy::too_many_arguments)]
#[must_use]
pub fn list_multipart_uploads_result(
    bucket: &str,
    prefix: Option<&str>,
    delimiter: Option<&str>,
    page: &ListPage<MultipartSession>,
    key_marker: Option<&str>,
    upload_id_marker: Option<&str>,
    max_uploads: u32,
    encoding: Option<EncodingType>,
) -> String {
    let mut w = new_doc();
    w.create_element("ListMultipartUploadsResult")
        .with_attribute(("xmlns", "http://s3.amazonaws.com/doc/2006-03-01/"))
        .write_inner_content(|w| {
            leaf(w, "Bucket", bucket);
            leaf_enc(w, "KeyMarker", key_marker.unwrap_or(""), encoding);
            // The upload-id markers are opaque ids, not keys: S3 does not encode them.
            leaf(w, "UploadIdMarker", upload_id_marker.unwrap_or(""));
            if page.truncated {
                if let Some(next) = &page.next_cursor {
                    leaf_enc(w, "NextKeyMarker", next, encoding);
                }
                // The upload-id half of the resume pair: S3 pages on (key, upload id), so a key
                // whose uploads span the boundary continues mid-key only if BOTH markers
                // round-trip. Emitting only the key half made such a key unpageable.
                if let Some(next) = &page.next_version_id_marker {
                    leaf(w, "NextUploadIdMarker", next);
                }
            }
            if let Some(p) = prefix {
                leaf_enc(w, "Prefix", p, encoding);
            }
            if let Some(d) = delimiter {
                leaf_enc(w, "Delimiter", d, encoding);
            }
            leaf(w, "MaxUploads", &max_uploads.to_string());
            encoding_type_leaf(w, encoding);
            leaf(
                w,
                "IsTruncated",
                if page.truncated { "true" } else { "false" },
            );
            for s in &page.items {
                let owner_id = s.owner_id.to_string();
                w.create_element("Upload").write_inner_content(|w| {
                    leaf_enc(w, "Key", s.key.as_str(), encoding);
                    leaf(w, "UploadId", s.upload_id.as_str());
                    owner(w, &owner_id, &owner_id);
                    // S3 also nests an Initiator block mirroring the owner.
                    w.create_element("Initiator").write_inner_content(|w| {
                        leaf(w, "ID", &owner_id);
                        leaf(w, "DisplayName", &owner_id);
                        Ok(())
                    })?;
                    leaf(w, "StorageClass", "STANDARD");
                    leaf(w, "Initiated", &format_iso8601(s.created_at));
                    Ok(())
                })?;
            }
            write_common_prefixes(w, &page.common_prefixes, encoding);
            Ok(())
        })
        .expect("infallible");
    finish(w)
}

// ===========================================================================================
// CopyObject / Delete / Tagging / Versioning
// ===========================================================================================

/// `CopyObjectResult` (the ETag is rendered quoted).
#[must_use]
pub fn copy_object_result(etag: &ETag, last_modified: Timestamp) -> String {
    let mut w = new_doc();
    w.create_element("CopyObjectResult")
        .with_attribute(("xmlns", "http://s3.amazonaws.com/doc/2006-03-01/"))
        .write_inner_content(|w| {
            leaf(w, "LastModified", &format_iso8601(last_modified));
            etag_leaf(w, "ETag", etag);
            Ok(())
        })
        .expect("infallible");
    finish(w)
}

/// The `<Checksum>` algorithm element name for a [`ChecksumAlgorithm`].
fn checksum_element(alg: ChecksumAlgorithm) -> &'static str {
    match alg {
        ChecksumAlgorithm::Crc32 => "ChecksumCRC32",
        ChecksumAlgorithm::Crc32c => "ChecksumCRC32C",
        ChecksumAlgorithm::Crc64Nvme => "ChecksumCRC64NVME",
        ChecksumAlgorithm::Sha1 => "ChecksumSHA1",
        ChecksumAlgorithm::Sha256 => "ChecksumSHA256",
    }
}

/// The attributes a `GetObjectAttributes` request asked for.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ObjectAttributesSelection {
    /// Include `ETag`.
    pub etag: bool,
    /// Include the `Checksum` block.
    pub checksum: bool,
    /// Include the `ObjectParts` block.
    pub object_parts: bool,
    /// Include `StorageClass`.
    pub storage_class: bool,
    /// Include `ObjectSize`.
    pub object_size: bool,
}

impl ObjectAttributesSelection {
    /// Every attribute Cairn can report. Useful for tests and the legacy all-attributes shape.
    #[must_use]
    pub const fn all() -> Self {
        Self {
            etag: true,
            checksum: true,
            object_parts: true,
            storage_class: true,
            object_size: true,
        }
    }
}

/// One page of a completed multipart object's part layout.
#[derive(Debug, Clone, Copy)]
pub struct ObjectPartsPage<'a> {
    /// The `(part_number, size)` entries in this page, ascending.
    pub parts: &'a [(u16, u64)],
    /// Total parts in the object, not just this page.
    pub total: usize,
    /// The requested marker; zero means "from the beginning".
    pub marker: u16,
    /// The requested page size.
    pub max_parts: usize,
    /// The last returned part number when another page exists.
    pub next_marker: Option<u16>,
    /// Whether another page exists after this one.
    pub is_truncated: bool,
}

/// `GetObjectAttributesResponse` (ARCH 21.3, 34.3). Renders the requested subset of attributes:
/// the (unquoted) `ETag`, the `Checksum` block, the paginated `ObjectParts` layout for a completed
/// multipart object, the `StorageClass`, and the `ObjectSize`.
#[must_use]
pub fn get_object_attributes(
    etag: &ETag,
    object_size: u64,
    storage_class: StorageClass,
    checksums: &[ChecksumValue],
    checksum_type: Option<&str>,
    parts: Option<&ObjectPartsPage<'_>>,
    selection: ObjectAttributesSelection,
) -> String {
    let mut w = new_doc();
    w.create_element("GetObjectAttributesResponse")
        .with_attribute(("xmlns", "http://s3.amazonaws.com/doc/2006-03-01/"))
        .write_inner_content(|w| {
            // The ETag here is rendered UNQUOTED, matching the AWS GetObjectAttributes shape
            // (unlike the quoted ETag of listings and the response header).
            if selection.etag {
                leaf(w, "ETag", etag.as_str());
            }
            if selection.checksum && !checksums.is_empty() {
                w.create_element("Checksum").write_inner_content(|w| {
                    for c in checksums {
                        leaf(w, checksum_element(c.algorithm), &c.value);
                    }
                    // The `<ChecksumType>` (COMPOSITE/FULL_OBJECT) matches the object's GET/HEAD
                    // `x-amz-checksum-type`; absent when the caller has no type to report.
                    if let Some(t) = checksum_type {
                        leaf(w, "ChecksumType", t);
                    }
                    Ok(())
                })?;
            }
            if selection.object_parts
                && let Some(page) = parts
            {
                w.create_element("ObjectParts").write_inner_content(|w| {
                    leaf(w, "IsTruncated", &page.is_truncated.to_string());
                    leaf(w, "MaxParts", &page.max_parts.to_string());
                    if let Some(next) = page.next_marker {
                        leaf(w, "NextPartNumberMarker", &next.to_string());
                    }
                    if page.marker > 0 {
                        leaf(w, "PartNumberMarker", &page.marker.to_string());
                    }
                    leaf(w, "PartsCount", &page.parts.len().to_string());
                    leaf(w, "TotalPartsCount", &page.total.to_string());
                    for (number, size) in page.parts {
                        w.create_element("Part").write_inner_content(|w| {
                            leaf(w, "PartNumber", &number.to_string());
                            leaf(w, "Size", &size.to_string());
                            Ok(())
                        })?;
                    }
                    Ok(())
                })?;
            }
            if selection.storage_class {
                leaf(w, "StorageClass", storage_class_str(storage_class));
            }
            if selection.object_size {
                leaf(w, "ObjectSize", &object_size.to_string());
            }
            Ok(())
        })
        .expect("infallible");
    finish(w)
}

/// `CopyPartResult` for `UploadPartCopy` (the ETag is rendered quoted, like `CopyObjectResult`).
#[must_use]
pub fn copy_part_result(etag: &ETag, last_modified: Timestamp) -> String {
    let mut w = new_doc();
    w.create_element("CopyPartResult")
        .with_attribute(("xmlns", "http://s3.amazonaws.com/doc/2006-03-01/"))
        .write_inner_content(|w| {
            leaf(w, "LastModified", &format_iso8601(last_modified));
            etag_leaf(w, "ETag", etag);
            Ok(())
        })
        .expect("infallible");
    finish(w)
}

/// `DeleteResult` for the multi-object delete operation, carrying the deleted entries and
/// any per-key errors.
///
/// Each deleted entry is `(key, version_id, is_delete_marker, delete_marker_version_id)`:
/// `version_id` is the version named in (or affected by) the delete; when the delete inserted a
/// delete marker, `is_delete_marker` is `true` and `delete_marker_version_id` carries the new
/// marker's id, which S3 surfaces as `<DeleteMarker>`/`<DeleteMarkerVersionId>` (ARCH 21.5).
#[must_use]
pub fn delete_result(
    deleted: &[(String, Option<String>, bool, Option<String>)],
    errors: &[(String, String, String)],
) -> String {
    let mut w = new_doc();
    w.create_element("DeleteResult")
        .with_attribute(("xmlns", "http://s3.amazonaws.com/doc/2006-03-01/"))
        .write_inner_content(|w| {
            for (key, version_id, is_delete_marker, delete_marker_version_id) in deleted {
                w.create_element("Deleted").write_inner_content(|w| {
                    leaf(w, "Key", key);
                    if let Some(v) = version_id {
                        leaf(w, "VersionId", v);
                    }
                    if *is_delete_marker {
                        leaf(w, "DeleteMarker", "true");
                    }
                    if let Some(dmv) = delete_marker_version_id {
                        leaf(w, "DeleteMarkerVersionId", dmv);
                    }
                    Ok(())
                })?;
            }
            for (key, code, message) in errors {
                w.create_element("Error").write_inner_content(|w| {
                    leaf(w, "Key", key);
                    leaf(w, "Code", code);
                    leaf(w, "Message", message);
                    Ok(())
                })?;
            }
            Ok(())
        })
        .expect("infallible");
    finish(w)
}

/// `Tagging` document with the supplied tag set.
#[must_use]
pub fn tagging(tags: &[(String, String)]) -> String {
    let mut w = new_doc();
    w.create_element("Tagging")
        .with_attribute(("xmlns", "http://s3.amazonaws.com/doc/2006-03-01/"))
        .write_inner_content(|w| {
            w.create_element("TagSet").write_inner_content(|w| {
                for (k, v) in tags {
                    w.create_element("Tag").write_inner_content(|w| {
                        leaf(w, "Key", k);
                        leaf(w, "Value", v);
                        Ok(())
                    })?;
                }
                Ok(())
            })?;
            Ok(())
        })
        .expect("infallible");
    finish(w)
}

/// `VersioningConfiguration` reflecting a bucket's [`VersioningState`].
///
/// `Unversioned` buckets have never been configured, so S3 returns an empty document with
/// no `<Status>` element.
#[must_use]
pub fn versioning_configuration(state: VersioningState) -> String {
    let mut w = new_doc();
    w.create_element("VersioningConfiguration")
        .with_attribute(("xmlns", "http://s3.amazonaws.com/doc/2006-03-01/"))
        .write_inner_content(|w| {
            match state {
                VersioningState::Unversioned => {}
                VersioningState::Enabled => leaf(w, "Status", "Enabled"),
                VersioningState::Suspended => leaf(w, "Status", "Suspended"),
            }
            Ok(())
        })
        .expect("infallible");
    finish(w)
}

/// Serialize an `AccessControlPolicy` response for `GetBucketAcl` / `GetObjectAcl`.
///
/// Every owner/grantee identifier is escaped through the XML writer (PR-06), so an
/// entity-decoded `<ID>` containing `<`, `&`, or quotes can never inject markup into the response.
#[must_use]
pub fn access_control_policy(acl: &cairn_types::Acl) -> String {
    use cairn_types::{Grantee, Permission};
    let mut w = new_doc();
    w.create_element("AccessControlPolicy")
        .with_attribute(("xmlns", "http://s3.amazonaws.com/doc/2006-03-01/"))
        .write_inner_content(|w| {
            w.create_element("Owner").write_inner_content(|w| {
                leaf(w, "ID", &acl.owner.0);
                Ok(())
            })?;
            w.create_element("AccessControlList")
                .write_inner_content(|w| {
                    for grant in &acl.grants {
                        let permission = match grant.permission {
                            Permission::FullControl => "FULL_CONTROL",
                            Permission::Read => "READ",
                            Permission::Write => "WRITE",
                            Permission::ReadAcp => "READ_ACP",
                            Permission::WriteAcp => "WRITE_ACP",
                        };
                        w.create_element("Grant").write_inner_content(|w| {
                            let gtype = match &grant.grantee {
                                Grantee::User(_) => "CanonicalUser",
                                Grantee::AllUsers
                                | Grantee::AuthenticatedUsers
                                | Grantee::LogDelivery => "Group",
                            };
                            w.create_element("Grantee")
                                .with_attributes([
                                    (
                                        "xmlns:xsi",
                                        "http://www.w3.org/2001/XMLSchema-instance",
                                    ),
                                    ("xsi:type", gtype),
                                ])
                                .write_inner_content(|w| {
                                    match &grant.grantee {
                                        Grantee::User(user) => leaf(w, "ID", &user.0),
                                        Grantee::AllUsers => leaf(
                                            w,
                                            "URI",
                                            "http://acs.amazonaws.com/groups/global/AllUsers",
                                        ),
                                        Grantee::AuthenticatedUsers => leaf(
                                            w,
                                            "URI",
                                            "http://acs.amazonaws.com/groups/global/AuthenticatedUsers",
                                        ),
                                        Grantee::LogDelivery => leaf(
                                            w,
                                            "URI",
                                            "http://acs.amazonaws.com/groups/s3/LogDelivery",
                                        ),
                                    }
                                    Ok(())
                                })?;
                            leaf(w, "Permission", permission);
                            Ok(())
                        })?;
                    }
                    Ok(())
                })?;
            Ok(())
        })
        .expect("infallible");
    finish(w)
}

/// Serialize a `LocationConstraint` (GetBucketLocation) with escaped region text.
#[must_use]
pub fn bucket_location(region: &str) -> String {
    let mut w = new_doc();
    w.create_element("LocationConstraint")
        .with_attribute(("xmlns", "http://s3.amazonaws.com/doc/2006-03-01/"))
        .write_text_content(BytesText::new(&xml_safe(region)))
        .expect("infallible");
    finish(w)
}

/// Serialize a `ServerSideEncryptionConfiguration` (GetBucketEncryption response) from the default
/// algorithm (`AES256` or `aws:kms`), an optional KMS key id, and the `BucketKeyEnabled` flag.
#[must_use]
pub fn server_side_encryption_configuration(
    sse_algorithm: &str,
    kms_master_key_id: Option<&str>,
    bucket_key_enabled: bool,
) -> String {
    let mut w = new_doc();
    w.create_element("ServerSideEncryptionConfiguration")
        .with_attribute(("xmlns", "http://s3.amazonaws.com/doc/2006-03-01/"))
        .write_inner_content(|w| {
            w.create_element("Rule").write_inner_content(|w| {
                w.create_element("ApplyServerSideEncryptionByDefault")
                    .write_inner_content(|w| {
                        leaf(w, "SSEAlgorithm", sse_algorithm);
                        if let Some(id) = kms_master_key_id {
                            leaf(w, "KMSMasterKeyID", id);
                        }
                        Ok(())
                    })?;
                leaf(
                    w,
                    "BucketKeyEnabled",
                    if bucket_key_enabled { "true" } else { "false" },
                );
                Ok(())
            })?;
            Ok(())
        })
        .expect("infallible");
    finish(w)
}

/// The S3 wire spelling of an Object Lock mode (`GOVERNANCE` / `COMPLIANCE`).
#[must_use]
pub fn lock_mode_str(m: ObjectLockMode) -> &'static str {
    match m {
        ObjectLockMode::Governance => "GOVERNANCE",
        ObjectLockMode::Compliance => "COMPLIANCE",
    }
}

/// Serialize a `Retention` document. `None` renders an empty `<Retention/>` (no retention set).
#[must_use]
pub fn retention_to_xml(retention: Option<&ObjectRetention>) -> String {
    let mut w = new_doc();
    w.create_element("Retention")
        .with_attribute(("xmlns", "http://s3.amazonaws.com/doc/2006-03-01/"))
        .write_inner_content(|w| {
            if let Some(r) = retention {
                leaf(w, "Mode", lock_mode_str(r.mode));
                leaf(
                    w,
                    "RetainUntilDate",
                    &timefmt::format_iso8601(r.retain_until),
                );
            }
            Ok(())
        })
        .expect("infallible");
    finish(w)
}

/// Serialize a `LegalHold` document.
#[must_use]
pub fn legal_hold_to_xml(on: bool) -> String {
    let mut w = new_doc();
    w.create_element("LegalHold")
        .with_attribute(("xmlns", "http://s3.amazonaws.com/doc/2006-03-01/"))
        .write_inner_content(|w| {
            leaf(w, "Status", if on { "ON" } else { "OFF" });
            Ok(())
        })
        .expect("infallible");
    finish(w)
}

/// Serialize a bucket `ObjectLockConfiguration` document.
#[must_use]
pub fn object_lock_configuration_to_xml(cfg: &ObjectLockConfiguration) -> String {
    let mut w = new_doc();
    w.create_element("ObjectLockConfiguration")
        .with_attribute(("xmlns", "http://s3.amazonaws.com/doc/2006-03-01/"))
        .write_inner_content(|w| {
            if cfg.enabled {
                leaf(w, "ObjectLockEnabled", "Enabled");
            }
            if let Some(dr) = &cfg.default_retention {
                w.create_element("Rule").write_inner_content(|w| {
                    w.create_element("DefaultRetention")
                        .write_inner_content(|w| {
                            leaf(w, "Mode", lock_mode_str(dr.mode));
                            match dr.period {
                                RetentionPeriod::Days(d) => leaf(w, "Days", &d.to_string()),
                                RetentionPeriod::Years(y) => leaf(w, "Years", &y.to_string()),
                            }
                            Ok(())
                        })?;
                    Ok(())
                })?;
            }
            Ok(())
        })
        .expect("infallible");
    finish(w)
}

#[cfg(test)]
mod tests;
