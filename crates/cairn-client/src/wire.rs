//! HTTP request commands and shared object-response handling for the standalone CLI.

use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::net::IpAddr;
use std::path::{Path, PathBuf};

use bytes::Bytes;
use clap::Subcommand;
use http::uri::PathAndQuery;
use http::{HeaderMap, HeaderName, HeaderValue, Method, Uri, header};
use http_body_util::BodyExt;
use hyper::body::Incoming;
use rmcp::schemars::{self, JsonSchema};
use serde::Serialize;

use super::{
    ClientConfig, HttpClient, collect_api_response, collect_diagnostic_body, file_body,
    format_api_error, full_body, request_builder, response_failure, transport_failure,
    with_request_id,
};

#[derive(Debug, Subcommand)]
pub enum RequestCommand {
    /// Send an HTTP request and stream the response body.
    Request {
        /// HTTP method: GET, HEAD, PUT, POST, PATCH, DELETE or OPTIONS.
        method: Method,
        /// Percent-encoded path with optional query. Quote paths containing `?` or `&`.
        path: String,
        /// Add a request header as NAME:VALUE. May be repeated.
        #[arg(short = 'H', long)]
        header: Vec<String>,
        /// Stream a regular file as the request body.
        #[arg(long)]
        file: Option<PathBuf>,
        /// Write the response to this file instead of stdout.
        #[arg(short = 'o', long)]
        output: Option<PathBuf>,
        /// Show the HTTP status and selected response headers on stderr.
        #[arg(short = 'i', long)]
        show_headers: bool,
    },
}

#[derive(Clone, Copy)]
pub(super) enum Surface {
    S3,
    Api,
}

pub(super) async fn run(
    client: &HttpClient,
    config: &ClientConfig,
    surface: Surface,
    command: RequestCommand,
) -> Result<(), String> {
    let RequestCommand::Request {
        method,
        path,
        header,
        file,
        output,
        show_headers,
    } = command;
    if !matches!(
        method,
        Method::GET
            | Method::HEAD
            | Method::PUT
            | Method::POST
            | Method::PATCH
            | Method::DELETE
            | Method::OPTIONS
    ) {
        return Err("unsupported HTTP method".into());
    }
    endpoint_origin(&config.endpoint)?;
    let url = request_url(config, surface, &path)?;
    let mut headers = request_headers(&header)?;
    let (body, length) = match file {
        Some(path) => {
            let (file, len) = open_upload(&path)?;
            if matches!(surface, Surface::Api) {
                headers
                    .entry(header::CONTENT_TYPE)
                    .or_insert(HeaderValue::from_static("application/json"));
            }
            (file_body(file), len)
        }
        None => (full_body(Bytes::new()), 0),
    };
    let mut request = request_builder(config, method, &url)
        .header(header::CONTENT_LENGTH, length)
        .body(body)
        .map_err(|_| "could not build the request")?;
    request.headers_mut().extend(headers);
    let response = client
        .request(request)
        .await
        .map_err(|error| transport_failure(&error).to_owned())?;
    let status = response.status();
    if show_headers {
        eprintln!("{:?} {status}", response.version());
        for name in [
            "content-type",
            "content-length",
            "etag",
            "x-amz-delete-marker",
            "x-amz-request-id",
        ] {
            if let Some(value) = diagnostic_header(response.headers(), name) {
                eprintln!("{name}: {value:?}");
            }
        }
    }
    if !status.is_success() {
        return Err(match surface {
            Surface::S3 => format_s3_error("S3 request", response).await,
            Surface::Api => format_api_error(&collect_api_response(response).await?),
        });
    }
    let request_id = response_request_id(response.headers()).map(str::to_owned);
    write_body(response.into_body(), output.as_deref())
        .await
        .map_err(|error| with_request_id(error, request_id.as_deref()))?;
    Ok(())
}

pub(super) fn open_upload(path: &Path) -> Result<(File, u64), String> {
    let opened = File::open(path).map_err(|e| format!("Could not open the upload file: {e}"))?;
    let meta = opened
        .metadata()
        .map_err(|e| format!("Could not read upload file metadata: {e}"))?;
    if !meta.is_file() {
        return Err("The upload source must be a regular file".to_owned());
    }
    Ok((opened, meta.len()))
}

#[derive(Clone, Copy)]
pub(super) enum RequestPlane {
    Endpoint,
    Link,
}

pub(super) fn endpoint_origin(value: &str) -> Result<(), String> {
    secure_uri(value, RequestPlane::Endpoint)
}

pub(super) fn secure_uri(value: &str, plane: RequestPlane) -> Result<(), String> {
    let invalid = || "expected an absolute HTTPS URL or a literal loopback HTTP URL".to_owned();
    if value.contains('#') {
        return Err(invalid());
    }
    let uri: Uri = value.parse().map_err(|_| invalid())?;
    let authority = uri.authority().ok_or_else(invalid)?;
    if authority.as_str().contains('@') || authority.host().is_empty() {
        return Err(invalid());
    }
    let loopback = authority
        .host()
        .trim_matches(['[', ']'])
        .parse::<IpAddr>()
        .is_ok_and(|ip| ip.is_loopback());
    match uri.scheme_str() {
        Some("https") => {}
        Some("http") if loopback => {}
        _ => return Err(invalid()),
    }
    if matches!(plane, RequestPlane::Endpoint)
        && (!matches!(uri.path(), "" | "/") || uri.query().is_some())
    {
        return Err("CAIRN_API_ENDPOINT must be an origin without a path or query".into());
    }
    Ok(())
}

fn request_url(config: &ClientConfig, surface: Surface, input: &str) -> Result<String, String> {
    let target = input
        .parse::<PathAndQuery>()
        .map_err(|_| "invalid percent-encoded path or query")?;
    if !input.starts_with('/') || input.contains('#') {
        return Err("supply a path starting with /, without a URL authority or fragment".into());
    }
    match surface {
        Surface::S3 => {
            if target.path() == "/api/v1" || target.path().starts_with("/api/v1/") {
                return Err("use cairn api request for management routes".into());
            }
            Ok(format!("{}{target}", config.endpoint))
        }
        Surface::Api => Ok(config.api_url(target.as_str())),
    }
}

fn request_headers(values: &[String]) -> Result<HeaderMap, String> {
    let mut headers = HeaderMap::new();
    for value in values {
        let (name, value) = value.split_once(':').ok_or("expected header NAME:VALUE")?;
        let name =
            HeaderName::from_bytes(name.trim().as_bytes()).map_err(|_| "invalid header name")?;
        if matches!(
            name.as_str(),
            "authorization"
                | "cookie"
                | "host"
                | "content-length"
                | "transfer-encoding"
                | "connection"
                | "upgrade"
                | "trailer"
                | "te"
                | "forwarded"
                | "proxy-authorization"
        ) || name.as_str().starts_with("x-forwarded-")
        {
            return Err("That request header is controlled by the client".to_owned());
        }
        let value =
            HeaderValue::from_str(value.trim()).map_err(|_| "Invalid request header value")?;
        headers.append(name, value);
    }
    Ok(headers)
}

pub(super) async fn write_body(body: Incoming, output: Option<&Path>) -> Result<u64, String> {
    let Some(destination) = output else {
        return write_stream(body, io::stdout().lock()).await;
    };
    let tmp = destination.with_file_name(format!(".cairn-download-{}.tmp", uuid::Uuid::new_v4()));
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options
        .open(&tmp)
        .map_err(|e| format!("Could not open a temporary download file: {e}"))?;
    let result = write_stream(body, file).await.and_then(|written| {
        std::fs::rename(&tmp, destination)
            .map_err(|e| format!("Could not replace the download destination: {e}"))?;
        Ok(written)
    });
    if result.is_err() {
        let _ = std::fs::remove_file(tmp);
    }
    result
}

async fn write_stream(mut body: Incoming, mut sink: impl Write) -> Result<u64, String> {
    let mut written = 0;
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|_| "Could not read the Cairn response body")?;
        if let Ok(data) = frame.into_data() {
            sink.write_all(&data)
                .map_err(|e| format!("write failed: {e}"))?;
            written += data.len() as u64;
        }
    }
    sink.flush().map_err(|e| format!("flush failed: {e}"))?;
    Ok(written)
}

pub(super) fn header_text<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name)?.to_str().ok()
}

/// Both Cairn HTTP paths generate 32 hexadecimal digits. A proxy can supply anything else.
pub(super) fn response_request_id(headers: &HeaderMap) -> Option<&str> {
    validated_request_id(header_text(headers, "x-amz-request-id")?)
}

pub(super) fn validated_request_id(id: &str) -> Option<&str> {
    is_32_digit_hex(id).then_some(id)
}

fn is_32_digit_hex(value: &str) -> bool {
    value.len() == 32 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// This output includes the ETag needed to complete a multipart upload. A remote peer may
/// return arbitrary custom headers or reflect inputs even in a standard header value.
fn diagnostic_header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    let value = header_text(headers, name)?;
    let safe = match name {
        "content-type" => matches!(
            value,
            "application/json" | "application/xml" | "application/octet-stream"
        ),
        "content-length" => {
            value.len() <= 20
                && value.bytes().all(|byte| byte.is_ascii_digit())
                && value.parse::<u64>().is_ok()
        }
        "etag" => {
            let tag = value.strip_prefix('"')?.strip_suffix('"')?;
            match tag.split_once('-') {
                Some((digest, parts)) => {
                    is_32_digit_hex(digest)
                        && parts.len() <= 5
                        && parts.bytes().all(|byte| byte.is_ascii_digit())
                        && parts
                            .parse::<u16>()
                            .is_ok_and(|count| (1..=10_000).contains(&count))
                }
                None => is_32_digit_hex(tag),
            }
        }
        "x-amz-delete-marker" => matches!(value, "true" | "false"),
        "x-amz-request-id" => validated_request_id(value).is_some(),
        _ => false,
    };
    safe.then_some(value)
}

pub(super) async fn format_s3_error(operation: &str, response: http::Response<Incoming>) -> String {
    let status = response.status().as_u16();
    let request_id = response_request_id(response.headers()).map(str::to_owned);
    let body = collect_diagnostic_body(response.into_body()).await;
    response_failure(
        operation,
        status,
        s3_diagnostic(status, &body),
        request_id.as_deref(),
    )
}

fn s3_diagnostic(status: u16, body: &[u8]) -> Option<&'static str> {
    // Only recognize the leading Code element in Cairn's error document. Never read Message
    // or Resource, and fall back to HTTP status for other response shapes.
    let body = std::str::from_utf8(body).ok()?;
    let code = body
        .strip_prefix(r#"<?xml version="1.0" encoding="UTF-8"?>"#)
        .unwrap_or(body)
        .strip_prefix("<Error><Code>")?
        .split_once("</Code>")?
        .0;
    Some(match (status, code) {
        (400, "BadDigest") => "BadDigest: check the checksum against the upload body",
        (400, "EntityTooLarge") => "EntityTooLarge: check the object size limit",
        (400, "InvalidPart") => "InvalidPart: check the part number and ETag",
        (400, "InvalidPartOrder") => "InvalidPartOrder: order the parts by part number",
        (400, "EntityTooSmall") => "EntityTooSmall: check the minimum multipart part size",
        (400, "MalformedXML") => "MalformedXML: check the request document",
        (403, "AccessDenied") => "AccessDenied: check the permissions for the operation",
        (403, "InvalidObjectState") => {
            "InvalidObjectState: check whether the object needs to be restored"
        }
        (404, "NoSuchBucket") => "NoSuchBucket",
        (404, "NoSuchKey") => "NoSuchKey",
        (404, "NoSuchVersion") => "NoSuchVersion",
        (404, "NoSuchUpload") => "NoSuchUpload: the multipart upload no longer exists",
        (409, "BucketNotEmpty") => "BucketNotEmpty",
        (409, "RestoreAlreadyInProgress") => "RestoreAlreadyInProgress",
        (412, "PreconditionFailed") => "PreconditionFailed: check the requested object conditions",
        (416, "InvalidRange") => "InvalidRange: check the requested range against the object size",
        (501, "NotImplemented") => "NotImplemented: the server does not support this operation",
        (507, "InsufficientStorage") => {
            "InsufficientStorage: check the quota and available disk space"
        }
        _ => return None,
    })
}

#[derive(Serialize, JsonSchema)]
pub(super) struct ObjectStat {
    pub(super) size: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) etag: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) content_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) version_id: Option<String>,
}

impl ObjectStat {
    pub(super) fn from_headers(headers: &HeaderMap) -> Result<Self, String> {
        let size = header_text(headers, "content-length")
            .and_then(|value| value.parse().ok())
            .ok_or("Cairn did not return the object size")?;
        Ok(Self {
            size,
            etag: header_text(headers, "etag").map(str::to_owned),
            content_type: header_text(headers, "content-type").map(str::to_owned),
            version_id: header_text(headers, "x-amz-version-id").map(str::to_owned),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generic_requests_preserve_encoded_keys_and_query_without_retargeting() {
        let config = ClientConfig {
            endpoint: "https://cairn.example.test".into(),
            token: None,
            json: false,
        };
        let url = request_url(
            &config,
            Surface::S3,
            "/bucket/%2Fkey?tagging&versionId=v%2F2",
        )
        .unwrap();
        assert_eq!(
            url,
            "https://cairn.example.test/bucket/%2Fkey?tagging&versionId=v%2F2"
        );
        assert!(request_url(&config, Surface::S3, "https://other.example.test/path").is_err());
        assert!(request_url(&config, Surface::S3, "/bucket/key#frag").is_err());
        assert!(request_url(&config, Surface::S3, "/api/v1/users").is_err());
        let url = request_url(&config, Surface::Api, "/users?limit=20").unwrap();
        assert_eq!(url, "https://cairn.example.test/api/v1/users?limit=20");
    }

    #[test]
    fn diagnostic_request_ids_must_have_the_cairn_format() {
        let mut headers = HeaderMap::new();
        assert_eq!(response_request_id(&headers), None);
        for id in [
            "private-token",
            "deadbeef",
            "0123456789abcdef0123456789abcdefcafebabe",
        ] {
            headers.insert("x-amz-request-id", HeaderValue::from_static(id));
            assert_eq!(response_request_id(&headers), None);
        }
        let id = "0123456789abcdef0123456789abcdef";
        headers.insert("x-amz-request-id", HeaderValue::from_static(id));
        assert_eq!(response_request_id(&headers), Some(id));
    }

    #[test]
    fn header_diagnostics_preserve_multipart_etag_without_reflected_values() {
        let mut headers = HeaderMap::new();
        let etag = "\"0123456789abcdef0123456789abcdef\"";
        headers.insert("etag", HeaderValue::from_static(etag));
        assert_eq!(diagnostic_header(&headers, "etag"), Some(etag));
        assert_eq!(
            format!("{:?}", diagnostic_header(&headers, "etag").unwrap()),
            format!("{:?}", headers["etag"]),
        );
        for (name, value) in [
            ("location", "https://private.test/?token=secret"),
            ("set-cookie", "session=secret"),
            ("x-amz-meta-private", "reflected-token"),
            ("etag", "\"0123456789abcdef0123456789abcdef-reflected\""),
            ("content-type", "application/json; private=reflected"),
            ("x-amz-request-id", "https://private.test/?token=secret"),
        ] {
            headers.insert(name, HeaderValue::from_static(value));
            assert_eq!(diagnostic_header(&headers, name), None, "header {name}");
        }
    }

    #[test]
    fn s3_error_diagnostics_ignore_messages_resources_and_code_suffixes() {
        let body = cairn_xml::error_document(
            "NoSuchVersion",
            "https://private.test/?token=secret",
            "/bucket/private-key",
            "private-id",
        );
        assert_eq!(s3_diagnostic(404, body.as_bytes()), Some("NoSuchVersion"));
        assert_eq!(s3_diagnostic(403, body.as_bytes()), None);
        assert_eq!(
            s3_diagnostic(
                404,
                b"<Error><Code>NoSuchVersion: private-key</Code></Error>",
            ),
            None,
        );
        assert_eq!(
            s3_diagnostic(
                404,
                b"<html><Error><Code>NoSuchVersion</Code></Error></html>"
            ),
            None,
        );
    }

    #[test]
    fn generic_headers_cannot_override_credentials_or_http_framing() {
        for forbidden in [
            "Host",
            "Authorization",
            "Cookie",
            "Content-Length",
            "Transfer-Encoding",
        ] {
            assert!(request_headers(&[format!("{forbidden}: value")]).is_err());
        }
        let headers =
            request_headers(&["Range: bytes=0-4".into(), "X-Amz-Meta-Test: a:b".into()]).unwrap();
        assert_eq!(headers["range"], "bytes=0-4");
        assert_eq!(headers["x-amz-meta-test"], "a:b");
    }
}
