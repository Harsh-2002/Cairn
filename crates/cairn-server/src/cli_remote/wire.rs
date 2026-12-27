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

use super::{ClientConfig, HttpClient, file_body, full_body, request_builder};

#[derive(Debug, Subcommand)]
pub(crate) enum RequestCommand {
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
        /// Show the HTTP status and response headers on stderr.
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
        .map_err(|error| format!("could not reach Cairn: {error}"))?;
    let status = response.status();
    if show_headers {
        eprintln!("{:?} {status}", response.version());
        for (name, value) in response.headers() {
            eprintln!("{name}: {value:?}");
        }
    }
    if !status.is_success() {
        let request_id = header_text(response.headers(), "x-amz-request-id")
            .filter(|id| id.len() <= 64 && id.bytes().all(|byte| byte.is_ascii_hexdigit()));
        let context = request_id.map_or_else(String::new, |id| format!(" (request ID {id})"));
        return Err(format!("Cairn returned HTTP {status}{context}"));
    }
    write_body(response.into_body(), output.as_deref()).await?;
    Ok(())
}

pub(super) fn open_upload(path: &Path) -> Result<(File, u64), String> {
    let opened = File::open(path).map_err(|e| format!("failed to read {}: {e}", path.display()))?;
    let meta = opened
        .metadata()
        .map_err(|e| format!("failed to stat {}: {e}", path.display()))?;
    if !meta.is_file() {
        return Err(format!(
            "upload source must be a regular file: {}",
            path.display()
        ));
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
            return Err(format!("header {name} is controlled by the client"));
        }
        let value =
            HeaderValue::from_str(value.trim()).map_err(|_| format!("invalid value for {name}"))?;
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
    let file = options.open(&tmp).map_err(|e| {
        format!(
            "could not open a temporary file for {}: {e}",
            destination.display()
        )
    })?;
    let result = write_stream(body, file).await.and_then(|written| {
        std::fs::rename(&tmp, destination)
            .map_err(|e| format!("could not publish {}: {e}", destination.display()))?;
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
        let frame = frame.map_err(|e| format!("could not read response body: {e}"))?;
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
