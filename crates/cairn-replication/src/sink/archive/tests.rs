use std::io::{BufRead, BufReader, Read, Write};
use std::sync::Arc;
use std::time::Duration;

use rustls::{ServerConfig, ServerConnection, StreamOwned};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

use super::*;
use crate::sink::{ReplicationSinkRuntime, S3SinkConfig};

const KEY: &str = "cairn-archive/v1/0123456789abcdef0123456789abcdef";
const OPAQUE_VERSION: &str = "AbC+/=?&%#,";
// Self-signed loopback fixture; its private key is public test data.
const CERT: &str = include_str!("fixture.crt");
const KEY_PEM: &[u8] = include_bytes!("fixture.key");
const FIXTURE_TIMEOUT: Duration = Duration::from_secs(5);

fn config(endpoint: String) -> S3SinkConfig {
    S3SinkConfig {
        endpoint,
        dest_bucket: "archive-bucket".to_owned(),
        dest_buckets: Default::default(),
        region: "us-east-1".to_owned(),
        access_key_id: "fixture-access-key".to_owned(),
        secret_access_key: "fixture-secret-key".into(),
        ca_cert_path: None,
        ca_cert_pem: Some(CERT.to_owned()),
        insecure_skip_verify: false,
        allow_internal_endpoints: true,
        allow_plaintext_sse_over_http: false,
        reject_ttl_objects: false,
    }
}

fn runtime(timeout: Duration) -> ReplicationSinkRuntime {
    ReplicationSinkRuntime::new(MAX_ARCHIVE_BYTES, timeout).unwrap()
}

async fn fixture(timeout: Duration) -> (TcpListener, HttpS3Sink) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sink = HttpS3Sink::new(
        config(format!("https://{}", listener.local_addr().unwrap())),
        runtime(timeout),
    )
    .unwrap();
    (listener, sink)
}

#[derive(Debug)]
struct Captured {
    line: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Captured {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(header, _)| header.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }
}

async fn respond(
    listener: &TcpListener,
    response: String,
    release: Option<oneshot::Receiver<()>>,
) -> Captured {
    let (socket, _) = tokio::time::timeout(FIXTURE_TIMEOUT, listener.accept())
        .await
        .expect("archive client did not connect")
        .unwrap();
    let socket = socket.into_std().unwrap();
    tokio::task::spawn_blocking(move || {
        socket.set_nonblocking(false).unwrap();
        socket.set_read_timeout(Some(FIXTURE_TIMEOUT)).unwrap();
        socket.set_write_timeout(Some(FIXTURE_TIMEOUT)).unwrap();
        let certs = rustls_pemfile::certs(&mut CERT.as_bytes())
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let key = rustls_pemfile::private_key(&mut &KEY_PEM[..])
            .unwrap()
            .unwrap();
        let server = ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .unwrap();
        let tls = ServerConnection::new(Arc::new(server)).unwrap();
        let mut stream = BufReader::new(StreamOwned::new(tls, socket));
        let mut line = String::new();
        assert_ne!(stream.read_line(&mut line).unwrap(), 0);
        let mut request = Captured {
            line,
            headers: Vec::new(),
            body: Vec::new(),
        };
        loop {
            let mut header = String::new();
            assert_ne!(stream.read_line(&mut header).unwrap(), 0);
            if header == "\r\n" {
                break;
            }
            let (name, value) = header.split_once(':').unwrap();
            request
                .headers
                .push((name.to_owned(), value.trim().to_owned()));
        }
        let length = request.header("content-length").unwrap().parse().unwrap();
        request.body.resize(length, 0);
        stream.read_exact(&mut request.body).unwrap();
        stream.get_mut().write_all(response.as_bytes()).unwrap();
        stream.get_mut().flush().unwrap();
        if let Some(release) = release {
            let _ = release.blocking_recv();
        }
        stream.get_mut().conn.send_close_notify();
        let _ = stream.get_mut().flush();
        request
    })
    .await
    .unwrap()
}

fn response(status: &str, headers: &str, body: &str) -> String {
    format!("HTTP/1.1 {status}\r\nConnection: close\r\n{headers}\r\n{body}")
}

#[tokio::test]
async fn signed_archive_wire_shapes_preserve_the_opaque_version() {
    let (listener, sink) = fixture(FIXTURE_TIMEOUT).await;
    let put_response = response(
        "200 OK",
        &format!("{VERSION_HEADER}: {OPAQUE_VERSION}\r\nContent-Length: 0\r\n"),
        "",
    );
    let (version, put) = tokio::join!(
        sink.archive_put(KEY, Bytes::from_static(b"blob")),
        respond(&listener, put_response, None),
    );
    let version = version.unwrap();
    assert_eq!(version, OPAQUE_VERSION);
    assert_eq!(put.line, format!("PUT /archive-bucket/{KEY} HTTP/1.1\r\n"));
    assert_eq!(put.header("if-none-match"), Some("*"));
    assert_eq!(put.body, b"blob");
    let auth = put.header("authorization").unwrap();
    assert!(auth.contains("SignedHeaders=host;if-none-match;x-amz-content-sha256;x-amz-date,"));
    assert!(put.headers.iter().all(|(name, _)| {
        !name.starts_with("x-amz-meta-cairn-replica") && name != "x-amz-storage-class"
    }));

    let head_response = response(
        "200 OK",
        &format!("{VERSION_HEADER}: {OPAQUE_VERSION}\r\nContent-Length: 4\r\n"),
        "",
    );
    let (current, head) = tokio::join!(
        sink.archive_head(KEY),
        respond(&listener, head_response, None),
    );
    assert_eq!(current.unwrap().as_deref(), Some(OPAQUE_VERSION));
    assert_eq!(
        head.line,
        format!("HEAD /archive-bucket/{KEY} HTTP/1.1\r\n")
    );
    assert!(head.header("authorization").is_some());
    assert!(head.body.is_empty());

    let get_response = response(
        "200 OK",
        &format!("{VERSION_HEADER}: {OPAQUE_VERSION}\r\nContent-Length: 4\r\n"),
        "blob",
    );
    let (body, get) = tokio::join!(
        sink.archive_get(KEY, &version, 4),
        respond(&listener, get_response, None),
    );
    assert_eq!(body.unwrap(), Bytes::from_static(b"blob"));
    assert_eq!(
        get.line,
        format!("GET /archive-bucket/{KEY}?versionId=AbC%2B%2F%3D%3F%26%25%23%2C HTTP/1.1\r\n"),
    );
    assert!(get.header("authorization").is_some());
    assert!(get.body.is_empty());
}

#[tokio::test]
async fn only_verified_https_fixed_buckets_and_generated_keys_are_admitted() {
    let (listener, sink) = fixture(FIXTURE_TIMEOUT).await;
    let address = listener.local_addr().unwrap();
    let http = HttpS3Sink::new(
        config(format!("http://{address}")),
        runtime(FIXTURE_TIMEOUT),
    )
    .unwrap();
    assert!(matches!(
        http.archive_head(KEY).await,
        Err(ReplicationError::Terminal(_))
    ));
    let mut skipped = config(format!("https://{address}"));
    skipped.ca_cert_pem = None;
    skipped.insecure_skip_verify = true;
    let skipped = HttpS3Sink::new(skipped, runtime(FIXTURE_TIMEOUT)).unwrap();
    assert!(matches!(
        skipped.archive_put(KEY, Bytes::new()).await,
        Err(ReplicationError::Terminal(_))
    ));
    let mut routed = config(format!("https://{address}"));
    routed
        .dest_buckets
        .insert("other".to_owned(), "elsewhere".to_owned());
    let routed = HttpS3Sink::new(routed, runtime(FIXTURE_TIMEOUT)).unwrap();
    assert!(matches!(
        routed.archive_head(KEY).await,
        Err(ReplicationError::Terminal(_))
    ));
    for key in [
        "other",
        "cairn-archive/v1/0123456789abcdef0123456789abcdeF",
        "cairn-archive/v1/0123456789abcdef0123456789abcdef?versionId=x",
    ] {
        assert!(matches!(
            sink.archive_get(key, "v", 4).await,
            Err(ReplicationError::Terminal(_))
        ));
    }
    for version in ["", "null", "leading space", "line\nbreak", "non-ascii-é"] {
        assert!(matches!(
            sink.archive_get(KEY, version, 4).await,
            Err(ReplicationError::Terminal(_))
        ));
    }
    assert!(matches!(
        sink.archive_get(KEY, "v", MAX_ARCHIVE_BYTES + 1).await,
        Err(ReplicationError::Terminal(_))
    ));
    assert!(matches!(
        sink.archive_put(KEY, Bytes::from(vec![0; MAX_ARCHIVE_BYTES as usize + 1]))
            .await,
        Err(ReplicationError::Terminal(_))
    ));
}

#[tokio::test]
async fn status_and_error_responses_fail_closed_without_peer_diagnostics() {
    let (listener, sink) = fixture(FIXTURE_TIMEOUT).await;
    for status in [
        "307 Redirect",
        "403 Secret reason",
        "409 Conflict",
        "412 Precondition Failed",
        "201 Created",
        "206 Partial Content",
        "503 Unavailable",
    ] {
        let reply = response(
            status,
            &format!(
                "{VERSION_HEADER}: private-version\r\n\
                 Location: http://{}/private\r\nContent-Length: 12\r\n",
                listener.local_addr().unwrap()
            ),
            "private-body",
        );
        let (error, _) = tokio::join!(
            sink.archive_put(KEY, Bytes::new()),
            respond(&listener, reply, None),
        );
        let error = error.unwrap_err();
        let code = &status[..3];
        assert!(error.to_string().ends_with(&format!("HTTP {code}")));
        assert!(!format!("{error:?}").contains("private"));
        assert_eq!(
            matches!(error, ReplicationError::Unavailable(_)),
            code == "503"
        );
    }

    for (status, missing) in [("404 Not Found", true), ("403 Denied", false)] {
        let (result, _) = tokio::join!(
            sink.archive_head(KEY),
            respond(
                &listener,
                response(status, "Content-Length: 0\r\n", ""),
                None
            ),
        );
        if missing {
            assert_eq!(result.unwrap(), None);
        } else {
            assert!(matches!(result, Err(ReplicationError::Terminal(_))));
        }
    }
}

#[tokio::test]
async fn invalid_remote_version_or_acknowledgement_is_rejected() {
    let (listener, sink) = fixture(FIXTURE_TIMEOUT).await;
    for headers in [
        "",
        "x-amz-version-id: \r\n",
        "x-amz-version-id: null\r\n",
        "x-amz-version-id: one\r\nx-amz-version-id: two\r\n",
    ] {
        let reply = response("200 OK", &format!("{headers}Content-Length: 0\r\n"), "");
        let (result, _) = tokio::join!(sink.archive_head(KEY), respond(&listener, reply, None),);
        assert!(matches!(result, Err(ReplicationError::Terminal(_))));
    }
    let reply = response(
        "200 OK",
        "x-amz-version-id: v\r\nContent-Length: 1\r\n",
        "x",
    );
    let (put, _) = tokio::join!(
        sink.archive_put(KEY, Bytes::new()),
        respond(&listener, reply, None),
    );
    assert!(matches!(put, Err(ReplicationError::Terminal(_))));

    for (status, version) in [("200 OK", "different"), ("206 Partial Content", "v")] {
        let reply = response(
            status,
            &format!("x-amz-version-id: {version}\r\nContent-Length: 0\r\n"),
            "",
        );
        let (get, _) = tokio::join!(
            sink.archive_get(KEY, "v", 0),
            respond(&listener, reply, None),
        );
        assert!(matches!(get, Err(ReplicationError::Terminal(_))));
    }
    assert!(validate_version(&"a".repeat(MAX_VERSION_BYTES)).is_ok());
    assert!(validate_version(&"a".repeat(MAX_VERSION_BYTES + 1)).is_err());
}

#[tokio::test]
async fn read_limits_apply_to_fixed_and_chunked_responses() {
    let (listener, sink) = fixture(FIXTURE_TIMEOUT).await;
    for (headers, body) in [
        ("Content-Length: 5\r\n", "ABCDE"),
        (
            "Transfer-Encoding: chunked\r\n",
            "3\r\nABC\r\n2\r\nDE\r\n0\r\n\r\n",
        ),
        (
            "Content-Range: bytes 0-3/5\r\nContent-Length: 4\r\n",
            "ABCD",
        ),
    ] {
        let reply = response("200 OK", &format!("{VERSION_HEADER}: v\r\n{headers}"), body);
        let (result, _) = tokio::join!(
            sink.archive_get(KEY, "v", 4),
            respond(&listener, reply, None),
        );
        assert!(matches!(result, Err(ReplicationError::Terminal(_))));
    }
    let reply = response(
        "200 OK",
        "x-amz-version-id: v\r\nTransfer-Encoding: chunked\r\n",
        "2\r\nAB\r\n2\r\nCD\r\n0\r\n\r\n",
    );
    let (result, _) = tokio::join!(
        sink.archive_get(KEY, "v", 4),
        respond(&listener, reply, None),
    );
    assert_eq!(result.unwrap(), Bytes::from_static(b"ABCD"));

    let reply = response(
        "200 OK",
        "x-amz-version-id: v\r\nContent-Length: 4\r\n",
        "AB",
    );
    let (result, _) = tokio::join!(
        sink.archive_get(KEY, "v", 4),
        respond(&listener, reply, None),
    );
    assert!(matches!(result, Err(ReplicationError::Unavailable(_))));
}

#[tokio::test]
async fn deadline_applies_after_the_response_head() {
    let (listener, sink) = fixture(Duration::from_secs(1)).await;
    let (release, wait) = oneshot::channel();
    let (error, _) = tokio::join!(
        async {
            let result = sink.archive_get(KEY, "v", 4).await;
            let _ = release.send(());
            result.unwrap_err()
        },
        respond(
            &listener,
            response(
                "200 OK",
                "x-amz-version-id: v\r\nContent-Length: 4\r\n",
                "AB"
            ),
            Some(wait),
        ),
    );
    assert!(matches!(
        error,
        ReplicationError::Unavailable(ref message) if message == "archive destination deadline expired"
    ));
}
