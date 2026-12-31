//! HTTP/1.1 `sendfile` fast path for object GETs (`fast-io`, Linux only).
//!
//! On plaintext or a successfully installed kTLS transport, [`try_sendfile_get`] runs a keep-alive
//! loop. Per request it CONSUMES the request head and, for a clean `GET` of an uncompressed,
//! unencrypted object — the full object OR a single byte-range — it writes the response head and
//! then the body with one `sendfile(2)` (file → socket, no userspace copy) and KEEPS the connection
//! alive for the next request. A pool of eligible GETs can stay on the zero-copy path.
//!
//! A successful small, encoded or below-floor GET uses the already resolved portable stream.
//! Other requests (including conditionals, upgrades and ambiguous heads) go to hyper via [`Rewind`],
//! which replays the bytes already consumed so hyper serves the request exactly as the client sent
//! it. Hyper owns the rest of the connection and keeps its normal HTTP keep-alive policy.
//!
//! Security: the fast path authorizes through the SAME [`cairn_protocol::S3Service::handle`] as the
//! normal path (same authenticator, same bucket policy/ACL evaluation), and only diverges in HOW the
//! bytes of an already-authorized response are written. It never serves anything the normal path
//! would not.

use crate::adapter::{ListenerRole, service_worker_scope_for_path};
use crate::metrics_agg::RequestMetricsAgg;
use crate::proxy::TrustedProxies;
use crate::server::{ResponseLogOutcome, log_response_head, record_http_head, request_log_span};
use crate::stack::AppStack;
use cairn_protocol::{S3Body, S3Request};
use cairn_types::auth::{AuthOutcome, ClientSource, RequestView};
use std::net::SocketAddr;
use std::os::fd::{AsFd, AsRawFd};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;

/// Only these transports can send a file over the underlying descriptor. A rustls stream
/// must never implement this trait: writing its TCP descriptor would bypass TLS.
pub(crate) trait FileTransport: AsyncRead + AsyncWrite + Unpin + Send + 'static {
    const SECURE: bool;
    fn socket(&self) -> &TcpStream;
}

impl FileTransport for TcpStream {
    const SECURE: bool = false;
    fn socket(&self) -> &TcpStream {
        self
    }
}

impl FileTransport for crate::ktls::KtlsIo {
    const SECURE: bool = true;
    fn socket(&self) -> &TcpStream {
        self.tcp()
    }
}

/// Cap on the request head we will read before giving up and falling back to hyper.
const MAX_HEAD: usize = 16 * 1024;

/// Use the same admission pool and request/head deadlines as the normal listener.
pub(crate) struct FastGet<'a> {
    pub stack: &'a AppStack,
    pub trusted_proxies: &'a TrustedProxies,
    pub request_metrics_enabled: bool,
    pub min_bytes: u64,
    pub requests: &'a tokio::sync::Semaphore,
    pub request_timeout: Duration,
    pub header_timeout: Duration,
}

/// How long the blocking sender waits to drain the client's bytes during an orderly close before
/// giving up, so a stalled peer cannot pin the blocking thread (audit #23).
const FAST_LINGER: Duration = Duration::from_secs(2);

/// Defense in depth for a peer that stops reading without a process shutdown. Shutdown itself
/// actively closes a duplicate socket and joins the blocking sender.
const FAST_WRITE_TIMEOUT: Duration = Duration::from_secs(5);

/// The `sendfile` takeover is only wired on the S3/data listener.
const FAST_PATH_LISTENER_ROLE: ListenerRole = ListenerRole::Api;

/// The result of the fast-path connection loop.
pub enum Fast<S> {
    /// The connection was fully served (one or more `sendfile` GETs) and is now closed.
    Handled,
    /// A request the fast path cannot serve was encountered; hand the connection to hyper with the
    /// already-consumed bytes replayed first (see [`Rewind`]).
    Fallback(Rewind<S>),
}

/// A connection handed back to hyper after the fast-path loop consumed (read) some bytes from it. It
/// replays those `prefix` bytes — the unprocessed request the loop could not serve, plus anything it
/// read past that request — before reading from the live socket, so hyper sees the byte stream
/// exactly as the client sent it. Writes go straight to the socket. The fast path only ever consumes
/// COMPLETE bodyless GET heads itself, so the prefix is always a clean request boundary for hyper.
pub struct Rewind<S> {
    prefix: Vec<u8>,
    pos: usize,
    inner: S,
}

impl<S> Rewind<S> {
    fn new(prefix: Vec<u8>, inner: S) -> Self {
        Self {
            prefix,
            pos: 0,
            inner,
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Rewind<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.pos < self.prefix.len() {
            let n = (self.prefix.len() - self.pos).min(buf.remaining());
            let start = self.pos;
            buf.put_slice(&self.prefix[start..start + n]);
            self.pos += n;
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Rewind<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, data)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// Hand the connection to hyper, replaying the bytes already consumed (`consumed`) so hyper sees the
/// request from its start. Records *why* the fast path declined so the engage-vs-fallback ratio (and
/// its reasons) stay observable; `reason` is a fixed, low-cardinality label, never request-derived.
fn fallback<S>(stream: S, consumed: Vec<u8>, reason: &'static str) -> Fast<S> {
    metrics::counter!("cairn_sendfile_fallback_total", "reason" => reason).increment(1);
    Fast::Fallback(Rewind::new(consumed, stream))
}

type BlockingSocketJoin<T> = Result<std::io::Result<T>, tokio::task::JoinError>;

/// If the supervisor aborts the connection future while a blocking write is outstanding,
/// dropping a JoinHandle alone does not stop it. Interrupt the socket on that path too.
struct InterruptOnDrop(Option<std::net::TcpStream>);

impl Drop for InterruptOnDrop {
    fn drop(&mut self) {
        if let Some(socket) = self.0.take() {
            let _ = socket.shutdown(std::net::Shutdown::Both);
        }
    }
}

fn shutdown_visible(shutdown: &tokio::sync::watch::Receiver<bool>) -> bool {
    *shutdown.borrow() || shutdown.has_changed().is_err()
}

/// Run socket-owning blocking work without allowing its closure to detach on shutdown.
///
/// A duplicate fd remains on the async side. Shutdown on that duplicate wakes a blocked
/// write/sendfile on the shared socket. The transport is reusable only after the job succeeds.
async fn interruptible_blocking_socket<T, F>(
    stream: std::net::TcpStream,
    shutdown: &mut tokio::sync::watch::Receiver<bool>,
    operation: F,
) -> (BlockingSocketJoin<T>, bool)
where
    T: Send + 'static,
    F: FnOnce(std::net::TcpStream) -> std::io::Result<T> + Send + 'static,
{
    if shutdown_visible(shutdown) {
        let _ = stream.shutdown(std::net::Shutdown::Both);
        return (
            Ok(Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "server shutdown before blocking socket work",
            ))),
            true,
        );
    }
    let interrupt = match stream.try_clone() {
        Ok(interrupt) => interrupt,
        Err(error) => return (Ok(Err(error)), false),
    };
    let mut interrupt = InterruptOnDrop(Some(interrupt));
    let mut task = tokio::task::spawn_blocking(move || operation(stream));
    tokio::select! {
        biased;
        changed = shutdown.changed() => {
            let _ = changed;
            drop(interrupt);
            // Aborting `spawn_blocking` does not stop a running closure. Join after interrupting
            // the socket so the HTTP supervisor cannot report completion while it still runs.
            (task.await, true)
        }
        result = &mut task => {
            interrupt.0 = None;
            (result, false)
        },
    }
}

/// Index just past the `CRLFCRLF` head terminator, if present in `buf`.
fn head_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4)
}

struct Head {
    target: String,
    headers: Vec<(String, String)>,
    is_get: bool,
}

/// The single source of truth for header-level fast-path eligibility: a clean, unconditional,
/// bodyless `GET`. A ranged GET passes this header gate too — [`cairn_protocol::S3Service::handle`]
/// zero-copies a single resolved byte-range (a 206, `content-range` relayed) exactly like a full
/// object, while a multi-range/unsatisfiable range or a compressed/encrypted object yields a
/// non-`ZeroCopy` body that falls back. Conditional GETs (so a 304/412 short-circuit is never
/// sendfile'd), request bodies, and protocol upgrades are not eligible. Object/transport/at-rest
/// eligibility (uncompressed, unencrypted, plaintext, HTTP/1.1) is enforced elsewhere: the body type
/// (`S3Body::ZeroCopy` is only produced for an uncompressed+unencrypted object — full or single
/// range), the qualified transport, and the HTTP/1.1-only [`parse_head`].
fn head_eligible(head: &Head) -> bool {
    let has = |n: &str| head.headers.iter().any(|(k, _)| k == n);
    head.is_get
        && !has("content-length")
        && !has("transfer-encoding")
        && !has("if-none-match")
        && !has("if-modified-since")
        && !has("if-match")
        && !has("if-unmodified-since")
        && !has("upgrade")
        // The normal adapter rejects browser service-worker script fetches before S3 dispatch.
        // Falling back preserves that security boundary instead of letting sendfile bypass it.
        && !has("service-worker")
        // Browser responses require the normal adapter's origin-bound CORS headers.
        && !has("origin")
}

/// Resolve the same client provenance as the hyper adapter, declining the optimized path when a
/// trusted proxy did not provide an unambiguous address. Hyper then replays and handles the request
/// with the typed `Unavailable` value; the fast path never risks substituting the proxy address.
fn fast_path_client_source(
    peer: SocketAddr,
    headers: &[(String, String)],
    trusted_proxies: &TrustedProxies,
) -> Option<ClientSource> {
    let source = crate::proxy::client_source(peer.ip(), headers, trusted_proxies);
    (!matches!(source, ClientSource::Unavailable)).then_some(source)
}

/// Build the HTTP/1.1 response head for the fast path. `sendfile` writes the body; the response
/// carries an exact `content-length`, so the client knows where the body ends and the connection can
/// be reused. We emit `connection: keep-alive` to keep it open (looping for the next request) or
/// `connection: close` to close after, per `keep_alive` (which mirrors the request's intent). Any
/// inbound `connection` header is dropped and replaced. `x-amz-request-id` is appended for parity
/// with the hyper path (which adds it in `server::handle`, a layer the fast path bypasses); any value
/// already present is replaced. The status's canonical reason phrase makes the status line correct
/// for both a full-object `200` and a single-range `206 Partial Content`.
fn format_head(
    status: hyper::StatusCode,
    headers: &[(String, String)],
    request_id: &str,
    request_path: &str,
    keep_alive: bool,
) -> String {
    let reason = status.canonical_reason().unwrap_or("OK");
    let mut out = format!("HTTP/1.1 {} {reason}\r\n", status.as_u16());
    for (k, v) in headers {
        if k.eq_ignore_ascii_case("connection")
            || k.eq_ignore_ascii_case("x-amz-request-id")
            || k.eq_ignore_ascii_case("service-worker-allowed")
        {
            continue;
        }
        out.push_str(k);
        out.push_str(": ");
        out.push_str(v);
        out.push_str("\r\n");
    }
    out.push_str("x-amz-request-id: ");
    out.push_str(request_id);
    if let Some(scope) = service_worker_scope_for_path(request_path) {
        out.push_str("\r\nservice-worker-allowed: ");
        out.push_str(&scope);
    }
    out.push_str(if keep_alive {
        "\r\nconnection: keep-alive\r\n\r\n"
    } else {
        "\r\nconnection: close\r\n\r\n"
    });
    out
}

/// Parse just enough of an HTTP/1.1 request head: the method, the request target, and the headers
/// (names lowercased). Returns `None` for anything that isn't a well-formed HTTP/1.1 head.
fn parse_head(bytes: &[u8]) -> Option<Head> {
    let text = std::str::from_utf8(bytes).ok()?;
    let mut lines = text.split("\r\n");
    let mut rl = lines.next()?.split(' ');
    let method = rl.next()?;
    let target = rl.next()?.to_owned();
    if rl.next()? != "HTTP/1.1" || rl.next().is_some() || !target.starts_with('/') {
        return None;
    }
    let uri = target.parse::<http::Uri>().ok()?;
    if uri.path_and_query()?.as_str() != target || bytes.len() > MAX_HEAD {
        return None;
    }
    let mut headers = Vec::new();
    for line in lines {
        if line.is_empty() {
            break;
        }
        let (k, v) = line.split_once(':')?;
        if headers.len() >= 100 {
            return None;
        }
        // Never normalize whitespace before ':' or accept an obs-fold that hyper would reject.
        let name = http::HeaderName::from_bytes(k.as_bytes()).ok()?;
        let value = v.trim_matches([' ', '\t']);
        http::HeaderValue::from_bytes(value.as_bytes()).ok()?;
        headers.push((name.as_str().to_owned(), value.to_owned()));
    }
    crate::adapter::request_authority(&uri, &headers)?;
    Some(Head {
        target,
        headers,
        is_get: method == "GET",
    })
}

/// The outcome of reading one request head off the connection (consuming).
enum HeadOutcome {
    /// A complete head terminated by `CRLFCRLF`; the value is the byte index just past it in `buf`.
    Complete(usize),
    /// The peer closed cleanly with no (further) request.
    Eof,
    /// The head was unterminated and hit the size cap, or a read error occurred.
    Incomplete,
}

/// Read bytes from `stream` into `buf` (which may already hold carried-over pipelined bytes) until a
/// complete HTTP head terminator is seen, the size cap is hit, or the peer closes. Unlike the old
/// peek, this CONSUMES the bytes, so after a keep-alive response the connection is positioned at the
/// next request. Bytes read past the head stay in `buf` for the caller to carry or replay.
async fn read_head(stream: &mut (impl AsyncRead + Unpin), buf: &mut Vec<u8>) -> HeadOutcome {
    if let Some(e) = head_end(buf) {
        return HeadOutcome::Complete(e); // a pipelined head already sits in the carried bytes
    }
    let mut chunk = [0u8; 8192];
    loop {
        if buf.len() >= MAX_HEAD {
            return HeadOutcome::Incomplete; // head larger than we will buffer; let hyper handle it
        }
        match stream.read(&mut chunk).await {
            Ok(0) => return HeadOutcome::Eof,
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                if let Some(e) = head_end(buf) {
                    return HeadOutcome::Complete(e);
                }
            }
            Err(_) => return HeadOutcome::Incomplete,
        }
    }
}

/// A resolved portable body is consumed exactly once. A short, overlong or failed body makes
/// the connection unusable: no next head can be written after a framing error.
async fn stream_exact(
    socket: &mut (impl AsyncWrite + Unpin),
    head: &[u8],
    mut body: cairn_types::BlobStream,
    mut remaining: u64,
) -> std::io::Result<()> {
    use futures_util::StreamExt;
    use std::io::{Error, ErrorKind};
    tokio::time::timeout(FAST_WRITE_TIMEOUT, socket.write_all(head)).await??;
    while let Some(chunk) = body.next().await {
        let chunk = chunk.map_err(Error::other)?;
        remaining = remaining
            .checked_sub(chunk.len() as u64)
            .ok_or_else(|| Error::from(ErrorKind::InvalidData))?;
        tokio::time::timeout(FAST_WRITE_TIMEOUT, socket.write_all(&chunk)).await??;
    }
    if remaining != 0 {
        return Err(Error::from(ErrorKind::UnexpectedEof));
    }
    Ok(())
}

/// Run the `sendfile` keep-alive loop on a connection. See the module docs. Serves eligible
/// GETs back-to-back via `sendfile`; the first request it cannot serve (or a clean close) ends the
/// loop — either returning [`Fast::Handled`] (closed) or [`Fast::Fallback`] (handed to hyper, with
/// the bytes already consumed replayed).
pub(crate) async fn try_sendfile_get<S: FileTransport>(
    mut stream: S,
    config: FastGet<'_>,
    peer: SocketAddr,
    shutdown: &mut tokio::sync::watch::Receiver<bool>,
) -> Fast<S> {
    let FastGet {
        stack,
        trusted_proxies,
        request_metrics_enabled,
        min_bytes,
        requests,
        request_timeout,
        header_timeout,
    } = config;
    let request_metrics = request_metrics_enabled.then_some(stack.request_metrics.as_ref());
    // Bytes read past one request's head (a pipelined next request) are carried into the next
    // iteration. The fast path only ever fully consumes bodyless GET heads, so `carry` is always a
    // clean request boundary.
    let mut carry: Vec<u8> = Vec::new();
    loop {
        if shutdown_visible(shutdown) {
            return Fast::Handled;
        }
        let mut buf = std::mem::take(&mut carry);

        // Read a complete request head, bounded by the listener deadline — which also serves as
        //    the keep-alive idle timeout between requests on a reused connection.
        let head = tokio::select! {
            biased;
            changed = shutdown.changed() => {
                let _ = changed;
                return Fast::Handled;
            }
            head = tokio::time::timeout(header_timeout, read_head(&mut stream, &mut buf)) => head,
        };
        let head_len = match head {
            Ok(HeadOutcome::Complete(e)) => e,
            // A clean close (or idle timeout) with nothing buffered: we are done with this connection.
            Ok(HeadOutcome::Eof) if buf.is_empty() => return Fast::Handled,
            Err(_) => return Fast::Handled,
            // A partial/oversize head or a read error: replay what
            // we have to hyper, which renders the proper error or frames the request correctly.
            Ok(HeadOutcome::Eof) | Ok(HeadOutcome::Incomplete) => {
                return fallback(stream, buf, "head");
            }
        };

        let Some(head) = parse_head(&buf[..head_len]) else {
            return fallback(stream, buf, "parse");
        };
        // See [`head_eligible`] for the single source of truth on header-level eligibility.
        if !head_eligible(&head) {
            // Hyper owns request framing from here, including any body and pipelined bytes.
            // Keep the connection reusable rather than forcing a reconnect to seek another GET.
            let reason = if head.is_get || S::SECURE {
                "ineligible"
            } else {
                "method"
            };
            return fallback(stream, buf, reason);
        }

        let (path, query) = match head.target.split_once('?') {
            Some((p, q)) => (p.to_owned(), q.to_owned()),
            None => (head.target.clone(), String::new()),
        };
        if crate::adapter::console_pdf_query_origin(&query).is_some() {
            return fallback(stream, buf, "pdf_preview");
        }
        if crate::adapter::listener_route(FAST_PATH_LISTENER_ROLE, &http::Method::GET, &path)
            != crate::adapter::ListenerRoute::S3
            || matches!(path.as_str(), "/healthz" | "/readyz" | "/metrics")
        {
            return fallback(stream, buf, "not_object");
        }
        let host = head
            .headers
            .iter()
            .find(|(k, _)| k == "host")
            .map(|(_, v)| v.clone())
            .unwrap_or_default();
        // Resolve the same way the adapter does: vhost (`<bucket>.<s3_domain>`) or path-style.
        // Path-only routing here would authorize and serve a vhost GET from the wrong bucket when
        // `CAIRN_S3_DOMAIN` is configured.
        let Ok((bucket, key)) =
            crate::adapter::route_request(stack.s3_domain.as_deref(), &host, &path)
        else {
            return fallback(stream, buf, "not_object");
        };
        if bucket.is_none() || key.is_none() {
            return fallback(stream, buf, "not_object");
        }
        if shutdown_visible(shutdown) {
            return Fast::Handled;
        }
        let Some(source) = fast_path_client_source(peer, &head.headers, trusted_proxies) else {
            return fallback(stream, buf, "source_provenance");
        };

        let Ok(permit) = requests.try_acquire() else {
            // The normal listener owns the overload response (and its HTML/XML negotiation).
            return fallback(stream, buf, "admission");
        };
        let start = std::time::Instant::now();
        let request_id = uuid::Uuid::new_v4().simple().to_string();
        let resolve = async {
            // Authenticate through the same chain as the normal path; defer any auth error to hyper so it
            // renders the proper S3 error envelope.
            let principal = {
                let view = RequestView {
                    method: "GET",
                    path: &path,
                    query: &query,
                    headers: &head.headers,
                    host: &host,
                    source,
                    secure_transport: S::SECURE,
                };
                match stack.auth.authenticate(&view).await {
                    AuthOutcome::Authenticated(p) => Some(p),
                    AuthOutcome::NotApplicable => None,
                    AuthOutcome::Denied(_) => return None,
                }
            };
            let s3req = S3Request {
                method: hyper::Method::GET,
                bucket,
                key,
                query: crate::adapter::parse_query(&query),
                headers: head.headers.clone(),
                principal,
                source,
                secure: S::SECURE,
                request_id: request_id.clone(),
            };

            // Resolve once, including small or transformed reads that use the portable body.
            let empty: cairn_types::BodyStream = Box::pin(futures_util::stream::empty());
            Some(stack.s3.handle(s3req, empty).await)
        };
        let resp = tokio::select! {
            biased;
            _ = shutdown.changed() => return Fast::Handled,
            result = tokio::time::timeout(request_timeout, resolve) => match result {
                Ok(Some(resp)) => resp,
                Ok(None) => return fallback(stream, buf, "denied"),
                Err(_) => {
                    let body = "RequestTimeout";
                    let response = format!("HTTP/1.1 503 Service Unavailable\r\nx-amz-request-id: {request_id}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
                    record_response_head(
                        request_metrics, &path, &query, http::StatusCode::SERVICE_UNAVAILABLE,
                        body.len() as u64, start.elapsed(), &request_id,
                    );
                    let _ = tokio::time::timeout(FAST_WRITE_TIMEOUT, stream.write_all(response.as_bytes())).await;
                    return Fast::Handled;
                }
            },
        };
        drop(permit);
        if shutdown_visible(shutdown) {
            return Fast::Handled;
        }
        let status = resp.status;
        let (length, portable, file) = match resp.body {
            S3Body::ZeroCopy {
                length,
                stream,
                zero_copy,
            } => (length, stream, (length >= min_bytes).then_some(zero_copy)),
            S3Body::Stream { length, stream } => (length, stream, None),
            _ => return fallback(stream, buf, "not_zerocopy"),
        };

        // Keep the connection alive unless the client asked to close (HTTP/1.1 defaults to
        // keep-alive, and `parse_head` already requires HTTP/1.1). The response carries an exact
        // content-length, so the client frames the body without chunking and can reuse the socket.
        let keep_alive = !head.headers.iter().any(|(k, v)| {
            k == "connection"
                && v.split(',')
                    .any(|token| token.trim().eq_ignore_ascii_case("close"))
        });
        // Bytes read past this (bodyless) GET head are the start of the next pipelined request; carry
        // them to the next iteration when we keep the connection alive.
        let leftover = buf[head_len..].to_vec();
        if resp.headers.iter().any(|(name, value)| {
            http::header::HeaderName::from_bytes(name.as_bytes()).is_err()
                || http::HeaderValue::from_str(value).is_err()
        }) {
            return fallback(stream, buf, "invalid_header");
        }
        let out = format_head(status, &resp.headers, &request_id, &path, keep_alive);
        record_response_head(
            request_metrics,
            &path,
            &query,
            status,
            length,
            start.elapsed(),
            &request_id,
        );
        let Some(zero_copy) = file else {
            let result = tokio::select! {
                biased;
                _ = shutdown.changed() => None,
                result = stream_exact(&mut stream, out.as_bytes(), portable, length) => Some(result),
            };
            let ok = matches!(result, Some(Ok(())));
            let outcome = match result {
                None => "shutdown",
                Some(Ok(())) => "ok",
                Some(Err(_)) => "error",
            };
            metrics::counter!("cairn_fastio_stream_get_total", "result" => outcome).increment(1);
            if !ok {
                tracing::debug!(%request_id, outcome, "Fast GET stream stopped before completion");
                return Fast::Handled;
            }
            if !keep_alive {
                finish_connection(&mut stream).await;
                return Fast::Handled;
            }
            carry = leftover;
            continue;
        };

        // The connection task exclusively owns the async transport and does not poll it while
        // the duplicate descriptor is blocking. kTLS remains installed on the shared socket.
        let send = move |std_stream: std::net::TcpStream| -> std::io::Result<()> {
            // The lazy stream owns the blob read permit. Keep it through the actual
            // blocking transfer, even if the connection task is cancelled.
            let _read_guard = portable;
            use std::io::Write;
            std_stream.set_nonblocking(false)?;
            std_stream.set_write_timeout(Some(FAST_WRITE_TIMEOUT))?;
            let mut s = std_stream;
            s.write_all(out.as_bytes())?;
            crate::sendfile::sendfile_all(
                s.as_raw_fd(),
                zero_copy.file.as_raw_fd(),
                zero_copy.offset,
                length,
            )?;
            s.flush()?;
            // Linux software kTLS can finish accepting a blocked sendfile
            // while TCP has already recorded the peer's reset. Do not count
            // or reuse a known-failed connection on that local byte count.
            if S::SECURE {
                if let Some(error) = s.take_error()? {
                    return Err(error);
                }
                s.peer_addr()?;
            }
            s.set_nonblocking(true)
        };
        let (blocking, interrupted) = match stream.socket().as_fd().try_clone_to_owned() {
            Ok(fd) => {
                interruptible_blocking_socket(std::net::TcpStream::from(fd), shutdown, send).await
            }
            Err(error) => (Ok(Err(error)), false),
        };

        let operation_ok = match blocking {
            Ok(Ok(())) => true,
            Ok(Err(e)) => {
                tracing::debug!(%request_id, cause = ?e.kind(), "File send failed");
                false
            }
            Err(e) => {
                tracing::debug!(%request_id, panicked = e.is_panic(), "File send worker stopped");
                false
            }
        };
        let ok = operation_ok && !interrupted;
        metrics::counter!(
            "cairn_sendfile_get_total",
            "result" => if interrupted {
                "shutdown"
            } else if ok {
                "ok"
            } else {
                "error"
            },
            "transport" => if S::SECURE { "ktls" } else { "plain" },
        )
        .increment(1);

        if !ok {
            return Fast::Handled;
        }
        if !keep_alive {
            finish_connection(&mut stream).await;
            return Fast::Handled;
        }
        carry = leftover;
    }
}

/// Shutdown belongs to the original transport, including TLS close_notify. Limit the whole
/// drain, not each incoming byte: a peer cannot indefinitely extend a completed transfer.
async fn finish_connection(stream: &mut impl FileTransport) {
    let _ = tokio::time::timeout(FAST_LINGER, async {
        stream.shutdown().await?;
        let mut scratch = [0u8; 2048];
        while stream.read(&mut scratch).await? != 0 {}
        std::io::Result::Ok(())
    })
    .await;
}

/// Mirror `server::handle` (ARCH 26) once the fast path owns the response head. Status, length,
/// and latency describe the head independent of the later body transfer outcome.
fn record_response_head(
    request_metrics: Option<&RequestMetricsAgg>,
    path: &str,
    query: &str,
    status: hyper::StatusCode,
    resp_bytes: u64,
    elapsed: Duration,
    request_id: &str,
) {
    let status_code = status.as_u16();
    let route = crate::server::classify_route(FAST_PATH_LISTENER_ROLE, path);
    record_http_head("GET", route, status, elapsed);
    let outcome = if status == http::StatusCode::SERVICE_UNAVAILABLE {
        ResponseLogOutcome::HandlerTimedOut
    } else {
        ResponseLogOutcome::Response
    };
    request_log_span(&http::Method::GET, route, request_id)
        .in_scope(|| log_response_head(status, elapsed, outcome));
    if resp_bytes > 0 {
        metrics::counter!("cairn_bytes_sent_total").increment(resp_bytes);
    }
    if let Some(request_metrics) = request_metrics
        && let Some((op, bucket)) =
            // The sendfile fast path is data-plane only (S3 object GET), never the console listener.
            crate::server::classify_operation(
                FAST_PATH_LISTENER_ROLE,
                &hyper::Method::GET,
                path,
                query,
            )
    {
        let now_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs() as i64);
        request_metrics.record(
            op,
            &bucket,
            status_code,
            elapsed.as_millis() as u64,
            0,
            resp_bytes,
            now_secs,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    struct ExitFlag(Arc<AtomicBool>);

    impl Drop for ExitFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    fn head(method: &str, headers: &[(&str, &str)]) -> Head {
        Head {
            target: "/bucket/key".to_owned(),
            headers: headers
                .iter()
                .map(|(k, v)| (k.to_ascii_lowercase(), (*v).to_owned()))
                .collect(),
            is_get: method == "GET",
        }
    }

    #[test]
    fn metrics_classification_is_pinned_to_the_data_listener() {
        assert_eq!(FAST_PATH_LISTENER_ROLE, ListenerRole::Api);
        assert_eq!(
            crate::server::classify_route(FAST_PATH_LISTENER_ROLE, "/photos/cat.jpg"),
            "s3"
        );
        assert_eq!(
            crate::server::classify_operation(
                FAST_PATH_LISTENER_ROLE,
                &hyper::Method::GET,
                "/photos/cat.jpg",
                "",
            ),
            Some(("GetObject", "photos".to_owned()))
        );
    }

    #[test]
    fn fast_range_head_records_declared_bytes_and_head_latency() {
        let analytics = RequestMetricsAgg::new(60);
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        metrics::with_local_recorder(&recorder, || {
            record_response_head(
                Some(&analytics),
                "/photos/cat.jpg",
                "",
                http::StatusCode::PARTIAL_CONTENT,
                42,
                Duration::from_millis(25),
                "fixture",
            );
        });

        let scrape = recorder.handle().render();
        assert!(scrape.lines().any(|line| {
            line.starts_with("cairn_requests_total{")
                && line.contains("method=\"GET\"")
                && line.contains("route=\"s3\"")
                && line.contains("status=\"206\"")
                && line.ends_with(" 1")
        }));
        assert!(
            scrape
                .lines()
                .any(|line| line == "cairn_bytes_sent_total 42")
        );
        assert!(scrape.lines().any(|line| {
            line.starts_with("cairn_request_duration_seconds_sum{")
                && line.contains("method=\"GET\"")
                && line.contains("route=\"s3\"")
                && line.ends_with(" 0.025")
        }));
        assert!(!scrape.contains("cairn_response_body_"));
        let rows = analytics.drain();
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(row.operation, "GetObject");
        assert_eq!(row.bucket, "photos");
        assert_eq!(row.status_class, "2xx");
        assert_eq!(row.count, 1);
        assert_eq!(row.bytes_out, 42);
        assert_eq!(row.lat_sum_ms, 25);
    }

    #[test]
    fn fast_path_uses_resolved_source_and_falls_back_when_it_is_unavailable() {
        let untrusted_peer: SocketAddr = "203.0.113.9:443".parse().unwrap();
        let spoofed = head("GET", &[("x-forwarded-for", "192.0.2.1")]);
        assert_eq!(
            fast_path_client_source(untrusted_peer, &spoofed.headers, &TrustedProxies::default(),),
            Some(ClientSource::Direct(untrusted_peer.ip()))
        );

        let trusted_peer: SocketAddr = "10.0.0.9:443".parse().unwrap();
        let trusted = TrustedProxies::parse(Some("10.0.0.9")).unwrap();
        let valid = head(
            "GET",
            &[
                ("forwarded", "for=203.0.113.7"),
                ("x-forwarded-for", "203.0.113.7"),
            ],
        );
        assert_eq!(
            fast_path_client_source(trusted_peer, &valid.headers, &trusted),
            Some(ClientSource::Forwarded("203.0.113.7".parse().unwrap()))
        );

        let missing = head("GET", &[]);
        assert_eq!(
            fast_path_client_source(trusted_peer, &missing.headers, &trusted),
            None,
            "a trusted proxy without client provenance must hand off to hyper"
        );
        let conflicting = head(
            "GET",
            &[
                ("forwarded", "for=203.0.113.7"),
                ("x-forwarded-for", "198.51.100.8"),
            ],
        );
        assert_eq!(
            fast_path_client_source(trusted_peer, &conflicting.headers, &trusted),
            None,
            "conflicting header families must never reach fast authorization"
        );
    }

    #[tokio::test]
    async fn forced_connection_abort_also_wakes_the_blocking_job() {
        use std::io::Read;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let _peer = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let (_stop, mut shutdown) = tokio::sync::watch::channel(false);
        let (begun, started) = tokio::sync::oneshot::channel();
        let (finished, done) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            interruptible_blocking_socket(
                server.into_std().unwrap(),
                &mut shutdown,
                move |mut socket| {
                    socket.set_nonblocking(false)?;
                    socket.set_read_timeout(Some(Duration::from_secs(10)))?;
                    let _ = begun.send(());
                    let n = socket.read(&mut [0u8; 1])?;
                    let _ = finished.send(n);
                    Ok(())
                },
            )
            .await
        });
        started.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), done)
                .await
                .unwrap()
                .unwrap(),
            0
        );
    }

    #[tokio::test]
    async fn shutdown_interrupts_and_joins_a_stalled_blocking_socket_writer() {
        use std::io::Write;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        // Keep the client open without reading. Repeated writes must eventually fill the kernel's
        // send buffer and block the production helper's blocking thread.
        let _stalled_client = TcpStream::connect(addr).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let std_stream = server.into_std().unwrap();
        let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let exited = Arc::new(AtomicBool::new(false));
        let exited_task = Arc::clone(&exited);

        let helper = tokio::spawn(async move {
            interruptible_blocking_socket(
                std_stream,
                &mut shutdown_rx,
                move |mut socket| -> std::io::Result<()> {
                    let _exit = ExitFlag(exited_task);
                    socket.set_nonblocking(false)?;
                    socket.set_write_timeout(Some(Duration::from_secs(30)))?;
                    let _ = started_tx.send(());
                    let chunk = [0u8; 64 * 1024];
                    loop {
                        socket.write_all(&chunk)?;
                    }
                },
            )
            .await
        });

        started_rx.await.expect("blocking writer started");
        shutdown_tx.send(true).unwrap();
        let (result, interrupted) = tokio::time::timeout(Duration::from_secs(3), helper)
            .await
            .expect("socket shutdown must wake the blocking writer")
            .expect("helper task joins");

        assert!(interrupted);
        assert!(
            matches!(result, Ok(Err(_))),
            "the interrupted socket write must fail, got {result:?}"
        );
        assert!(
            exited.load(Ordering::SeqCst),
            "helper must await the blocking closure, not only cancel its async wrapper"
        );
    }

    #[tokio::test]
    async fn normal_blocking_socket_completion_returns_the_keep_alive_socket() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _client = TcpStream::connect(addr).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let std_stream = server.into_std().unwrap();
        let (_shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);

        let (result, interrupted) =
            interruptible_blocking_socket(std_stream, &mut shutdown_rx, |socket| {
                socket.set_nonblocking(true)?;
                Ok(socket)
            })
            .await;

        assert!(!interrupted);
        let returned = result.unwrap().unwrap();
        assert!(
            TcpStream::from_std(returned).is_ok(),
            "normal keep-alive completion returns the original socket in nonblocking mode"
        );
    }

    #[test]
    fn parse_head_accepts_a_clean_http11_get() {
        let raw = b"GET /b/k?x=1 HTTP/1.1\r\nHost: example.com\r\nRange: bytes=0-9\r\n\r\n";
        let h = parse_head(raw).expect("a well-formed HTTP/1.1 GET head parses");
        assert!(h.is_get);
        assert_eq!(h.target, "/b/k?x=1");
        // Header names are lowercased; values preserved.
        assert!(
            h.headers
                .iter()
                .any(|(k, v)| k == "host" && v == "example.com")
        );
        assert!(
            h.headers
                .iter()
                .any(|(k, v)| k == "range" && v == "bytes=0-9")
        );
    }

    #[test]
    fn parse_head_rejects_http2_preface_and_non_http11() {
        // The HTTP/2 connection preface must never parse as an HTTP/1.1 head — the fast path can only
        // frame HTTP/1.1, so an h2 client must fall through to hyper.
        assert!(parse_head(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n").is_none());
        // HTTP/1.0 (no keep-alive semantics we rely on) is not HTTP/1.1.
        assert!(parse_head(b"GET /b/k HTTP/1.0\r\nHost: h\r\n\r\n").is_none());
        // Garbage / truncated request lines.
        assert!(parse_head(b"not a request\r\n\r\n").is_none());
    }

    #[test]
    fn ambiguous_or_malformed_heads_never_reach_object_dispatch() {
        for raw in [
            "GET /b/k HTTP/1.1extra\r\nHost: example\r\n\r\n",
            "GET /b/k HTTP/1.1 other\r\nHost: example\r\n\r\n",
            "GET /b/k HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n",
            "GET /b/k HTTP/1.1\r\nHost : a\r\n\r\n",
            "GET /b/k HTTP/1.1\r\nHost: a\r\n Bogus: b\r\n\r\n",
            "GET /b/k HTTP/1.1\r\nHost: a\r\nX-Test: x\0y\r\n\r\n",
            "GET /b/k HTTP/1.1\r\nRange: bytes=1-2\r\n\r\n",
            "GET http://a/b/k HTTP/1.1\r\nHost: a\r\n\r\n",
        ] {
            assert!(parse_head(raw.as_bytes()).is_none(), "{raw:?}");
        }
    }

    #[tokio::test]
    async fn portable_response_enforces_framing_before_reusing_the_socket() {
        use bytes::Bytes;
        use std::io::ErrorKind;
        for (length, expected, written) in [
            (4, None, "headabcd"),
            (5, Some(ErrorKind::UnexpectedEof), "headabcd"),
            (3, Some(ErrorKind::InvalidData), "headab"),
        ] {
            let body = futures_util::stream::iter([
                Ok(Bytes::from_static(b"ab")),
                Ok(Bytes::from_static(b"cd")),
            ]);
            let mut output = Vec::new();
            let result = stream_exact(&mut output, b"head", Box::pin(body), length).await;
            assert_eq!(result.err().map(|err| err.kind()), expected);
            assert_eq!(output, written.as_bytes());
        }
    }

    #[test]
    fn parse_head_marks_non_get_methods() {
        let h = parse_head(b"PUT /b/k HTTP/1.1\r\nHost: h\r\n\r\n").expect("parses");
        assert!(!h.is_get, "a PUT is parsed but not a GET");
    }

    #[test]
    fn head_eligible_accepts_plain_and_ranged_gets() {
        assert!(head_eligible(&head("GET", &[("host", "h")])));
        // A single-Range GET is eligible at the header layer; `handle` decides the body.
        assert!(head_eligible(&head("GET", &[("range", "bytes=0-99")])));
    }

    #[test]
    fn head_eligible_rejects_non_get_body_conditional_and_upgrade() {
        assert!(!head_eligible(&head("POST", &[])));
        assert!(!head_eligible(&head("GET", &[("content-length", "10")])));
        assert!(!head_eligible(&head(
            "GET",
            &[("transfer-encoding", "chunked")]
        )));
        assert!(!head_eligible(&head(
            "GET",
            &[("if-none-match", "\"abc\"")]
        )));
        assert!(!head_eligible(&head("GET", &[("if-modified-since", "x")])));
        assert!(!head_eligible(&head("GET", &[("if-match", "\"abc\"")])));
        assert!(!head_eligible(&head(
            "GET",
            &[("if-unmodified-since", "x")]
        )));
        assert!(!head_eligible(&head("GET", &[("upgrade", "h2c")])));
        assert!(!head_eligible(&head(
            "GET",
            &[("origin", "https://console.example")]
        )));
        assert!(
            !head_eligible(&head("GET", &[("service-worker", "script")])),
            "service-worker fetches must fall back to the rejecting adapter"
        );
    }

    #[test]
    fn format_head_keep_alive_and_close_variants() {
        let headers = vec![
            ("content-length".to_owned(), "42".to_owned()),
            ("etag".to_owned(), "\"abc\"".to_owned()),
            // An inbound connection header must be dropped and replaced by our framing decision.
            ("connection".to_owned(), "close".to_owned()),
            // A stale request-id must be replaced, not duplicated.
            ("x-amz-request-id".to_owned(), "stale".to_owned()),
        ];
        // keep-alive variant: the connection stays open for the next request.
        let ka = format_head(
            hyper::StatusCode::OK,
            &headers,
            "req-123",
            "/bucket/worker.js",
            true,
        );
        assert!(ka.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(ka.contains("content-length: 42\r\n"));
        assert!(ka.contains("etag: \"abc\"\r\n"));
        assert!(ka.ends_with("\r\n\r\n"));
        assert_eq!(ka.matches("x-amz-request-id:").count(), 1);
        assert!(ka.contains("x-amz-request-id: req-123\r\n"));
        assert!(!ka.contains("stale"));
        assert!(ka.contains("connection: keep-alive\r\n"));
        assert_eq!(ka.to_ascii_lowercase().matches("connection:").count(), 1);
        assert!(ka.contains(
            "service-worker-allowed: /bucket/worker.js/.cairn-service-worker-disabled/\r\n"
        ));
        // close variant.
        let close = format_head(
            hyper::StatusCode::OK,
            &headers,
            "r",
            "/bucket/worker.js",
            false,
        );
        assert!(close.contains("connection: close\r\n"));
        assert!(!close.contains("keep-alive"));
    }

    #[test]
    fn format_head_uses_the_canonical_206_reason_for_ranged_responses() {
        let headers = vec![("content-range".to_owned(), "bytes 0-9/100".to_owned())];
        let out = format_head(
            hyper::StatusCode::PARTIAL_CONTENT,
            &headers,
            "r",
            "/bucket/key",
            true,
        );
        assert!(out.starts_with("HTTP/1.1 206 Partial Content\r\n"));
        assert!(out.contains("content-range: bytes 0-9/100\r\n"));
    }

    /// The rewind handoff replays the already-consumed prefix bytes first, then the live socket, so
    /// hyper sees the request stream exactly as the client sent it — even across small reads.
    #[tokio::test]
    async fn rewind_replays_prefix_then_socket_bytes() {
        let requests = b"PUT /b/key HTTP/1.1\r\nHost: h\r\nContent-Length: 4\r\n\r\ndata\
                         GET /b/key HTTP/1.1\r\nHost: h\r\n\r\n";
        let head_len = head_end(requests).unwrap();
        for split in [head_len, head_len + 2, head_len + 8, requests.len()] {
            let (mut client, server) = tokio::io::duplex(128);
            client.write_all(&requests[split..]).await.unwrap();
            client.shutdown().await.unwrap();

            let mut rewind = Rewind::new(requests[..split].to_vec(), server);
            let mut got = Vec::new();
            let mut chunk = [0; 7];
            loop {
                let n = rewind.read(&mut chunk).await.unwrap();
                if n == 0 {
                    break;
                }
                got.extend_from_slice(&chunk[..n]);
            }
            assert_eq!(got.as_slice(), requests, "buffered prefix length {split}");
        }
    }

    #[tokio::test]
    async fn read_head_consumes_a_complete_head_and_keeps_the_remainder() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = TcpStream::connect(addr).await.unwrap();
        let (mut server, _) = listener.accept().await.unwrap();

        // Two pipelined heads in one write; read_head must stop exactly at the first terminator.
        client
            .write_all(b"GET /a HTTP/1.1\r\nHost: h\r\n\r\nGET /b HTTP/1.1\r\nHost: h\r\n\r\n")
            .await
            .unwrap();
        client.flush().await.unwrap();

        let mut buf = Vec::new();
        let e = match read_head(&mut server, &mut buf).await {
            HeadOutcome::Complete(e) => e,
            _ => panic!("expected a complete head"),
        };
        // The first head ends at the first CRLFCRLF; the second head is carried in the remainder.
        assert_eq!(&buf[..e], b"GET /a HTTP/1.1\r\nHost: h\r\n\r\n");
        assert!(buf[e..].starts_with(b"GET /b HTTP/1.1"));
    }
}
