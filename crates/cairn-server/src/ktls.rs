//! Linux transport offload for negotiated TLS 1.2 ChaCha20-Poly1305.
//!
//! Rustls owns negotiation. Until the record boundary is proven, the same rustls stream can
//! continue in userspace. After secret extraction starts, any failure is terminal for that socket.
//! HTTP/2 stays in rustls. TLS 1.3 also stays in rustls for post-handshake traffic-key updates.

use crate::tls::HttpProtocol;

use std::fmt;
use std::io::{self, IoSlice, IoSliceMut};
use std::mem::{offset_of, size_of};
use std::net::Shutdown;
use std::os::fd::AsRawFd;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use bytes::{Buf, Bytes};
use nix::sys::socket::{
    ControlMessageOwned, MsgFlags, TlsGetRecordType, recvmsg, setsockopt,
    sockopt::{TcpTlsRx, TcpTlsTx, TcpUlp, TlsCryptoInfo},
};
use rustls::{CipherSuite, ConnectionTrafficSecrets, ProtocolVersion, ServerConfig};
use socket2::{MsgHdr, SockRef};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, Interest, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{Sleep, sleep, timeout};
use tokio_rustls::{TlsAcceptor, server::TlsStream};
use zeroize::{Zeroize, Zeroizing};

const PROBE_TIMEOUT: Duration = Duration::from_secs(2);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const INSPECT_TIMEOUT: Duration = Duration::from_secs(1);
const CLOSE_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_REQUEST_LINE: usize = 8 * 1024;
const MAX_REPLAY: usize = MAX_REQUEST_LINE + MAX_RECORD;
const MAX_RECORD: usize = 16 * 1024;
const MAX_WARNING_ALERTS: u8 = 4;
const KEY_BYTES: usize = libc::TLS_CIPHER_CHACHA20_POLY1305_KEY_SIZE;
const SECRET_BYTES: usize = KEY_BYTES + libc::TLS_CIPHER_CHACHA20_POLY1305_IV_SIZE;
const CLOSE_NOTIFY: [u8; 2] = [1, 0];
const UNEXPECTED_MESSAGE: [u8; 2] = [2, 10];

/// Preflight both directions with the exact suite used by the live transport.
pub(crate) async fn probe() -> bool {
    matches!(timeout(PROBE_TIMEOUT, probe_pair()).await, Ok(Ok(())))
}

async fn probe_pair() -> io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let (client, (server, peer)) = tokio::try_join!(
        TcpStream::connect(listener.local_addr()?),
        listener.accept()
    )?;
    if client.local_addr()? != peer {
        return Err(io::Error::other("unexpected kTLS probe peer"));
    }

    // These temporary keys are used only on this private pair and never reused on a live socket.
    let mut random = Zeroizing::new([0; 2 * SECRET_BYTES]);
    rustls::crypto::aws_lc_rs::default_provider()
        .secure_random
        .fill(&mut random[..])
        .map_err(|_| io::Error::other("kTLS probe randomness unavailable"))?;
    let (client_secret, server_secret) = random.split_at(SECRET_BYTES);
    let make_info = |secret: &[u8]| {
        let (key, iv) = secret.split_at(KEY_BYTES);
        crypto_info(0, key, iv)
    };
    configure(
        &client,
        make_info(client_secret)?,
        make_info(server_secret)?,
    )?;
    configure(
        &server,
        make_info(server_secret)?,
        make_info(client_secret)?,
    )?;

    let mut client = KtlsIo::new(client, Bytes::new());
    let mut server = KtlsIo::new(server, Bytes::new());
    let mut byte = [0];
    client.write_all(b"C").await?;
    server.read_exact(&mut byte).await?;
    if &byte != b"C" {
        return Err(io::Error::other(
            "kTLS probe client-to-server data mismatch",
        ));
    }
    server.write_all(b"S").await?;
    client.read_exact(&mut byte).await?;
    if &byte != b"S" {
        return Err(io::Error::other(
            "kTLS probe server-to-client data mismatch",
        ));
    }
    client.shutdown().await?;
    if server.read(&mut byte).await? != 0 || client.read(&mut byte).await? != 0 {
        return Err(io::Error::other("kTLS probe close did not produce TLS EOF"));
    }
    Ok(())
}

#[derive(Debug)]
pub(crate) enum Accepted {
    Kernel(KtlsIo),
    Userspace(UserspaceIo, HttpProtocol),
}

/// Negotiate using the unchanged server configuration, then attempt a qualified kTLS handoff.
/// The listener calls this only after [`probe`] succeeds; a live installation error is terminal.
pub(crate) async fn accept(stream: TcpStream, cfg: Arc<ServerConfig>) -> io::Result<Accepted> {
    accept_with_install(stream, cfg, configure).await
}

async fn accept_with_install(
    stream: TcpStream,
    cfg: Arc<ServerConfig>,
    install: impl FnOnce(&TcpStream, SocketSecret, SocketSecret) -> io::Result<()>,
) -> io::Result<Accepted> {
    let eligible_config = cfg.enable_secret_extraction && cfg.max_fragment_size.is_none();
    let mut tls = timeout(
        HANDSHAKE_TIMEOUT,
        TlsAcceptor::from(cfg).accept(RecordIo::new(stream, eligible_config)),
    )
    .await
    .map_err(|_| io::ErrorKind::TimedOut)??;
    let session = tls.get_ref().1;
    let protocol = HttpProtocol::from_alpn(session.alpn_protocol())?;
    let mut prefix = Vec::new();
    if !eligible_config
        || session.protocol_version() != Some(ProtocolVersion::TLSv1_2)
        || !session.negotiated_cipher_suite().is_some_and(|suite| {
            matches!(
                suite.suite(),
                CipherSuite::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256
                    | CipherSuite::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256
            )
        })
        || protocol == HttpProtocol::Http2
    {
        return Ok(userspace(tls, prefix, protocol));
    }

    // Cairn does not require ALPN. The connection may carry an HTTP/2 preface, so without
    // explicit HTTP/1.1 ALPN require a bounded HTTP/1.1 request line before committing.
    if protocol == HttpProtocol::Auto {
        match timeout(INSPECT_TIMEOUT, inspect_http1(&mut tls, &mut prefix)).await {
            Ok(Ok(true)) => {}
            Ok(Ok(false)) | Err(_) => return Ok(userspace(tls, prefix, protocol)),
            Ok(Err(error)) => return Err(error),
        }
    }

    let (socket, session) = tls.get_mut();
    let state = session.process_new_packets().map_err(io::Error::other)?;
    let queued = state.plaintext_bytes_to_read();
    if !socket.at_boundary()
        || session.is_handshaking()
        || state.peer_has_closed()
        || session.wants_write()
        || prefix.len() + queued > MAX_REPLAY
    {
        return Ok(userspace(tls, prefix, protocol));
    }

    // Drain only Rustls's already-decoded bytes; no extra socket read may cross the boundary.
    let start = prefix.len();
    prefix.resize(start + queued, 0);
    io::Read::read_exact(&mut session.reader(), &mut prefix[start..])?;
    let (socket, session) = tls.into_inner();
    let secrets = session
        .dangerous_extract_secrets()
        .map_err(io::Error::other)?;
    let tx = secret_info(secrets.tx)?;
    let rx = secret_info(secrets.rx)?;
    install(&socket.tcp, tx, rx)?;
    Ok(Accepted::Kernel(KtlsIo::new(socket.tcp, prefix.into())))
}

async fn inspect_http1(tls: &mut TlsStream<RecordIo>, prefix: &mut Vec<u8>) -> io::Result<bool> {
    let mut scratch = [0; 1024];
    while prefix.len() < MAX_REQUEST_LINE {
        let limit = (MAX_REQUEST_LINE - prefix.len()).min(scratch.len());
        let n = tls.read(&mut scratch[..limit]).await?;
        if n == 0 {
            return Ok(false);
        }
        let start = prefix.len();
        prefix.extend_from_slice(&scratch[..n]);
        if let Some(end) = scratch[..n].iter().position(|&byte| byte == b'\n') {
            let Some(line) = prefix[..start + end].strip_suffix(b"\r") else {
                return Ok(false);
            };
            let mut fields = line.splitn(3, |&byte| byte == b' ');
            let method = fields.next().unwrap_or_default();
            let target = fields.next().unwrap_or_default();
            return Ok(http::Method::from_bytes(method).is_ok()
                && !target.is_empty()
                && fields.next() == Some(b"HTTP/1.1"));
        }
    }
    Ok(false)
}

fn userspace(mut tls: TlsStream<RecordIo>, prefix: Vec<u8>, protocol: HttpProtocol) -> Accepted {
    tls.get_mut().0.fenced = false;
    Accepted::Userspace(
        UserspaceIo {
            tls: Box::new(tls),
            prefix: prefix.into(),
        },
        protocol,
    )
}

fn replay(prefix: &mut Bytes, buf: &mut ReadBuf<'_>) -> bool {
    let count = prefix.len().min(buf.remaining());
    if count == 0 {
        return false;
    }
    buf.put_slice(&prefix[..count]);
    prefix.advance(count);
    true
}

/// Userspace TLS with any plaintext already inspected by `accept` replayed first.
pub(crate) struct UserspaceIo {
    tls: Box<TlsStream<RecordIo>>,
    prefix: Bytes,
}

impl fmt::Debug for UserspaceIo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UserspaceIo")
            .field("replay_bytes", &self.prefix.len())
            .finish_non_exhaustive()
    }
}

impl AsyncRead for UserspaceIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if replay(&mut self.prefix, buf) {
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.tls).poll_read(cx, buf)
    }
}

impl AsyncWrite for UserspaceIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.tls).poll_write(cx, buf)
    }

    fn is_write_vectored(&self) -> bool {
        self.tls.is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.tls).poll_write_vectored(cx, bufs)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.tls).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.tls).poll_shutdown(cx)
    }
}

const TLS_HEADER: usize = 5;

#[derive(Debug)]
enum RecordRead {
    Header {
        bytes: [u8; TLS_HEADER],
        read: usize,
        sent: usize,
    },
    Body(usize),
    End,
}

impl RecordRead {
    fn header() -> Self {
        Self::Header {
            bytes: [0; TLS_HEADER],
            read: 0,
            sent: 0,
        }
    }
}

/// Restrict rustls's reads to one TLS record at a time. A voluntary `Pending` at each record
/// end lets the acceptor stop before the next record without injecting an EOF into rustls.
#[derive(Debug)]
struct RecordIo {
    tcp: TcpStream,
    state: RecordRead,
    fenced: bool,
}

impl RecordIo {
    fn new(tcp: TcpStream, fenced: bool) -> Self {
        Self {
            tcp,
            state: RecordRead::header(),
            fenced,
        }
    }

    fn at_boundary(&self) -> bool {
        matches!(
            self.state,
            RecordRead::End | RecordRead::Header { read: 0, .. }
        )
    }
}

impl AsyncRead for RecordIo {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if !this.fenced && this.at_boundary() {
            // If selection expired halfway through a record, finish that record before
            // bypassing this wrapper. Its staged ciphertext must still reach rustls.
            return Pin::new(&mut this.tcp).poll_read(cx, buf);
        }
        match &mut this.state {
            RecordRead::Header { bytes, read, sent } => {
                while *read != TLS_HEADER {
                    let mut header = ReadBuf::new(&mut bytes[*read..]);
                    ready!(Pin::new(&mut this.tcp).poll_read(cx, &mut header))?;
                    if header.filled().is_empty() {
                        return if *read == 0 {
                            Poll::Ready(Ok(()))
                        } else {
                            Poll::Ready(Err(io::ErrorKind::UnexpectedEof.into()))
                        };
                    }
                    *read += header.filled().len();
                }
                let count = (TLS_HEADER - *sent).min(buf.remaining());
                buf.put_slice(&bytes[*sent..*sent + count]);
                *sent += count;
                if *sent == TLS_HEADER {
                    let len = usize::from(u16::from_be_bytes([bytes[3], bytes[4]]));
                    this.state = if len == 0 {
                        RecordRead::End
                    } else {
                        RecordRead::Body(len)
                    };
                }
            }
            RecordRead::Body(remaining) => {
                let limit = buf.remaining().min(*remaining);
                let mut body = ReadBuf::new(buf.initialize_unfilled_to(limit));
                ready!(Pin::new(&mut this.tcp).poll_read(cx, &mut body))?;
                let n = body.filled().len();
                if n == 0 {
                    return Poll::Ready(Err(io::ErrorKind::UnexpectedEof.into()));
                }
                buf.advance(n);
                *remaining -= n;
                if *remaining == 0 {
                    this.state = RecordRead::End;
                }
            }
            RecordRead::End => {
                this.state = RecordRead::header();
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
        }
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for RecordIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.tcp).poll_write(cx, buf)
    }

    fn is_write_vectored(&self) -> bool {
        self.tcp.is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.tcp).poll_write_vectored(cx, bufs)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.tcp).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.tcp).poll_shutdown(cx)
    }
}

fn secret_info((seq, secret): (u64, ConnectionTrafficSecrets)) -> io::Result<SocketSecret> {
    match secret {
        ConnectionTrafficSecrets::Chacha20Poly1305 { key, iv } => {
            crypto_info(seq, key.as_ref(), iv.as_ref())
        }
        _ => Err(io::Error::other(
            "unexpected traffic secret for kTLS handoff",
        )),
    }
}

fn crypto_info(seq: u64, key: &[u8], iv: &[u8]) -> io::Result<SocketSecret> {
    Ok(SocketSecret(TlsCryptoInfo::Chacha20Poly1305(
        libc::tls12_crypto_info_chacha20_poly1305 {
            info: libc::tls_crypto_info {
                version: libc::TLS_1_2_VERSION,
                cipher_type: libc::TLS_CIPHER_CHACHA20_POLY1305,
            },
            iv: iv.try_into().map_err(io::Error::other)?,
            key: key.try_into().map_err(io::Error::other)?,
            salt: [],
            rec_seq: seq.to_be_bytes(),
        },
    )))
}

struct SocketSecret(TlsCryptoInfo);

impl Drop for SocketSecret {
    fn drop(&mut self) {
        if let TlsCryptoInfo::Chacha20Poly1305(info) = &mut self.0 {
            info.key.zeroize();
            info.iv.zeroize();
        }
    }
}

fn configure(tcp: &TcpStream, tx: SocketSecret, rx: SocketSecret) -> io::Result<()> {
    configure_tx(tcp, &tx)?;
    setsockopt(tcp, TcpTlsRx, &rx.0)?;
    Ok(())
}

fn configure_tx(tcp: &TcpStream, tx: &SocketSecret) -> io::Result<()> {
    setsockopt(tcp, TcpUlp::default(), b"tls")?;
    setsockopt(tcp, TcpTlsTx, &tx.0)?;
    Ok(())
}

#[derive(Debug)]
enum WriteState {
    Open,
    Alert {
        bytes: [u8; 2],
        deadline: Pin<Box<Sleep>>,
    },
    Fin,
    Closed,
    Failed,
}

#[derive(Debug, Clone, Copy)]
enum ReadEnd {
    Clean,
    UnexpectedRecord,
}

/// One connection owner for both kernel TLS directions and post-handshake alerts.
pub(crate) struct KtlsIo {
    tcp: TcpStream,
    prefix: Bytes,
    control: Vec<u8>,
    extra: Option<u8>,
    warnings: u8,
    end: Option<ReadEnd>,
    write: WriteState,
}

impl fmt::Debug for KtlsIo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KtlsIo")
            .field("tcp", &self.tcp)
            .field("replay_bytes", &self.prefix.len())
            .field("end", &self.end)
            .field("write", &self.write)
            .finish_non_exhaustive()
    }
}

impl KtlsIo {
    fn new(tcp: TcpStream, prefix: Bytes) -> Self {
        Self {
            tcp,
            prefix,
            control: nix::cmsg_space!(u8),
            extra: None,
            warnings: 0,
            end: None,
            write: WriteState::Open,
        }
    }

    /// Borrow the TLS-enabled socket for an ordered file transfer. No other code may write or
    /// change socket mode during the transfer; the owner resumes TLS control handling afterwards.
    pub(crate) fn tcp(&self) -> &TcpStream {
        &self.tcp
    }

    fn abort(&mut self, err: io::Error) -> io::Error {
        self.write = WriteState::Failed;
        let _ = SockRef::from(&self.tcp).shutdown(Shutdown::Both);
        err
    }

    fn start_close(&mut self, alert: [u8; 2]) {
        if matches!(self.write, WriteState::Open) {
            self.write = WriteState::Alert {
                bytes: alert,
                deadline: Box::pin(sleep(CLOSE_TIMEOUT)),
            };
        }
    }

    fn poll_close(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if let WriteState::Alert { bytes, deadline } = &mut self.write {
            if deadline.as_mut().poll(cx).is_ready() {
                let err = self.abort(io::ErrorKind::TimedOut.into());
                return Poll::Ready(Err(err));
            }
            let result = poll_socket(&self.tcp, cx, Interest::WRITABLE, || {
                send_alert(&self.tcp, bytes)
            });
            if let Err(err) = ready!(result) {
                return Poll::Ready(Err(self.abort(err)));
            }
            self.write = WriteState::Fin;
        }
        if matches!(self.write, WriteState::Fin) {
            ready!(Pin::new(&mut self.tcp).poll_shutdown(cx))?;
            self.write = WriteState::Closed;
        }
        if matches!(self.write, WriteState::Failed) {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        Poll::Ready(Ok(()))
    }

    fn poll_read_end(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let Some(end) = self.end else {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        };
        self.start_close(match end {
            ReadEnd::Clean => CLOSE_NOTIFY,
            ReadEnd::UnexpectedRecord => UNEXPECTED_MESSAGE,
        });
        ready!(self.poll_close(cx))?;
        match end {
            ReadEnd::Clean => Poll::Ready(Ok(())),
            ReadEnd::UnexpectedRecord => Poll::Ready(Err(invalid_record())),
        }
    }

    fn read_alerts(&mut self, alerts: &[u8]) -> io::Result<()> {
        let (pairs, trailing) = alerts.as_chunks::<2>();
        if pairs.is_empty() || !trailing.is_empty() {
            return Err(invalid_record());
        }
        for alert in pairs {
            match alert {
                [1, 0] => {
                    self.end = Some(ReadEnd::Clean);
                    return Ok(());
                }
                [1, _] if self.warnings < MAX_WARNING_ALERTS => self.warnings += 1,
                [2, _] => {
                    return Err(io::Error::new(
                        io::ErrorKind::ConnectionAborted,
                        "peer sent fatal TLS alert",
                    ));
                }
                _ => return Err(invalid_record()),
            }
        }
        Ok(())
    }
}

impl AsyncRead for KtlsIo {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if matches!(this.write, WriteState::Failed) {
            return Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into()));
        }
        if replay(&mut this.prefix, buf) {
            return Poll::Ready(Ok(()));
        }
        if let Some(byte) = this.extra.take() {
            buf.put_slice(&[byte]);
            return Poll::Ready(Ok(()));
        }
        if this.end.is_some() {
            return this.poll_read_end(cx);
        }

        // Alerts are pairs of bytes. An even-sized receive can examine them without mistaking
        // a one-byte caller buffer for a truncated alert. Retain an extra application byte.
        let mut pair = [0; 2];
        let bulk = buf.remaining() >= 2;
        let data = if bulk {
            let len = (buf.remaining().min(MAX_RECORD) / 2) * 2;
            buf.initialize_unfilled_to(len)
        } else {
            &mut pair
        };
        let record = poll_socket(&this.tcp, cx, Interest::READABLE, || {
            receive(&this.tcp, data, &mut this.control)
        });
        let (kind, n) = match ready!(record) {
            Ok(record) => record,
            Err(err) => return Poll::Ready(Err(this.abort(err))),
        };
        match kind {
            TlsGetRecordType::ApplicationData if n > 0 => {
                if !bulk {
                    let first = data[0];
                    this.extra = (n == 2).then(|| data[1]);
                    buf.put_slice(&[first]);
                } else {
                    buf.advance(n);
                }
                Poll::Ready(Ok(()))
            }
            TlsGetRecordType::ApplicationData => {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
            TlsGetRecordType::Alert => {
                if let Err(err) = this.read_alerts(&data[..n]) {
                    return Poll::Ready(Err(this.abort(err)));
                }
                this.poll_read_end(cx)
            }
            _ => {
                // This subset does not negotiate new TLS 1.2 keys after handoff.
                this.end = Some(ReadEnd::UnexpectedRecord);
                this.poll_read_end(cx)
            }
        }
    }
}

impl AsyncWrite for KtlsIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if !matches!(self.write, WriteState::Open) {
            ready!(self.poll_close(cx))?;
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        Pin::new(&mut self.tcp).poll_write(cx, buf)
    }

    fn is_write_vectored(&self) -> bool {
        self.tcp.is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        if !matches!(self.write, WriteState::Open) {
            ready!(self.poll_close(cx))?;
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        Pin::new(&mut self.tcp).poll_write_vectored(cx, bufs)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.tcp).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.start_close(CLOSE_NOTIFY);
        self.poll_close(cx)
    }
}

fn poll_socket<T>(
    tcp: &TcpStream,
    cx: &mut Context<'_>,
    interest: Interest,
    mut syscall: impl FnMut() -> io::Result<T>,
) -> Poll<io::Result<T>> {
    loop {
        if interest.is_readable() {
            ready!(tcp.poll_read_ready(cx))?;
        } else {
            ready!(tcp.poll_write_ready(cx))?;
        }
        match tcp.try_io(interest, &mut syscall) {
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            result => return Poll::Ready(result),
        }
    }
}

fn receive(
    tcp: &TcpStream,
    data: &mut [u8],
    control: &mut Vec<u8>,
) -> io::Result<(TlsGetRecordType, usize)> {
    let mut iov = [IoSliceMut::new(data)];
    let msg = recvmsg::<()>(
        tcp.as_raw_fd(),
        &mut iov,
        Some(control),
        MsgFlags::MSG_DONTWAIT,
    )?;
    if msg
        .flags
        .intersects(MsgFlags::MSG_TRUNC | MsgFlags::MSG_CTRUNC)
    {
        return Err(invalid_record());
    }
    let mut controls = msg.cmsgs()?;
    match (controls.next(), controls.next()) {
        (Some(ControlMessageOwned::TlsGetRecordType(kind)), None) => Ok((kind, msg.bytes)),
        (None, None) if msg.bytes == 0 => Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "TCP EOF without TLS close_notify",
        )),
        _ => Err(invalid_record()),
    }
}

fn invalid_record() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "unexpected kTLS control record")
}

// Linux's native sendmsg ABI uses a size_t length and two int fields. The byte representation
// also works where libc exposes a narrower cmsg_len plus padding. No typed pointer addresses it.
#[repr(C)]
struct LinuxCmsg {
    len: usize,
    level: libc::c_int,
    kind: libc::c_int,
}

fn send_alert(tcp: &TcpStream, bytes: &[u8; 2]) -> io::Result<()> {
    const TLS_SET_RECORD_TYPE: libc::c_int = 1; // Linux UAPI
    const ALERT_RECORD: u8 = 21;
    const HEADER: usize = size_of::<LinuxCmsg>();
    const LEN: usize = HEADER + 1;
    let mut control = [0u8; LEN];
    let level = offset_of!(LinuxCmsg, level);
    let kind = offset_of!(LinuxCmsg, kind);
    control[..size_of::<usize>()].copy_from_slice(&LEN.to_ne_bytes());
    control[level..level + size_of::<libc::c_int>()].copy_from_slice(&libc::SOL_TLS.to_ne_bytes());
    control[kind..kind + size_of::<libc::c_int>()]
        .copy_from_slice(&TLS_SET_RECORD_TYPE.to_ne_bytes());
    control[HEADER] = ALERT_RECORD;
    let iov = [IoSlice::new(bytes)];
    let msg = MsgHdr::new().with_buffers(&iov).with_control(&control);
    let n = SockRef::from(tcp).sendmsg(&msg, libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL)?;
    if n != bytes.len() {
        return Err(io::Error::new(
            io::ErrorKind::WriteZero,
            "incomplete kTLS alert",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tls::tests::fixture_client;
    use rustls::pki_types::ServerName;
    use rustls::{ClientConfig, SupportedProtocolVersion};
    use tokio_rustls::{TlsConnector, client::TlsStream as ClientStream};

    const CERT: &[u8] = include_bytes!("../testdata/tls_a.crt");
    const KEY: &[u8] = include_bytes!("../testdata/tls_a.key");
    const REQUEST: &[u8] = b"GET /object HTTP/1.1\r\nHost: localhost\r\n\r\n";
    const NEXT_RECORD: &[u8] = b"another record";
    const H2_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
    const RESPONSE: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok";
    const TEST_TIMEOUT: Duration = Duration::from_secs(5);

    fn configs(
        version: &'static SupportedProtocolVersion,
        enable_extraction: bool,
    ) -> (Arc<ServerConfig>, Arc<ClientConfig>) {
        let certs = rustls_pemfile::certs(&mut &*CERT)
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let key = rustls_pemfile::private_key(&mut &*KEY).unwrap().unwrap();
        let mut provider = rustls::crypto::aws_lc_rs::default_provider();
        provider.cipher_suites.retain(|suite| {
            matches!(
                suite.suite(),
                CipherSuite::TLS13_CHACHA20_POLY1305_SHA256
                    | CipherSuite::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256
                    | CipherSuite::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256
            )
        });
        let provider = Arc::new(provider);
        let mut server = ServerConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(&[version])
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .unwrap();
        server.enable_secret_extraction = enable_extraction;
        let client = fixture_client(provider, &[version]);
        (Arc::new(server), Arc::new(client))
    }

    async fn tcp_pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (client, (server, _)) = tokio::try_join!(
            TcpStream::connect(listener.local_addr().unwrap()),
            listener.accept()
        )
        .unwrap();
        (client, server)
    }

    async fn connect(client: TcpStream, config: Arc<ClientConfig>) -> ClientStream<TcpStream> {
        TlsConnector::from(config)
            .connect(ServerName::try_from("localhost").unwrap(), client)
            .await
            .unwrap()
    }

    async fn read_exact(io: &mut (impl AsyncRead + Unpin), expected: &[u8]) {
        let mut out = vec![0; expected.len()];
        io.read_exact(&mut out).await.unwrap();
        assert_eq!(out, expected);
    }

    #[tokio::test]
    async fn tls12_uses_rustls_when_offload_is_unavailable() {
        // A server that cannot extract secrets must continue with intact rustls state, even
        // when the client negotiated the same TLS 1.2 ChaCha20 suite as the kTLS path.
        let (server_config, client_config) = configs(&rustls::version::TLS12, false);
        let (client, server) = tcp_pair().await;
        let server = async {
            let Accepted::Userspace(mut io, HttpProtocol::Auto) =
                accept(server, server_config).await.unwrap()
            else {
                panic!("an ineligible connection must stay in rustls");
            };
            read_exact(&mut io, REQUEST).await;
            io.write_all(RESPONSE).await.unwrap();
            io.shutdown().await.unwrap();
        };
        let client = async {
            let mut io = connect(client, client_config).await;
            io.write_all(REQUEST).await.unwrap();
            let mut response = Vec::new();
            io.read_to_end(&mut response).await.unwrap();
            assert_eq!(response, RESPONSE);
        };
        timeout(TEST_TIMEOUT, async { tokio::join!(server, client) })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn tls12_rx_install_failure_closes_without_fallback() {
        const RX_FAILURE: &str = "injected kTLS RX installation failure";
        let kernel_available = probe().await;
        if !kernel_available {
            eprintln!("kTLS unavailable; simulating successful TX installation");
        }
        let (server_config, client_config) = configs(&rustls::version::TLS12, true);
        let (client, server) = tcp_pair().await;
        let server = async {
            let error = accept_with_install(server, server_config, |tcp, tx, _rx| {
                if kernel_available {
                    configure_tx(tcp, &tx)?;
                }
                Err(io::Error::other(RX_FAILURE))
            })
            .await
            .expect_err("a failed RX install must not expose a transport to HTTP");
            assert_eq!(error.to_string(), RX_FAILURE);
        };
        let client = async {
            let mut tls = connect(client, client_config).await;
            // With no ALPN, this record qualifies the connection and queues HTTP bytes
            // before install. A failed install must never let HTTP see those bytes.
            tls.write_all(REQUEST).await.unwrap();
            tls.flush().await.unwrap();
            let (mut tcp, _) = tls.into_inner();
            // Read the wire directly so a cleartext response cannot be masked as a TLS error.
            let mut byte = [0];
            match tcp.read(&mut byte).await {
                Ok(0) => {}
                Err(error) if error.kind() == io::ErrorKind::ConnectionReset => {}
                result => panic!("expected EOF or reset after failed kTLS install, got {result:?}"),
            }
        };
        timeout(TEST_TIMEOUT, async { tokio::join!(server, client) })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn no_alpn_http2_prefix_is_replayed_to_rustls() {
        let (server_config, client_config) = configs(&rustls::version::TLS12, true);
        let (client, server) = tcp_pair().await;
        let server = async {
            let Accepted::Userspace(mut io, HttpProtocol::Auto) =
                accept(server, server_config).await.unwrap()
            else {
                panic!("the HTTP/2 preface must stay in rustls");
            };
            read_exact(&mut io, H2_PREFACE).await;
            io.shutdown().await.unwrap();
        };
        let client = async {
            let mut io = connect(client, client_config).await;
            io.write_all(&H2_PREFACE[..13]).await.unwrap();
            io.flush().await.unwrap();
            io.write_all(&H2_PREFACE[13..]).await.unwrap();
            assert_eq!(io.read(&mut [0]).await.unwrap(), 0);
        };
        timeout(TEST_TIMEOUT, async { tokio::join!(server, client) })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn h2_alpn_bypasses_ktls_for_eligible_cipher() {
        let (mut server_config, mut client_config) = configs(&rustls::version::TLS12, true);
        Arc::get_mut(&mut server_config).unwrap().alpn_protocols = vec![b"h2".to_vec()];
        Arc::get_mut(&mut client_config).unwrap().alpn_protocols = vec![b"h2".to_vec()];
        let (client, server) = tcp_pair().await;
        let server = async {
            let accepted = accept_with_install(server, server_config, |_, _, _| {
                panic!("HTTP/2 must bypass kTLS installation");
            })
            .await
            .expect("accept negotiated HTTP/2 without a kernel handoff");
            let Accepted::Userspace(mut io, HttpProtocol::Http2) = accepted else {
                panic!("negotiated HTTP/2 must reach the userspace parser as HTTP/2");
            };
            read_exact(&mut io, H2_PREFACE).await;
            io.shutdown().await.unwrap();
        };
        let client = async {
            let mut io = connect(client, client_config).await;
            assert_eq!(io.get_ref().1.alpn_protocol(), Some(b"h2".as_slice()));
            io.write_all(H2_PREFACE).await.unwrap();
            assert_eq!(io.read(&mut [0]).await.unwrap(), 0);
        };
        timeout(TEST_TIMEOUT, async { tokio::join!(server, client) })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn http1_alpn_attempts_ktls_before_receiving_http() {
        const INSTALL_FAILURE: &str = "injected kTLS installation failure";
        let (mut server_config, mut client_config) = configs(&rustls::version::TLS12, true);
        Arc::get_mut(&mut server_config).unwrap().alpn_protocols = vec![b"http/1.1".to_vec()];
        Arc::get_mut(&mut client_config).unwrap().alpn_protocols = vec![b"http/1.1".to_vec()];
        let (client, server) = tcp_pair().await;
        let server = async {
            let error = accept_with_install(server, server_config, |_, _, _| {
                Err(io::Error::other(INSTALL_FAILURE))
            })
            .await
            .expect_err("HTTP/1.1 ALPN must try installation without waiting for a request");
            assert_eq!(error.to_string(), INSTALL_FAILURE);
        };
        let client = async {
            let io = connect(client, client_config).await;
            assert_eq!(io.get_ref().1.alpn_protocol(), Some(b"http/1.1".as_slice()));
            // Send no HTTP bytes. A failed installation must close the socket.
            let (mut tcp, _) = io.into_inner();
            match tcp.read(&mut [0]).await {
                Ok(0) => {}
                Err(error) if error.kind() == io::ErrorKind::ConnectionReset => {}
                result => panic!("expected EOF or reset after failed kTLS install, got {result:?}"),
            }
        };
        timeout(TEST_TIMEOUT, async { tokio::join!(server, client) })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn tls13_stays_in_rustls_across_key_updates() {
        let (server_config, client_config) = configs(&rustls::version::TLS13, true);
        let (client, server) = tcp_pair().await;
        let server = async {
            let Accepted::Userspace(mut io, HttpProtocol::Auto) =
                accept(server, server_config).await.unwrap()
            else {
                panic!("TLS 1.3 must stay in rustls");
            };
            read_exact(&mut io, REQUEST).await;
            io.write_all(RESPONSE).await.unwrap();
            io.flush().await.unwrap();
            read_exact(&mut io, REQUEST).await;
            io.tls.get_mut().1.refresh_traffic_keys().unwrap();
            io.write_all(RESPONSE).await.unwrap();
            io.shutdown().await.unwrap();
        };
        let client = async {
            let mut io = connect(client, client_config).await;
            io.write_all(REQUEST).await.unwrap();
            read_exact(&mut io, RESPONSE).await;
            io.get_mut().1.refresh_traffic_keys().unwrap();
            io.write_all(REQUEST).await.unwrap();
            let mut response = Vec::new();
            io.read_to_end(&mut response).await.unwrap();
            assert_eq!(response, RESPONSE);
        };
        timeout(TEST_TIMEOUT, async { tokio::join!(server, client) })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn dropping_the_fence_replays_a_partial_ciphertext_header() {
        let (mut client, server) = tcp_pair().await;
        let mut io = RecordIo::new(server, true);
        let record = b"\x16\x03\x03\x00\x02AB";
        client.write_all(&record[..3]).await.unwrap();
        io.tcp.readable().await.unwrap();
        std::future::poll_fn(|cx| {
            let mut dst = [0; 8];
            assert!(
                Pin::new(&mut io)
                    .poll_read(cx, &mut ReadBuf::new(&mut dst))
                    .is_pending()
            );
            Poll::Ready(())
        })
        .await;
        assert!(!io.at_boundary());
        io.fenced = false;
        client.write_all(&record[3..]).await.unwrap();
        client.shutdown().await.unwrap();
        let mut out = Vec::new();
        timeout(TEST_TIMEOUT, io.read_to_end(&mut out))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(out, record);
    }

    #[derive(Clone, Copy)]
    enum CloseOrder {
        ServerFirst,
        ClientFirst,
        Truncated,
    }

    async fn real_kernel_exchange(close: CloseOrder) {
        let (server_config, client_config) = configs(&rustls::version::TLS12, true);
        let (client, server) = tcp_pair().await;
        let server = async {
            let Accepted::Kernel(mut io) = accept(server, server_config).await.unwrap() else {
                panic!("preflight passed but negotiated TLS 1.2 ChaCha20 did not offload");
            };
            read_exact(&mut io, REQUEST).await;
            for &byte in NEXT_RECORD {
                read_exact(&mut io, &[byte]).await;
            }
            io.write_all(RESPONSE).await.unwrap();
            match close {
                CloseOrder::ServerFirst => {}
                CloseOrder::ClientFirst => assert_eq!(io.read(&mut [0]).await.unwrap(), 0),
                CloseOrder::Truncated => {
                    let error = io.read(&mut [0]).await.unwrap_err();
                    assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
                    return;
                }
            }
            io.shutdown().await.unwrap();
            io.shutdown().await.unwrap();
        };
        let client = async {
            let mut io = connect(client, client_config).await;
            io.write_all(&REQUEST[..6]).await.unwrap();
            io.flush().await.unwrap();
            io.write_all(&REQUEST[6..]).await.unwrap();
            io.flush().await.unwrap();
            io.write_all(NEXT_RECORD).await.unwrap();
            read_exact(&mut io, RESPONSE).await;
            match close {
                CloseOrder::ServerFirst => {}
                CloseOrder::ClientFirst => io.shutdown().await.unwrap(),
                CloseOrder::Truncated => {
                    let (mut tcp, _) = io.into_inner();
                    tcp.shutdown().await.unwrap();
                    return;
                }
            }
            // Unlike raw TCP EOF, a TLS close_notify makes rustls return a clean zero-byte read.
            assert_eq!(io.read(&mut [0]).await.unwrap(), 0);
        };
        timeout(TEST_TIMEOUT, async { tokio::join!(server, client) })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn tls12_kernel_exchange_on_supported_hosts() {
        if probe().await {
            for close in [
                CloseOrder::ServerFirst,
                CloseOrder::ClientFirst,
                CloseOrder::Truncated,
            ] {
                real_kernel_exchange(close).await;
            }
        } else {
            eprintln!("kTLS TLS 1.2 ChaCha20 capability unavailable; kernel exchange not run");
        }
    }

    #[tokio::test]
    #[ignore = "requires Linux kTLS TLS 1.2 ChaCha20 in both directions"]
    async fn tls12_kernel_exchange_required() {
        assert!(probe().await, "real kTLS capability required for this test");
        for close in [
            CloseOrder::ServerFirst,
            CloseOrder::ClientFirst,
            CloseOrder::Truncated,
        ] {
            real_kernel_exchange(close).await;
        }
    }
}
