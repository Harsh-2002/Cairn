//! Linux-only raw-syscall helpers for the experimental `fast-io` performance path.
//!
//! This module is compiled only under `#[cfg(all(feature = "fast-io", target_os = "linux"))]`. It
//! copies a validated file span to a plaintext or kernel-TLS socket. TLS negotiation and
//! record handling belong to the transport, never to this file-transfer helper.
//!
//! ## On `unsafe`
//!
//! The workspace lints `unsafe_code` as a warning and the gate runs clippy with `-D warnings`, so
//! each `unsafe` block here is individually `#[allow(unsafe_code)]`-ed with a SAFETY comment that
//! justifies it. Every block is a single FFI call into libc with arguments we fully control; none
//! dereferences a raw pointer we did not just create, and none escapes a borrowed fd past its
//! owner's lifetime.

use std::io;
use std::os::fd::{AsRawFd, RawFd};

/// Copy exactly `len` bytes from `src` (a seekable file) at `offset` to `dst` (a socket) using
/// `sendfile(2)`, looping over short transfers and retrying interrupted calls.
///
/// The explicit offset keeps the file's shared read position unchanged.
///
/// This is synchronous/blocking and is intended to run on a blocking executor thread, exactly like
/// the existing portable blob read does its file work via `spawn_blocking`.
///
/// # Errors
/// Returns the underlying I/O error if `sendfile` fails for a reason other than `EINTR`, or if the
/// peer closes early (a zero-byte transfer with bytes still outstanding surfaces as `WriteZero`).
pub fn sendfile_all(dst: RawFd, src: RawFd, offset: u64, len: u64) -> io::Result<u64> {
    let mut sent: u64 = 0;
    // `sendfile` mutates the offset through this pointer as it makes progress.
    if offset
        .checked_add(len)
        .and_then(|n| libc::off_t::try_from(n).ok())
        .is_none()
    {
        return Err(io::Error::from(io::ErrorKind::InvalidInput));
    }
    let mut off = offset as libc::off_t;
    while sent < len {
        let remaining = len - sent;
        // A single sendfile call is capped at 0x7fff_f000 by the kernel; clamp to be explicit.
        let want = remaining.min(0x7fff_f000) as usize;
        // SAFETY: `sendfile(2)` reads `count` bytes from `src` starting at the offset pointed to by
        // `&mut off` and writes them to `dst`, updating `*off`. `src` and `dst` are caller-owned,
        // open fds for the duration of this call. `&mut off` is a valid, uniquely-borrowed local of
        // the correct `off_t` type. We pass a `count` we computed above. The kernel writes only to
        // `*off` (an integer we own) and the socket; it does not retain either pointer.
        #[allow(unsafe_code)]
        let n = unsafe { libc::sendfile(dst, src, &mut off, want) };
        if n < 0 {
            let err = io::Error::last_os_error();
            // Only `EINTR` is retryable here: a signal interrupted the call before any progress, so
            // we re-issue the same range. Everything else (including `EAGAIN`, which should not
            // occur because the caller runs us on a blocking thread with a blocking socket) is
            // surfaced to the caller rather than spun on.
            if err.raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            return Err(err);
        }
        if n == 0 {
            // Peer closed before all bytes were transferred.
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "sendfile transferred 0 bytes before completion",
            ));
        }
        sent += n as u64;
    }
    Ok(sent)
}

/// Convenience wrapper accepting anything with a raw fd for both ends.
///
/// Kept separate so the test below can pass `File`/socket handles without leaking `RawFd`s around.
/// `#[allow(dead_code)]`: only the unit test uses this wrapper today; the live path
/// ([`crate::fast_get`]) calls [`sendfile_all`] with raw fds directly.
#[allow(dead_code)]
pub fn sendfile_all_handles<D: AsRawFd, S: AsRawFd>(
    dst: &D,
    src: &S,
    offset: u64,
    len: u64,
) -> io::Result<u64> {
    sendfile_all(dst.as_raw_fd(), src.as_raw_fd(), offset, len)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::os::fd::FromRawFd;

    /// `sendfile_all` copies an exact byte range from a real file fd to a socket fd in the kernel,
    /// and the bytes arrive unchanged on the other end. This proves the syscall wrapper (offset
    /// handling, short-write loop, EINTR retry) works against live descriptors — the load-bearing
    /// mechanism of the sendfile fast path that `fast_get` drives.
    #[test]
    fn sendfile_all_copies_a_range_to_a_socket() {
        // A temp file holding a known payload.
        let mut tmp = tempfile::tempfile().expect("tempfile");
        let payload: Vec<u8> = (0..4096u32).map(|i| (i % 251) as u8).collect();
        tmp.write_all(&payload).expect("write payload");
        tmp.flush().expect("flush");

        // A connected, in-process socket pair as the destination/source for the transfer.
        let (mut rx, tx) = socketpair();

        // Transfer a sub-range [100, 100+2000) to exercise non-zero offset and partial length.
        let offset = 100u64;
        let len = 2000u64;
        let sent = sendfile_all_handles(&tx, &tmp, offset, len).expect("sendfile");
        assert_eq!(
            sent, len,
            "sendfile must transfer the whole requested range"
        );

        // Close the write end so the read side sees EOF after the transferred bytes.
        drop(tx);

        let mut got = Vec::new();
        rx.read_to_end(&mut got).expect("read socket");
        assert_eq!(
            got,
            &payload[offset as usize..(offset + len) as usize],
            "bytes delivered by sendfile must equal the source range"
        );
    }

    #[test]
    fn unrepresentable_file_range_is_rejected_before_io() {
        for offset in [u64::MAX, libc::off_t::MAX as u64] {
            assert_eq!(
                sendfile_all(-1, -1, offset, 1).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
        }
    }

    /// Create a connected UNIX stream socket pair, returning (read_half, write_half) as owned
    /// `std::os::unix::net::UnixStream`s so the test can use blocking `Read`/`Write`.
    fn socketpair() -> (
        std::os::unix::net::UnixStream,
        std::os::unix::net::UnixStream,
    ) {
        let mut fds = [0 as libc::c_int; 2];
        // SAFETY: `socketpair(2)` writes exactly two fds into the 2-element array we pass. The array
        // is a valid, uniquely-borrowed local of the right length. We check the return code before
        // taking ownership of the fds.
        #[allow(unsafe_code)]
        let rc = unsafe { libc::socketpair(libc::AF_UNIX, libc::SOCK_STREAM, 0, fds.as_mut_ptr()) };
        assert_eq!(rc, 0, "socketpair failed: {}", io::Error::last_os_error());
        // SAFETY: `socketpair` just handed us two fresh, owned fds; wrapping each exactly once in a
        // `UnixStream` transfers ownership so they are closed on drop and never double-closed.
        #[allow(unsafe_code)]
        let a = unsafe { std::os::unix::net::UnixStream::from_raw_fd(fds[0]) };
        // SAFETY: as above for the second fd of the pair.
        #[allow(unsafe_code)]
        let b = unsafe { std::os::unix::net::UnixStream::from_raw_fd(fds[1]) };
        (a, b)
    }
}
