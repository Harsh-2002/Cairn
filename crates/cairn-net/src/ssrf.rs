//! The SSRF guard: an internal-address predicate plus the connect-time resolver that enforces it.

use std::future::Future;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use http::Uri;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::connect::dns::{GaiResolver, Name};
use tower_service::Service;

/// Policy for the guard: normally enforcing, but an operator running Cairn against storage on a
/// private network (an on-prem MinIO on `10.x`, say) can flip [`allow_internal`](Self::allow_internal)
/// on via `CAIRN_ALLOW_INTERNAL_ENDPOINTS=true`. It is a single `Copy` bool so validate-time and
/// connect-time always agree.
#[derive(Debug, Clone, Copy, Default)]
pub struct GuardConfig {
    /// When true the guard is disabled — every address is permitted. Default (`false`) is enforcing.
    pub allow_internal: bool,
}

impl GuardConfig {
    /// Construct a policy; `allow_internal == false` is the enforcing default.
    #[must_use]
    pub fn new(allow_internal: bool) -> Self {
        Self { allow_internal }
    }
}

#[derive(Debug, Clone, Copy)]
enum AddressPolicy {
    Standard(GuardConfig),
    PrivateLan,
}

impl AddressPolicy {
    fn blocks(self, ip: IpAddr) -> bool {
        match self {
            Self::Standard(cfg) => ip_is_internal(ip, &cfg),
            Self::PrivateLan => {
                // Admit only native RFC1918/ULA addresses in addition to public addresses.
                // Loopback, metadata, link-local and transition-address rules still apply.
                let private_lan = match ip {
                    IpAddr::V4(ip) => ip.is_private(),
                    IpAddr::V6(ip) => v6_in(ip, 0xfc00_u128 << 112, 7),
                };
                !private_lan && ip_is_internal(ip, &GuardConfig::default())
            }
        }
    }
}

/// An operator-trusted HTTPS origin used by a privately hosted integration.
#[derive(Debug, Clone)]
pub struct PrivateHttpsOrigin {
    host: String,
    port: u16,
}

impl PrivateHttpsOrigin {
    /// Extract the HTTPS origin, ignoring the URL path. Credentials and invalid ports are refused.
    #[must_use]
    pub fn from_uri(uri: &Uri) -> Option<Self> {
        let authority = uri.authority()?;
        let host = authority.host();
        if uri.scheme_str() != Some("https")
            || host.is_empty()
            || authority.as_str().contains(['@', '%'])
            || blocked_literal(uri, AddressPolicy::PrivateLan).is_some()
        {
            return None;
        }
        let port = if authority.as_str() == host {
            443
        } else {
            authority.port_u16().filter(|port| *port != 0)?
        };
        Some(Self {
            host: host.to_ascii_lowercase(),
            port,
        })
    }

    /// Check scheme, host and effective port, without consulting DNS.
    #[must_use]
    pub fn contains(&self, uri: &Uri) -> bool {
        Self::from_uri(uri)
            .is_some_and(|origin| origin.host == self.host && origin.port == self.port)
    }
}

/// Whether `ip` is an address Cairn refuses to dial (loopback, private, link-local, ULA,
/// unspecified, multicast, reserved/benchmarking IPv4, site-local, Teredo, documentation, and
/// IPv4-mapped/compatible/NAT64/6to4 forms of those). Returns `false` for
/// every address when [`GuardConfig::allow_internal`] is set.
///
/// This is the single source of truth for "internal"; both the connect-time [`GuardedResolver`] and
/// the validate-time [`validate_endpoint`] call it, so they can never disagree.
#[must_use]
pub fn ip_is_internal(ip: IpAddr, cfg: &GuardConfig) -> bool {
    if cfg.allow_internal {
        return false;
    }
    match ip {
        IpAddr::V4(v4) => ipv4_is_internal(v4),
        IpAddr::V6(v6) => ipv6_is_internal(v6),
    }
}

fn ipv4_is_internal(ip: Ipv4Addr) -> bool {
    ip.is_loopback()            // 127.0.0.0/8
        || ip.is_private()      // 10/8, 172.16/12, 192.168/16
        || ip.is_link_local()   // 169.254.0.0/16 (cloud metadata lives here)
        || ip.is_broadcast()    // 255.255.255.255
        || ip.is_documentation()// 192.0.2/24, 198.51.100/24, 203.0.113/24 (not real hosts)
        || ip.is_multicast()    // 224.0.0.0/4
        || v4_in(ip, [240, 0, 0, 0], 4) // 240.0.0.0/4 reserved (future use; includes broadcast)
        || v4_in(ip, [198, 18, 0, 0], 15) // 198.18.0.0/15 benchmarking
        || ip.octets()[0] == 0  // 0.0.0.0/8 "this network" (includes 0.0.0.0 unspecified)
        || v4_in(ip, [100, 64, 0, 0], 10) // 100.64.0.0/10 carrier-grade NAT
        || v4_in(ip, [192, 0, 0, 0], 24) // 192.0.0.0/24 IETF protocol assignments
}

fn ipv6_is_internal(ip: Ipv6Addr) -> bool {
    // Unwrap IPv4-mapped (`::ffff:a.b.c.d`) and the deprecated IPv4-compatible (`::a.b.c.d`) forms
    // and re-check as IPv4 — otherwise `::ffff:169.254.169.254` would sail past the v6 range checks
    // and reach the metadata service. `to_ipv4()` also covers the compatible range.
    if let Some(v4) = ip.to_ipv4_mapped().or_else(|| ip.to_ipv4())
        && ipv4_is_internal(v4)
    {
        return true;
    }
    ip.is_loopback()                        // ::1
        || ip.is_unspecified()              // ::
        || ip.is_multicast()                // ff00::/8
        || v6_in(ip, 0xfc00_u128 << 112, 7) // fc00::/7 unique local
        || v6_in(ip, 0xfe80_u128 << 112, 10) // fe80::/10 link-local
        || nat64_embeds_internal(ip) // 64:ff9b::/96 -> check the embedded IPv4
        || v6_in(ip, 0x0064_ff9b_0001_u128 << 80, 48) // 64:ff9b:1::/48 local-use NAT64
        || v6_in(ip, 0, 96)                 // ::/96 deprecated IPv4-compatible (and :: / ::1)
        || v6_in(ip, 0xfec0_u128 << 112, 10) // fec0::/10 deprecated site-local
        || v6_in(ip, 0x2001_0000_u128 << 96, 32) // 2001::/32 Teredo (tunnels to arbitrary v4)
        || v6_in(ip, 0x2001_0db8_u128 << 96, 32) // 2001:db8::/32 documentation
        || sixtofour_embeds_internal(ip) // 2002::/16 -> check the embedded IPv4
}

/// 2002::/16 (RFC 3056 6to4) embeds an IPv4 address in bits 16..48; a 6to4 address wrapping an
/// internal v4 is the same bypass as an IPv4-mapped one, so check the embedded octets.
fn sixtofour_embeds_internal(ip: Ipv6Addr) -> bool {
    if !v6_in(ip, 0x2002_u128 << 112, 16) {
        return false;
    }
    let v4 = Ipv4Addr::from(((u128::from(ip) >> 80) & 0xffff_ffff) as u32);
    ipv4_is_internal(v4)
}

/// 64:ff9b::/96 (RFC 6052 NAT64) embeds an IPv4 address in its low 32 bits; a NAT64 prefix pointing
/// at an internal v4 is the same bypass as an IPv4-mapped address, so check the embedded octets.
fn nat64_embeds_internal(ip: Ipv6Addr) -> bool {
    let nat64 = 0x0064_ff9b_u128 << 96;
    if !v6_in(ip, nat64, 96) {
        return false;
    }
    let v4 = Ipv4Addr::from((u128::from(ip) & 0xffff_ffff) as u32);
    ipv4_is_internal(v4)
}

fn v4_in(ip: Ipv4Addr, net: [u8; 4], prefix: u32) -> bool {
    let ip = u32::from(ip);
    let net = u32::from(Ipv4Addr::new(net[0], net[1], net[2], net[3]));
    let mask = if prefix == 0 {
        0
    } else {
        u32::MAX << (32 - prefix)
    };
    (ip & mask) == (net & mask)
}

fn v6_in(ip: Ipv6Addr, net: u128, prefix: u32) -> bool {
    let ip = u128::from(ip);
    let mask = if prefix == 0 {
        0
    } else {
        u128::MAX << (128 - prefix)
    };
    (ip & mask) == (net & mask)
}

/// A DNS resolver that wraps the standard [`GaiResolver`] and rejects a lookup whose result set
/// contains **any** blocked address (see [`ip_is_internal`]). Rejecting the whole set — rather than
/// filtering out the internal entries and connecting to the rest — is deliberate: a hostname that
/// resolves to a mix of public and internal addresses is itself an attack signature, and
/// happy-eyeballs could otherwise still land on the internal one.
///
/// Because hyper's connector runs this on **every** dial (initial connect, redirect, reconnect), it
/// is the layer that defeats DNS rebinding: it checks the exact addresses the connection will use,
/// not a resolution taken earlier at validation time.
#[derive(Debug, Clone)]
pub struct GuardedResolver {
    inner: GaiResolver,
    policy: AddressPolicy,
}

impl GuardedResolver {
    /// Wrap a fresh [`GaiResolver`] with the given policy.
    #[must_use]
    pub fn new(cfg: GuardConfig) -> Self {
        Self::with_policy(AddressPolicy::Standard(cfg))
    }

    fn with_policy(policy: AddressPolicy) -> Self {
        Self {
            inner: GaiResolver::new(),
            policy,
        }
    }
}

impl Service<Name> for GuardedResolver {
    type Response = std::vec::IntoIter<SocketAddr>;
    type Error = io::Error;
    type Future = Pin<Box<dyn Future<Output = io::Result<Self::Response>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Service::poll_ready(&mut self.inner, cx)
    }

    fn call(&mut self, name: Name) -> Self::Future {
        let policy = self.policy;
        let host = name.as_str().to_owned();
        let lookup = Service::call(&mut self.inner, name);
        Box::pin(async move {
            let addrs: Vec<SocketAddr> = lookup.await?.collect();
            for addr in &addrs {
                if policy.blocks(addr.ip()) {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!(
                            "refused outbound connection to {host}: resolves to blocked internal \
                             address {}",
                            addr.ip()
                        ),
                    ));
                }
            }
            Ok(addrs.into_iter())
        })
    }
}

/// An HTTP connector that enforces the outbound-address policy for both kinds of Hyper dial:
///
/// - IP-literal URI hosts are checked here, before delegating to [`HttpConnector`].
/// - Hostnames are checked by the inner [`GuardedResolver`] after DNS resolution.
///
/// Hyper may connect an IP-literal URI without invoking its DNS resolver. Keeping this URI-level
/// wrapper outside the resolver closes that seam while retaining the resolver's DNS-rebinding
/// protection for hostnames.
#[derive(Debug, Clone)]
pub struct GuardedHttpConnector {
    inner: HttpConnector<GuardedResolver>,
    policy: AddressPolicy,
    private_origin: Option<PrivateHttpsOrigin>,
}

impl GuardedHttpConnector {
    /// Build a connector using the same policy for literal-host and DNS-result checks.
    #[must_use]
    pub fn new(cfg: GuardConfig) -> Self {
        Self::with_policy(AddressPolicy::Standard(cfg), None)
    }

    /// Allow RFC1918/ULA dials only for the given HTTPS origin, without a shared bypass.
    ///
    /// The caller must wrap this connector with ordinary HTTPS certificate validation.
    #[must_use]
    pub fn for_private_https_origin(origin: PrivateHttpsOrigin) -> Self {
        Self::with_policy(AddressPolicy::PrivateLan, Some(origin))
    }

    fn with_policy(policy: AddressPolicy, private_origin: Option<PrivateHttpsOrigin>) -> Self {
        let mut inner = HttpConnector::new_with_resolver(GuardedResolver::with_policy(policy));
        // The rustls wrapper handles TLS on top of this connector.
        inner.enforce_http(false);
        Self {
            inner,
            policy,
            private_origin,
        }
    }

    /// Set the TCP connection deadline enforced by the underlying Hyper connector.
    ///
    /// This remains separate from a caller's response-head deadline: connecting and waiting for
    /// the remote application to produce headers are distinct failure modes.
    pub fn set_connect_timeout(&mut self, timeout: Option<Duration>) {
        self.inner.set_connect_timeout(timeout);
    }
}

impl Service<Uri> for GuardedHttpConnector {
    type Response = <HttpConnector<GuardedResolver> as Service<Uri>>::Response;
    type Error = io::Error;
    type Future = Pin<Box<dyn Future<Output = io::Result<Self::Response>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Service::poll_ready(&mut self.inner, cx).map_err(io::Error::other)
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        if self
            .private_origin
            .as_ref()
            .is_some_and(|origin| !origin.contains(&uri))
        {
            return Box::pin(async {
                Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "outbound connection is outside the trusted HTTPS origin",
                ))
            });
        }
        if let Some((host, ip)) = blocked_literal(&uri, self.policy) {
            return Box::pin(async move {
                Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("refused outbound connection to {host}: blocked internal address {ip}"),
                ))
            });
        }

        let connect = Service::call(&mut self.inner, uri);
        Box::pin(async move { connect.await.map_err(io::Error::other) })
    }
}

/// Build a [`GuardedHttpConnector`], ready to be handed to
/// `hyper_rustls::HttpsConnectorBuilder::…wrap_connector(…)`.
#[must_use]
pub fn guarded_http_connector(cfg: GuardConfig) -> GuardedHttpConnector {
    GuardedHttpConnector::new(cfg)
}

/// The validate-time layer: reject `endpoint` at configuration time if its host is an **IP literal**
/// that is internal (e.g. `http://127.0.0.1:9000`, `https://169.254.169.254`, `http://[::1]`). This
/// gives immediate, operator-facing feedback for the common SSRF attempt without touching DNS — so it
/// is synchronous and adds no network dependency or latency to a config write, and keeps the control
/// plane's unit tests hermetic.
///
/// It deliberately does **not** resolve hostnames: a hostname that maps to an internal address is
/// stopped by [`GuardedResolver`] at connect time (which also defeats DNS rebinding). Validate-time is
/// defence-in-depth/UX; the connector is the guarantee.
///
/// # Errors
/// [`SsrfError::Blocked`] if the host is an internal IP literal. A hostname, a hostless URL, or an
/// unparseable one returns `Ok` here (not this layer's concern — the connector and the caller's own
/// field validation cover those).
pub fn validate_endpoint(endpoint: &str, cfg: &GuardConfig) -> Result<(), SsrfError> {
    if cfg.allow_internal {
        return Ok(());
    }
    let Ok(uri) = endpoint.parse::<http::Uri>() else {
        return Ok(());
    };
    if let Some((host, ip)) = blocked_literal(&uri, AddressPolicy::Standard(*cfg)) {
        return Err(SsrfError::Blocked { host, ip });
    }
    Ok(())
}

/// Return the blocked literal host and parsed address, or `None` for a hostname/public literal.
/// Both validate-time feedback and the connect-time wrapper use this helper, so the two checks
/// cannot drift.
fn blocked_literal(uri: &Uri, policy: AddressPolicy) -> Option<(String, IpAddr)> {
    let raw_host = uri.host()?;
    // `Uri::host()` keeps the brackets on an IPv6 literal (`[::1]`); strip them before parsing.
    let host = raw_host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(raw_host);
    let ip = host.parse::<IpAddr>().ok()?;
    policy.blocks(ip).then(|| (host.to_owned(), ip))
}

/// A validate-time SSRF rejection.
#[derive(Debug, thiserror::Error)]
pub enum SsrfError {
    /// The endpoint's host is a blocked internal IP literal.
    #[error(
        "endpoint {host} is a blocked internal address ({ip}); \
         set CAIRN_ALLOW_INTERNAL_ENDPOINTS=true to allow it"
    )]
    Blocked {
        /// The endpoint host.
        host: String,
        /// The blocked address.
        ip: IpAddr,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    fn enforce() -> GuardConfig {
        GuardConfig::new(false)
    }

    fn internal(s: &str) -> bool {
        ip_is_internal(s.parse().unwrap(), &enforce())
    }

    #[test]
    fn blocks_the_ipv4_internal_ranges() {
        for s in [
            "127.0.0.1",
            "127.1.2.3",
            "10.0.0.5",
            "172.16.0.1",
            "172.31.255.255",
            "192.168.1.1",
            "169.254.169.254", // cloud metadata
            "0.0.0.0",
            "0.1.2.3",
            "100.64.0.1", // CGNAT
            "192.0.0.1",  // IETF protocol
            "255.255.255.255",
            "224.0.0.1",  // multicast
            "198.18.0.1", // benchmarking 198.18.0.0/15
            "198.19.255.254",
            "240.0.0.1", // reserved 240.0.0.0/4
            "250.1.2.3",
        ] {
            assert!(internal(s), "{s} should be blocked");
        }
    }

    #[test]
    fn allows_public_ipv4() {
        // Includes the just-outside-range neighbours of 172.16/12 to prove the mask is exact.
        for s in [
            "8.8.8.8",
            "1.1.1.1",
            "93.184.216.34",
            "172.15.0.1",
            "172.32.0.1",
            "198.17.255.255", // just below 198.18.0.0/15
            "198.20.0.1",     // just above 198.18.0.0/15
        ] {
            assert!(!internal(s), "{s} should be allowed");
        }
    }

    #[test]
    fn blocks_ipv6_internal_and_mapped_forms() {
        for s in [
            "::1",                                  // loopback
            "::",                                   // unspecified
            "fc00::1",                              // ULA
            "fd12:3456::1",                         // ULA
            "fe80::1",                              // link-local
            "ff02::1",                              // multicast
            "::ffff:127.0.0.1",                     // IPv4-mapped loopback
            "::ffff:169.254.169.254",               // IPv4-mapped metadata — the classic bypass
            "::ffff:10.0.0.1",                      // IPv4-mapped private
            "64:ff9b::7f00:1",                      // NAT64 embedding 127.0.0.1
            "64:ff9b::a9fe:a9fe",                   // NAT64 embedding 169.254.169.254
            "64:ff9b:1::808:808",                   // local-use NAT64, blocked outright
            "2002:7f00:1::",                        // 6to4 embedding 127.0.0.1
            "2002:a9fe:a9fe::1",                    // 6to4 embedding 169.254.169.254
            "2001:0:4136:e378:8000:63bf:3fff:fdd2", // Teredo
            "fec0::1",                              // deprecated site-local
            "feff::1",                              // top of fec0::/10
            "2001:db8::1",                          // documentation
            "::8.8.8.8",                            // deprecated IPv4-compatible, blocked outright
            "::808:808",                            // same, compact form
        ] {
            assert!(internal(s), "{s} should be blocked");
        }
    }

    #[test]
    fn allows_public_ipv6_and_public_mapped() {
        for s in [
            "2606:4700:4700::1111", // public (Cloudflare)
            "2001:4860:4860::8888", // public (Google)
            "::ffff:8.8.8.8",       // IPv4-mapped public
            "64:ff9b::8080:8080",   // NAT64 embedding 128.128.128.128 (public)
            "2002:0808:0808::",     // 6to4 embedding 8.8.8.8 (public)
            "2001:1::1",            // just outside Teredo 2001::/32
            "2001:db9::1",          // just outside the documentation prefix
            "64:ff9b:2::1",         // just outside the local-use NAT64 /48
            "fe00::1",              // outside fec0::/10 (and fe80::/10)
        ] {
            assert!(!internal(s), "{s} should be allowed");
        }
    }

    #[test]
    fn escape_hatch_allows_everything() {
        let permissive = GuardConfig::new(true);
        for s in ["127.0.0.1", "169.254.169.254", "::1", "::ffff:10.0.0.1"] {
            assert!(!ip_is_internal(s.parse().unwrap(), &permissive));
        }
    }

    #[test]
    fn validate_endpoint_rejects_literal_internal() {
        for ep in [
            "http://127.0.0.1:9000",
            "https://169.254.169.254",
            "http://[::1]:7373",
            "http://[::ffff:10.0.0.1]:80",
        ] {
            let err = validate_endpoint(ep, &enforce()).unwrap_err();
            assert!(matches!(err, SsrfError::Blocked { .. }), "{ep} -> {err:?}");
        }
    }

    #[test]
    fn validate_endpoint_allows_public_literal_and_hostnames() {
        // Public IP literals pass; hostnames are deferred to the connect-time resolver (Ok here).
        for ep in [
            "https://8.8.8.8",
            "https://peer.example.com:9000",
            "http://minio.internal:9000",
        ] {
            assert!(validate_endpoint(ep, &enforce()).is_ok(), "{ep}");
        }
    }

    #[test]
    fn validate_endpoint_escape_hatch() {
        let permissive = GuardConfig::new(true);
        assert!(validate_endpoint("http://127.0.0.1:9000", &permissive).is_ok());
    }

    /// Regression for CAIRN-AUD-039: Hyper may skip DNS resolution for an IP-literal URI. Calling
    /// the actual connector service must therefore fail immediately for both address families,
    /// without relying on `validate_endpoint` having run earlier.
    #[test]
    fn connector_rejects_ipv4_and_ipv6_literals_before_delegation() {
        for endpoint in [
            "http://127.0.0.1:7373/",
            "http://169.254.169.254/latest/meta-data/",
            "http://[::1]:7373/",
            "http://[::ffff:10.0.0.1]:7373/",
        ] {
            let mut connector = guarded_http_connector(enforce());
            let future = Service::call(&mut connector, endpoint.parse().unwrap());
            let mut future = std::pin::pin!(future);
            let mut cx = Context::from_waker(std::task::Waker::noop());
            let Poll::Ready(result) = Future::poll(future.as_mut(), &mut cx) else {
                panic!("{endpoint} was delegated instead of being rejected synchronously");
            };
            let error = result.expect_err("internal literal must be rejected");
            assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
            assert!(
                error.to_string().contains("blocked internal address"),
                "{endpoint}: {error}"
            );
        }
    }

    #[test]
    fn private_https_origin_makes_only_rfc1918_and_ula_address_exceptions() {
        for addr in ["10.1.3.7", "172.16.0.3", "192.168.1.5", "fd12::5"] {
            let addr = addr.parse().unwrap();
            assert!(AddressPolicy::Standard(enforce()).blocks(addr));
            assert!(!AddressPolicy::PrivateLan.blocks(addr));
        }
        for addr in [
            "127.0.0.1",
            "169.254.169.254",
            "::1",
            "fe80::1",
            "::ffff:169.254.169.254",
        ] {
            assert!(
                AddressPolicy::PrivateLan.blocks(addr.parse().unwrap()),
                "{addr}"
            );
        }
        let origin =
            PrivateHttpsOrigin::from_uri(&"https://Id.Example/realm/cairn".parse().unwrap())
                .expect("an HTTPS issuer can supply an origin");
        assert!(origin.contains(&"https://id.example:443/token".parse().unwrap()));
        for endpoint in [
            "https://id.example:8443/token",
            "http://id.example/token",
            "https://other.example/token",
        ] {
            let mut connector = GuardedHttpConnector::for_private_https_origin(origin.clone());
            let future = Service::call(&mut connector, endpoint.parse().unwrap());
            let mut future = std::pin::pin!(future);
            let mut cx = Context::from_waker(std::task::Waker::noop());
            let Poll::Ready(result) = Future::poll(future.as_mut(), &mut cx) else {
                panic!("{endpoint} was delegated instead of being rejected synchronously");
            };
            assert_eq!(result.unwrap_err().kind(), io::ErrorKind::PermissionDenied);
        }
    }
}
