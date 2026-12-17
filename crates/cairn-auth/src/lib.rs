//! `cairn-auth` — the authenticator chain (ARCH 14). It composes the Bearer, SigV4 header,
//! SigV4 presigned, and (debug-only) development schemes into an ordered chain whose first
//! applicable outcome decides. SigV4 and Bearer verification live here; the streaming
//! chunk-signature primitives are consumed by the ingest decoder in `cairn-protocol`.

#![forbid(unsafe_code)]

mod bearer;
mod cache;
mod chunked;
mod crypto_util;
mod sigv4;

pub use bearer::{encode_bearer_token, hash_bearer_secret, hash_session_token, parse_bearer};
pub use cache::AuthCache;
mod oidc_signature;
pub use chunked::{chunk_string_to_sign, next_chunk_signature, streaming_signing_key};
pub use crypto_util::{sha256_hex, uri_encode};
pub use oidc_signature::{OidcAlgorithm, oidc_random_bytes};
pub use sigv4::{
    ParsedSig, PresignRequest, canonical_request, compute_signature, mint_presigned, signing_key,
    string_to_sign,
};

use async_trait::async_trait;
use cache::{CachedBearer, CachedSigv4};
use cairn_types::auth::{
    AuthMethod, AuthOutcome, ChunkSigningContext, Principal, RequestView, Role,
};
use cairn_types::crypto::Nonce;
use cairn_types::error::AuthError;
use cairn_types::id::UserId;
use cairn_types::time::Timestamp;
use cairn_types::traits::{Authenticator, Clock, Crypto, MetadataStore};
use std::sync::Arc;
use zeroize::Zeroizing;

/// The composed authenticator chain. Holds the metadata store (for credential lookup), the
/// crypto facility (to decrypt SigV4 secrets), the clock (for skew validation), and the
/// short-lived authentication cache (credential + parsed-policy memoization, ARCH 30).
#[derive(Clone)]
pub struct AuthChain {
    meta: Arc<dyn MetadataStore>,
    crypto: Arc<dyn Crypto>,
    clock: Arc<dyn Clock>,
    cache: Arc<AuthCache>,
    dev_enabled: bool,
}

impl std::fmt::Debug for AuthChain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthChain")
            .field("dev_enabled", &self.dev_enabled)
            .field("cache", &self.cache)
            .finish_non_exhaustive()
    }
}

impl AuthChain {
    /// Build a chain. `dev_enabled` only has effect when the crate is built with the `dev-auth`
    /// feature (release builds compile the bypass out entirely). `cache` memoizes the per-request
    /// credential lookup and parsed identity policy; pass an [`AuthCache`] with a zero TTL to
    /// disable it.
    pub fn new(
        meta: Arc<dyn MetadataStore>,
        crypto: Arc<dyn Crypto>,
        clock: Arc<dyn Clock>,
        cache: Arc<AuthCache>,
        dev_enabled: bool,
    ) -> Self {
        Self {
            meta,
            crypto,
            clock,
            cache,
            dev_enabled,
        }
    }

    /// The SigV4 identity for `access_key_id`, preferring the cache and falling back to a metadata
    /// read. Returns `None` for an unknown or inactive key (the caller maps that to `UnknownKey`).
    /// Only active users are cached; deactivation is handled by the shared epoch invalidation.
    async fn sigv4_creds(&self, access_key_id: &str) -> Option<CachedSigv4> {
        if let Some(c) = self.cache.get_sigv4(access_key_id) {
            return Some(c);
        }
        let observed = self.cache.observe_epoch();
        let fetched = match self.meta.user_by_sigv4_key(access_key_id).await {
            Ok(Some(c)) if c.user.is_active => c,
            _ => return None,
        };
        let cached = CachedSigv4 {
            user_id: fetched.user.id,
            display_name: fetched.user.display_name,
            role: fetched.user.role,
            secret_ciphertext: fetched.secret_ciphertext,
            secret_nonce: fetched.secret_nonce,
        };
        self.cache
            .put_sigv4(access_key_id, cached.clone(), observed);
        Some(cached)
    }

    /// The Bearer identity for `access_key_id`, preferring the cache. Returns `None` for an unknown
    /// or inactive key. Only active users are cached.
    async fn bearer_creds(&self, access_key_id: &str) -> Option<CachedBearer> {
        if let Some(c) = self.cache.get_bearer(access_key_id) {
            return Some(c);
        }
        let observed = self.cache.observe_epoch();
        let fetched = match self.meta.user_by_bearer_key(access_key_id).await {
            Ok(Some(c)) if c.user.is_active => c,
            _ => return None,
        };
        let cached = CachedBearer {
            user_id: fetched.user.id,
            display_name: fetched.user.display_name,
            role: fetched.user.role,
            secret_hash: fetched.secret_hash,
        };
        self.cache
            .put_bearer(access_key_id, cached.clone(), observed);
        Some(cached)
    }

    async fn verify_sigv4_header(&self, view: &RequestView<'_>, header: &str) -> AuthOutcome {
        let Some(parsed) = sigv4::parse_authorization_header(header) else {
            return AuthOutcome::Denied(AuthError::Malformed);
        };
        if let Some(creds) = self.sigv4_creds(&parsed.access_key_id).await {
            // Decrypt the sealed secret per request (the plaintext is never cached) and re-derive
            // the signing key inside `verify_header`, so the math is unchanged by caching.
            let secret = match self
                .crypto
                .open(&creds.secret_ciphertext, &Nonce(creds.secret_nonce.clone()))
            {
                // `open` hands back the plaintext already in a zeroizing buffer; wrap the derived
                // String too so the secret is scrubbed promptly (F-15), never lingering in freed heap.
                Ok(s) => s,
                Err(_) => return AuthOutcome::Denied(AuthError::UnknownKey),
            };
            let secret = Zeroizing::new(String::from_utf8_lossy(&secret).into_owned());
            return match sigv4::verify_header(view, &parsed, &secret, self.clock.now()) {
                Ok(auth) => AuthOutcome::Authenticated(sigv4::principal(
                    creds.user_id,
                    creds.display_name,
                    parsed.access_key_id,
                    creds.role,
                    auth.method,
                    auth.chunk_signing,
                )),
                Err(e) => AuthOutcome::Denied(e),
            };
        }
        // Not a long-lived user key — try an STS-style temporary session credential. The session
        // token comes from the `X-Amz-Security-Token` header (which the SDK includes in SignedHeaders,
        // so it is bound by the signature too).
        let now = self.clock.now();
        if let Some(out) = self
            .authenticate_session(
                &parsed.access_key_id,
                view.header("x-amz-security-token"),
                now,
                |secret| {
                    sigv4::verify_header(view, &parsed, secret, now)
                        .map(|a| (a.method, a.chunk_signing))
                },
            )
            .await
        {
            return out;
        }
        AuthOutcome::Denied(AuthError::UnknownKey)
    }

    async fn verify_sigv4_presigned(&self, view: &RequestView<'_>) -> AuthOutcome {
        let Some((parsed, expires)) = sigv4::parse_presigned(view.query) else {
            return AuthOutcome::Denied(AuthError::Malformed);
        };
        if let Some(creds) = self.sigv4_creds(&parsed.access_key_id).await {
            let secret = match self
                .crypto
                .open(&creds.secret_ciphertext, &Nonce(creds.secret_nonce.clone()))
            {
                Ok(s) => s,
                Err(_) => return AuthOutcome::Denied(AuthError::UnknownKey),
            };
            let secret = Zeroizing::new(String::from_utf8_lossy(&secret).into_owned());
            return match sigv4::verify_presigned(view, &parsed, expires, &secret, self.clock.now())
            {
                // Presigned requests sign a fixed payload hash (`UNSIGNED-PAYLOAD`); they never
                // carry a streaming chunk chain, so there is no signed-streaming context.
                Ok(method) => AuthOutcome::Authenticated(sigv4::principal(
                    creds.user_id,
                    creds.display_name,
                    parsed.access_key_id,
                    creds.role,
                    method,
                    None,
                )),
                Err(e) => AuthOutcome::Denied(e),
            };
        }
        // A presigned session URL carries the token as the `X-Amz-Security-Token` query parameter,
        // which is part of the signed canonical query string.
        let now = self.clock.now();
        let token = sigv4::find_query(view.query, "X-Amz-Security-Token");
        if let Some(out) = self
            .authenticate_session(&parsed.access_key_id, token.as_deref(), now, |secret| {
                sigv4::verify_presigned(view, &parsed, expires, secret, now).map(|m| (m, None))
            })
            .await
        {
            return out;
        }
        AuthOutcome::Denied(AuthError::UnknownKey)
    }

    /// Validate an STS-style temporary session credential and build a **least-privilege** principal.
    /// Returns `None` only when `access_key_id` is not a session credential at all (the caller then
    /// denies as an unknown key); once a row is found every failure is a fail-closed `Denied`.
    ///
    /// Fail-closed checks, in order: the `X-Amz-Security-Token` must be present and hash-match
    /// (constant-time); the parent account must still be active; the credential must not have
    /// expired; the sealed secret must decrypt; the SigV4 signature must verify. The resulting
    /// principal carries the parent's identity (for ownership + audit) but is marked `is_session`
    /// (no owner/admin short-circuit) with role capped to `Member`, governed solely by its scoped
    /// inline policy — a stored policy that no longer parses denies authentication.
    async fn authenticate_session(
        &self,
        access_key_id: &str,
        presented_token: Option<&str>,
        now: Timestamp,
        verify: impl FnOnce(&str) -> Result<(AuthMethod, Option<ChunkSigningContext>), AuthError>,
    ) -> Option<AuthOutcome> {
        let creds = match self.meta.user_by_session_key(access_key_id).await {
            Ok(Some(c)) => c,
            // Not a session key (or a transient lookup error): fall through to "unknown key".
            _ => return None,
        };
        let Some(token) = presented_token else {
            return Some(AuthOutcome::Denied(AuthError::Malformed));
        };
        if !self.crypto.ct_eq(
            hash_session_token(token).as_bytes(),
            creds.session_token_hash.as_bytes(),
        ) {
            return Some(AuthOutcome::Denied(AuthError::SignatureMismatch));
        }
        if !creds.parent_is_active {
            return Some(AuthOutcome::Denied(AuthError::UnknownKey));
        }
        if creds.expires_at <= now {
            return Some(AuthOutcome::Denied(AuthError::Expired));
        }
        let secret = match self
            .crypto
            .open(&creds.secret_ciphertext, &Nonce(creds.secret_nonce.clone()))
        {
            // `open` already returns a zeroizing buffer; scrub the derived String too (F-15).
            Ok(s) => Zeroizing::new(String::from_utf8_lossy(&s).into_owned()),
            Err(_) => return Some(AuthOutcome::Denied(AuthError::UnknownKey)),
        };
        let (method, chunk_signing) = match verify(&secret) {
            Ok(v) => v,
            Err(e) => return Some(AuthOutcome::Denied(e)),
        };
        // The scoped inline policy is the session's effective identity policy. A stored doc that no
        // longer parses is an integrity failure: deny authentication rather than converting it to
        // absence. `attach_policy` will NOT load the parent's policy for a session, so the session
        // can never widen beyond what its own policy grants.
        let user_policy = match creds.inline_policy.as_deref() {
            Some(raw) => match cairn_authz::parse_user_policy(raw) {
                Ok(policy) => Some(Arc::new(policy)),
                Err(e) => {
                    tracing::warn!(
                        access_key_id,
                        error = ?e,
                        "refusing session with malformed stored inline policy"
                    );
                    return Some(AuthOutcome::Denied(AuthError::PolicyUnavailable));
                }
            },
            None => None,
        };
        Some(AuthOutcome::Authenticated(Principal {
            user_id: creds.parent_user_id,
            display_name: creds.parent_display_name,
            access_key_id: access_key_id.to_owned(),
            // Capped: a session is never an administrator, so authorization always evaluates the
            // scoped policy rather than short-circuiting.
            role: Role::Member,
            method,
            chunk_signing,
            user_policy,
            is_session: true,
        }))
    }

    /// Authenticate an AWS-STS request (`AssumeRole`/`GetSessionToken`, ARCH 14) signed with the
    /// credential-scope service `sts`. Deliberately **separate** from [`Self::authenticate`]: the
    /// generic chain hard-rejects a non-`s3` scope (and must keep doing so), and STS minting must be
    /// genuinely signed by a **long-term** key.
    ///
    /// Fail-closed and narrow by construction:
    /// - resolves the key via [`Self::sigv4_creds`] **only** — a `CAIRNTMP…` session key lives in
    ///   `user_by_session_key`, never consulted here, so it returns `None` → `Denied(UnknownKey)`.
    ///   There is no credential chaining (you cannot mint a session from a session).
    /// - **no dev bypass** — STS is always verified against a real signature.
    /// - the signature is verified with `expected_service = "sts"` and the payload hash bound to the
    ///   caller-supplied `body_sha256_hex` (the hash of the buffered form body), so `Action`,
    ///   `DurationSeconds`, and `Policy` are all signature-bound; `host` must be signed and the ±900s
    ///   skew window bounds replay.
    ///
    /// Returns the long-term user's [`Principal`] **without** attaching an identity policy — the STS
    /// handler re-reads the policy itself (it needs the raw JSON to store, not a parsed `Box<Policy>`).
    pub async fn authenticate_sts(
        &self,
        view: &RequestView<'_>,
        body_sha256_hex: &str,
    ) -> AuthOutcome {
        let Some(header) = view.header("authorization") else {
            return AuthOutcome::Denied(AuthError::Malformed);
        };
        let Some(parsed) = sigv4::parse_authorization_header(header) else {
            return AuthOutcome::Denied(AuthError::Malformed);
        };
        // Long-term keys only: a session key is unknown here, so a session cannot be re-minted.
        let Some(creds) = self.sigv4_creds(&parsed.access_key_id).await else {
            return AuthOutcome::Denied(AuthError::UnknownKey);
        };
        let secret = match self
            .crypto
            .open(&creds.secret_ciphertext, &Nonce(creds.secret_nonce.clone()))
        {
            Ok(s) => s,
            Err(_) => return AuthOutcome::Denied(AuthError::UnknownKey),
        };
        let secret = Zeroizing::new(String::from_utf8_lossy(&secret).into_owned());
        match sigv4::verify_header_with_service(
            view,
            &parsed,
            &secret,
            self.clock.now(),
            "sts",
            Some(body_sha256_hex),
        ) {
            // STS is never a streaming-chunk body, so there is no signed-streaming context.
            Ok(_) => AuthOutcome::Authenticated(sigv4::principal(
                creds.user_id,
                creds.display_name,
                parsed.access_key_id,
                creds.role,
                AuthMethod::SigV4Header,
                None,
            )),
            Err(e) => AuthOutcome::Denied(e),
        }
    }

    async fn verify_bearer(&self, header: &str) -> AuthOutcome {
        let Some((id, secret)) = parse_bearer(header) else {
            return AuthOutcome::Denied(AuthError::Malformed);
        };
        let Some(creds) = self.bearer_creds(&id).await else {
            return AuthOutcome::Denied(AuthError::UnknownKey);
        };
        let computed = hash_bearer_secret(&secret);
        if self
            .crypto
            .ct_eq(computed.as_bytes(), creds.secret_hash.as_bytes())
        {
            AuthOutcome::Authenticated(Principal {
                user_id: creds.user_id,
                display_name: creds.display_name,
                access_key_id: id,
                role: creds.role,
                method: AuthMethod::Bearer,
                // Bearer auth has no SigV4 streaming chain.
                chunk_signing: None,
                // Filled in by `attach_policy` at the authenticate() chokepoint.
                user_policy: None,
                is_session: false,
            })
        } else {
            AuthOutcome::Denied(AuthError::SignatureMismatch)
        }
    }
}

#[async_trait]
impl Authenticator for AuthChain {
    async fn authenticate(&self, view: &RequestView<'_>) -> AuthOutcome {
        // Every successful authentication is funnelled through one chokepoint that loads the user's
        // identity policy, so each auth method (bearer, SigV4 header/presigned, dev) gets it.
        match self.classify(view).await {
            AuthOutcome::Authenticated(p) => match self.attach_policy(p).await {
                Ok(p) => AuthOutcome::Authenticated(p),
                Err(e) => AuthOutcome::Denied(e),
            },
            other => other,
        }
    }
}

/// Whether the raw query string carries `name` as an actual parameter (exact key match on a
/// `&`-separated `key[=value]` list), as opposed to `name` merely appearing as a substring.
fn query_has_param(query: &str, name: &str) -> bool {
    query
        .split('&')
        .any(|kv| kv.split('=').next().unwrap_or("") == name)
}

impl AuthChain {
    /// Decide the auth outcome by method, without loading the identity policy (that is done once by
    /// [`Authenticator::authenticate`]). Preserves the original dispatch precedence.
    async fn classify(&self, view: &RequestView<'_>) -> AuthOutcome {
        if let Some(header) = view.header("authorization") {
            if header.starts_with("AWS4-HMAC-SHA256") {
                return self.verify_sigv4_header(view, header).await;
            }
            if header.starts_with("Bearer ") {
                return self.verify_bearer(header).await;
            }
        }
        // Route to the presigned verifier only when `X-Amz-Algorithm` is an actual query PARAMETER,
        // not merely a substring of the raw query. Otherwise an anonymous request whose query happens
        // to contain the text (e.g. `?label=X-Amz-Algorithm-v4`) was routed here and denied Malformed
        // instead of falling through to anonymous authorization (audit 2026-07).
        if query_has_param(view.query, "X-Amz-Algorithm") {
            return self.verify_sigv4_presigned(view).await;
        }
        // The development bypass: compiled in only with `dev-auth`, and only on loopback.
        if cfg!(feature = "dev-auth") && self.dev_enabled && view.source.is_direct_loopback() {
            return AuthOutcome::Authenticated(dev_principal());
        }
        AuthOutcome::NotApplicable
    }

    /// Load and attach the user's identity (per-user) policy (ARCH 15 / user-centric authz).
    ///
    /// A malformed stored policy or metadata read failure is an authentication error, not an
    /// absent policy. This distinction is load-bearing for owners/administrators: converting an
    /// explicit Deny to absence would activate their baseline allow and widen access.
    async fn attach_policy(&self, mut principal: Principal) -> Result<Principal, AuthError> {
        // A session credential already carries its own scoped policy (set in `authenticate_session`);
        // it must NEVER inherit the parent user's identity policy, so skip the load entirely. This
        // is the load-bearing half of the session-scoping guarantee (the other half is the
        // owner/admin short-circuit suppression in the protocol's authorization step).
        if principal.is_session {
            return Ok(principal);
        }
        // Cache hit: share the parsed policy with the request instead of deep-copying it. Both the
        // principal and the authorization input hold the same immutable `Arc`, so a large identity
        // policy is parsed once and never cloned per request.
        if let Some(cached) = self.cache.get_policy(&principal.user_id) {
            principal.user_policy = cached;
            return Ok(principal);
        }
        let observed = self.cache.observe_epoch();
        match self.meta.get_user_policy(&principal.user_id).await {
            Ok(Some(raw)) => match cairn_authz::parse_user_policy(&raw) {
                Ok(policy) => {
                    let arc = Arc::new(policy);
                    self.cache
                        .put_policy(&principal.user_id, Some(arc.clone()), observed);
                    principal.user_policy = Some(arc.clone());
                }
                Err(e) => {
                    // Never cache malformed as "absent": absence is authorization-significant for
                    // privileged principals. An operator fix bumps the epoch, but until then every
                    // request must fail rather than reuse a widening sentinel.
                    tracing::warn!(
                        user_id = %principal.user_id,
                        error = ?e,
                        "refusing authentication with malformed stored user policy"
                    );
                    return Err(AuthError::PolicyUnavailable);
                }
            },
            Ok(None) => self.cache.put_policy(&principal.user_id, None, observed),
            // A transient load error must not poison the cache and must not become policy absence.
            // Deny this request; the next request retries the read.
            Err(e) => {
                tracing::warn!(
                    user_id = %principal.user_id, error = ?e,
                    "refusing authentication because the user policy could not be loaded"
                );
                return Err(AuthError::PolicyUnavailable);
            }
        }
        Ok(principal)
    }
}

fn dev_principal() -> Principal {
    Principal {
        user_id: UserId("dev".to_owned()),
        display_name: "development".to_owned(),
        access_key_id: "dev".to_owned(),
        role: Role::Administrator,
        method: AuthMethod::Development,
        chunk_signing: None,
        user_policy: None,
        is_session: false,
    }
}

#[cfg(test)]
mod query_param_tests {
    use super::query_has_param;

    #[test]
    fn exact_param_match_not_substring() {
        // Audit 2026-07: the presigned dispatch must key on an actual X-Amz-Algorithm parameter.
        assert!(query_has_param(
            "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Date=...",
            "X-Amz-Algorithm"
        ));
        assert!(query_has_param(
            "prefix=a&X-Amz-Algorithm=AWS4-HMAC-SHA256",
            "X-Amz-Algorithm"
        ));
        // A mere substring in a value or another key must NOT match.
        assert!(!query_has_param(
            "label=X-Amz-Algorithm-v4",
            "X-Amz-Algorithm"
        ));
        assert!(!query_has_param(
            "prefix=X-Amz-Algorithm",
            "X-Amz-Algorithm"
        ));
        assert!(!query_has_param("", "X-Amz-Algorithm"));
    }
}
