//! Provider settings shared by startup validation, the admin API, and the browser sign-in flow.

use crate::service::{ControlResponse, ControlService};
use cairn_types::meta::{Mutation, OidcConfigRecord, OidcSettings};
use cairn_types::{MetaError, Principal, SecretString};
use http::{StatusCode, Uri};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

/// Console OIDC callback route, shared by redirect construction and management settings.
pub const CALLBACK_PATH: &str = "/api/v1/session/oidc/callback";

/// An admin-facing snapshot of information checked by provider discovery.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OidcDiscovery {
    /// Exact issuer identifier.
    pub issuer: String,
    /// Browser authorization endpoint.
    pub authorization_endpoint: String,
    /// Back-channel code-exchange endpoint.
    pub token_endpoint: String,
    /// Back-channel public signing-key endpoint.
    pub jwks_uri: String,
    /// Provider-advertised scopes, if present.
    #[serde(default)]
    pub scopes_supported: Vec<String>,
}

/// Runs bounded discovery and signing-key checks using the server's guarded HTTP client.
pub trait OidcDiscoveryProbe: Send + Sync {
    /// Discover and validate the provider, including the JWKS document.
    fn probe<'a>(
        &'a self,
        issuer: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<OidcDiscovery>> + Send + 'a>>;
}

/// Runtime OIDC configuration authority and admin probe.
#[derive(Clone)]
pub struct OidcControl {
    /// Environment configuration, sealed at startup, when authoritative.
    pub environment: Option<OidcConfigRecord>,
    /// Concrete server-owned discovery client.
    pub probe: Arc<dyn OidcDiscoveryProbe>,
}

impl std::fmt::Debug for OidcControl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OidcControl")
            .field("environment_managed", &self.environment.is_some())
            .finish_non_exhaustive()
    }
}

/// Parse an absolute issuer identifier without a query string.
pub fn issuer_uri(value: &str) -> Option<Uri> {
    let uri = provider_endpoint(value)?;
    uri.query().is_none().then_some(uri)
}

/// Parse an absolute HTTPS endpoint; permit HTTP only for an exact loopback host.
pub fn provider_endpoint(value: &str) -> Option<Uri> {
    if value.len() > 768 || value.bytes().any(|c| c == b'#' || c == b'\\') {
        return None;
    }
    let uri: Uri = value.parse().ok()?;
    let authority = uri.authority()?;
    let host = authority.host();
    let port_suffix = authority.as_str().strip_prefix(host)?;
    if authority.as_str().contains(['@', '%'])
        || host.is_empty()
        || (!port_suffix.is_empty() && !authority.port_u16().is_some_and(|port| port > 0))
    {
        return None;
    }
    match uri.scheme_str()? {
        "https" => {}
        "http"
            if host.eq_ignore_ascii_case("localhost") || host == "127.0.0.1" || host == "[::1]" => {
        }
        _ => return None,
    }
    Some(uri)
}

fn printable(value: &str, max_chars: usize) -> bool {
    value.chars().count() <= max_chars && !value.chars().any(char::is_control)
}

fn valid_list<T: Eq + std::hash::Hash>(
    entries: &[T],
    max: usize,
    valid: impl Fn(&T) -> bool,
) -> bool {
    let mut seen = HashSet::new();
    entries.len() <= max && entries.iter().all(|v| valid(v) && seen.insert(v))
}

/// Validate settings consistently for startup, updates, and browser use.
///
/// Returns a fixed, non-secret diagnostic when a required field is absent or malformed.
pub fn validate_oidc_settings(
    settings: &mut OidcSettings,
    has_secret: bool,
) -> Result<(), &'static str> {
    let defaults = OidcSettings::default();
    if settings.display_name.trim().is_empty() {
        settings.display_name = defaults.display_name;
    }
    if !printable(&settings.display_name, 128) {
        return Err("OIDC display_name must contain at most 128 printable characters");
    }
    if (settings.enabled || !settings.issuer.is_empty()) && issuer_uri(&settings.issuer).is_none() {
        return Err(
            "OIDC issuer must be an absolute HTTPS URL without a query or fragment (loopback HTTP is allowed)",
        );
    }
    if !printable(&settings.client_id, 512)
        || (settings.enabled && settings.client_id.trim().is_empty())
    {
        return Err(
            "OIDC client_id must be non-empty when enabled and at most 512 printable characters",
        );
    }
    if !valid_list(&settings.scopes, 16, |value| {
        !value.is_empty()
            && value.len() <= 128
            && value
                .bytes()
                .all(|b| matches!(b, b'!' | b'#'..=b'[' | b']'..=b'~'))
    }) || !settings.scopes.iter().any(|scope| scope == "openid")
        || (settings.enabled && !settings.scopes.iter().any(|scope| scope == "groups"))
    {
        return Err(
            "OIDC scopes must contain unique tokens, including openid and, when enabled, groups",
        );
    }
    if settings.group_claim.trim().is_empty() || !printable(&settings.group_claim, 128) {
        return Err("OIDC group_claim must contain 1–128 printable characters");
    }
    if !valid_list(&settings.allowed_groups, 64, |value| {
        !value.trim().is_empty() && printable(value, 256)
    }) || (settings.enabled && settings.allowed_groups.is_empty())
    {
        return Err(
            "OIDC allowed_groups must contain unique names and cannot be empty when enabled",
        );
    }
    if settings.enabled && !has_secret {
        return Err("OIDC client_secret is required when enabled");
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Update {
    enabled: bool,
    display_name: String,
    issuer: String,
    client_id: String,
    client_secret: Option<SecretString>,
    scopes: Vec<String>,
    group_claim: String,
    allowed_groups: Vec<String>,
    revision: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Test {
    issuer: Option<String>,
}

#[derive(Serialize)]
struct View<'a> {
    #[serde(flatten)]
    settings: &'a OidcSettings,
    source: &'static str,
    editable: bool,
    has_client_secret: bool,
    callback_url: String,
    revision: i64,
}

impl ControlService {
    /// Read effective OIDC settings. Environment configuration never consults the database row.
    pub async fn effective_oidc_config(&self) -> Result<OidcConfigRecord, MetaError> {
        if let Some(environment) = self
            .oidc
            .as_ref()
            .and_then(|oidc| oidc.environment.as_ref())
        {
            return Ok(environment.clone());
        }
        Ok(self.meta.oidc_config().await?.unwrap_or_default())
    }

    /// Whether the environment is authoritative, even if it disables OIDC.
    pub fn oidc_environment_managed(&self) -> bool {
        self.oidc
            .as_ref()
            .is_some_and(|oidc| oidc.environment.is_some())
    }

    pub(super) async fn oidc_settings(&self, origin: Option<&str>) -> ControlResponse {
        match self.effective_oidc_config().await {
            Ok(record) => self.oidc_view(&record, origin),
            Err(_) => oidc_unavailable(),
        }
    }

    pub(super) async fn update_oidc_settings(
        &self,
        body: &[u8],
        principal: Option<&Principal>,
        origin: Option<&str>,
    ) -> ControlResponse {
        if self.oidc_environment_managed() {
            return ControlResponse::error(
                StatusCode::CONFLICT,
                "OIDC settings are managed by CAIRN_OIDC_* environment variables",
            );
        }
        let Ok(update) = serde_json::from_slice::<Update>(body) else {
            return ControlResponse::bad_request("invalid OIDC settings document");
        };
        let Ok(current) = self.effective_oidc_config().await else {
            return oidc_unavailable();
        };
        if update.revision != current.revision || update.revision == i64::MAX {
            return revision_conflict();
        }
        let replacement = update.client_secret.filter(|secret| !secret.is_empty());
        if replacement
            .as_ref()
            .is_some_and(|secret| secret.len() > 4096)
        {
            return ControlResponse::bad_request("OIDC client_secret exceeds 4096 bytes");
        }
        let has_secret = replacement.is_some() || current.client_secret_sealed.is_some();
        let mut settings = OidcSettings {
            enabled: update.enabled,
            display_name: update.display_name,
            issuer: update.issuer,
            client_id: update.client_id,
            scopes: update.scopes,
            group_claim: update.group_claim,
            allowed_groups: update.allowed_groups,
        };
        if settings.issuer.is_empty() || settings.client_id.trim().is_empty() {
            return ControlResponse::bad_request("OIDC issuer and client_id are required");
        }
        if let Err(message) = validate_oidc_settings(&mut settings, has_secret) {
            return ControlResponse::bad_request(message);
        }
        if settings.enabled {
            if let Some(sealed) = &current.client_secret_sealed
                && replacement.is_none()
                && self
                    .crypto
                    .open(sealed, &cairn_types::Nonce(Vec::new()))
                    .is_err()
            {
                return ControlResponse::bad_request(
                    "saved OIDC client_secret cannot be opened; supply a replacement",
                );
            }
            let Some(oidc) = &self.oidc else {
                return oidc_unavailable();
            };
            if oidc.probe.probe(&settings.issuer).await.is_none() {
                return discovery_failed();
            }
        }
        let sealed = match replacement {
            Some(secret) => match self.crypto.seal(secret.expose_secret().as_bytes()) {
                Ok(sealed) => Some(sealed.ciphertext),
                Err(_) => return oidc_unavailable(),
            },
            None => None,
        };
        let mut record = OidcConfigRecord {
            settings,
            client_secret_sealed: sealed,
            revision: update.revision,
            updated_at: self.clock.now(),
        };
        match self
            .meta
            .submit(Mutation::SetOidcConfig(Box::new(record.clone())))
            .await
        {
            Ok(_) => {
                self.record_activity("UpdateOIDCConfig", None, None, principal)
                    .await;
                record.revision += 1;
                // Only the presence flag is rendered; the Writer kept the latest ciphertext.
                record.client_secret_sealed =
                    record.client_secret_sealed.or(current.client_secret_sealed);
                self.oidc_view(&record, origin)
            }
            Err(MetaError::PreconditionFailed) => revision_conflict(),
            Err(_) => oidc_unavailable(),
        }
    }

    pub(super) async fn test_oidc_settings(&self, body: &[u8]) -> ControlResponse {
        let Ok(test) = serde_json::from_slice::<Test>(body) else {
            return ControlResponse::bad_request("invalid OIDC discovery test document");
        };
        let issuer = match test.issuer {
            Some(issuer) => issuer,
            None => match self.effective_oidc_config().await {
                Ok(record) => record.settings.issuer,
                Err(_) => return oidc_unavailable(),
            },
        };
        if issuer_uri(&issuer).is_none() {
            return ControlResponse::bad_request("invalid OIDC issuer");
        }
        let Some(oidc) = &self.oidc else {
            return oidc_unavailable();
        };
        match oidc.probe.probe(&issuer).await {
            Some(discovery) => {
                #[derive(Serialize)]
                struct Verified {
                    ok: bool,
                    #[serde(flatten)]
                    discovery: OidcDiscovery,
                }
                ControlResponse::json(
                    StatusCode::OK,
                    &Verified {
                        ok: true,
                        discovery,
                    },
                )
            }
            None => discovery_failed(),
        }
    }

    fn oidc_view(&self, record: &OidcConfigRecord, origin: Option<&str>) -> ControlResponse {
        let environment = self.oidc_environment_managed();
        ControlResponse::json(
            StatusCode::OK,
            &View {
                settings: &record.settings,
                source: if environment {
                    "environment"
                } else {
                    "database"
                },
                editable: !environment,
                has_client_secret: record.client_secret_sealed.is_some(),
                callback_url: origin
                    .map_or_else(String::new, |origin| format!("{origin}{CALLBACK_PATH}")),
                revision: record.revision,
            },
        )
    }
}

fn revision_conflict() -> ControlResponse {
    ControlResponse::error(
        StatusCode::CONFLICT,
        "OIDC settings changed; reload and retry",
    )
}

fn discovery_failed() -> ControlResponse {
    ControlResponse::error(
        StatusCode::BAD_GATEWAY,
        "OIDC provider discovery or signing keys could not be validated",
    )
}

fn oidc_unavailable() -> ControlResponse {
    ControlResponse::error(
        StatusCode::SERVICE_UNAVAILABLE,
        "OIDC settings are unavailable",
    )
}
