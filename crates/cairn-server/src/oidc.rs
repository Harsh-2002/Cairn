//! Console-only OIDC browser flow and durable opaque session authentication.

mod provider;
#[cfg(test)]
mod tests;
mod token;

use crate::adapter::{ResponseBody, full_body, json_status, set_session_cookie};
use crate::endpoints::{EndpointRequest, Origin};
use crate::stack::AppStack;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use bytes::Bytes;
use cairn_auth::{hash_bearer_secret, oidc_random_bytes, sha256_hex};
use cairn_control::oidc::{CALLBACK_PATH, provider_endpoint, validate_oidc_settings};
use cairn_types::auth::{AuthMethod, ClientSource, Principal, Role};
use cairn_types::id::UserId;
use cairn_types::meta::{
    Mutation, MutationOutcome, OidcConfigRecord, OidcIdentity, OidcLogin, User, UserRecord,
};
use cairn_types::{Clock, Crypto, MetaError, Nonce, SecretString, Timestamp};
use http::{Response, StatusCode};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use zeroize::Zeroizing;

use provider::TokenAuth;
pub(crate) use provider::{PrivateIssuer, Provider};

pub(crate) const STATUS_PATH: &str = "/api/v1/session/oidc/status";
pub(crate) const LOGIN_PATH: &str = "/api/v1/session/oidc/login";
pub(crate) const SESSION_PREFIX: &str = "cairn-oidc-session:v1:";
const SECURE_COOKIE: &str = "__Host-Http-cairn_oidc_tx";
const LOOPBACK_COOKIE: &str = "cairn_oidc_tx";
const MAX_COOKIE_VALUE: usize = 3800;
const TX_LIFETIME_SECS: i64 = 600;
const MAX_QUERY_BYTES: usize = 8192;
const RATE_PERIOD: Duration = Duration::from_secs(60);
const ATTEMPTS_PER_PERIOD: u8 = 20;
const CLIENTS_PER_PERIOD: usize = 4096;

pub(crate) struct Runtime {
    pub provider: Arc<Provider>,
    env_generation: Option<SecretString>,
    limiter: Mutex<LoginWindow>,
}

struct LoginWindow {
    until: Instant,
    attempts: HashMap<Option<IpAddr>, u8>,
}

impl Runtime {
    pub(crate) fn new(
        allow_internal: bool,
        environment_managed: bool,
        private_issuer: Option<PrivateIssuer>,
    ) -> Option<Self> {
        let env_generation = if environment_managed {
            Some(random()?.into())
        } else {
            None
        };
        Some(Self {
            provider: Arc::new(Provider::new(allow_internal, private_issuer)),
            env_generation,
            limiter: Mutex::new(LoginWindow {
                until: Instant::now() + RATE_PERIOD,
                attempts: HashMap::new(),
            }),
        })
    }

    fn allow_login(&self, source: ClientSource) -> bool {
        let client = source.address();
        let Ok(mut window) = self.limiter.lock() else {
            return false;
        };
        let now = Instant::now();
        if now >= window.until {
            window.attempts.clear();
            window.until = now + RATE_PERIOD;
        }
        if window.attempts.len() >= CLIENTS_PER_PERIOD && !window.attempts.contains_key(&client) {
            return false;
        }
        let attempts = window.attempts.entry(client).or_default();
        if *attempts >= ATTEMPTS_PER_PERIOD {
            return false;
        }
        *attempts += 1;
        true
    }

    fn witness(&self, config: &OidcConfigRecord) -> ConfigWitness {
        match &self.env_generation {
            Some(generation) => ConfigWitness::Environment(generation.clone()),
            None => ConfigWitness::Database(config.revision),
        }
    }

    pub(crate) fn session_hash(&self, token: &str) -> Option<String> {
        session_hash(token, self.env_generation.is_some())
    }
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
enum ConfigWitness {
    Environment(SecretString),
    Database(i64),
}

#[derive(Serialize, Deserialize)]
struct Transaction {
    purpose: String,
    config: ConfigWitness,
    state: SecretString,
    nonce: SecretString,
    verifier: SecretString,
    redirect_uri: String,
    token_endpoint: String,
    #[serde(default)]
    token_auth: TokenAuth,
    jwks_uri: String,
    algorithms: Vec<String>,
    created_at: i64,
    expires_at: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Failure {
    NotConfigured,
    Denied,
    ProviderError,
    StateInvalid,
    ExchangeFailed,
    TokenInvalid,
    GroupDenied,
    NotAllowed,
    Unavailable,
    Failed,
}

impl Failure {
    fn code(self) -> &'static str {
        match self {
            Self::NotConfigured => "not_configured",
            Self::Denied => "denied",
            Self::ProviderError => "provider_error",
            Self::StateInvalid => "state_invalid",
            Self::ExchangeFailed => "exchange_failed",
            Self::TokenInvalid => "token_invalid",
            Self::GroupDenied => "group_denied",
            Self::NotAllowed => "not_allowed",
            Self::Unavailable => "unavailable",
            Self::Failed => "failed",
        }
    }

    fn redirect(self, clear_cookie: Option<String>) -> Response<ResponseBody> {
        let code = self.code();
        tracing::debug!(oidc_error = code, "OIDC console sign-in did not complete");
        redirect(&format!("/#/login?oidc_error={code}"), clear_cookie, None)
    }
}

pub(crate) async fn status(stack: &AppStack) -> Response<ResponseBody> {
    let configuration = stack.control.effective_oidc_config().await;
    let (enabled, display_name) = match configuration {
        Ok(mut config) => {
            let enabled = config.settings.enabled
                && validate_oidc_settings(
                    &mut config.settings,
                    config.client_secret_sealed.is_some(),
                )
                .is_ok();
            (enabled, config.settings.display_name)
        }
        Err(_) => (false, OidcConfigRecord::default().settings.display_name),
    };
    json_status(
        200,
        &serde_json::json!({ "enabled": enabled, "display_name": display_name }).to_string(),
    )
}

pub(crate) async fn login(
    stack: &AppStack,
    req: EndpointRequest<'_>,
    source: ClientSource,
) -> Response<ResponseBody> {
    match begin(stack, req, source).await {
        Ok((location, cookie)) => redirect(&location, Some(cookie), None),
        Err(error) => error.redirect(None),
    }
}

async fn begin(
    stack: &AppStack,
    req: EndpointRequest<'_>,
    source: ClientSource,
) -> Result<(String, String), Failure> {
    if !stack.oidc.allow_login(source) {
        return Err(Failure::Unavailable);
    }
    let config = enabled_config(stack).await?;
    let redirect_uri = callback_url(stack, req).ok_or(Failure::Unavailable)?;
    let discovery = stack
        .oidc
        .provider
        .discover(&config.settings.issuer)
        .await
        .ok_or(Failure::Unavailable)?;
    let now = cairn_crypto::SystemClock::new().now().0;
    let transaction = Transaction {
        purpose: "cairn-console-oidc:v1".to_owned(),
        config: stack.oidc.witness(&config),
        state: random().ok_or(Failure::Unavailable)?.into(),
        nonce: random().ok_or(Failure::Unavailable)?.into(),
        verifier: random().ok_or(Failure::Unavailable)?.into(),
        redirect_uri,
        token_endpoint: discovery.endpoints.token_endpoint,
        token_auth: discovery.token_auth,
        jwks_uri: discovery.endpoints.jwks_uri,
        algorithms: discovery.algorithms,
        created_at: now,
        expires_at: now + TX_LIFETIME_SECS * 1000,
    };
    let scope = config.settings.scopes.join(" ");
    let challenge = pkce_challenge(&transaction.verifier);
    let parameters = provider::form(&[
        ("response_type", "code"),
        ("client_id", &config.settings.client_id),
        ("redirect_uri", &transaction.redirect_uri),
        ("scope", &scope),
        ("state", &transaction.state),
        ("nonce", &transaction.nonce),
        ("code_challenge", &challenge),
        ("code_challenge_method", "S256"),
    ]);
    let authorization = discovery.endpoints.authorization_endpoint;
    let separator = if authorization.contains('?') {
        '&'
    } else {
        '?'
    };
    let location = format!("{authorization}{separator}{parameters}");
    let json = Zeroizing::new(serde_json::to_vec(&transaction).map_err(|_| Failure::Unavailable)?);
    let sealed = stack.crypto.seal(&json).map_err(|_| Failure::Unavailable)?;
    let cookie_value = URL_SAFE_NO_PAD.encode(sealed.ciphertext);
    if cookie_value.len() > MAX_COOKIE_VALUE {
        return Err(Failure::Unavailable);
    }
    Ok((
        location,
        transaction_cookie(&cookie_value, req.secure, TX_LIFETIME_SECS),
    ))
}

pub(crate) async fn callback(
    stack: &AppStack,
    req: EndpointRequest<'_>,
    headers: &[(String, String)],
    raw_query: &str,
) -> Response<ResponseBody> {
    // Each response expires the transaction cookie. Code exchange itself consumes the
    // authorization code at the provider, so concurrent callbacks cannot replay that code.
    let clear_cookie = Some(transaction_cookie("", req.secure, 0));
    match finish(stack, req, headers, raw_query).await {
        Ok(session) => redirect(
            "/",
            clear_cookie,
            Some(set_session_cookie(&session, req.secure)),
        ),
        Err(error) => error.redirect(clear_cookie),
    }
}

async fn finish(
    stack: &AppStack,
    req: EndpointRequest<'_>,
    headers: &[(String, String)],
    raw_query: &str,
) -> Result<SecretString, Failure> {
    let query = form_pairs(raw_query).ok_or(Failure::StateInvalid)?;
    let state = unique_parameter(&query, "state")?.ok_or(Failure::StateInvalid)?;
    let cookie = read_transaction_cookie(headers, req.secure).ok_or(Failure::StateInvalid)?;
    let redirect_uri = callback_url(stack, req).ok_or(Failure::StateInvalid)?;
    let clock = cairn_crypto::SystemClock::new();
    let transaction = open_transaction(&*stack.crypto, cookie, state, &redirect_uri, clock.now())?;
    let config = enabled_config(stack).await?;
    if transaction.config != stack.oidc.witness(&config)
        || unique_parameter(&query, "iss")?.is_some_and(|issuer| issuer != config.settings.issuer)
    {
        return Err(Failure::StateInvalid);
    }
    let code = unique_parameter(&query, "code")?;
    if let Some(error) = unique_parameter(&query, "error")? {
        return Err(if code.is_some() || error.is_empty() {
            Failure::StateInvalid
        } else if error == "access_denied" {
            Failure::Denied
        } else {
            Failure::ProviderError
        });
    }
    let code = code
        .filter(|value| !value.is_empty() && value.len() <= 4096)
        .ok_or(Failure::StateInvalid)?;
    let sealed = config
        .client_secret_sealed
        .as_ref()
        .ok_or(Failure::NotConfigured)?;
    let plaintext = stack
        .crypto
        .open(sealed, &Nonce(Vec::new()))
        .map_err(|_| Failure::ExchangeFailed)?;
    let secret = std::str::from_utf8(&plaintext).map_err(|_| Failure::ExchangeFailed)?;
    let provider = &stack.oidc.provider;
    let token = provider
        .exchange(&transaction, &config.settings, secret, code)
        .await
        .ok_or(Failure::ExchangeFailed)?;
    drop(plaintext);
    let parsed = token
        .parse(&transaction.algorithms)
        .ok_or(Failure::TokenInvalid)?;
    let keys = provider
        .jwks(&config.settings.issuer, &transaction.jwks_uri)
        .await
        .ok_or(Failure::TokenInvalid)?;
    let verified = match parsed.verify(&keys) {
        token::Verification::UnknownKey => {
            let refreshed = provider
                .jwks(&config.settings.issuer, &transaction.jwks_uri)
                .await
                .ok_or(Failure::TokenInvalid)?;
            parsed.verify(&refreshed)
        }
        result => result,
    };
    if verified != token::Verification::Verified {
        return Err(Failure::TokenInvalid);
    }
    let now = clock.now();
    let identity = parsed.identity(&config.settings, &transaction, now, &*stack.crypto)?;
    mint_session(&*stack.meta, config, transaction.config, identity, now).await
}

async fn enabled_config(stack: &AppStack) -> Result<OidcConfigRecord, Failure> {
    let mut config = stack
        .control
        .effective_oidc_config()
        .await
        .map_err(|_| Failure::Unavailable)?;
    if !config.settings.enabled
        || validate_oidc_settings(&mut config.settings, config.client_secret_sealed.is_some())
            .is_err()
    {
        return Err(Failure::NotConfigured);
    }
    Ok(config)
}

async fn mint_session(
    meta: &dyn cairn_types::MetadataStore,
    config: OidcConfigRecord,
    witness: ConfigWitness,
    identity: token::Identity,
    now: Timestamp,
) -> Result<SecretString, Failure> {
    let suffix = random().ok_or(Failure::Failed)?;
    let environment_managed = matches!(witness, ConfigWitness::Environment(_));
    let prefix = if environment_managed { "env:" } else { "db:" };
    let raw_token = SecretString::new(format!("{SESSION_PREFIX}{prefix}{suffix}"));
    let id = UserId(uuid::Uuid::new_v4().simple().to_string());
    let profile = if identity.name.trim().is_empty() {
        identity.email.trim()
    } else {
        identity.name.trim()
    };
    let label = if profile.is_empty() {
        "OIDC user"
    } else {
        profile
    };
    let display_name = format!("{label} ({})", id.0);
    let access_key_id = format!("oidc-{}", id.0);
    let bearer_secret = SecretString::new(random().ok_or(Failure::Failed)?);
    let mutation = Mutation::FinishOidcLogin(Box::new(OidcLogin {
        identity: OidcIdentity {
            issuer: config.settings.issuer,
            subject: identity.subject,
            user_id: id.clone(),
            email: identity.email,
            display_name: identity.name,
            created_at: now,
            last_login_at: now,
        },
        user: UserRecord {
            user: User {
                id,
                display_name,
                access_key_id,
                sigv4_access_key_id: None,
                role: Role::Administrator,
                is_active: true,
                quota_bytes: None,
                created_at: now,
                updated_at: now,
            },
            bearer_secret_hash: hash_bearer_secret(&bearer_secret),
            sigv4_secret_ciphertext: None,
            sigv4_secret_nonce: None,
        },
        token_hash: session_hash(&raw_token, environment_managed).ok_or(Failure::Failed)?,
        expires_at: Timestamp(now.0 + crate::adapter::SESSION_COOKIE_MAX_AGE_SECS as i64 * 1000),
        database_revision: match witness {
            ConfigWitness::Database(revision) => Some(revision),
            ConfigWitness::Environment(_) => None,
        },
    }));
    match meta.submit(mutation).await {
        Ok(MutationOutcome::Ack) => Ok(raw_token),
        Ok(MutationOutcome::OidcUserNotAllowed) => Err(Failure::NotAllowed),
        Err(MetaError::PreconditionFailed) => Err(Failure::StateInvalid),
        _ => Err(Failure::Failed),
    }
}

fn session_hash(token: &str, environment_managed: bool) -> Option<String> {
    let prefix = if environment_managed { "env:" } else { "db:" };
    let value = token.strip_prefix(SESSION_PREFIX)?.strip_prefix(prefix)?;
    if value.len() != 43 || URL_SAFE_NO_PAD.decode(value).ok()?.len() != 32 {
        return None;
    }
    Some(sha256_hex(token.as_bytes()))
}

pub(crate) async fn session_principal(
    stack: &AppStack,
    hash: &str,
) -> Result<Option<Principal>, MetaError> {
    let now = cairn_crypto::SystemClock::new().now();
    let Some(session) = stack.meta.oidc_session_user(hash, now).await? else {
        return Ok(None);
    };
    let policy = match session.policy {
        Some(policy) => Some(Arc::new(cairn_authz::parse_user_policy(&policy).map_err(
            |_| MetaError::Engine("OIDC session identity policy is invalid".into()),
        )?)),
        None => None,
    };
    Ok(Some(Principal {
        user_id: session.user_id,
        display_name: session.display_name,
        access_key_id: session.access_key_id,
        role: Role::Administrator,
        method: AuthMethod::OidcConsole,
        chunk_signing: None,
        user_policy: policy,
        is_session: false,
    }))
}

fn callback_url(stack: &AppStack, req: EndpointRequest<'_>) -> Option<String> {
    let resolved = stack.endpoints.resolve(req.role, req).ok()?;
    let actual = Origin::parse(&format!(
        "{}://{}",
        if req.secure { "https" } else { "http" },
        req.host
    ))?;
    if !req.role.is_console() || actual != resolved {
        return None;
    }
    let url = format!("{resolved}{CALLBACK_PATH}");
    provider_endpoint(&url)?;
    Some(url)
}

fn open_transaction(
    crypto: &dyn Crypto,
    cookie: &str,
    state: &str,
    redirect_uri: &str,
    now: Timestamp,
) -> Result<Transaction, Failure> {
    let invalid = |_| Failure::StateInvalid;
    let ciphertext = URL_SAFE_NO_PAD.decode(cookie).map_err(invalid)?;
    let plaintext = crypto
        .open(&ciphertext, &Nonce(Vec::new()))
        .map_err(|_| Failure::StateInvalid)?;
    let tx: Transaction = serde_json::from_slice(&plaintext).map_err(|_| Failure::StateInvalid)?;
    if tx.purpose != "cairn-console-oidc:v1"
        || tx.created_at > now.0
        || tx.expires_at <= now.0
        || tx.expires_at.checked_sub(tx.created_at) != Some(TX_LIFETIME_SECS * 1000)
        || tx.redirect_uri != redirect_uri
        || !crypto.ct_eq(tx.state.as_bytes(), state.as_bytes())
    {
        return Err(Failure::StateInvalid);
    }
    Ok(tx)
}

fn random() -> Option<String> {
    Some(URL_SAFE_NO_PAD.encode(oidc_random_bytes()?))
}

fn pkce_challenge(verifier: &str) -> String {
    URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()))
}

fn transaction_cookie(value: &str, secure: bool, max_age: i64) -> String {
    if secure {
        // A host-only, HttpOnly cookie prefix also protects against injection by sibling data
        // origins in browsers that enforce the combined host/HTTP cookie prefix.
        format!(
            "{SECURE_COOKIE}={value}; Secure; HttpOnly; SameSite=Lax; Path=/; Max-Age={max_age}"
        )
    } else {
        format!(
            "{LOOPBACK_COOKIE}={value}; HttpOnly; SameSite=Lax; Path={CALLBACK_PATH}; Max-Age={max_age}"
        )
    }
}

fn read_transaction_cookie(headers: &[(String, String)], secure: bool) -> Option<&str> {
    let name = if secure {
        SECURE_COOKIE
    } else {
        LOOPBACK_COOKIE
    };
    let mut values = headers
        .iter()
        .filter(|(key, _)| key == "cookie")
        .flat_map(|(_, value)| value.split(';'))
        .filter_map(|pair| pair.trim().split_once('='))
        .filter_map(|(key, value)| (key == name).then_some(value));
    let value = values.next()?;
    (!value.is_empty() && value.len() <= MAX_COOKIE_VALUE && values.next().is_none())
        .then_some(value)
}

fn redirect(
    location: &str,
    tx_cookie: Option<String>,
    session_cookie: Option<String>,
) -> Response<ResponseBody> {
    let mut response = Response::builder()
        .status(StatusCode::FOUND)
        .header(http::header::LOCATION, location)
        .header(http::header::CACHE_CONTROL, "no-store")
        .header(http::header::REFERRER_POLICY, "no-referrer");
    for cookie in tx_cookie.into_iter().chain(session_cookie) {
        response = response.header(http::header::SET_COOKIE, cookie);
    }
    response
        .body(full_body(Bytes::new()))
        .expect("validated OIDC redirect is an HTTP response")
}

fn unique_parameter<'a>(
    pairs: &'a [(String, String)],
    name: &str,
) -> Result<Option<&'a str>, Failure> {
    let mut found = pairs
        .iter()
        .filter_map(|(key, value)| (key == name).then_some(value.as_str()));
    let result = found.next();
    if found.next().is_some() {
        return Err(Failure::StateInvalid);
    }
    Ok(result)
}

fn form_pairs(query: &str) -> Option<Vec<(String, String)>> {
    if query.len() > MAX_QUERY_BYTES {
        return None;
    }
    query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            Some((decode_form_part(key)?, decode_form_part(value)?))
        })
        .collect()
}

fn decode_form_part(raw: &str) -> Option<String> {
    let mut bytes = raw.bytes();
    let mut decoded = Vec::with_capacity(raw.len());
    while let Some(byte) = bytes.next() {
        decoded.push(match byte {
            b'+' => b' ',
            b'%' => {
                let high = char::from(bytes.next()?).to_digit(16)?;
                let low = char::from(bytes.next()?).to_digit(16)?;
                (high * 16 + low) as u8
            }
            _ => byte,
        });
    }
    String::from_utf8(decoded).ok()
}
