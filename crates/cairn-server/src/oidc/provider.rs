//! Bounded OIDC discovery and code exchange over the shared SSRF guard.

use super::token::{Jwks, Token};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::{Buf, Bytes};
use cairn_auth::{OidcAlgorithm, uri_encode};
use cairn_control::oidc::{OidcDiscovery, OidcDiscoveryProbe, issuer_uri, provider_endpoint};
use http::{HeaderValue, Method, Request, Uri};
use http_body_util::{BodyExt, Full, Limited};
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;
use zeroize::Zeroizing;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_METADATA_BYTES: usize = 128 * 1024;
const MAX_TOKEN_RESPONSE_BYTES: usize = 64 * 1024;

pub(super) const AUTHORIZATION_PARAMETERS: &[&str] = &[
    "response_type",
    "response_mode",
    "client_id",
    "redirect_uri",
    "scope",
    "state",
    "nonce",
    "code_challenge",
    "code_challenge_method",
    "request",
    "request_uri",
];

#[derive(Clone)]
pub(crate) struct Provider {
    client: Client<HttpsConnector<cairn_net::GuardedHttpConnector>, Full<Bytes>>,
}

#[derive(Deserialize)]
struct DiscoveryDocument {
    #[serde(flatten)]
    endpoints: OidcDiscovery,
    id_token_signing_alg_values_supported: Vec<String>,
    token_endpoint_auth_methods_supported: Option<Vec<String>>,
    code_challenge_methods_supported: Option<Vec<String>>,
    response_types_supported: Option<Vec<String>>,
}

pub(super) struct Discovery {
    pub endpoints: OidcDiscovery,
    pub algorithms: Vec<String>,
}

#[derive(Deserialize)]
struct TokenResponse {
    id_token: String,
}

impl Provider {
    pub(crate) fn new(allow_internal: bool) -> Self {
        let mut connector =
            cairn_net::guarded_http_connector(cairn_net::GuardConfig::new(allow_internal));
        connector.set_connect_timeout(Some(CONNECT_TIMEOUT));
        let https = HttpsConnectorBuilder::new()
            .with_webpki_roots()
            .https_or_http()
            .enable_http1()
            .wrap_connector(connector);
        let client = Client::builder(TokioExecutor::new()).build(https);
        Self { client }
    }

    pub(super) async fn discover(&self, issuer: &str) -> Option<Discovery> {
        let issuer_url = issuer_uri(issuer)?;
        let well_known: Uri = format!(
            "{}/.well-known/openid-configuration",
            issuer.trim_end_matches('/')
        )
        .parse()
        .ok()?;
        let request = self.build_request(Method::GET, well_known, Bytes::new())?;
        let document: DiscoveryDocument = self.json(request, MAX_METADATA_BYTES).await?;
        let endpoints = document.endpoints;
        let authorization = provider_endpoint(&endpoints.authorization_endpoint)?;
        if endpoints.issuer != issuer
            || !endpoint_is_compatible(&issuer_url, &authorization)
            || authorization.query().is_some_and(|query| {
                super::form_pairs(query).is_none_or(|pairs| {
                    pairs
                        .iter()
                        .any(|(key, _)| AUTHORIZATION_PARAMETERS.contains(&key.as_str()))
                })
            })
            || endpoints.scopes_supported.len() > 128
            || endpoints
                .scopes_supported
                .iter()
                .any(|value| value.len() > 128)
            || !supports_or_unspecified(
                document.token_endpoint_auth_methods_supported,
                "client_secret_basic",
            )
            || !supports_or_unspecified(document.code_challenge_methods_supported, "S256")
            || !supports_or_unspecified(document.response_types_supported, "code")
        {
            return None;
        }
        for endpoint in [&endpoints.token_endpoint, &endpoints.jwks_uri] {
            if !endpoint_is_compatible(&issuer_url, &provider_endpoint(endpoint)?) {
                return None;
            }
        }
        let mut algorithms = Vec::new();
        for name in document.id_token_signing_alg_values_supported {
            if OidcAlgorithm::from_jose(&name).is_some() && !algorithms.contains(&name) {
                algorithms.push(name);
            }
        }
        (!algorithms.is_empty()).then_some(Discovery {
            endpoints,
            algorithms,
        })
    }

    pub(super) async fn jwks(&self, url: &str) -> Option<Jwks> {
        let request = self.build_request(Method::GET, provider_endpoint(url)?, Bytes::new())?;
        let jwks: Jwks = self.json(request, MAX_METADATA_BYTES).await?;
        jwks.is_bounded().then_some(jwks)
    }

    pub(super) async fn exchange(
        &self,
        transaction: &super::Transaction,
        client_id: &str,
        secret: &str,
        code: &str,
    ) -> Option<Token> {
        let uri = provider_endpoint(&transaction.token_endpoint)?;
        // OAuth Basic credentials form-encode each component before concatenating with ':'.
        let credentials =
            Zeroizing::new(format!("{}:{}", form_value(client_id), form_value(secret)));
        let encoded = Zeroizing::new(format!("Basic {}", STANDARD.encode(credentials.as_bytes())));
        let mut authorization = HeaderValue::from_str(&encoded).ok()?;
        authorization.set_sensitive(true);
        let body = form(&[
            ("grant_type", "authorization_code"),
            ("code", code),
            ("redirect_uri", &transaction.redirect_uri),
            ("code_verifier", &transaction.verifier),
        ]);
        let mut request = self.build_request(Method::POST, uri, Bytes::from(body))?;
        request
            .headers_mut()
            .insert(http::header::AUTHORIZATION, authorization);
        request.headers_mut().insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/x-www-form-urlencoded"),
        );
        let token: TokenResponse = self.json(request, MAX_TOKEN_RESPONSE_BYTES).await?;
        Some(Token(Zeroizing::new(token.id_token)))
    }

    fn build_request(&self, method: Method, uri: Uri, body: Bytes) -> Option<Request<Full<Bytes>>> {
        Request::builder()
            .method(method)
            .uri(uri)
            .header(http::header::ACCEPT, "application/json")
            .header(http::header::USER_AGENT, "cairn-oidc")
            .body(Full::new(body))
            .ok()
    }

    async fn json<T: DeserializeOwned>(
        &self,
        request: Request<Full<Bytes>>,
        limit: usize,
    ) -> Option<T> {
        tokio::time::timeout(REQUEST_TIMEOUT, async {
            // The client does not follow redirects. Never forward credentials to a Location target.
            let response = self.client.request(request).await.ok()?;
            if !response.status().is_success() {
                return None;
            }
            let mut body = Limited::new(response.into_body(), limit)
                .collect()
                .await
                .ok()?
                .aggregate();
            let mut raw = Zeroizing::new(Vec::with_capacity(body.remaining()));
            while body.has_remaining() {
                let bytes = body.chunk();
                raw.extend_from_slice(bytes);
                let consumed = bytes.len();
                body.advance(consumed);
            }
            serde_json::from_slice(&raw).ok()
        })
        .await
        .ok()?
    }
}

impl OidcDiscoveryProbe for Provider {
    fn probe<'a>(
        &'a self,
        issuer: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<OidcDiscovery>> + Send + 'a>> {
        Box::pin(async move {
            let discovery = self.discover(issuer).await?;
            let keys = self.jwks(&discovery.endpoints.jwks_uri).await?;
            keys.has_signing_key(&discovery.algorithms)
                .then_some(discovery.endpoints)
        })
    }
}

fn supports_or_unspecified(advertised: Option<Vec<String>>, required: &str) -> bool {
    advertised.is_none_or(|values| values.iter().any(|value| value == required))
}

fn endpoint_is_compatible(issuer: &Uri, uri: &Uri) -> bool {
    uri.scheme_str() != Some("http") || issuer.scheme_str() == Some("http")
}

fn form_value(value: &str) -> String {
    uri_encode(value, true).replace("%20", "+")
}

pub(super) fn form(parameters: &[(&str, &str)]) -> String {
    parameters
        .iter()
        .map(|(key, value)| format!("{key}={}", form_value(value)))
        .collect::<Vec<_>>()
        .join("&")
}
