//! Bounded OIDC discovery and code exchange over the shared SSRF guard.

use super::token::{Jwks, Token};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::{Buf, Bytes};
use cairn_auth::{OidcAlgorithm, uri_encode};
use cairn_control::oidc::{OidcDiscovery, OidcDiscoveryProbe, issuer_uri, provider_endpoint};
use cairn_net::{GuardConfig, GuardedHttpConnector, PrivateHttpsOrigin};
use cairn_types::meta::OidcSettings;
use http::{HeaderValue, Method, Request, Uri};
use http_body_util::{BodyExt, Full, Limited};
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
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
    client: HttpClient,
    private: Option<PrivateProvider>,
}

type HttpClient = Client<HttpsConnector<GuardedHttpConnector>, Full<Bytes>>;

#[derive(Clone)]
struct PrivateProvider {
    issuer: PrivateIssuer,
    client: HttpClient,
}

/// An explicitly trusted issuer, identified by its complete HTTPS URL.
#[derive(Clone)]
pub(crate) struct PrivateIssuer {
    url: String,
    origin: PrivateHttpsOrigin,
}

impl PrivateIssuer {
    pub(crate) fn parse(value: &str) -> Option<Self> {
        Some(Self {
            url: value.to_owned(),
            origin: PrivateHttpsOrigin::from_uri(&issuer_uri(value)?)?,
        })
    }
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
    pub token_auth: TokenAuth,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
pub(super) enum TokenAuth {
    #[default]
    Basic,
    Post,
}

impl TokenAuth {
    fn select(advertised: Option<Vec<String>>) -> Option<Self> {
        let Some(methods) = advertised else {
            return Some(Self::Basic);
        };
        if methods.iter().any(|method| method == "client_secret_basic") {
            Some(Self::Basic)
        } else if methods.iter().any(|method| method == "client_secret_post") {
            Some(Self::Post)
        } else {
            None
        }
    }
}

#[derive(Deserialize)]
struct TokenResponse {
    id_token: String,
}

impl Provider {
    pub(crate) fn new(allow_internal: bool, private_issuer: Option<PrivateIssuer>) -> Self {
        Self {
            client: http_client(GuardedHttpConnector::new(GuardConfig::new(allow_internal))),
            private: private_issuer.map(|issuer| PrivateProvider {
                client: http_client(GuardedHttpConnector::for_private_https_origin(
                    issuer.origin.clone(),
                )),
                issuer,
            }),
        }
    }

    fn client_for(&self, issuer: &str, destination: &Uri) -> &HttpClient {
        self.private
            .as_ref()
            .filter(|private| {
                issuer == private.issuer.url && private.issuer.origin.contains(destination)
            })
            .map_or(&self.client, |private| &private.client)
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
        let document: DiscoveryDocument = self.json(issuer, request, MAX_METADATA_BYTES).await?;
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
            || !supports_or_unspecified(document.code_challenge_methods_supported, "S256")
            || !supports_or_unspecified(document.response_types_supported, "code")
        {
            return None;
        }
        let token_auth = TokenAuth::select(document.token_endpoint_auth_methods_supported)?;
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
            token_auth,
        })
    }

    pub(super) async fn jwks(&self, issuer: &str, url: &str) -> Option<Jwks> {
        let request = self.build_request(Method::GET, provider_endpoint(url)?, Bytes::new())?;
        let jwks: Jwks = self.json(issuer, request, MAX_METADATA_BYTES).await?;
        jwks.is_bounded().then_some(jwks)
    }

    pub(super) async fn exchange(
        &self,
        transaction: &super::Transaction,
        settings: &OidcSettings,
        secret: &str,
        code: &str,
    ) -> Option<Token> {
        let uri = provider_endpoint(&transaction.token_endpoint)?;
        let mut body = Zeroizing::new(
            form(&[
                ("grant_type", "authorization_code"),
                ("code", code),
                ("redirect_uri", &transaction.redirect_uri),
                ("code_verifier", &transaction.verifier),
            ])
            .into_bytes(),
        );
        let client_id = form_value(&settings.client_id);
        let secret = Zeroizing::new(form_value(secret));
        let authorization = match transaction.token_auth {
            TokenAuth::Basic => {
                // OAuth Basic form-encodes each credential before concatenating with ':'.
                let credentials = Zeroizing::new(format!("{client_id}:{}", secret.as_str()));
                let encoded =
                    Zeroizing::new(format!("Basic {}", STANDARD.encode(credentials.as_bytes())));
                let mut header = HeaderValue::from_str(&encoded).ok()?;
                header.set_sensitive(true);
                Some(header)
            }
            TokenAuth::Post => {
                body.extend_from_slice(b"&client_id=");
                body.extend_from_slice(client_id.as_bytes());
                body.extend_from_slice(b"&client_secret=");
                body.extend_from_slice(secret.as_bytes());
                None
            }
        };
        let mut request = self.build_request(Method::POST, uri, Bytes::from_owner(body))?;
        if let Some(header) = authorization {
            request
                .headers_mut()
                .insert(http::header::AUTHORIZATION, header);
        }
        request.headers_mut().insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/x-www-form-urlencoded"),
        );
        let token: TokenResponse = self
            .json(&settings.issuer, request, MAX_TOKEN_RESPONSE_BYTES)
            .await?;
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
        issuer: &str,
        request: Request<Full<Bytes>>,
        limit: usize,
    ) -> Option<T> {
        tokio::time::timeout(REQUEST_TIMEOUT, async {
            // The client does not follow redirects. Never forward credentials to a Location target.
            let client = self.client_for(issuer, request.uri());
            let response = client.request(request).await.ok()?;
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
            let keys = self.jwks(issuer, &discovery.endpoints.jwks_uri).await?;
            keys.has_signing_key(&discovery.algorithms)
                .then_some(discovery.endpoints)
        })
    }
}

fn http_client(mut connector: GuardedHttpConnector) -> HttpClient {
    connector.set_connect_timeout(Some(CONNECT_TIMEOUT));
    let https = HttpsConnectorBuilder::new()
        .with_webpki_roots()
        .https_or_http()
        .enable_http1()
        .wrap_connector(connector);
    Client::builder(TokioExecutor::new()).build(https)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn private_client_is_used_only_by_the_exact_issuer_and_origin() {
        let issuer = "https://identity.example:8443/realms/cairn";
        let provider = Provider::new(false, PrivateIssuer::parse(issuer));
        let jwks = "https://identity.example:8443/keys".parse().unwrap();
        assert!(!std::ptr::eq(
            provider.client_for(issuer, &jwks),
            &provider.client
        ));
        for (issuer, endpoint) in [
            (
                "https://identity.example:8443/realms/other",
                "https://identity.example:8443/keys",
            ),
            (issuer, "https://identity.example/keys"),
            (issuer, "http://identity.example:8443/keys"),
            (issuer, "https://keys.example:8443/keys"),
        ] {
            let endpoint = endpoint.parse().unwrap();
            assert!(std::ptr::eq(
                provider.client_for(issuer, &endpoint),
                &provider.client
            ));
        }
    }

    #[test]
    fn client_auth_selection_preserves_the_discovery_default_and_fails_closed() {
        let select = |methods: &[&str]| {
            TokenAuth::select(Some(
                methods.iter().map(|method| (*method).to_owned()).collect(),
            ))
        };
        assert_eq!(TokenAuth::select(None), Some(TokenAuth::Basic));
        assert_eq!(
            select(&["client_secret_post", "client_secret_basic"]),
            Some(TokenAuth::Basic)
        );
        assert_eq!(select(&["client_secret_post"]), Some(TokenAuth::Post));
        assert_eq!(select(&["none", "private_key_jwt"]), None);
        assert_eq!(select(&[]), None);
    }
}
