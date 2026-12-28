use super::*;
use crate::adapter::{ListenerRole, RequestTransport};
use base64::engine::general_purpose::STANDARD;
use http::{Method, Request, header};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::client::legacy::{Client, connect::HttpConnector};
use hyper_util::rt::{TokioExecutor, TokioIo};
use serde_json::{Value, json};
use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::net::TcpListener;
use tokio::task::{JoinHandle, JoinSet};

const SECRET: &str = "test :+&client secret";
const ADMIN: &str = "cairn.cairnadmin";
const KEY_ID: &str = "test-signing-key";
// Public modulus of the existing test-only tls_a.key fixture.
const MODULUS: &str = concat!(
    "sWJyC0EjIsfsoxCHwJxfVFxId_7sDAhRs0hsSQ9lqlJCSitLujVbKaUAr3dvek94_ZjwqsBXWa0iVxa54bX2xm3",
    "Vvy0PiOrZLzwNweDd-bjZs6u2nbjnxMha_MaeHSoq_sMTy6_DFHL6_UBB5PgZrebhtkgcI60sSVGY3oC1DR9",
    "-0xXhbl1L7OlI_gsSZT9imbJd2HsG8kdkX15SDlZC3r5jvfCqeTBgPlagQUihnpl_Ir1uIqZA1t8bdql6ucy",
    "SHI8aTFC_GaU3MUJv6629ULrGmMf3LjzkStLX6rD3_GI-VvSkexWlfYTbKHLv82WWDVRg6bwk4SRh2wwnc_IHWw",
);

struct Server {
    address: SocketAddr,
    task: JoinHandle<()>,
}

impl Server {
    fn url(&self) -> String {
        format!("http://{}", self.address)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn serve<H, F>(listener: TcpListener, handler: H) -> Server
where
    H: Fn(Request<Incoming>) -> F + Clone + Send + Sync + 'static,
    F: Future<Output = Response<ResponseBody>> + Send + 'static,
{
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let mut connections = JoinSet::new();
        loop {
            tokio::select! {
                Ok((stream, _)) = listener.accept() => {
                    let handler = handler.clone();
                    connections.spawn(async move {
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(TokioIo::new(stream), service_fn(move |req| {
                                let response = handler(req);
                                async move { Ok::<_, Infallible>(response.await) }
                            }))
                            .await;
                    });
                }
                _ = connections.join_next(), if !connections.is_empty() => {}
            }
        }
    });
    Server { address, task }
}

async fn bind() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}

struct App {
    stack: Arc<AppStack>,
    console: Server,
    api: Server,
    _storage: tempfile::TempDir,
}

impl App {
    async fn new(edit: impl FnOnce(&mut crate::config::Config)) -> Self {
        let storage = tempfile::tempdir().unwrap();
        let api = bind().await;
        let console = bind().await;
        let mut cfg = crate::config::Config {
            data_dir: storage.path().join("data"),
            db_path: storage.path().join("data/cairn.db"),
            api_addr: api.local_addr().unwrap(),
            console_addr: console.local_addr().unwrap().to_string(),
            allow_internal_endpoints: true,
            ..Default::default()
        };
        edit(&mut cfg);
        let lock = crate::node_lock::NodeLock::acquire(&cfg.data_dir, &cfg.db_path).unwrap();
        let stack = Arc::new(crate::stack::build(&cfg, Arc::new(lock)).await.unwrap());
        let listener = |socket, role| {
            let stack = stack.clone();
            serve(socket, move |req| {
                let stack = stack.clone();
                async move {
                    let trusted = crate::proxy::TrustedProxies::default();
                    let transport =
                        RequestTransport::new("127.0.0.1".parse().unwrap(), false, &trusted, role);
                    let (_shutdown, watch) = tokio::sync::watch::channel(false);
                    crate::adapter::handle(stack, req, transport, "test".into(), watch).await
                }
            })
        };
        Self {
            console: listener(console, ListenerRole::Console),
            api: listener(api, ListenerRole::Api),
            stack,
            _storage: storage,
        }
    }
}

type Http = Client<HttpConnector, Full<Bytes>>;

fn client() -> Http {
    Client::builder(TokioExecutor::new()).build_http()
}

async fn send(
    client: &Http,
    method: Method,
    url: String,
    headers: &[(&str, &str)],
    document: Option<&Value>,
) -> Response<Incoming> {
    let mut request = Request::builder().method(method).uri(url);
    for (key, value) in headers {
        request = request.header(*key, *value);
    }
    let body = document.map_or_else(Bytes::new, |json| {
        request.headers_mut().unwrap().insert(
            header::CONTENT_TYPE,
            http::HeaderValue::from_static("application/json"),
        );
        Bytes::from(json.to_string())
    });
    client
        .request(request.body(Full::new(body)).unwrap())
        .await
        .unwrap()
}

async fn json_body(response: Response<Incoming>) -> Value {
    serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap()
}

fn header_text<B>(response: &Response<B>, name: &str) -> String {
    response.headers()[name].to_str().unwrap().to_owned()
}

fn cookie_pair<B>(response: &Response<B>, prefix: &str) -> String {
    response
        .headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .find(|value| value.starts_with(prefix))
        .unwrap_or_else(|| panic!("missing cookie {prefix}"))
        .split(';')
        .next()
        .unwrap()
        .to_owned()
}

#[derive(Clone, Copy, Default)]
enum ClaimsCase {
    #[default]
    Good,
    WrongNonce,
    WrongAudience,
    MissingAuthorizedParty,
    WrongIssuer,
    Expired,
    Future,
    NotBeforeAfterExpiry,
    NotBeforeEqualsExpiry,
    AccessToken,
    BadSignature,
    UnadvertisedAlgorithm,
    WrongGroup,
    MissingGroup,
    MalformedGroup,
}

#[derive(Default)]
struct Mock {
    requests: AtomicUsize,
    token_calls: AtomicUsize,
    jwks_calls: AtomicUsize,
    redirect_metadata: AtomicBool,
    post_only: AtomicBool,
    groups_without_scope: AtomicBool,
    stale_key_once: AtomicBool,
    case: Mutex<ClaimsCase>,
    codes: Mutex<HashMap<String, Authorization>>,
}

struct Authorization {
    nonce: String,
    redirect_uri: String,
    challenge: String,
}

impl Mock {
    async fn serve(self: &Arc<Self>) -> Server {
        let listener = bind().await;
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let mock = self.clone();
        serve(listener, move |req| {
            let mock = mock.clone();
            let origin = origin.clone();
            async move { mock.handle(req, &origin).await }
        })
    }

    async fn handle(&self, req: Request<Incoming>, origin: &str) -> Response<ResponseBody> {
        self.requests.fetch_add(1, Ordering::Relaxed);
        match (req.method().clone(), req.uri().path()) {
            (Method::GET, "/.well-known/openid-configuration")
                if self.redirect_metadata.load(Ordering::Relaxed) =>
            {
                redirect(&format!("{origin}/redirect-target"), None, None)
            }
            (Method::GET, "/.well-known/openid-configuration") => reply(json!({
                "issuer": origin,
                "authorization_endpoint": format!("{origin}/authorize?static=1"),
                "token_endpoint": format!("{origin}/token"),
                "jwks_uri": format!("{origin}/jwks"),
                "scopes_supported": if self.groups_without_scope.load(Ordering::Relaxed) {
                    vec!["openid", "profile", "email"]
                } else {
                    vec!["openid", "profile", "email", "groups"]
                },
                "response_types_supported": ["code"],
                "code_challenge_methods_supported": ["S256"],
                "token_endpoint_auth_methods_supported": [if self.post_only.load(Ordering::Relaxed) {
                    "client_secret_post"
                } else {
                    "client_secret_basic"
                }],
                "id_token_signing_alg_values_supported": ["RS256"]
            })),
            (Method::GET, "/jwks") => {
                self.jwks_calls.fetch_add(1, Ordering::Relaxed);
                let kid = if self.stale_key_once.swap(false, Ordering::Relaxed) {
                    "stale"
                } else {
                    KEY_ID
                };
                reply(
                    json!({"keys": [{"kty": "RSA", "kid": kid, "n": MODULUS, "e": "AQAB", "use": "sig"}]}),
                )
            }
            (Method::GET, "/authorize") => {
                let pairs: HashMap<_, _> = form_pairs(req.uri().query().unwrap())
                    .unwrap()
                    .into_iter()
                    .collect();
                assert_eq!(pairs["static"], "1");
                assert_eq!(pairs["response_type"], "code");
                assert_eq!(pairs["client_id"], "test-client");
                assert_eq!(
                    pairs["scope"],
                    if self.groups_without_scope.load(Ordering::Relaxed) {
                        "openid profile email"
                    } else {
                        "openid profile email groups"
                    }
                );
                assert_eq!(pairs["code_challenge_method"], "S256");
                assert_ne!(pairs["nonce"], pairs["state"]);
                assert_eq!(pairs["nonce"].len(), 43);
                assert_eq!(pairs["state"].len(), 43);
                let code = random().unwrap();
                self.codes.lock().unwrap().insert(
                    code.clone(),
                    Authorization {
                        nonce: pairs["nonce"].clone(),
                        redirect_uri: pairs["redirect_uri"].clone(),
                        challenge: pairs["code_challenge"].clone(),
                    },
                );
                redirect(
                    &format!(
                        "{}?{}",
                        pairs["redirect_uri"],
                        provider::form(&[
                            ("code", &code),
                            ("state", &pairs["state"]),
                            ("iss", origin),
                        ])
                    ),
                    None,
                    None,
                )
            }
            (Method::POST, "/token") => {
                self.token_calls.fetch_add(1, Ordering::Relaxed);
                let post_only = self.post_only.load(Ordering::Relaxed);
                if post_only {
                    assert!(!req.headers().contains_key(header::AUTHORIZATION));
                } else {
                    let expected = format!(
                        "Basic {}",
                        STANDARD.encode("test-client:test+%3A%2B%26client+secret")
                    );
                    assert_eq!(req.headers()[header::AUTHORIZATION], expected);
                }
                let raw = req.into_body().collect().await.unwrap().to_bytes();
                let pairs: HashMap<_, _> = form_pairs(std::str::from_utf8(&raw).unwrap())
                    .unwrap()
                    .into_iter()
                    .collect();
                assert_eq!(pairs["grant_type"], "authorization_code");
                if post_only {
                    assert_eq!(pairs["client_id"], "test-client");
                    assert_eq!(pairs["client_secret"], SECRET);
                } else {
                    assert!(!pairs.contains_key("client_secret"));
                }
                let Some(auth) = self.codes.lock().unwrap().remove(&pairs["code"]) else {
                    return json_status(400, r#"{"error":"invalid_grant"}"#);
                };
                assert_eq!(auth.redirect_uri, pairs["redirect_uri"]);
                assert_eq!(auth.challenge, pkce_challenge(&pairs["code_verifier"]));
                assert_ne!(auth.challenge, pairs["code_verifier"]);
                reply(
                    json!({"id_token": signed_token(origin, &auth.nonce, *self.case.lock().unwrap())}),
                )
            }
            _ => json_status(404, "{}"),
        }
    }
}

fn reply(value: Value) -> Response<ResponseBody> {
    json_status(200, &value.to_string())
}

fn signed_token(issuer: &str, nonce: &str, case: ClaimsCase) -> String {
    let now = cairn_crypto::SystemClock::new().now().as_secs();
    let mut header = json!({"alg": "RS256", "kid": KEY_ID, "typ": "JWT"});
    let mut claims = json!({
        "iss": issuer, "sub": "unique-provider-subject",
        "aud": ["test-client", "audience-two"], "azp": "test-client",
        "exp": now + 180, "iat": now, "nbf": now,
        "nonce": nonce, "groups": ["operators", "admins"],
        "name": "OIDC test user", "email": "cairn",
    });
    match case {
        ClaimsCase::Good | ClaimsCase::BadSignature => {}
        ClaimsCase::WrongNonce => claims["nonce"] = json!("incorrect"),
        ClaimsCase::WrongAudience => claims["aud"] = json!(["not-our-client"]),
        ClaimsCase::MissingAuthorizedParty => {
            claims.as_object_mut().unwrap().remove("azp");
        }
        ClaimsCase::WrongIssuer => claims["iss"] = json!("https://wrong.example"),
        ClaimsCase::Expired => claims["exp"] = json!(now - 61),
        ClaimsCase::Future => claims["nbf"] = json!(now + 61),
        ClaimsCase::NotBeforeAfterExpiry => {
            claims["iat"] = json!(now - 10);
            claims["exp"] = json!(now + 10);
            claims["nbf"] = json!(now + 20);
        }
        ClaimsCase::NotBeforeEqualsExpiry => {
            claims["iat"] = json!(now - 10);
            claims["exp"] = json!(now + 10);
            claims["nbf"] = json!(now + 10);
        }
        ClaimsCase::AccessToken => header["typ"] = json!("at+jwt"),
        ClaimsCase::UnadvertisedAlgorithm => header["alg"] = json!("PS256"),
        ClaimsCase::WrongGroup => claims["groups"] = json!(["Admins", "admins-extra"]),
        ClaimsCase::MissingGroup => {
            claims.as_object_mut().unwrap().remove("groups");
        }
        ClaimsCase::MalformedGroup => claims["groups"] = json!(["admins", 5]),
    }
    let signing_input = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(header.to_string()),
        URL_SAFE_NO_PAD.encode(claims.to_string())
    );
    let key = rustls_pemfile::private_key(&mut &include_bytes!("../../testdata/tls_a.key")[..])
        .unwrap()
        .unwrap();
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let key = provider.key_provider.load_private_key(key).unwrap();
    let signer = key
        .choose_scheme(&[rustls::SignatureScheme::RSA_PKCS1_SHA256])
        .unwrap();
    let mut signature = signer.sign(signing_input.as_bytes()).unwrap();
    if matches!(case, ClaimsCase::BadSignature) {
        signature[0] ^= 1;
    }
    format!("{signing_input}.{}", URL_SAFE_NO_PAD.encode(signature))
}

fn settings(provider: &Server, revision: i64) -> Value {
    json!({
        "enabled": true, "display_name": "Mock sign-in", "issuer": provider.url(),
        "client_id": "test-client", "client_secret": SECRET,
        "scopes": ["openid", "profile", "email", "groups"], "group_claim": "groups",
        "allowed_groups": ["admins"], "revision": revision,
    })
}

async fn save(client: &Http, app: &App, settings: &Value) -> Response<Incoming> {
    send(
        client,
        Method::PUT,
        format!("{}/api/v1/settings/oidc", app.api.url()),
        &[("authorization", &format!("Bearer {ADMIN}"))],
        Some(settings),
    )
    .await
}

async fn start(client: &Http, app: &App) -> (String, String) {
    let login = send(
        client,
        Method::GET,
        format!("{}{LOGIN_PATH}", app.console.url()),
        &[],
        None,
    )
    .await;
    assert_eq!(login.status(), 302);
    assert_eq!(login.headers()[header::CACHE_CONTROL], "no-store");
    let cookie = header_text(&login, "set-cookie");
    assert!(cookie.contains("HttpOnly") && cookie.contains("SameSite=Lax"));
    let authorization = send(
        client,
        Method::GET,
        header_text(&login, "location"),
        &[],
        None,
    )
    .await;
    (
        cookie_pair(&login, LOOPBACK_COOKIE),
        header_text(&authorization, "location"),
    )
}

async fn callback_response(
    client: &Http,
    callback_url: String,
    cookie: &str,
) -> Response<Incoming> {
    let response = send(
        client,
        Method::GET,
        callback_url,
        &[("cookie", cookie)],
        None,
    )
    .await;
    assert_eq!(response.status(), 302);
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    assert_eq!(response.headers()[header::REFERRER_POLICY], "no-referrer");
    assert_eq!(
        cookie_pair(&response, LOOPBACK_COOKIE),
        format!("{LOOPBACK_COOKIE}=")
    );
    response
}

#[tokio::test]
async fn provider_sign_in_settings_priority_and_session_lifecycle() {
    let mock = Arc::new(Mock::default());
    let provider = mock.serve().await;
    let app = App::new(|_| {}).await;
    let client = client();
    let console = app.console.url();
    let api = app.api.url();
    let admin = format!("Bearer {ADMIN}");

    for path in [STATUS_PATH, LOGIN_PATH, CALLBACK_PATH] {
        let result = send(
            &client,
            Method::GET,
            format!("{api}{path}"),
            &[("authorization", &admin)],
            None,
        )
        .await;
        assert_eq!(result.status(), 404);
    }
    let status = send(
        &client,
        Method::GET,
        format!("{console}{STATUS_PATH}"),
        &[],
        None,
    )
    .await;
    assert_eq!(
        json_body(status).await,
        json!({"enabled": false, "display_name": "Single sign-on"})
    );
    let settings_url = format!("{console}/api/v1/settings/oidc");
    let rejected = send(&client, Method::GET, settings_url.clone(), &[], None).await;
    assert_eq!(rejected.status(), 403);
    let local = send(
        &client,
        Method::POST,
        format!("{console}/api/v1/session"),
        &[("origin", &console)],
        Some(&json!({"access_key":"cairn","secret_key":"cairnadmin"})),
    )
    .await;
    assert_eq!(local.status(), 200);
    let local_cookie = cookie_pair(&local, "cairn_session=");
    let wrong_origin = send(
        &client,
        Method::PUT,
        settings_url.clone(),
        &[("cookie", &local_cookie), ("origin", &api)],
        Some(&settings(&provider, 0)),
    )
    .await;
    assert_eq!(wrong_origin.status(), 403);
    let mut invalid = settings(&provider, 0);
    invalid["allowed_groups"] = json!([]);
    assert_eq!(save(&client, &app, &invalid).await.status(), 400);
    let mut missing_issuer = settings(&provider, 0);
    missing_issuer["enabled"] = json!(false);
    missing_issuer["issuer"] = json!("");
    assert_eq!(save(&client, &app, &missing_issuer).await.status(), 400);
    assert_eq!(mock.requests.load(Ordering::Relaxed), 0);
    let saved = save(&client, &app, &settings(&provider, 0)).await;
    assert_eq!(saved.status(), 200);
    let view = json_body(saved).await;
    assert_eq!(view["source"], "database");
    assert_eq!(view["has_client_secret"], true);
    assert_eq!(view["callback_url"], format!("{console}{CALLBACK_PATH}"));
    assert_eq!(view["revision"], 1);
    assert!(view.get("client_secret").is_none() && !view.to_string().contains(SECRET));
    let sealed = app
        .stack
        .meta
        .oidc_config()
        .await
        .unwrap()
        .unwrap()
        .client_secret_sealed
        .unwrap();
    assert!(sealed.starts_with(b"CRK1"));
    assert_eq!(
        &*app.stack.crypto.open(&sealed, &Nonce(Vec::new())).unwrap(),
        SECRET.as_bytes()
    );
    assert_eq!(
        save(&client, &app, &settings(&provider, 0)).await.status(),
        409
    );
    assert_eq!(app.stack.meta.count_users().await.unwrap(), 1);

    let (tx_cookie, callback) = start(&client, &app).await;
    let wrong_state = callback.replace("&state=", "&state=incorrect");
    let invalid_state = callback_response(&client, wrong_state, &tx_cookie).await;
    assert_eq!(
        header_text(&invalid_state, "location"),
        "/#/login?oidc_error=state_invalid"
    );
    let absent_tx = callback_response(&client, callback.clone(), "").await;
    assert_eq!(
        header_text(&absent_tx, "location"),
        "/#/login?oidc_error=state_invalid"
    );
    let duplicate_cookie = format!("{tx_cookie}; {tx_cookie}");
    let duplicate = callback_response(&client, callback.clone(), &duplicate_cookie).await;
    assert_eq!(
        header_text(&duplicate, "location"),
        "/#/login?oidc_error=state_invalid"
    );
    let (_, query) = callback.split_once('?').unwrap();
    let query = form_pairs(query).unwrap();
    let state = unique_parameter(&query, "state").unwrap().unwrap();
    let provider_denied = callback_response(
        &client,
        format!("{console}{CALLBACK_PATH}?state={state}&error=access_denied&error_description=private-details"),
        &tx_cookie,
    )
    .await;
    assert_eq!(
        header_text(&provider_denied, "location"),
        "/#/login?oidc_error=denied"
    );
    assert_eq!(mock.token_calls.load(Ordering::Relaxed), 0);
    let jwks_before = mock.jwks_calls.load(Ordering::Relaxed);
    mock.stale_key_once.store(true, Ordering::Relaxed);
    let signed_in = callback_response(&client, callback.clone(), &tx_cookie).await;
    assert_eq!(header_text(&signed_in, "location"), "/");
    assert_eq!(mock.jwks_calls.load(Ordering::Relaxed) - jwks_before, 2);
    let session = cookie_pair(&signed_in, "cairn_session=");
    let replay = callback_response(&client, callback, &tx_cookie).await;
    assert_eq!(
        header_text(&replay, "location"),
        "/#/login?oidc_error=exchange_failed"
    );
    assert_eq!(app.stack.meta.count_users().await.unwrap(), 2);
    let linked = app
        .stack
        .meta
        .oidc_identity(&provider.url(), "unique-provider-subject")
        .await
        .unwrap()
        .unwrap();
    assert_ne!(linked.user_id.0, "cairn");
    let whoami = send(
        &client,
        Method::GET,
        format!("{console}/api/v1/session"),
        &[("cookie", &session)],
        None,
    )
    .await;
    assert_eq!(json_body(whoami).await["role"], "administrator");
    let native = send(
        &client,
        Method::GET,
        format!("{api}/api/v1/overview"),
        &[("cookie", &session)],
        None,
    )
    .await;
    assert_eq!(native.status(), 403);
    let raw_session = URL_SAFE_NO_PAD
        .decode(session.split_once('=').unwrap().1)
        .unwrap();
    let bearer = format!("Bearer {}", std::str::from_utf8(&raw_session).unwrap());
    let raw_native = send(
        &client,
        Method::GET,
        format!("{api}/api/v1/overview"),
        &[("authorization", &bearer)],
        None,
    )
    .await;
    assert!(!raw_native.status().is_success());
    let logout = send(
        &client,
        Method::DELETE,
        format!("{console}/api/v1/session"),
        &[("cookie", &session), ("origin", &api)],
        None,
    )
    .await;
    assert_eq!(logout.status(), 403);
    let logout = send(
        &client,
        Method::DELETE,
        format!("{console}/api/v1/session"),
        &[("cookie", &session), ("origin", &console)],
        None,
    )
    .await;
    assert_eq!(logout.status(), 200);
    let expired = send(
        &client,
        Method::GET,
        format!("{console}/api/v1/session"),
        &[("cookie", &session)],
        None,
    )
    .await;
    assert_eq!(expired.status(), 401);
    assert_eq!(cookie_pair(&expired, "cairn_session="), "cairn_session=");

    let (tx, callback) = start(&client, &app).await;
    let signed_in = callback_response(&client, callback, &tx).await;
    assert_eq!(header_text(&signed_in, "location"), "/");
    let before_save = cookie_pair(&signed_in, "cairn_session=");
    assert_eq!(app.stack.meta.count_users().await.unwrap(), 2);
    let (stale_tx, stale_callback) = start(&client, &app).await;
    let mut update = settings(&provider, 1);
    update["display_name"] = json!("Renamed");
    update["client_secret"] = json!("");
    let saved = save(&client, &app, &update).await;
    assert_eq!(saved.status(), 200);
    assert_eq!(json_body(saved).await["revision"], 2);
    assert_eq!(
        app.stack
            .meta
            .oidc_config()
            .await
            .unwrap()
            .unwrap()
            .client_secret_sealed
            .unwrap(),
        sealed
    );
    let former = send(
        &client,
        Method::GET,
        format!("{console}/api/v1/session"),
        &[("cookie", &before_save)],
        None,
    )
    .await;
    assert_eq!(former.status(), 401);
    let stale = callback_response(&client, stale_callback, &stale_tx).await;
    assert_eq!(
        header_text(&stale, "location"),
        "/#/login?oidc_error=state_invalid"
    );
    let local_whoami = send(
        &client,
        Method::GET,
        format!("{console}/api/v1/session"),
        &[("cookie", &local_cookie)],
        None,
    )
    .await;
    assert_eq!(local_whoami.status(), 200);

    let (tx, callback) = start(&client, &app).await;
    let signed_in = callback_response(&client, callback, &tx).await;
    let before_deactivate = cookie_pair(&signed_in, "cairn_session=");
    app.stack
        .meta
        .submit(Mutation::DeactivateUser(linked.user_id))
        .await
        .unwrap();
    let former = send(
        &client,
        Method::GET,
        settings_url,
        &[("cookie", &before_deactivate)],
        None,
    )
    .await;
    assert_eq!(former.status(), 401);
    let (tx, callback) = start(&client, &app).await;
    let denied = callback_response(&client, callback, &tx).await;
    assert_eq!(
        header_text(&denied, "location"),
        "/#/login?oidc_error=not_allowed"
    );
    assert_eq!(app.stack.meta.count_users().await.unwrap(), 2);
    let provider_requests = mock.requests.load(Ordering::Relaxed);
    let mut disable = settings(&provider, 2);
    disable["enabled"] = json!(false);
    disable.as_object_mut().unwrap().remove("client_secret");
    assert_eq!(save(&client, &app, &disable).await.status(), 200);
    assert_eq!(mock.requests.load(Ordering::Relaxed), provider_requests);
    let disabled = send(
        &client,
        Method::GET,
        format!("{console}{STATUS_PATH}"),
        &[],
        None,
    )
    .await;
    assert_eq!(json_body(disabled).await["enabled"], false);
}

#[tokio::test]
async fn provider_can_use_client_secret_post_and_supply_groups_without_a_groups_scope() {
    let mock = Arc::new(Mock::default());
    mock.post_only.store(true, Ordering::Relaxed);
    mock.groups_without_scope.store(true, Ordering::Relaxed);
    let provider = mock.serve().await;
    let app = App::new(|_| {}).await;
    let client = client();
    let mut config = settings(&provider, 0);
    config["scopes"] = json!(["openid", "profile", "email"]);
    assert_eq!(save(&client, &app, &config).await.status(), 200);
    let (cookie, callback) = start(&client, &app).await;
    let response = callback_response(&client, callback, &cookie).await;
    assert_eq!(header_text(&response, "location"), "/");
    let session = cookie_pair(&response, "cairn_session=");
    let identity = send(
        &client,
        Method::GET,
        format!("{}/api/v1/session", app.console.url()),
        &[("cookie", &session)],
        None,
    )
    .await;
    assert_eq!(identity.status(), 200);
    assert_eq!(mock.token_calls.load(Ordering::Relaxed), 1);
    *mock.case.lock().unwrap() = ClaimsCase::MissingGroup;
    let (cookie, callback) = start(&client, &app).await;
    let response = callback_response(&client, callback, &cookie).await;
    assert_eq!(
        header_text(&response, "location"),
        "/#/login?oidc_error=group_denied"
    );
}

#[tokio::test]
async fn provider_failures_are_bounded_and_claim_checks_precede_provisioning() {
    let mock = Arc::new(Mock::default());
    let provider = mock.serve().await;
    let app = App::new(|_| {}).await;
    let client = client();
    mock.redirect_metadata.store(true, Ordering::Relaxed);
    let failed = save(&client, &app, &settings(&provider, 0)).await;
    assert_eq!(failed.status(), 502);
    assert!(!json_body(failed).await.to_string().contains(SECRET));
    assert_eq!(
        mock.requests.load(Ordering::Relaxed),
        1,
        "discovery does not follow redirects"
    );
    assert!(app.stack.meta.oidc_config().await.unwrap().is_none());
    assert!(
        Provider::new(false, None)
            .discover(&provider.url())
            .await
            .is_none(),
        "loopback requires the shared internal-endpoint opt-in"
    );
    assert_eq!(mock.requests.load(Ordering::Relaxed), 1);
    mock.redirect_metadata.store(false, Ordering::Relaxed);
    assert_eq!(
        save(&client, &app, &settings(&provider, 0)).await.status(),
        200
    );
    for (case, error) in [
        (ClaimsCase::WrongNonce, "token_invalid"),
        (ClaimsCase::WrongAudience, "token_invalid"),
        (ClaimsCase::MissingAuthorizedParty, "token_invalid"),
        (ClaimsCase::WrongIssuer, "token_invalid"),
        (ClaimsCase::Expired, "token_invalid"),
        (ClaimsCase::Future, "token_invalid"),
        (ClaimsCase::NotBeforeAfterExpiry, "token_invalid"),
        (ClaimsCase::NotBeforeEqualsExpiry, "token_invalid"),
        (ClaimsCase::AccessToken, "token_invalid"),
        (ClaimsCase::BadSignature, "token_invalid"),
        (ClaimsCase::UnadvertisedAlgorithm, "token_invalid"),
        (ClaimsCase::WrongGroup, "group_denied"),
        (ClaimsCase::MissingGroup, "group_denied"),
        (ClaimsCase::MalformedGroup, "group_denied"),
    ] {
        *mock.case.lock().unwrap() = case;
        let (tx, callback) = start(&client, &app).await;
        let denied = callback_response(&client, callback, &tx).await;
        assert_eq!(
            header_text(&denied, "location"),
            format!("/#/login?oidc_error={error}")
        );
        assert_eq!(app.stack.meta.count_users().await.unwrap(), 1);
    }
}

#[tokio::test]
async fn environment_settings_override_stored_settings_and_cannot_be_edited() {
    let mock = Arc::new(Mock::default());
    let provider = mock.serve().await;
    let app = App::new(|cfg| {
        cfg.oidc_enabled = Some(true);
        cfg.oidc_display_name = Some("Environment sign-in".into());
        cfg.oidc_issuer = Some(provider.url());
        cfg.oidc_client_id = Some("test-client".into());
        cfg.oidc_client_secret = Some(SECRET.into());
        cfg.oidc_allowed_groups = Some("admins".into());
    })
    .await;
    app.stack
        .meta
        .submit(Mutation::SetOidcConfig(Box::default()))
        .await
        .unwrap();
    let client = client();
    let url = format!("{}/api/v1/settings/oidc", app.api.url());
    let admin = format!("Bearer {ADMIN}");
    let status = send(
        &client,
        Method::GET,
        url.clone(),
        &[("authorization", &admin)],
        None,
    )
    .await;
    let view = json_body(status).await;
    assert_eq!(view["source"], "environment");
    assert_eq!(view["editable"], false);
    assert_eq!(view["enabled"], true);
    assert_eq!(view["revision"], 0);
    assert_eq!(view["display_name"], "Environment sign-in");
    assert!(!view.to_string().contains(SECRET));
    assert_eq!(
        save(&client, &app, &settings(&provider, 1)).await.status(),
        409
    );
    let probe = send(
        &client,
        Method::POST,
        format!("{url}/test"),
        &[("authorization", &admin)],
        Some(&json!({})),
    )
    .await;
    assert_eq!(probe.status(), 200);
    assert_eq!(json_body(probe).await["issuer"], provider.url());
    let (tx, callback) = start(&client, &app).await;
    let result = callback_response(&client, callback, &tx).await;
    let raw_cookie = cookie_pair(&result, "cairn_session=");
    let encoded = raw_cookie.split_once('=').unwrap().1;
    let raw = String::from_utf8(URL_SAFE_NO_PAD.decode(encoded).unwrap()).unwrap();
    assert!(session_hash(&raw, true).is_some());
    assert!(
        session_hash(&raw, false).is_none(),
        "environment session cannot cross source boundary"
    );
}

#[test]
fn transaction_cookie_requires_the_correct_sealed_state_origin_and_lifetime() {
    let crypto = cairn_crypto::SystemCrypto::new([0; 32].into());
    let redirect_uri = "https://console.example/api/v1/session/oidc/callback";
    let tx = Transaction {
        purpose: "cairn-console-oidc:v1".into(),
        config: ConfigWitness::Database(1),
        state: "test-state".into(),
        nonce: "nonce".into(),
        verifier: "verifier".into(),
        redirect_uri: redirect_uri.into(),
        token_endpoint: "https://provider.example/token".into(),
        token_auth: TokenAuth::Basic,
        jwks_uri: "https://provider.example/jwks".into(),
        algorithms: vec!["RS256".into()],
        created_at: 1000,
        expires_at: 1000 + TX_LIFETIME_SECS * 1000,
    };
    let sealed = crypto
        .seal(&serde_json::to_vec(&tx).unwrap())
        .unwrap()
        .ciphertext;
    let value = URL_SAFE_NO_PAD.encode(&sealed);
    let cookie = transaction_cookie(&value, true, TX_LIFETIME_SECS);
    assert!(cookie.starts_with(SECURE_COOKIE));
    assert!(cookie.contains("Secure; HttpOnly; SameSite=Lax; Path=/"));
    assert!(open_transaction(&crypto, &value, "test-state", redirect_uri, Timestamp(2000)).is_ok());
    assert!(
        open_transaction(
            &crypto,
            &value,
            "test-state",
            redirect_uri,
            Timestamp(tx.expires_at)
        )
        .is_err()
    );
    assert!(open_transaction(&crypto, &value, "other", redirect_uri, Timestamp(2000)).is_err());
    assert!(
        open_transaction(
            &crypto,
            &value,
            "test-state",
            "https://different.example",
            Timestamp(2000)
        )
        .is_err()
    );
    let mut wrong = sealed;
    wrong[20] ^= 1;
    assert!(
        open_transaction(
            &crypto,
            &URL_SAFE_NO_PAD.encode(wrong),
            "test-state",
            redirect_uri,
            Timestamp(2000)
        )
        .is_err()
    );
    assert_eq!(
        pkce_challenge("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"),
        "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
    );
}
