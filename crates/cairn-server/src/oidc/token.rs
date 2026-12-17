//! Strict OIDC ID-token verification. Unverified claims never reach provisioning.

use super::{Failure, Transaction};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use cairn_auth::OidcAlgorithm;
use cairn_types::meta::OidcSettings;
use cairn_types::{Crypto, Timestamp};
use serde::de::{MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::{Map, Value};
use zeroize::Zeroizing;

const MAX_TOKEN_BYTES: usize = 24 * 1024;
const CLOCK_SKEW_SECS: i64 = 60;

pub(super) struct Token(pub Zeroizing<String>);

#[derive(Deserialize)]
struct Header {
    alg: String,
    kid: Option<String>,
    typ: Option<String>,
    crit: Option<Vec<String>>,
    b64: Option<bool>,
}

#[derive(Deserialize)]
pub(super) struct Jwks {
    keys: Vec<Jwk>,
}

#[derive(Deserialize)]
struct Jwk {
    kty: String,
    kid: Option<String>,
    alg: Option<String>,
    #[serde(rename = "use")]
    usage: Option<String>,
    key_ops: Option<Vec<String>>,
    n: Option<String>,
    e: Option<String>,
    crv: Option<String>,
    x: Option<String>,
    y: Option<String>,
}

enum PublicKey {
    Rsa { modulus: Vec<u8>, exponent: Vec<u8> },
    Ec(Vec<u8>),
}

impl Jwk {
    fn key(&self, algorithm: OidcAlgorithm, name: &str) -> Option<PublicKey> {
        if self.alg.as_deref().is_some_and(|value| value != name)
            || self.usage.as_deref().is_some_and(|value| value != "sig")
            || self
                .key_ops
                .as_ref()
                .is_some_and(|ops| !ops.iter().any(|op| op == "verify"))
        {
            return None;
        }
        if algorithm.is_rsa() && self.kty == "RSA" {
            let modulus = decode(self.n.as_deref()?, 1024)?;
            let exponent = decode(self.e.as_deref()?, 8)?;
            if (256..=1024).contains(&modulus.len())
                && modulus.first().is_some_and(|byte| *byte != 0)
                && exponent.first().is_some_and(|byte| *byte != 0)
            {
                return Some(PublicKey::Rsa { modulus, exponent });
            }
        } else if self.kty == "EC"
            && let Some((curve, width)) = algorithm.ec_curve()
            && self.crv.as_deref() == Some(curve)
        {
            let x = decode(self.x.as_deref()?, width)?;
            let y = decode(self.y.as_deref()?, width)?;
            if x.len() == width && y.len() == width {
                let mut bytes = Vec::with_capacity(1 + 2 * width);
                bytes.push(4);
                bytes.extend(x);
                bytes.extend(y);
                return Some(PublicKey::Ec(bytes));
            }
        }
        None
    }
}

impl Jwks {
    pub(super) fn is_bounded(&self) -> bool {
        !self.keys.is_empty() && self.keys.len() <= 32
    }

    pub(super) fn has_signing_key(&self, supported: &[String]) -> bool {
        supported.iter().any(|name| {
            OidcAlgorithm::from_jose(name).is_some_and(|algorithm| {
                self.keys
                    .iter()
                    .any(|key| key.key(algorithm, name).is_some())
            })
        })
    }
}

pub(super) struct ParsedToken<'a> {
    header: Header,
    algorithm: OidcAlgorithm,
    signed: &'a [u8],
    claims_b64: &'a str,
    signature: Vec<u8>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Verification {
    Verified,
    UnknownKey,
    Invalid,
}

pub(super) struct Identity {
    pub subject: String,
    pub email: String,
    pub name: String,
}

impl Token {
    pub(super) fn parse(&self, algorithms: &[String]) -> Option<ParsedToken<'_>> {
        let raw = self.0.as_str();
        if raw.len() > MAX_TOKEN_BYTES {
            return None;
        }
        let (signed, signature) = raw.rsplit_once('.')?;
        let (protected, claims_b64) = signed.split_once('.')?;
        // Compact JWS has exactly three non-empty base64url segments.
        if claims_b64.is_empty() || claims_b64.contains('.') {
            return None;
        }
        let header: Header = serde_json::from_slice(&decode(protected, 1024)?).ok()?;
        let algorithm = OidcAlgorithm::from_jose(&header.alg)?;
        if !algorithms.contains(&header.alg)
            || header
                .kid
                .as_ref()
                .is_some_and(|kid| kid.is_empty() || kid.len() > 256)
            || header
                .typ
                .as_deref()
                .is_some_and(|typ| !typ.eq_ignore_ascii_case("JWT"))
            || header.crit.is_some()
            || header.b64.is_some()
        {
            return None;
        }
        Some(ParsedToken {
            header,
            algorithm,
            signed: signed.as_bytes(),
            claims_b64,
            signature: decode(signature, 1024)?,
        })
    }
}

impl ParsedToken<'_> {
    pub(super) fn verify(&self, jwks: &Jwks) -> Verification {
        let matching_id = |key: &&Jwk| {
            self.header
                .kid
                .as_ref()
                .is_none_or(|kid| key.kid.as_ref() == Some(kid))
        };
        let mut matches = jwks.keys.iter().filter(matching_id).peekable();
        if matches.peek().is_none() {
            return Verification::UnknownKey;
        }
        let mut signing = matches.filter_map(|key| key.key(self.algorithm, &self.header.alg));
        let Some(key) = signing.next() else {
            return Verification::Invalid;
        };
        if signing.next().is_some() {
            return Verification::Invalid;
        }
        let verified = match key {
            PublicKey::Rsa { modulus, exponent } => {
                self.algorithm
                    .verify_rsa(&modulus, &exponent, self.signed, &self.signature)
            }
            PublicKey::Ec(public_key) => {
                self.algorithm
                    .verify_ec(&public_key, self.signed, &self.signature)
            }
        };
        if verified {
            Verification::Verified
        } else {
            Verification::Invalid
        }
    }

    pub(super) fn identity(
        &self,
        settings: &OidcSettings,
        tx: &Transaction,
        now: Timestamp,
        crypto: &dyn Crypto,
    ) -> Result<Identity, Failure> {
        let raw =
            Zeroizing::new(decode(self.claims_b64, MAX_TOKEN_BYTES).ok_or(Failure::TokenInvalid)?);
        let claims: Claims = serde_json::from_slice(&raw).map_err(|_| Failure::TokenInvalid)?;
        let claims = claims.0;
        let string = |name| claims.get(name).and_then(Value::as_str);
        let seconds = |name| {
            claims
                .get(name)
                .and_then(Value::as_i64)
                .ok_or(Failure::TokenInvalid)
        };
        let now = now.as_secs();
        let latest = now.saturating_add(CLOCK_SKEW_SECS);
        let issued = seconds("iat")?;
        let expires = seconds("exp")?;
        let not_before = if claims.contains_key("nbf") {
            Some(seconds("nbf")?)
        } else {
            None
        };
        let subject = string("sub")
            .filter(|sub| {
                !sub.is_empty()
                    && sub.len() <= 255
                    && sub.bytes().all(|byte| byte.is_ascii_graphic())
            })
            .ok_or(Failure::TokenInvalid)?;
        if string("iss") != Some(settings.issuer.as_str())
            || !valid_audience(&claims, &settings.client_id)
            || issued > latest
            || issued
                < Timestamp(tx.created_at)
                    .as_secs()
                    .saturating_sub(CLOCK_SKEW_SECS)
            || expires <= now.saturating_sub(CLOCK_SKEW_SECS)
            || expires <= issued
            || not_before.is_some_and(|value| value > latest || value >= expires)
            || !string("nonce")
                .is_some_and(|value| crypto.ct_eq(value.as_bytes(), tx.nonce.as_bytes()))
        {
            return Err(Failure::TokenInvalid);
        }
        let groups = claims
            .get(&settings.group_claim)
            .and_then(Value::as_array)
            .ok_or(Failure::GroupDenied)?;
        if groups.iter().any(|value| !value.is_string())
            || !groups.iter().filter_map(Value::as_str).any(|group| {
                settings
                    .allowed_groups
                    .iter()
                    .any(|allowed| allowed == group)
            })
        {
            return Err(Failure::GroupDenied);
        }
        let profile = |claim| {
            string(claim)
                .unwrap_or("")
                .chars()
                .filter(|ch| !ch.is_control())
                .take(128)
                .collect::<String>()
        };
        Ok(Identity {
            subject: subject.to_owned(),
            email: profile("email"),
            name: profile("name"),
        })
    }
}

fn valid_audience(claims: &Map<String, Value>, client_id: &str) -> bool {
    let multi = match claims.get("aud") {
        Some(Value::String(audience)) if audience == client_id => false,
        Some(Value::Array(audiences))
            if audiences
                .iter()
                .all(|value| value.as_str().is_some_and(|text| !text.is_empty()))
                && audiences
                    .iter()
                    .any(|value| value.as_str() == Some(client_id)) =>
        {
            audiences.len() > 1
        }
        _ => return false,
    };
    match claims.get("azp") {
        Some(value) => value.as_str() == Some(client_id),
        None => !multi,
    }
}

fn decode(value: &str, max: usize) -> Option<Vec<u8>> {
    if value.is_empty() || value.len() > (4 * max).div_ceil(3) {
        return None;
    }
    let decoded = URL_SAFE_NO_PAD.decode(value).ok()?;
    (decoded.len() <= max).then_some(decoded)
}

struct Claims(Map<String, Value>);

impl<'de> Deserialize<'de> for Claims {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct UniqueClaims;
        impl<'de> Visitor<'de> for UniqueClaims {
            type Value = Claims;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("an ID token claim object with unique claim names")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Claims, A::Error> {
                let mut claims = Map::new();
                while let Some((name, value)) = access.next_entry()? {
                    if claims.insert(name, value).is_some() {
                        return Err(serde::de::Error::custom("duplicate ID token claim"));
                    }
                }
                Ok(Claims(claims))
            }
        }
        deserializer.deserialize_map(UniqueClaims)
    }
}
