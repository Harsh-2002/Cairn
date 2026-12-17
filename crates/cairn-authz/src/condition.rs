//! Condition evaluation against a [`RequestContext`] (ARCH 15.6, Appendix 34.5).
//!
//! An unrecognised condition key makes the statement *not* match (conservative), so an
//! unknown condition can never broaden access.

use crate::matching::wildcard_match;
use cairn_types::authz::{Condition, ConditionOperator, NumericOp};
use cairn_types::{RequestContext, RequesterClass};
use std::net::IpAddr;

/// Evaluate every condition of a statement. All conditions must pass (AND across conditions);
/// within one condition the expected `values` are matched with any-match semantics (OR).
#[must_use]
pub fn conditions_match(
    conditions: &[Condition],
    ctx: &RequestContext,
    requester: &RequesterClass,
) -> bool {
    conditions
        .iter()
        .all(|c| condition_matches(c, ctx, requester))
}

/// A single condition's outcome. Resolves the key's value(s) from the context, then applies
/// the operator. An unrecognised key yields `false`. For an absent (but recognised) key the
/// condition passes with `if_exists`, or when the operator is *negated* (AWS evaluates negated
/// operators as TRUE against a missing key).
#[must_use]
fn condition_matches(c: &Condition, ctx: &RequestContext, requester: &RequesterClass) -> bool {
    // `Null` is the existence operator and is evaluated specially against key presence.
    if c.operator == ConditionOperator::Null {
        return eval_null(c, ctx, requester);
    }

    let actual: Vec<String> = match resolve_key(&c.key, ctx, requester) {
        KeyValue::Unknown => return false, // unknown key => statement does not match
        // Absent recognised key: IfExists passes unconditionally; otherwise a *negated* operator
        // matches (AWS evaluates negated operators as TRUE against a missing key — the absent value
        // vacuously "does not equal" / "is not in range"), so a Deny built on a negated operator
        // stays effective when the request omits the key. Affirmative operators do not match.
        KeyValue::Absent => return c.if_exists || operator_is_negated(c.operator),
        KeyValue::Single(s) => vec![s],
    };

    apply_operator(c.operator, &actual, &c.values)
}

/// Whether `op` is a *negated* match operator — one satisfied by the ABSENCE of any matching value.
/// AWS evaluates these as TRUE when the key is missing from the request context; affirmative
/// operators evaluate FALSE. Keep in sync with the negated arms of [`apply_operator`].
fn operator_is_negated(op: ConditionOperator) -> bool {
    matches!(
        op,
        ConditionOperator::StringNotEquals
            | ConditionOperator::NotIpAddress
            | ConditionOperator::Numeric(NumericOp::NotEquals)
            | ConditionOperator::Date(NumericOp::NotEquals)
    )
}

/// The resolution of a condition key against the request context.
enum KeyValue {
    /// The key is recognised and has a single value.
    Single(String),
    /// The key is recognised but no value is present on this request.
    Absent,
    /// The key is not recognised by Cairn.
    Unknown,
}

/// Resolve a condition key to its context value(s). Tag keys of the form
/// `s3:ExistingObjectTag/<k>` and `aws:RequestTag/<k>` look up `<k>` in the relevant tag set.
fn resolve_key(key: &str, ctx: &RequestContext, requester: &RequesterClass) -> KeyValue {
    if let Some(tag) = key.strip_prefix("s3:ExistingObjectTag/") {
        return lookup_tag(&ctx.existing_tags, tag);
    }
    if let Some(tag) = key.strip_prefix("aws:RequestTag/") {
        return lookup_tag(&ctx.request_tags, tag);
    }

    match key {
        "aws:SourceIp" => ctx.source.address().map_or(KeyValue::Absent, |address| {
            KeyValue::Single(address.to_string())
        }),
        "aws:SecureTransport" => KeyValue::Single(bool_str(ctx.secure_transport)),
        "aws:Referer" => opt(ctx.referer.clone()),
        "aws:UserAgent" => opt(ctx.user_agent.clone()),
        "aws:CurrentTime" => KeyValue::Single(ctx.now.as_secs().to_string()),
        "aws:PrincipalType" => KeyValue::Single(principal_type(requester).to_owned()),
        "s3:prefix" => opt(ctx.prefix.clone()),
        "s3:delimiter" => opt(ctx.delimiter.clone()),
        "s3:max-keys" => match ctx.max_keys {
            Some(n) => KeyValue::Single(n.to_string()),
            None => KeyValue::Absent,
        },
        "s3:x-amz-acl" => opt(ctx.canned_acl.clone()),
        "s3:x-amz-content-sha256" => opt(ctx.content_sha256.clone()),
        "s3:VersionId" => opt(ctx.version_id.as_ref().map(|v| v.as_str().to_owned())),
        _ => KeyValue::Unknown,
    }
}

fn lookup_tag(tags: &[(String, String)], key: &str) -> KeyValue {
    match tags.iter().find(|(k, _)| k == key) {
        Some((_, v)) => KeyValue::Single(v.clone()),
        None => KeyValue::Absent,
    }
}

fn opt(v: Option<String>) -> KeyValue {
    match v {
        Some(s) => KeyValue::Single(s),
        None => KeyValue::Absent,
    }
}

fn bool_str(b: bool) -> String {
    if b {
        "true".to_owned()
    } else {
        "false".to_owned()
    }
}

fn principal_type(requester: &RequesterClass) -> &'static str {
    match requester {
        RequesterClass::Anonymous => "Anonymous",
        RequesterClass::AuthenticatedMember(_) | RequesterClass::OwnerOrAdmin(_) => "User",
    }
}

/// Evaluate the `Null` existence operator: `key Null true` passes when the key is absent;
/// `key Null false` passes when the key is present. An unknown key makes the condition fail
/// (consistent with every other operator — an unrecognised key must never broaden access).
fn eval_null(c: &Condition, ctx: &RequestContext, requester: &RequesterClass) -> bool {
    let present = match resolve_key(&c.key, ctx, requester) {
        KeyValue::Unknown => return false,
        KeyValue::Single(_) => true,
        KeyValue::Absent => false,
    };
    // Any of the expected values: "true" means "must be absent", "false" means "must exist".
    c.values.iter().any(|want| match want.as_str() {
        "true" => !present,
        "false" => present,
        _ => false,
    })
}

/// Apply a comparison operator across the (possibly multi-valued) actual values and the
/// expected `wanted` values. Semantics per operator family.
fn apply_operator(op: ConditionOperator, actual: &[String], wanted: &[String]) -> bool {
    match op {
        ConditionOperator::StringEquals => any_pair(actual, wanted, |a, w| a == w),
        ConditionOperator::StringNotEquals => {
            // Passes when NONE of the actual values equals ANY wanted value.
            !actual.iter().any(|a| wanted.iter().any(|w| a == w))
        }
        ConditionOperator::StringLike => any_pair(actual, wanted, |a, w| wildcard_match(w, a)),
        ConditionOperator::Bool => {
            // Normalise truthiness so "True"/"1" compare equal to "true".
            any_pair(actual, wanted, |a, w| norm_bool(a) == norm_bool(w))
        }
        ConditionOperator::IpAddress => {
            actual.iter().any(|a| wanted.iter().any(|w| ip_match(a, w)))
        }
        ConditionOperator::NotIpAddress => {
            // Passes when the source matches NONE of the listed ranges.
            !actual.iter().any(|a| wanted.iter().any(|w| ip_match(a, w)))
        }
        ConditionOperator::Numeric(cmp) => numeric_op(actual, wanted, cmp),
        ConditionOperator::Date(cmp) => date_op(actual, wanted, cmp),
        ConditionOperator::Null => false, // handled earlier
    }
}

/// Numeric comparison over multi-valued actual/wanted sets. `NotEquals` is the complement of
/// equality across *all* values (no actual equals any expected value), not any-pair inequality
/// (which would let `["10","20"]` match an actual `10`). Malformed numeric literals fail closed
/// before any inversion.
fn numeric_op(actual: &[String], wanted: &[String], cmp: NumericOp) -> bool {
    let Some(wanted) = parse_all_numeric(wanted) else {
        return false;
    };
    let Some(actual) = parse_all_numeric(actual) else {
        return false;
    };
    match cmp {
        NumericOp::NotEquals => !actual
            .iter()
            .any(|a| wanted.iter().any(|w| compare(*a, *w, NumericOp::Equals))),
        _ => actual
            .iter()
            .any(|a| wanted.iter().any(|w| compare(*a, *w, cmp))),
    }
}

fn parse_all_numeric(values: &[String]) -> Option<Vec<f64>> {
    values.iter().map(|v| v.parse::<f64>().ok()).collect()
}

/// Date comparison over multi-valued actual/wanted sets. `NotEquals` is the complement of
/// equality across all values; malformed date literals fail closed.
fn date_op(actual: &[String], wanted: &[String], cmp: NumericOp) -> bool {
    let Some(wanted) = parse_all_epochs(wanted) else {
        return false;
    };
    let Some(actual) = parse_all_epochs(actual) else {
        return false;
    };
    match cmp {
        NumericOp::NotEquals => !actual.iter().any(|a| {
            wanted
                .iter()
                .any(|w| compare(*a as f64, *w as f64, NumericOp::Equals))
        }),
        _ => actual
            .iter()
            .any(|a| wanted.iter().any(|w| compare(*a as f64, *w as f64, cmp))),
    }
}

fn parse_all_epochs(values: &[String]) -> Option<Vec<i64>> {
    values.iter().map(|v| parse_epoch_secs(v)).collect()
}

/// True when some actual value paired with some wanted value satisfies `f`.
fn any_pair(actual: &[String], wanted: &[String], f: impl Fn(&str, &str) -> bool) -> bool {
    actual.iter().any(|a| wanted.iter().any(|w| f(a, w)))
}

fn norm_bool(s: &str) -> bool {
    matches!(s, "true" | "True" | "TRUE" | "1")
}

/// Match an IP `addr` against a `pattern` that is either a bare address or CIDR (`a.b.c.d/n`).
fn ip_match(addr: &str, pattern: &str) -> bool {
    let Ok(ip) = addr.parse::<IpAddr>() else {
        return false;
    };
    if let Some((net, bits)) = pattern.split_once('/') {
        let Ok(net_ip) = net.parse::<IpAddr>() else {
            return false;
        };
        let Ok(prefix) = bits.parse::<u8>() else {
            return false;
        };
        cidr_contains(net_ip, prefix, ip)
    } else {
        match pattern.parse::<IpAddr>() {
            Ok(p) => p == ip,
            Err(_) => false,
        }
    }
}

/// Whether `ip` falls within `net/prefix`. Mixed address families never match.
fn cidr_contains(net: IpAddr, prefix: u8, ip: IpAddr) -> bool {
    match (net, ip) {
        (IpAddr::V4(net), IpAddr::V4(ip)) => {
            if prefix > 32 {
                return false;
            }
            let mask: u32 = if prefix == 0 {
                0
            } else {
                u32::MAX << (32 - u32::from(prefix))
            };
            (u32::from(net) & mask) == (u32::from(ip) & mask)
        }
        (IpAddr::V6(net), IpAddr::V6(ip)) => {
            if prefix > 128 {
                return false;
            }
            let mask: u128 = if prefix == 0 {
                0
            } else {
                u128::MAX << (128 - u32::from(prefix))
            };
            (u128::from(net) & mask) == (u128::from(ip) & mask)
        }
        _ => false,
    }
}

/// Parse either a bare epoch-seconds integer or an RFC-3339 UTC timestamp
/// (`YYYY-MM-DDTHH:MM:SSZ`) into epoch seconds.
fn parse_epoch_secs(s: &str) -> Option<i64> {
    if let Ok(n) = s.parse::<i64>() {
        return Some(n);
    }
    parse_rfc3339_utc(s)
}

/// A small, dependency-free RFC-3339 (UTC `Z`) parser yielding epoch seconds. Accepts the
/// canonical `2026-06-06T00:00:00Z` form; returns `None` for anything else.
fn parse_rfc3339_utc(s: &str) -> Option<i64> {
    let bytes = s.as_bytes();
    if bytes.len() != 20 || bytes[19] != b'Z' {
        return None;
    }
    let num = |range: std::ops::Range<usize>| -> Option<i64> {
        s.get(range).and_then(|p| p.parse::<i64>().ok())
    };
    if &s[4..5] != "-"
        || &s[7..8] != "-"
        || &s[10..11] != "T"
        || &s[13..14] != ":"
        || &s[16..17] != ":"
    {
        return None;
    }
    let year = num(0..4)?;
    let month = num(5..7)?;
    let day = num(8..10)?;
    let hour = num(11..13)?;
    let min = num(14..16)?;
    let sec = num(17..19)?;
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || hour > 23 || min > 59 || sec > 60 {
        return None;
    }
    Some(days_from_civil(year, month, day) * 86_400 + hour * 3_600 + min * 60 + sec)
}

/// Days since 1970-01-01 for a proleptic Gregorian date (Howard Hinnant's algorithm).
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn compare(a: f64, b: f64, cmp: NumericOp) -> bool {
    match cmp {
        NumericOp::Equals => (a - b).abs() < f64::EPSILON || a == b,
        NumericOp::NotEquals => a != b,
        NumericOp::LessThan => a < b,
        NumericOp::LessThanEquals => a <= b,
        NumericOp::GreaterThan => a > b,
        NumericOp::GreaterThanEquals => a >= b,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_types::{ClientSource, Timestamp, VersionId};
    use std::net::{IpAddr, Ipv4Addr};

    fn ctx() -> RequestContext {
        RequestContext {
            source: ClientSource::Direct(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 5))),
            secure_transport: true,
            referer: Some("https://example.com/".to_owned()),
            user_agent: Some("aws-cli/2.0".to_owned()),
            now: Timestamp::from_secs(1_700_000_000),
            prefix: Some("photos/".to_owned()),
            delimiter: Some("/".to_owned()),
            max_keys: Some(100),
            canned_acl: Some("private".to_owned()),
            content_sha256: Some("UNSIGNED-PAYLOAD".to_owned()),
            version_id: Some(VersionId::from_string("v1".to_owned())),
            existing_tags: vec![("env".to_owned(), "prod".to_owned())],
            request_tags: vec![("team".to_owned(), "eng".to_owned())],
        }
    }

    fn cond(op: ConditionOperator, key: &str, vals: &[&str]) -> Condition {
        Condition {
            operator: op,
            key: key.to_owned(),
            values: vals.iter().map(|s| (*s).to_owned()).collect(),
            if_exists: false,
        }
    }

    fn anon() -> RequesterClass {
        RequesterClass::Anonymous
    }

    #[test]
    fn string_equals_and_like() {
        assert!(condition_matches(
            &cond(ConditionOperator::StringEquals, "s3:prefix", &["photos/"]),
            &ctx(),
            &anon()
        ));
        assert!(!condition_matches(
            &cond(ConditionOperator::StringEquals, "s3:prefix", &["docs/"]),
            &ctx(),
            &anon()
        ));
        assert!(condition_matches(
            &cond(
                ConditionOperator::StringLike,
                "aws:UserAgent",
                &["aws-cli/*"]
            ),
            &ctx(),
            &anon()
        ));
    }

    #[test]
    fn string_not_equals() {
        assert!(condition_matches(
            &cond(ConditionOperator::StringNotEquals, "s3:prefix", &["docs/"]),
            &ctx(),
            &anon()
        ));
        assert!(!condition_matches(
            &cond(
                ConditionOperator::StringNotEquals,
                "s3:prefix",
                &["photos/"]
            ),
            &ctx(),
            &anon()
        ));
    }

    #[test]
    fn bool_secure_transport() {
        assert!(condition_matches(
            &cond(ConditionOperator::Bool, "aws:SecureTransport", &["true"]),
            &ctx(),
            &anon()
        ));
        assert!(!condition_matches(
            &cond(ConditionOperator::Bool, "aws:SecureTransport", &["false"]),
            &ctx(),
            &anon()
        ));
    }

    #[test]
    fn ip_address_cidr() {
        assert!(condition_matches(
            &cond(
                ConditionOperator::IpAddress,
                "aws:SourceIp",
                &["10.0.0.0/24"]
            ),
            &ctx(),
            &anon()
        ));
        assert!(!condition_matches(
            &cond(
                ConditionOperator::IpAddress,
                "aws:SourceIp",
                &["10.1.0.0/24"]
            ),
            &ctx(),
            &anon()
        ));
        assert!(condition_matches(
            &cond(
                ConditionOperator::NotIpAddress,
                "aws:SourceIp",
                &["10.1.0.0/24"]
            ),
            &ctx(),
            &anon()
        ));
        assert!(!condition_matches(
            &cond(
                ConditionOperator::NotIpAddress,
                "aws:SourceIp",
                &["10.0.0.0/24"]
            ),
            &ctx(),
            &anon()
        ));
    }

    #[test]
    fn unavailable_source_is_absent_for_source_ip_conditions() {
        let mut unavailable = ctx();
        unavailable.source = ClientSource::Unavailable;

        assert!(!condition_matches(
            &cond(
                ConditionOperator::IpAddress,
                "aws:SourceIp",
                &["10.0.0.0/24"]
            ),
            &unavailable,
            &anon()
        ));
        // Negated operators match an absent key. This is load-bearing for the common explicit-Deny
        // policy `NotIpAddress corporate-cidr`: lost proxy provenance must keep that deny active.
        assert!(condition_matches(
            &cond(
                ConditionOperator::NotIpAddress,
                "aws:SourceIp",
                &["10.0.0.0/24"]
            ),
            &unavailable,
            &anon()
        ));
        assert!(condition_matches(
            &cond(ConditionOperator::Null, "aws:SourceIp", &["true"]),
            &unavailable,
            &anon()
        ));
        assert!(!condition_matches(
            &cond(ConditionOperator::Null, "aws:SourceIp", &["false"]),
            &unavailable,
            &anon()
        ));
    }

    #[test]
    fn numeric_max_keys() {
        assert!(condition_matches(
            &cond(
                ConditionOperator::Numeric(NumericOp::LessThanEquals),
                "s3:max-keys",
                &["100"]
            ),
            &ctx(),
            &anon()
        ));
        assert!(!condition_matches(
            &cond(
                ConditionOperator::Numeric(NumericOp::LessThan),
                "s3:max-keys",
                &["100"]
            ),
            &ctx(),
            &anon()
        ));
    }

    #[test]
    fn date_compare_rfc3339() {
        // now = 1_700_000_000s. A date in the past => GreaterThan(now, past) true.
        assert!(condition_matches(
            &cond(
                ConditionOperator::Date(NumericOp::GreaterThan),
                "aws:CurrentTime",
                &["2000-01-01T00:00:00Z"]
            ),
            &ctx(),
            &anon()
        ));
        assert!(!condition_matches(
            &cond(
                ConditionOperator::Date(NumericOp::GreaterThan),
                "aws:CurrentTime",
                &["2100-01-01T00:00:00Z"]
            ),
            &ctx(),
            &anon()
        ));
    }

    #[test]
    fn tag_keys() {
        assert!(condition_matches(
            &cond(
                ConditionOperator::StringEquals,
                "s3:ExistingObjectTag/env",
                &["prod"]
            ),
            &ctx(),
            &anon()
        ));
        assert!(condition_matches(
            &cond(
                ConditionOperator::StringEquals,
                "aws:RequestTag/team",
                &["eng"]
            ),
            &ctx(),
            &anon()
        ));
        // Absent tag => not present => no match (no IfExists).
        assert!(!condition_matches(
            &cond(
                ConditionOperator::StringEquals,
                "s3:ExistingObjectTag/missing",
                &["x"]
            ),
            &ctx(),
            &anon()
        ));
    }

    #[test]
    fn null_existence() {
        // prefix present => Null true must FAIL, Null false must PASS.
        assert!(!condition_matches(
            &cond(ConditionOperator::Null, "s3:prefix", &["true"]),
            &ctx(),
            &anon()
        ));
        assert!(condition_matches(
            &cond(ConditionOperator::Null, "s3:prefix", &["false"]),
            &ctx(),
            &anon()
        ));
        // version_id absent on a context without it => Null true passes.
        let mut c = ctx();
        c.version_id = None;
        assert!(condition_matches(
            &cond(ConditionOperator::Null, "s3:VersionId", &["true"]),
            &c,
            &anon()
        ));
    }

    #[test]
    fn unknown_key_never_matches() {
        assert!(!condition_matches(
            &cond(ConditionOperator::StringEquals, "aws:Bogus", &["x"]),
            &ctx(),
            &anon()
        ));
        // Even with IfExists, an unknown key does not match.
        let mut c = cond(ConditionOperator::StringEquals, "aws:Bogus", &["x"]);
        c.if_exists = true;
        assert!(!condition_matches(&c, &ctx(), &anon()));
    }

    #[test]
    fn null_on_unknown_key_fails_closed() {
        assert!(!condition_matches(
            &cond(ConditionOperator::Null, "aws:Bogus", &["true"]),
            &ctx(),
            &anon()
        ));
        assert!(!condition_matches(
            &cond(ConditionOperator::Null, "aws:Bogus", &["false"]),
            &ctx(),
            &anon()
        ));
        // A recognised but absent key still evaluates normally.
        let mut c = ctx();
        c.referer = None;
        assert!(condition_matches(
            &cond(ConditionOperator::Null, "aws:Referer", &["true"]),
            &c,
            &anon()
        ));
    }

    #[test]
    fn negated_numeric_and_date_are_complement_of_equality() {
        // max_keys = 100. `["10","100"]` must NOT match NotEquals because actual equals 100.
        assert!(!condition_matches(
            &cond(
                ConditionOperator::Numeric(NumericOp::NotEquals),
                "s3:max-keys",
                &["10", "100"]
            ),
            &ctx(),
            &anon()
        ));
        assert!(condition_matches(
            &cond(
                ConditionOperator::Numeric(NumericOp::NotEquals),
                "s3:max-keys",
                &["10", "20"]
            ),
            &ctx(),
            &anon()
        ));
        // Malformed numeric literal fails closed (no inversion into a match).
        assert!(!condition_matches(
            &cond(
                ConditionOperator::Numeric(NumericOp::NotEquals),
                "s3:max-keys",
                &["not-a-number"]
            ),
            &ctx(),
            &anon()
        ));

        // Date: aws:CurrentTime = 1700000000; match one forbidden listed timestamp and one other.
        let forbidden = ["2000-01-01T00:00:00Z", "2023-11-14T22:13:20Z"];
        assert!(!condition_matches(
            &cond(
                ConditionOperator::Date(NumericOp::NotEquals),
                "aws:CurrentTime",
                &forbidden
            ),
            &ctx(),
            &anon()
        ));
        assert!(condition_matches(
            &cond(
                ConditionOperator::Date(NumericOp::NotEquals),
                "aws:CurrentTime",
                &["2000-01-01T00:00:00Z"]
            ),
            &ctx(),
            &anon()
        ));
        assert!(!condition_matches(
            &cond(
                ConditionOperator::Date(NumericOp::NotEquals),
                "aws:CurrentTime",
                &["not-a-date"]
            ),
            &ctx(),
            &anon()
        ));
    }

    #[test]
    fn if_exists_on_absent_recognised_key() {
        let mut base = ctx();
        base.referer = None;
        let mut c = cond(ConditionOperator::StringEquals, "aws:Referer", &["x"]);
        // Absent + no IfExists => fail.
        assert!(!condition_matches(&c, &base, &anon()));
        // Absent + IfExists => pass.
        c.if_exists = true;
        assert!(condition_matches(&c, &base, &anon()));
    }

    #[test]
    fn absent_key_matches_only_negated_operators() {
        // M1: an absent recognised key makes a *negated* operator match (AWS semantics), so a Deny
        // built on one stays effective; affirmative operators still do not match. `if_exists` is off.
        let mut base = ctx();
        base.referer = None; // aws:Referer now Absent
        let cases = [
            (ConditionOperator::StringEquals, false),
            (ConditionOperator::StringLike, false),
            (ConditionOperator::IpAddress, false),
            (ConditionOperator::Numeric(NumericOp::Equals), false),
            (ConditionOperator::StringNotEquals, true), // was false pre-fix
            (ConditionOperator::NotIpAddress, true),    // was false pre-fix
            (ConditionOperator::Numeric(NumericOp::NotEquals), true),
            (ConditionOperator::Date(NumericOp::NotEquals), true),
        ];
        for (op, want) in cases {
            let c = cond(op, "aws:Referer", &["x"]);
            assert_eq!(condition_matches(&c, &base, &anon()), want, "op={op:?}");
        }
    }
}
