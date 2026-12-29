//! Lifecycle-configuration types and the S3 `<LifecycleConfiguration>` XML parser.
//!
//! A bucket's lifecycle configuration (ARCH 19.1) is a list of [`LifecycleRule`]s. Each rule
//! carries an identifier, an enabled/disabled status, an optional [`Filter`] selecting which
//! objects it applies to, and one or more [`Action`]s. The parser is a total function over an
//! arbitrary byte slice: any malformed input — invalid UTF-8, unbalanced tags, a number that
//! does not parse, an unrecognized status — folds to [`Error::MalformedXml`], and the parser
//! never panics.
//!
//! The parser drives quick-xml through a small SAX layer ([`drive`]) that tracks element depth
//! so a body which reaches EOF with an element still open is rejected, mirroring the codec in
//! `cairn-xml`.

use cairn_types::Error;
use cairn_types::time::Timestamp;
use quick_xml::Reader;
use quick_xml::events::Event;

/// A lifecycle rule: an identifier, a status, an optional filter, and its actions.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LifecycleRule {
    /// The rule identifier (`<ID>`); empty if the configuration omitted it.
    pub id: String,
    /// Whether the rule is enabled (`<Status>Enabled</Status>`). A disabled rule is parsed and
    /// retained but the scanner skips it.
    pub enabled: bool,
    /// The object selector. An empty filter (the default) applies to the whole bucket.
    pub filter: Filter,
    /// The actions this rule applies to matching objects.
    pub actions: Vec<Action>,
}

/// The selector that scopes a rule to a subset of a bucket's objects (ARCH 19.1). An empty
/// filter (all fields `None`/empty) matches every object. Multiple constraints combine as a
/// conjunction, matching S3's `<And>` semantics.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Filter {
    /// Restrict to keys beginning with this prefix.
    pub prefix: Option<String>,
    /// Restrict to objects carrying all of these tags (key/value equality).
    pub tags: Vec<(String, String)>,
    /// Restrict to objects strictly larger than this many bytes.
    pub object_size_greater_than: Option<u64>,
    /// Restrict to objects strictly smaller than this many bytes.
    pub object_size_less_than: Option<u64>,
}

impl Filter {
    /// Whether this filter constrains nothing (matches the whole bucket).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.prefix.is_none()
            && self.tags.is_empty()
            && self.object_size_greater_than.is_none()
            && self.object_size_less_than.is_none()
    }

    /// Whether an object with the given key, size, and tag set matches this filter.
    #[must_use]
    pub fn matches(&self, key: &str, size: u64, tags: &[(String, String)]) -> bool {
        if let Some(p) = &self.prefix
            && !key.starts_with(p.as_str())
        {
            return false;
        }
        if let Some(gt) = self.object_size_greater_than
            && size <= gt
        {
            return false;
        }
        if let Some(lt) = self.object_size_less_than
            && size >= lt
        {
            return false;
        }
        for (k, v) in &self.tags {
            if !tags.iter().any(|(tk, tv)| tk == k && tv == v) {
                return false;
            }
        }
        true
    }
}

/// One lifecycle action (ARCH 19.1). A rule may carry several.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// Expire the current object after it ages past a threshold.
    Expiration(Expiration),
    /// Expire noncurrent versions after they have been noncurrent for `days`, optionally
    /// preserving the newest `newer_noncurrent_versions` versions.
    NoncurrentVersionExpiration {
        /// Days a version must have been noncurrent before it is eligible for deletion.
        days: u32,
        /// The number of newest noncurrent versions to always retain, if specified.
        newer_noncurrent_versions: Option<u32>,
    },
    /// Abort incomplete multipart uploads `days_after_initiation` days after they began.
    AbortIncompleteMultipartUpload {
        /// Days after initiation before an incomplete upload is aborted.
        days_after_initiation: u32,
    },
    /// Remove a delete marker once it is the only remaining version of its key.
    ExpiredObjectDeleteMarker,
    /// Transition a current object to the `GLACIER` storage class.
    Transition(Transition),
}

/// The threshold for current-object expiration: a number of days from creation, or a specific
/// calendar date (expressed as whole seconds since the Unix epoch).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Expiration {
    /// Expire `days` days after the object was created.
    Days(u32),
    /// Expire on or after this absolute time (seconds since the Unix epoch).
    Date(i64),
}

/// The earliest enabled current-object expiration that applies to an object.
///
/// Mirrors the lifecycle scanner's filter and age semantics: a rule matches when its filter
/// accepts the key, size, and tags; a `Days` threshold ages from `last_modified`, while a `Date`
/// threshold is absolute. Returns the expiry instant together with the matching rule identifier.
/// Disabled rules and non-expiration actions are ignored; when several rules match, the earliest
/// expiry wins (configuration order breaks ties).
#[must_use]
pub fn earliest_expiration<'a>(
    rules: &'a [LifecycleRule],
    key: &str,
    size: u64,
    tags: &[(String, String)],
    last_modified: Timestamp,
) -> Option<(Timestamp, &'a str)> {
    rules
        .iter()
        .filter(|rule| rule.enabled && rule.filter.matches(key, size, tags))
        .flat_map(|rule| {
            rule.actions.iter().filter_map(move |action| match action {
                Action::Expiration(Expiration::Days(days)) => Some((
                    last_modified.plus_secs(i64::from(*days) * SECS_PER_DAY),
                    rule.id.as_str(),
                )),
                Action::Expiration(Expiration::Date(secs)) => {
                    Some((Timestamp::from_secs(*secs), rule.id.as_str()))
                }
                _ => None,
            })
        })
        .min_by_key(|(expires, _)| *expires)
}

const SECS_PER_DAY: i64 = 86_400;
const MILLIS_PER_DAY: i64 = SECS_PER_DAY * 1_000;
const DEFAULT_TRANSITION_MIN_SIZE: u64 = 128 * 1024;

/// The threshold for a current-object transition to `GLACIER`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transition {
    /// Transition after `days` days from last modification, rounded up to UTC midnight.
    Days(u32),
    /// Transition on or after this absolute time (seconds since the Unix epoch).
    Date(i64),
}

/// Whether a current object matches a due `GLACIER` transition and has no due expiration.
///
/// An explicit size bound replaces the inclusive 128 KiB default minimum for its rule;
/// explicit bounds themselves remain exclusive. Tags are used for expiration precedence.
/// Tag-filtered transitions cannot be validated by the writer and are ineligible here.
#[must_use]
pub fn transition_due(
    rules: &[LifecycleRule],
    key: &str,
    size: u64,
    tags: &[(String, String)],
    last_modified: Timestamp,
    now: Timestamp,
) -> bool {
    let rounded_creation_day = last_modified.as_millis().div_euclid(MILLIS_PER_DAY)
        + i64::from(last_modified.as_millis().rem_euclid(MILLIS_PER_DAY) != 0);
    let today = now.as_millis().div_euclid(MILLIS_PER_DAY);
    let due_transition = rules.iter().any(|rule| {
        let filter = &rule.filter;
        rule.enabled
            && filter.tags.is_empty()
            && (size >= DEFAULT_TRANSITION_MIN_SIZE
                || filter.object_size_greater_than.is_some()
                || filter.object_size_less_than.is_some())
            && filter.matches(key, size, tags)
            && rule.actions.iter().any(|action| match action {
                Action::Transition(Transition::Days(days)) => {
                    today >= rounded_creation_day + i64::from(*days)
                }
                Action::Transition(Transition::Date(date)) => now.as_secs() >= *date,
                _ => false,
            })
    });
    due_transition
        && earliest_expiration(rules, key, size, tags, last_modified)
            .is_none_or(|(expires, _)| now < expires)
}

/// Parse an S3 `<LifecycleConfiguration>` body into a list of [`LifecycleRule`]s.
///
/// An empty configuration (`<LifecycleConfiguration/>`) parses to an empty list. A `<Status>`
/// of `Enabled` or `Disabled` sets [`LifecycleRule::enabled`]; any other status value is
/// malformed. Numeric fields (`Days`, `ObjectSizeGreaterThan`, etc.) must parse to their type.
/// `<Date>` is accepted as either an RFC 3339 / ISO-8601 instant or whole epoch seconds.
/// A transition's date must be UTC midnight.
///
/// # Errors
/// Returns [`Error::MalformedXml`] if the body is not well-formed XML, a numeric field does not
/// parse, a `<Status>` is unrecognized, a `<Date>` cannot be interpreted, or a transition is
/// missing or repeats a field. Returns [`Error::NotImplemented`] for noncurrent transitions,
/// transition storage classes other than `GLACIER`, or tag-filtered transitions.
pub fn parse_lifecycle(body: &[u8]) -> Result<Vec<LifecycleRule>, Error> {
    let mut rules: Vec<LifecycleRule> = Vec::new();

    // Per-rule accumulator state.
    let mut in_rule = false;
    let mut rule = LifecycleRule::default();

    // A stack of currently-open element local names, so a parser can disambiguate where a
    // numeric/text leaf belongs (e.g. `Days` under `Expiration` vs `NoncurrentVersionExpiration`).
    let mut stack: Vec<Vec<u8>> = Vec::new();

    // Scratch fields for the rule currently being assembled.
    let mut expiration_days: Option<u32> = None;
    let mut expiration_date: Option<i64> = None;
    let mut transition: Option<Transition> = None;
    let mut transition_class: Option<String> = None;
    let mut transition_field_text: Option<String> = None;
    let mut min_size_fields = 0;
    let mut max_size_fields = 0;
    let mut noncurrent_days: Option<u32> = None;
    let mut noncurrent_keep: Option<u32> = None;
    let mut abort_days: Option<u32> = None;
    let mut has_expired_marker = false;

    // Scratch for the pending tag being read inside a `<Tag>`.
    let mut tag_key: Option<String> = None;
    let mut tag_value: Option<String> = None;

    drive(body, |ev| {
        match ev {
            Sax::Open(name) => {
                if name == b"NoncurrentVersionTransition" {
                    return Err(Error::NotImplemented);
                }
                if name == b"Transition"
                    && (!in_rule
                        || stack.len() != 2
                        || stack[0] != b"LifecycleConfiguration"
                        || stack[1] != b"Rule"
                        || transition.is_some())
                {
                    return Err(malformed());
                }
                if stack.get(2).is_some_and(|field| field == b"Transition")
                    && (stack.len() != 3
                        || !matches!(name.as_slice(), b"Days" | b"Date" | b"StorageClass"))
                {
                    return Err(malformed());
                }
                match name.as_slice() {
                    b"Rule" => {
                        if in_rule && transition.is_some() {
                            return Err(malformed());
                        }
                        in_rule = true;
                        rule = LifecycleRule::default();
                        expiration_days = None;
                        expiration_date = None;
                        transition = None;
                        transition_class = None;
                        min_size_fields = 0;
                        max_size_fields = 0;
                        noncurrent_days = None;
                        noncurrent_keep = None;
                        abort_days = None;
                        has_expired_marker = false;
                    }
                    b"Tag" => {
                        tag_key = None;
                        tag_value = None;
                    }
                    b"ObjectSizeGreaterThan" => min_size_fields += 1,
                    b"ObjectSizeLessThan" => max_size_fields += 1,
                    _ => {}
                }
                stack.push(name);
            }
            Sax::Text(text) => {
                if !in_rule {
                    return Ok(());
                }
                let Some(field) = stack.last() else {
                    return Ok(());
                };
                let parent = stack.get(stack.len().wrapping_sub(2)).map(Vec::as_slice);
                if parent == Some(b"Transition") {
                    transition_field_text = Some(text.into_owned());
                    return Ok(());
                }
                match field.as_slice() {
                    b"Transition" => return Err(malformed()),
                    b"ID" => rule.id = text.trim().to_owned(),
                    b"Status" => {
                        rule.enabled = match text.trim() {
                            "Enabled" => true,
                            "Disabled" => false,
                            _ => return Err(malformed()),
                        };
                    }
                    b"Prefix" => {
                        // `<Prefix>` may appear directly under `<Rule>` or nested in `<Filter>`
                        // / `<And>`; treat all positions as the filter prefix.
                        rule.filter.prefix = Some(text.into_owned());
                    }
                    b"Key" if parent == Some(b"Tag") => tag_key = Some(text.into_owned()),
                    b"Value" if parent == Some(b"Tag") => tag_value = Some(text.into_owned()),
                    b"ObjectSizeGreaterThan" => {
                        rule.filter.object_size_greater_than =
                            Some(text.trim().parse::<u64>().map_err(|_| malformed())?);
                    }
                    b"ObjectSizeLessThan" => {
                        rule.filter.object_size_less_than =
                            Some(text.trim().parse::<u64>().map_err(|_| malformed())?);
                    }
                    b"Days" => {
                        let n = text.trim().parse::<u32>().map_err(|_| malformed())?;
                        match parent {
                            Some(b"Expiration") => expiration_days = Some(n),
                            Some(b"NoncurrentVersionExpiration") => noncurrent_days = Some(n),
                            _ => {}
                        }
                    }
                    b"NoncurrentDays" => {
                        // S3 spells the noncurrent threshold `<NoncurrentDays>`.
                        noncurrent_days =
                            Some(text.trim().parse::<u32>().map_err(|_| malformed())?);
                    }
                    b"NewerNoncurrentVersions" => {
                        noncurrent_keep =
                            Some(text.trim().parse::<u32>().map_err(|_| malformed())?);
                    }
                    b"DaysAfterInitiation" => {
                        abort_days = Some(text.trim().parse::<u32>().map_err(|_| malformed())?);
                    }
                    b"Date" => {
                        expiration_date = Some(parse_date(text.trim()).ok_or_else(malformed)?);
                    }
                    b"ExpiredObjectDeleteMarker" => {
                        has_expired_marker = text.trim().eq_ignore_ascii_case("true");
                    }
                    _ => {}
                }
            }
            Sax::Close(name) => {
                let popped = stack.pop();
                debug_assert!(popped.as_deref() == Some(name.as_slice()) || popped.is_none());
                if !in_rule {
                    return Ok(());
                }
                if stack.last().is_some_and(|field| field == b"Transition") {
                    let text = transition_field_text.take().ok_or_else(malformed)?;
                    match name.as_slice() {
                        b"StorageClass" if transition_class.is_none() => {
                            transition_class = Some(text);
                        }
                        b"Days" if transition.is_none() => {
                            if !text.bytes().all(|byte| byte.is_ascii_digit()) {
                                return Err(malformed());
                            }
                            transition =
                                Some(Transition::Days(text.parse().map_err(|_| malformed())?));
                        }
                        b"Date" if transition.is_none() => {
                            transition = Some(Transition::Date(
                                parse_transition_date(&text).ok_or_else(malformed)?,
                            ));
                        }
                        _ => return Err(malformed()),
                    }
                    return Ok(());
                }
                match name.as_slice() {
                    b"Transition" => {
                        if transition.is_none() || transition_class.is_none() {
                            return Err(malformed());
                        }
                    }
                    b"Tag" => {
                        if let (Some(k), Some(v)) = (tag_key.take(), tag_value.take()) {
                            rule.filter.tags.push((k, v));
                        } else {
                            return Err(malformed());
                        }
                    }
                    b"Rule" => {
                        // Materialize the accumulated actions in a deterministic order.
                        if let Some(days) = expiration_days {
                            rule.actions
                                .push(Action::Expiration(Expiration::Days(days)));
                        } else if let Some(date) = expiration_date {
                            rule.actions
                                .push(Action::Expiration(Expiration::Date(date)));
                        }
                        if let Some(days) = noncurrent_days {
                            rule.actions.push(Action::NoncurrentVersionExpiration {
                                days,
                                newer_noncurrent_versions: noncurrent_keep,
                            });
                        }
                        if let Some(days) = abort_days {
                            rule.actions.push(Action::AbortIncompleteMultipartUpload {
                                days_after_initiation: days,
                            });
                        }
                        if has_expired_marker {
                            rule.actions.push(Action::ExpiredObjectDeleteMarker);
                        }
                        if let Some(transition) = transition {
                            if min_size_fields
                                != usize::from(rule.filter.object_size_greater_than.is_some())
                                || max_size_fields
                                    != usize::from(rule.filter.object_size_less_than.is_some())
                                || matches!(
                                    (rule.filter.object_size_greater_than, rule.filter.object_size_less_than),
                                    (Some(min), Some(max)) if min >= max
                                )
                            {
                                return Err(malformed());
                            }
                            if transition_class.as_deref() != Some("GLACIER")
                                || !rule.filter.tags.is_empty()
                            {
                                return Err(Error::NotImplemented);
                            }
                            rule.actions.push(Action::Transition(transition));
                        }
                        rules.push(std::mem::take(&mut rule));
                        in_rule = false;
                    }
                    _ => {}
                }
            }
        }
        Ok(())
    })?;

    Ok(rules)
}

/// A transition date must denote UTC midnight without discarding any fractional seconds.
fn parse_transition_date(text: &str) -> Option<i64> {
    if let Ok(seconds) = text.parse::<i64>() {
        return (seconds.rem_euclid(SECS_PER_DAY) == 0).then_some(seconds);
    }
    let date = text.get(..10)?;
    let mut fields = date.split('-');
    let year = fields.next()?;
    let month = fields.next()?;
    let day = fields.next()?;
    if fields.next().is_some()
        || year.len() != 4
        || month.len() != 2
        || day.len() != 2
        || ![year, month, day]
            .into_iter()
            .all(|field| field.bytes().all(|byte| byte.is_ascii_digit()))
    {
        return None;
    }
    let year: i64 = year.parse().ok()?;
    let month: i64 = month.parse().ok()?;
    let day: i64 = day.parse().ok()?;
    let last_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        _ => return None,
    };
    if !(1..=last_day).contains(&day) {
        return None;
    }
    let time = text.get(10..)?;
    let zone = time
        .strip_prefix("T00:00:00")
        .or_else(|| time.strip_prefix("t00:00:00"))?;
    let zone = if let Some(fraction) = zone.strip_prefix('.') {
        let tz = fraction.trim_start_matches('0');
        if tz.len() == fraction.len() {
            return None;
        }
        tz
    } else {
        zone
    };
    matches!(zone, "Z" | "z" | "+00:00").then(|| days_from_civil(year, month, day) * SECS_PER_DAY)
}

/// Parse a `<Date>` value as either RFC-3339 / ISO-8601 (`2026-01-01T00:00:00Z`) or whole
/// seconds since the Unix epoch. Returns `None` if neither interpretation succeeds.
fn parse_date(s: &str) -> Option<i64> {
    if let Ok(secs) = s.parse::<i64>() {
        return Some(secs);
    }
    parse_rfc3339_secs(s)
}

/// A minimal RFC-3339 parser yielding whole epoch seconds. Accepts `YYYY-MM-DDThh:mm:ss` with
/// an optional fractional part and an optional `Z` or `±hh:mm` offset. Returns `None` on any
/// structural problem; the lifecycle scanner only needs day-granularity comparisons.
fn parse_rfc3339_secs(s: &str) -> Option<i64> {
    let bytes = s.as_bytes();
    if bytes.len() < 19 {
        return None;
    }
    let year: i64 = s.get(0..4)?.parse().ok()?;
    if bytes.get(4) != Some(&b'-') {
        return None;
    }
    let month: i64 = s.get(5..7)?.parse().ok()?;
    if bytes.get(7) != Some(&b'-') {
        return None;
    }
    let day: i64 = s.get(8..10)?.parse().ok()?;
    let sep = bytes.get(10)?;
    if *sep != b'T' && *sep != b't' && *sep != b' ' {
        return None;
    }
    let hour: i64 = s.get(11..13)?.parse().ok()?;
    if bytes.get(13) != Some(&b':') {
        return None;
    }
    let minute: i64 = s.get(14..16)?.parse().ok()?;
    if bytes.get(16) != Some(&b':') {
        return None;
    }
    let second: i64 = s.get(17..19)?.parse().ok()?;
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    if hour > 23 || minute > 59 || second > 60 {
        return None;
    }

    // Parse an optional trailing timezone offset after any fractional seconds.
    let mut offset_secs: i64 = 0;
    let rest = &s[19..];
    let tz = rest.trim_start_matches(|c: char| c == '.' || c.is_ascii_digit());
    match tz.as_bytes().first() {
        None => {}
        Some(b'Z') | Some(b'z') => {}
        Some(&sign @ b'+') | Some(&sign @ b'-') => {
            if tz.len() < 6 {
                return None;
            }
            let oh: i64 = tz.get(1..3)?.parse().ok()?;
            let om: i64 = tz.get(4..6)?.parse().ok()?;
            let mag = oh * 3600 + om * 60;
            offset_secs = if sign == b'+' { mag } else { -mag };
        }
        _ => return None,
    }

    let days = days_from_civil(year, month, day);
    let secs = days * 86_400 + hour * 3600 + minute * 60 + second - offset_secs;
    Some(secs)
}

/// Days from the Unix epoch (1970-01-01) to the given civil date, by Howard Hinnant's
/// `days_from_civil` algorithm. Valid for the proleptic Gregorian calendar.
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

// ===========================================================================================
// SAX driver (mirrors the well-formedness/balance discipline of cairn-xml::parse)
// ===========================================================================================

/// Map any quick-xml failure into the canonical malformed-XML error.
fn malformed() -> Error {
    Error::MalformedXml
}

/// One decoded SAX event handed to the parser callback.
enum Sax<'a> {
    /// An opening tag with its local name (namespace prefix stripped).
    Open(Vec<u8>),
    /// Decoded, entity-unescaped text content.
    Text(std::borrow::Cow<'a, str>),
    /// A closing tag with its local name.
    Close(Vec<u8>),
}

/// Drive an XML body through a callback, validating well-formedness and element balance. A
/// self-closing tag surfaces as an `Open` immediately followed by a `Close`. A body that ends
/// with any element still open is rejected as malformed.
fn drive<F>(body: &[u8], mut on_event: F) -> Result<(), Error>
where
    F: FnMut(Sax<'_>) -> Result<(), Error>,
{
    let s = std::str::from_utf8(body).map_err(|_| malformed())?;
    let mut reader = Reader::from_str(s);

    let mut depth: u32 = 0;
    let mut text_buf: Option<String> = None;
    macro_rules! flush_text {
        () => {
            if let Some(text) = text_buf.take() {
                let text = text.trim_matches(|ch| matches!(ch, ' ' | '\t' | '\r' | '\n'));
                if !text.is_empty() {
                    on_event(Sax::Text(std::borrow::Cow::Owned(text.to_owned())))?;
                }
            }
        };
    }
    loop {
        match reader.read_event().map_err(|_| malformed())? {
            Event::Start(e) => {
                flush_text!();
                depth += 1;
                on_event(Sax::Open(local(e.name())))?;
            }
            Event::Empty(e) => {
                flush_text!();
                let name = local(e.name());
                on_event(Sax::Open(name.clone()))?;
                on_event(Sax::Close(name))?;
            }
            Event::Text(t) => {
                let text = t.decode().map_err(|_| malformed())?;
                text_buf.get_or_insert_with(String::new).push_str(&text);
            }
            Event::GeneralRef(r) => {
                let buf = text_buf.get_or_insert_with(String::new);
                if let Some(ch) = r.resolve_char_ref().map_err(|_| malformed())? {
                    buf.push(ch);
                } else {
                    let name = r.decode().map_err(|_| malformed())?;
                    let replacement =
                        quick_xml::escape::resolve_xml_entity(&name).ok_or_else(malformed)?;
                    buf.push_str(replacement);
                }
            }
            Event::CData(t) => {
                let text = t.decode().map_err(|_| malformed())?;
                text_buf.get_or_insert_with(String::new).push_str(&text);
            }
            Event::End(e) => {
                flush_text!();
                depth = depth.checked_sub(1).ok_or_else(malformed)?;
                on_event(Sax::Close(local(e.name())))?;
            }
            Event::Eof => {
                flush_text!();
                break;
            }
            _ => {}
        }
    }
    if depth != 0 {
        return Err(malformed());
    }
    Ok(())
}

/// The local element name of an event, as owned bytes (namespace prefix stripped).
fn local(name: quick_xml::name::QName<'_>) -> Vec<u8> {
    quick_xml::name::LocalName::from(name).as_ref().to_vec()
}
