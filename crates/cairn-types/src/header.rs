//! Shared HTTP header token/value safety checks. Configuration text that can reach response
//! headers (CORS rules, KMS key ids, stored metadata) is validated with these helpers at write
//! time so a newline or control byte from an XML character reference cannot corrupt responses.

/// Whether `value` is a legal HTTP header value: no CR, LF, NUL, other C0 controls, or DEL.
/// Horizontal tab, visible ASCII, and obs-text bytes are accepted.
#[must_use]
pub fn is_valid_header_value(value: &str) -> bool {
    value
        .bytes()
        .all(|byte| byte == b'\t' || (0x20..=0x7e).contains(&byte) || byte >= 0x80)
}

/// Whether `name` is a legal HTTP header field name (RFC 9110 `token`).
#[must_use]
pub fn is_valid_header_name(name: &str) -> bool {
    !name.is_empty()
        && name.bytes().all(|byte| {
            byte.is_ascii_alphanumeric()
                || matches!(
                    byte,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_controls_and_accepts_visible_values() {
        assert!(is_valid_header_value("max-age=60"));
        assert!(is_valid_header_value("a\tb"));
        assert!(is_valid_header_value("ETag, Content-Length"));
        assert!(!is_valid_header_value("a\r\nb"));
        assert!(!is_valid_header_value("a\nb"));
        assert!(!is_valid_header_value("a\0b"));
        assert!(!is_valid_header_value("a\x7fb"));
        assert!(is_valid_header_name("x-amz-version-id"));
        assert!(!is_valid_header_name("bad name"));
        assert!(!is_valid_header_name("bad:name"));
    }
}
