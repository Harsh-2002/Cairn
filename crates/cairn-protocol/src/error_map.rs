//! The single, total translator from the canonical [`Error`] to an S3 XML error response
//! (ARCH 25). The match has no wildcard arm, so the compiler guarantees every error variant
//! maps to a defined HTTP status and S3 error code.

use crate::request::S3Response;
use cairn_types::error::Error;
use http::StatusCode;

/// Map an error to (HTTP status, S3 error code).
#[must_use]
pub fn map(err: &Error) -> (StatusCode, &'static str) {
    use Error::*;
    match err {
        NoSuchBucket => (StatusCode::NOT_FOUND, "NoSuchBucket"),
        NoSuchKey => (StatusCode::NOT_FOUND, "NoSuchKey"),
        NoSuchVersion => (StatusCode::NOT_FOUND, "NoSuchVersion"),
        BucketAlreadyExists => (StatusCode::CONFLICT, "BucketAlreadyExists"),
        BucketAlreadyOwnedByYou => (StatusCode::CONFLICT, "BucketAlreadyOwnedByYou"),
        BucketNotEmpty => (StatusCode::CONFLICT, "BucketNotEmpty"),
        NoSuchUpload => (StatusCode::NOT_FOUND, "NoSuchUpload"),
        PreconditionFailed => (StatusCode::PRECONDITION_FAILED, "PreconditionFailed"),
        EntityTooLarge => (StatusCode::BAD_REQUEST, "EntityTooLarge"),
        InsufficientStorage => (StatusCode::INSUFFICIENT_STORAGE, "InsufficientStorage"),
        BadDigest => (StatusCode::BAD_REQUEST, "BadDigest"),
        InvalidDigest => (StatusCode::BAD_REQUEST, "InvalidDigest"),
        MalformedXml => (StatusCode::BAD_REQUEST, "MalformedXML"),
        InvalidTag(_) => (StatusCode::BAD_REQUEST, "InvalidTag"),
        MalformedPolicy => (StatusCode::BAD_REQUEST, "MalformedPolicy"),
        InvalidArgument(_) => (StatusCode::BAD_REQUEST, "InvalidArgument"),
        InvalidRequest(_) => (StatusCode::BAD_REQUEST, "InvalidRequest"),
        InvalidBucketState(_) => (StatusCode::CONFLICT, "InvalidBucketState"),
        InvalidObjectState => (StatusCode::FORBIDDEN, "InvalidObjectState"),
        RestoreAlreadyInProgress => (StatusCode::CONFLICT, "RestoreAlreadyInProgress"),
        OperationAborted => (StatusCode::CONFLICT, "OperationAborted"),
        AccessDenied => (StatusCode::FORBIDDEN, "AccessDenied"),
        InvalidAccessKeyId => (StatusCode::FORBIDDEN, "InvalidAccessKeyId"),
        SignatureDoesNotMatch => (StatusCode::FORBIDDEN, "SignatureDoesNotMatch"),
        RequestTimeTooSkewed => (StatusCode::FORBIDDEN, "RequestTimeTooSkewed"),
        InvalidRange => (StatusCode::RANGE_NOT_SATISFIABLE, "InvalidRange"),
        NotImplemented => (StatusCode::NOT_IMPLEMENTED, "NotImplemented"),
        AclNotSupported => (StatusCode::BAD_REQUEST, "AccessControlListNotSupported"),
        InvalidPart => (StatusCode::BAD_REQUEST, "InvalidPart"),
        InvalidPartOrder => (StatusCode::BAD_REQUEST, "InvalidPartOrder"),
        EntityTooSmall => (StatusCode::BAD_REQUEST, "EntityTooSmall"),
        Internal(_) => (StatusCode::INTERNAL_SERVER_ERROR, "InternalError"),
    }
}

/// Render an error to an S3 XML error response with the request id echoed.
#[must_use]
pub fn error_response(err: &Error, resource: &str, request_id: &str) -> S3Response {
    let (status, code) = map(err);
    // Never surface internal error detail (crypto/blob/IO/internal messages) in the client-facing
    // `<Message>` (audit #28): a 5xx is logged with its request ID and returns a generic message,
    // matching AWS's opaque InternalError. Client (4xx) errors keep their descriptive, S3-standard
    // message.
    //
    // 501 is the one status in the 5xx class that is NOT an internal fault: `NotImplemented` is a
    // deterministic, permanent capability answer ("this node does not implement that operation")
    // carrying no internal detail, and it is reached on ordinary client input (any unhandled
    // `?subresource`). Generalizing it told the caller to retry something that can never succeed
    // and emitted a remotely-triggerable ERROR log line into real 5xx alerting, so it is excluded
    // here — the audit-#28 guarantee still covers every genuine 5xx.
    let internal_fault = status.is_server_error() && status != StatusCode::NOT_IMPLEMENTED;
    let message = if internal_fault {
        // Both the internal detail and the resource can contain object keys or other secrets.
        tracing::error!(
            error = code,
            status = status.as_u16(),
            request_id,
            "S3 request failed internally"
        );
        "We encountered an internal error. Please try again.".to_owned()
    } else {
        err.to_string()
    };
    let body = cairn_xml::error_document(code, &message, resource, request_id);
    S3Response::xml(status, body).with_header("x-amz-request-id", request_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn representative_mappings() {
        assert_eq!(map(&Error::NoSuchBucket).0, StatusCode::NOT_FOUND);
        assert_eq!(
            map(&Error::PreconditionFailed).0,
            StatusCode::PRECONDITION_FAILED
        );
        assert_eq!(
            map(&Error::InsufficientStorage).0,
            StatusCode::INSUFFICIENT_STORAGE
        );
        assert_eq!(
            map(&Error::InvalidRange).0,
            StatusCode::RANGE_NOT_SATISFIABLE
        );
        assert_eq!(map(&Error::AccessDenied).1, "AccessDenied");
        assert_eq!(
            map(&Error::InvalidBucketState("Object Lock".to_owned())),
            (StatusCode::CONFLICT, "InvalidBucketState")
        );
        assert_eq!(
            map(&Error::Internal("x".into())).0,
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }

    #[test]
    fn error_document_includes_code_and_request_id() {
        let r = error_response(&Error::NoSuchKey, "/b/k", "req-123");
        assert_eq!(r.status, StatusCode::NOT_FOUND);
        let crate::request::S3Body::Bytes(b) = r.body else {
            panic!("expected bytes body")
        };
        let s = String::from_utf8(b.to_vec()).unwrap();
        assert!(s.contains("NoSuchKey"));
        assert!(s.contains("req-123"));
    }

    #[test]
    fn internal_error_detail_is_not_leaked() {
        // Audit #28: a 5xx must not echo the internal error detail in the client-facing message.
        let r = error_response(
            &Error::Internal("sekret crypto/blob/io detail".to_owned()),
            "/b/k",
            "req-9",
        );
        assert_eq!(r.status, StatusCode::INTERNAL_SERVER_ERROR);
        let crate::request::S3Body::Bytes(b) = r.body else {
            panic!("expected bytes body")
        };
        let s = String::from_utf8(b.to_vec()).unwrap();
        assert!(!s.contains("sekret"), "internal detail leaked: {s}");
        assert!(s.contains("InternalError"), "keeps the generic S3 code");
        assert!(s.contains("req-9"));
    }

    #[test]
    fn not_implemented_keeps_its_descriptive_message() {
        // Bug J: 501 is in the 5xx class, so the audit-#28 generalization used to swallow the
        // descriptive `NotImplemented` message (and log it at ERROR) — telling a caller to retry a
        // permanent, deterministic rejection. The generalization must skip 501 only.
        let r = error_response(&Error::NotImplemented, "/b?website", "req-501");
        assert_eq!(r.status, StatusCode::NOT_IMPLEMENTED);
        let crate::request::S3Body::Bytes(b) = r.body else {
            panic!("expected bytes body")
        };
        let s = String::from_utf8(b.to_vec()).unwrap();
        assert!(
            !s.contains("We encountered an internal error"),
            "501 was generalized as an internal fault: {s}"
        );
        assert!(s.contains("NotImplemented"));
        assert!(s.contains("not implemented"), "descriptive message: {s}");
    }

    #[test]
    fn skewed_clock_is_forbidden_request_time_too_skewed() {
        // Bug K: clock skew is S3's 403 RequestTimeTooSkewed, not a 400 InvalidArgument — SDKs
        // resync and retry off that exact code. Folded here from `AuthError::SkewedClock`.
        let err = Error::from(cairn_types::error::AuthError::SkewedClock);
        assert_eq!(
            map(&err),
            (StatusCode::FORBIDDEN, "RequestTimeTooSkewed"),
            "clock skew must not render as 400 InvalidArgument"
        );
        let r = error_response(&err, "/b/k", "req-skew");
        let crate::request::S3Body::Bytes(b) = r.body else {
            panic!("expected bytes body")
        };
        let s = String::from_utf8(b.to_vec()).unwrap();
        assert!(s.contains("RequestTimeTooSkewed"), "{s}");
    }
}
