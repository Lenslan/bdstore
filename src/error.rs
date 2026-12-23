use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Serialize;

#[derive(Debug, thiserror::Error)]
pub enum AppError {
    #[error("Invalid SHA-256 hash: {0}")]
    InvalidHash(String),

    #[error("Bad request: {0}")]
    BadRequest(String),

    #[error("Unauthorized")]
    Unauthorized,

    #[error("File not found: {0}")]
    NotFound(String),

    #[error("Conflict: {0}")]
    Conflict(String),

    #[error("Upload exceeds maximum size of {0} bytes")]
    PayloadTooLarge(u64),

    #[error("Range not satisfiable")]
    RangeNotSatisfiable { total: u64 },

    #[error("Too many concurrent requests: {0}")]
    TooManyRequests(String),

    #[error("Insufficient local staging storage: {0}")]
    InsufficientStorage(String),

    #[error("Storage mount unavailable: {0}")]
    MountUnavailable(String),

    #[error("Storage operation timed out: {0}")]
    StorageTimeout(String),

    #[error("Internal error: {0}")]
    Internal(String),
}

#[derive(Serialize)]
struct ErrorBody<'a> {
    error: &'a str,
    message: String,
}

impl AppError {
    pub fn status_and_code(&self) -> (StatusCode, &'static str) {
        match self {
            AppError::InvalidHash(_) => (StatusCode::BAD_REQUEST, "invalid_hash"),
            AppError::BadRequest(_) => (StatusCode::BAD_REQUEST, "bad_request"),
            AppError::Unauthorized => (StatusCode::UNAUTHORIZED, "unauthorized"),
            AppError::NotFound(_) => (StatusCode::NOT_FOUND, "not_found"),
            AppError::Conflict(_) => (StatusCode::CONFLICT, "conflict"),
            AppError::PayloadTooLarge(_) => (StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large"),
            AppError::RangeNotSatisfiable { .. } => {
                (StatusCode::RANGE_NOT_SATISFIABLE, "range_not_satisfiable")
            }
            AppError::TooManyRequests(_) => (StatusCode::TOO_MANY_REQUESTS, "too_many_requests"),
            AppError::InsufficientStorage(_) => {
                (StatusCode::INSUFFICIENT_STORAGE, "insufficient_storage")
            }
            AppError::MountUnavailable(_) => {
                (StatusCode::SERVICE_UNAVAILABLE, "mount_unavailable")
            }
            AppError::StorageTimeout(_) => (StatusCode::GATEWAY_TIMEOUT, "storage_timeout"),
            AppError::Internal(_) => (StatusCode::INTERNAL_SERVER_ERROR, "internal_error"),
        }
    }

    pub fn public_message(&self) -> String {
        match self {
            AppError::MountUnavailable(_) => {
                "Storage mount is currently unavailable".to_string()
            }
            AppError::StorageTimeout(_) => {
                "Storage backend timed out; please retry later".to_string()
            }
            AppError::TooManyRequests(_) => {
                "Too many concurrent requests; please retry later".to_string()
            }
            AppError::InsufficientStorage(_) => {
                "Local staging capacity limit reached; please retry later".to_string()
            }
            AppError::Internal(_) => "Internal server error".to_string(),
            AppError::RangeNotSatisfiable { .. } => {
                "Requested byte range is not satisfiable".to_string()
            }
            other => other.to_string(),
        }
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (status, code) = self.status_and_code();
        match &self {
            AppError::Internal(detail) => {
                tracing::error!(code, error = %detail, "request failed with internal error");
            }
            AppError::MountUnavailable(detail) => {
                tracing::warn!(code, error = %detail, "request rejected: mount unavailable");
            }
            AppError::StorageTimeout(detail) => {
                tracing::warn!(code, error = %detail, "request timed out on storage backend");
            }
            AppError::InsufficientStorage(detail) | AppError::TooManyRequests(detail) => {
                tracing::warn!(code, error = %detail, "request throttled");
            }
            _ => {}
        }

        let public_msg = self.public_message();
        if let AppError::RangeNotSatisfiable { total } = self {
            let mut resp = (
                status,
                Json(ErrorBody {
                    error: code,
                    message: public_msg,
                }),
            )
                .into_response();
            if let Ok(val) = format!("bytes */{total}").parse() {
                resp.headers_mut()
                    .insert(axum::http::header::CONTENT_RANGE, val);
            }
            return resp;
        }
        let body = ErrorBody {
            error: code,
            message: public_msg,
        };
        (status, Json(body)).into_response()
    }
}

impl From<std::io::Error> for AppError {
    fn from(err: std::io::Error) -> Self {
        AppError::Internal(err.to_string())
    }
}

impl From<rusqlite::Error> for AppError {
    fn from(err: rusqlite::Error) -> Self {
        AppError::Internal(format!("sqlite error: {err}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::header::CONTENT_RANGE;

    #[test]
    fn maps_status_and_range_header() {
        assert_eq!(
            AppError::InvalidHash("abc".into()).status_and_code(),
            (StatusCode::BAD_REQUEST, "invalid_hash")
        );
        assert_eq!(
            AppError::BadRequest("bad".into()).status_and_code(),
            (StatusCode::BAD_REQUEST, "bad_request")
        );
        assert_eq!(
            AppError::Unauthorized.status_and_code(),
            (StatusCode::UNAUTHORIZED, "unauthorized")
        );
        assert_eq!(
            AppError::NotFound("xyz".into()).status_and_code(),
            (StatusCode::NOT_FOUND, "not_found")
        );
        assert_eq!(
            AppError::PayloadTooLarge(1024).status_and_code(),
            (StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large")
        );
        assert_eq!(
            AppError::RangeNotSatisfiable { total: 100 }.status_and_code(),
            (StatusCode::RANGE_NOT_SATISFIABLE, "range_not_satisfiable")
        );
        assert_eq!(
            AppError::MountUnavailable("missing".into()).status_and_code(),
            (StatusCode::SERVICE_UNAVAILABLE, "mount_unavailable")
        );
        assert_eq!(
            AppError::Internal("boom".into()).status_and_code(),
            (StatusCode::INTERNAL_SERVER_ERROR, "internal_error")
        );
        assert_eq!(
            AppError::StorageTimeout("fuse hung".into()).status_and_code(),
            (StatusCode::GATEWAY_TIMEOUT, "storage_timeout")
        );
        assert_eq!(
            AppError::TooManyRequests("busy".into()).status_and_code(),
            (StatusCode::TOO_MANY_REQUESTS, "too_many_requests")
        );
        assert_eq!(
            AppError::InsufficientStorage("quota".into()).status_and_code(),
            (StatusCode::INSUFFICIENT_STORAGE, "insufficient_storage")
        );
        assert_eq!(
            AppError::Conflict("exists".into()).status_and_code(),
            (StatusCode::CONFLICT, "conflict")
        );

        assert!(!AppError::Internal("/secret/path/db".into())
            .public_message()
            .contains("/secret/path/db"));
        assert!(!AppError::MountUnavailable("/mnt/secret/.bdstore-format".into())
            .public_message()
            .contains("/mnt/secret"));

        let resp = AppError::RangeNotSatisfiable { total: 100 }.into_response();
        assert_eq!(resp.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(
            resp.headers().get(CONTENT_RANGE).unwrap().to_str().unwrap(),
            "bytes */100"
        );
    }
}
