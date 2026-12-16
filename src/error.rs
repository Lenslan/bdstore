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

    #[error("Upload exceeds maximum size of {0} bytes")]
    PayloadTooLarge(u64),

    #[error("Range not satisfiable")]
    RangeNotSatisfiable { total: u64 },

    #[error("Storage mount unavailable: {0}")]
    MountUnavailable(String),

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
            AppError::PayloadTooLarge(_) => (StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large"),
            AppError::RangeNotSatisfiable { .. } => {
                (StatusCode::RANGE_NOT_SATISFIABLE, "range_not_satisfiable")
            }
            AppError::MountUnavailable(_) => {
                (StatusCode::SERVICE_UNAVAILABLE, "mount_unavailable")
            }
            AppError::Internal(_) => (StatusCode::INTERNAL_SERVER_ERROR, "internal_error"),
        }
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (status, code) = self.status_and_code();
        if let AppError::RangeNotSatisfiable { total } = self {
            let mut resp = (
                status,
                Json(ErrorBody {
                    error: code,
                    message: "Requested byte range is not satisfiable".to_string(),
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
            message: self.to_string(),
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

        let resp = AppError::RangeNotSatisfiable { total: 100 }.into_response();
        assert_eq!(resp.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(
            resp.headers().get(CONTENT_RANGE).unwrap().to_str().unwrap(),
            "bytes */100"
        );
    }
}
