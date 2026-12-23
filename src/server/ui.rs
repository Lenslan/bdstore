use axum::http::header::{
    CONTENT_SECURITY_POLICY, CONTENT_TYPE, REFERRER_POLICY, X_CONTENT_TYPE_OPTIONS, X_FRAME_OPTIONS,
};
use axum::http::HeaderValue;
use axum::response::{IntoResponse, Response};

const INDEX_HTML: &str = include_str!("../../assets/index.html");

const UI_CSP: &str = "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'; form-action 'self'";

pub async fn index_html() -> Response {
    let mut resp = INDEX_HTML.into_response();
    let headers = resp.headers_mut();
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    headers.insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    headers.insert(X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    headers.insert(REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
    headers.insert(CONTENT_SECURITY_POLICY, HeaderValue::from_static(UI_CSP));
    resp
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;

    #[tokio::test]
    async fn index_html_embeds_offline_web_ui_with_security_headers() {
        let resp = index_html().await;
        assert_eq!(resp.headers().get(X_CONTENT_TYPE_OPTIONS).unwrap(), "nosniff");
        assert_eq!(resp.headers().get(X_FRAME_OPTIONS).unwrap(), "DENY");
        assert_eq!(resp.headers().get(REFERRER_POLICY).unwrap(), "no-referrer");
        assert!(resp
            .headers()
            .get(CONTENT_SECURITY_POLICY)
            .unwrap()
            .to_str()
            .unwrap()
            .contains("frame-ancestors 'none'"));

        let body_bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let body = std::str::from_utf8(&body_bytes).unwrap();
        assert!(!body.is_empty());
        assert!(body.contains("bdstore"));
        assert!(body.contains("/api/files"));
        assert!(body.contains("/api/status"));
        assert!(body.contains("/api/reindex"));
        assert!(body.contains("/healthz"));
        assert!(!body.contains("innerHTML"));
        assert!(!body.contains("<script src="));
        assert!(!body.contains("<link rel=\"stylesheet\""));
    }
}
