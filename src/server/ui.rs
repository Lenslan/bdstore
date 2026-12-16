use axum::response::Html;

const INDEX_HTML: &str = include_str!("../../assets/index.html");

pub async fn index_html() -> Html<&'static str> {
    Html(INDEX_HTML)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn index_html_embeds_offline_web_ui() {
        let Html(body) = index_html().await;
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
