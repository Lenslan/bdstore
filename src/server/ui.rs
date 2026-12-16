use axum::response::Html;

pub async fn index_html() -> Html<&'static str> {
    Html("<!doctype html><html><body>bdstore</body></html>")
}
