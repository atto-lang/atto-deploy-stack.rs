use axum::{
    http::{HeaderMap, header},
    response::{Html, IntoResponse},
};

fn security_headers(content_type: &'static str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        content_type.parse().expect("static content type"),
    );
    headers.insert(
        header::CACHE_CONTROL,
        "no-store".parse().expect("static cache policy"),
    );
    headers.insert(
        "x-content-type-options",
        "nosniff".parse().expect("static security header"),
    );
    headers.insert(
        "referrer-policy",
        "no-referrer".parse().expect("static security header"),
    );
    headers.insert(
        "cross-origin-resource-policy",
        "same-origin".parse().expect("static security header"),
    );
    headers
}

pub async fn index() -> impl IntoResponse {
    let mut headers = security_headers("text/html; charset=utf-8");
    headers.insert(
        "content-security-policy",
        "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; object-src 'none'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'"
            .parse()
            .expect("static content security policy"),
    );
    (headers, Html(include_str!("../assets/index.html")))
}

pub async fn console_css() -> impl IntoResponse {
    (
        security_headers("text/css; charset=utf-8"),
        include_str!("../assets/console.css"),
    )
}

pub async fn console_js() -> impl IntoResponse {
    (
        security_headers("text/javascript; charset=utf-8"),
        include_str!("../assets/console.js"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::response::IntoResponse;

    #[tokio::test]
    async fn console_policy_rejects_inline_execution() {
        let response = index().await.into_response();
        let policy = response
            .headers()
            .get("content-security-policy")
            .unwrap()
            .to_str()
            .unwrap();

        assert!(policy.contains("script-src 'self'"));
        assert!(policy.contains("style-src 'self'"));
        assert!(!policy.contains("unsafe-inline"));
    }

    #[tokio::test]
    async fn console_assets_are_same_origin_and_have_explicit_types() {
        let css = console_css().await.into_response();
        let js = console_js().await.into_response();

        assert_eq!(
            css.headers().get(header::CONTENT_TYPE).unwrap(),
            "text/css; charset=utf-8"
        );
        assert_eq!(
            js.headers().get(header::CONTENT_TYPE).unwrap(),
            "text/javascript; charset=utf-8"
        );
        assert_eq!(
            css.headers().get("cross-origin-resource-policy").unwrap(),
            "same-origin"
        );
        assert_eq!(
            js.headers().get("x-content-type-options").unwrap(),
            "nosniff"
        );
    }

    #[tokio::test]
    async fn console_html_has_no_inline_script_or_style_blocks() {
        let response = index().await.into_response();
        let body = axum::body::to_bytes(response.into_body(), 128 * 1024)
            .await
            .unwrap();
        let html = std::str::from_utf8(&body).unwrap();

        assert!(!html.contains("<script>"));
        assert!(!html.contains("<style>"));
        assert!(!html.contains(" style="));
        assert!(html.contains("/assets/console.js"));
        assert!(html.contains("/assets/console.css"));
    }
}
