use axum::{
    http::{HeaderMap, header},
    response::{Html, IntoResponse},
};

pub async fn index() -> impl IntoResponse {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        "text/html; charset=utf-8".parse().expect("static content type"),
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
        "content-security-policy",
        "default-src 'none'; script-src 'self'; style-src 'unsafe-inline'; connect-src 'self'; object-src 'none'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'"
            .parse()
            .expect("static content security policy"),
    );
    (headers, Html(include_str!("../assets/index.html")))
}

pub async fn app_js() -> impl IntoResponse {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        "text/javascript; charset=utf-8".parse().expect("static JavaScript content type"),
    );
    headers.insert(
        header::CACHE_CONTROL,
        "no-store".parse().expect("static cache policy"),
    );
    headers.insert(
        "x-content-type-options",
        "nosniff".parse().expect("static security header"),
    );
    (headers, include_str!("../assets/app.js"))
}


#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn console_document_uses_same_origin_script_policy() {
        let response = index().await.into_response();
        let policy = response
            .headers()
            .get("content-security-policy")
            .unwrap()
            .to_str()
            .unwrap();
        assert!(policy.contains("script-src 'self'"));
        assert!(!policy.contains("script-src 'unsafe-inline'"));
        assert_eq!(
            response.headers()[header::CACHE_CONTROL],
            "no-store"
        );
    }

    #[tokio::test]
    async fn javascript_asset_is_non_cacheable_and_nosniff() {
        let response = app_js().await.into_response();
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "text/javascript; charset=utf-8"
        );
        assert_eq!(
            response.headers()[header::CACHE_CONTROL],
            "no-store"
        );
        assert_eq!(
            response.headers()["x-content-type-options"],
            "nosniff"
        );
    }
}
