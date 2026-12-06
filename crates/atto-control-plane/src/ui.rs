use axum::{
    http::{HeaderMap, header},
    response::{Html, IntoResponse},
};

pub async fn index() -> impl IntoResponse {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        "text/html; charset=utf-8"
            .parse()
            .expect("static content type"),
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
        "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; object-src 'none'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'"
            .parse()
            .expect("static content security policy"),
    );
    (headers, Html(include_str!("../assets/index.html")))
}
