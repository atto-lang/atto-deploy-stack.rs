use axum::{
    http::header,
    response::{Html, IntoResponse},
};

pub async fn index() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        Html(include_str!("../assets/index.html")),
    )
}
