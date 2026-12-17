use axum::{
    body::Body,
    http::{Request, StatusCode, header::AUTHORIZATION},
    middleware::Next,
    response::Response,
};
use subtle::ConstantTimeEq;

pub async fn require_bearer(
    expected: axum::extract::State<std::sync::Arc<str>>,
    request: Request<Body>,
    next: Next,
) -> Result<Response, StatusCode> {
    // Reject ambiguous credentials rather than choosing the first header.
    // Intermediaries can disagree about which duplicate value is authoritative.
    let mut credentials = request.headers().get_all(AUTHORIZATION).iter();
    let supplied = credentials
        .next()
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .ok_or(StatusCode::UNAUTHORIZED)?;
    if credentials.next().is_some() {
        return Err(StatusCode::UNAUTHORIZED);
    }

    let expected = expected.as_bytes();
    let supplied = supplied.as_bytes();
    if expected.len() != supplied.len() || !bool::from(expected.ct_eq(supplied)) {
        return Err(StatusCode::UNAUTHORIZED);
    }
    Ok(next.run(request).await)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Router, body::Body, middleware, routing::get};
    use std::sync::Arc;
    use tower::ServiceExt;

    async fn ok() -> &'static str {
        "ok"
    }

    #[tokio::test]
    async fn rejects_duplicate_and_combined_authorization_headers() {
        let app = Router::new()
            .route("/api", get(ok))
            .layer(middleware::from_fn_with_state(
                Arc::<str>::from("a sufficiently long test token"),
                require_bearer,
            ));

        let valid = "Bearer a sufficiently long test token";
        let invalid = "Bearer a sufficiently long wrong token";
        for values in [
            vec![valid, invalid],
            vec![invalid, valid],
            vec![valid, valid],
            vec!["Bearer a sufficiently long test token, Bearer wrong"],
        ] {
            let mut request = Request::new(Body::empty());
            *request.uri_mut() = "/api".parse().unwrap();
            for value in values {
                request
                    .headers_mut()
                    .append(AUTHORIZATION, value.parse().unwrap());
            }
            let rejected = app.clone().oneshot(request).await.unwrap();
            assert_eq!(rejected.status(), StatusCode::UNAUTHORIZED);
        }
    }

    #[tokio::test]
    async fn api_route_requires_exact_bearer_token() {
        let app = Router::new()
            .route("/api", get(ok))
            .layer(middleware::from_fn_with_state(
                Arc::<str>::from("a sufficiently long test token"),
                require_bearer,
            ));

        let mut missing_token = Request::new(Body::empty());
        *missing_token.uri_mut() = "/api".parse().unwrap();
        let unauthorized = app
            .clone()
            .oneshot(missing_token)
            .await
            .unwrap();
        assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);

        let mut wrong_token = Request::new(Body::empty());
        *wrong_token.uri_mut() = "/api".parse().unwrap();
        wrong_token.headers_mut().insert(
            AUTHORIZATION,
            "Bearer a sufficiently long wrong token".parse().unwrap(),
        );
        let rejected = app.clone().oneshot(wrong_token).await.unwrap();
        assert_eq!(rejected.status(), StatusCode::UNAUTHORIZED);

        let mut request = Request::new(Body::empty());
        *request.uri_mut() = "/api".parse().unwrap();
        request.headers_mut().insert(
            AUTHORIZATION,
            "Bearer a sufficiently long test token".parse().unwrap(),
        );
        let accepted = app.oneshot(request).await.unwrap();
        assert_eq!(accepted.status(), StatusCode::OK);
    }
}
