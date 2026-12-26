pub mod routes;

use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde_json::json;

use crate::db::Database;

#[derive(Clone)]
pub struct AppState {
    pub db: Database,
    pub api_key: Arc<str>,
}

pub fn build_router(state: AppState) -> Router {
    let protected = Router::new()
        .route("/news", get(routes::get_news))
        .route("/news/ipo/:slug", get(routes::get_ipo_slug_news))
        .route("/symbols", get(routes::get_symbols))
        .route("/ipo/digests", get(routes::get_ipo_digests))
        .route("/ipo/rules", get(routes::get_ipo_rules))
        .route("/ipo/filings", get(routes::get_ipo_filings))
        .route_layer(middleware::from_fn_with_state(state.clone(), require_api_key));

    Router::new()
        .route("/health", get(routes::health))
        .merge(protected)
        .with_state(state)
}

async fn require_api_key(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Response {
    if state.api_key.is_empty() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "API_KEY is not configured" })),
        )
            .into_response();
    }

    let provided = req
        .headers()
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");

    if !constant_time_eq(provided.as_bytes(), state.api_key.as_bytes()) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "unauthorized" })),
        )
            .into_response();
    }

    next.run(req).await
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}
