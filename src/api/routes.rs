use axum::extract::{Query, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tracing::error;

use crate::api::AppState;

const DEFAULT_LIMIT: usize = 50;
const MAX_LIMIT: usize = 200;

#[derive(Debug, Serialize)]
pub struct HealthResponse {
    pub status: &'static str,
    pub version: &'static str,
    pub db_rows: i64,
}

#[derive(Debug, Deserialize)]
pub struct NewsQuery {
    pub symbol: Option<String>,
    pub source: Option<String>,
    pub since: Option<String>,
    pub limit: Option<usize>,
}

/// GET /health (No auth required)
pub async fn health(State(state): State<AppState>) -> Response {
    let db = state.db.clone();
    match tokio::task::spawn_blocking(move || db.count_rows()).await {
        Ok(Ok(db_rows)) => (
            StatusCode::OK,
            Json(HealthResponse {
                status: "ok",
                version: env!("CARGO_PKG_VERSION"),
                db_rows,
            }),
        )
            .into_response(),
        Ok(Err(err)) => {
            error!(error = %err, "health check db query failed");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "status": "error", "error": "database error" })),
            )
                .into_response()
        }
        Err(err) => {
            error!(error = %err, "health check blocking task panicked");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "status": "error", "error": "internal error" })),
            )
                .into_response()
        }
    }
}

/// GET /news (Requires X-API-Key header)
pub async fn get_news(
    State(state): State<AppState>,
    Query(params): Query<NewsQuery>,
) -> Response {
    let limit = params.limit.unwrap_or(DEFAULT_LIMIT).clamp(1, MAX_LIMIT);
    let symbol = params.symbol;
    let source = params.source;
    let since = params.since;
    let db = state.db.clone();

    match tokio::task::spawn_blocking(move || {
        db.query_news(
            symbol.as_deref(),
            source.as_deref(),
            since.as_deref(),
            limit,
        )
    })
    .await
    {
        Ok(Ok(records)) => {
            let mut resp = (StatusCode::OK, Json(records)).into_response();
            resp.headers_mut().insert(
                header::CACHE_CONTROL,
                HeaderValue::from_static("public, max-age=60"),
            );
            resp
        }
        Ok(Err(err)) => {
            error!(error = %err, "news query failed");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "database query failed" })),
            )
                .into_response()
        }
        Err(err) => {
            error!(error = %err, "news query blocking task panicked");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "internal error" })),
            )
                .into_response()
        }
    }
}
