use axum::extract::{Query, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use chrono::{DateTime, FixedOffset};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tracing::error;

use crate::api::AppState;
use crate::db::NewsFilter;
use crate::models::{CompactNewsRecord, SourceStatus};

const DEFAULT_LIMIT: usize = 50;
const MAX_LIMIT: usize = 200;

#[derive(Debug, Serialize)]
pub struct HealthResponse {
    pub status: &'static str,
    pub version: &'static str,
    pub db_rows: i64,
    pub db_size_bytes: u64,
    pub db_size_mb: f64,
    pub symbols_count: i64,
    pub latest_published_at: Option<String>,
    pub sources: Vec<SourceStatus>,
}

#[derive(Debug, Deserialize)]
pub struct NewsQuery {
    pub symbol: Option<String>,
    pub symbols: Option<String>,
    pub isin: Option<String>,
    pub bse_code: Option<String>,
    pub source: Option<String>,
    pub category: Option<String>,
    pub importance: Option<String>,
    pub since: Option<String>,
    pub sort: Option<String>,   // "latest" (default), "oldest", "importance", "category"
    pub order: Option<String>,  // "desc" (default) or "asc"
    pub limit: Option<usize>,
    pub format: Option<String>, // "full" (default) or "compact" (one-line display)
}

#[derive(Debug, Deserialize)]
pub struct SymbolsQuery {
    pub q: Option<String>,
    pub limit: Option<usize>,
}

/// GET /health (No auth required) — includes SQLite storage footprint, symbol count, and per-source freshness
pub async fn health(State(state): State<AppState>) -> Response {
    let db = state.db.clone();
    match tokio::task::spawn_blocking(move || {
        let rows = db.count_rows()?;
        let symbols = db.count_symbols()?;
        let bytes = db.size_bytes();
        let latest = db.latest_published_at()?;
        let sources = db.load_source_statuses()?;
        Ok::<_, anyhow::Error>((rows, symbols, bytes, latest, sources))
    })
    .await
    {
        Ok(Ok((db_rows, symbols_count, db_size_bytes, latest_published_at, sources))) => {
            let db_size_mb = ((db_size_bytes as f64) / (1024.0 * 1024.0) * 100.0).round() / 100.0;
            let degraded = sources.iter().any(|s| s.consecutive_failures > 0);
            (
                StatusCode::OK,
                Json(HealthResponse {
                    status: if degraded { "degraded" } else { "ok" },
                    version: env!("CARGO_PKG_VERSION"),
                    db_rows,
                    db_size_bytes,
                    db_size_mb,
                    symbols_count,
                    latest_published_at,
                    sources,
                }),
            )
                .into_response()
        }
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
    if params.symbols.as_ref().is_some_and(|s| s.split(',').count() > 1000) {
        return (StatusCode::BAD_REQUEST, "Too many symbols").into_response();
    }
    let compact = params
        .format
        .as_deref()
        .map(|f| f.eq_ignore_ascii_case("compact"))
        .unwrap_or(false);

    let db = state.db.clone();
    match tokio::task::spawn_blocking(move || {
        db.query_news(&NewsFilter {
            symbol: params.symbol.as_deref(),
            symbols: params.symbols.as_deref(),
            isin: params.isin.as_deref(),
            bse_code: params.bse_code.as_deref(),
            source: params.source.as_deref(),
            category: params.category.as_deref(),
            importance: params.importance.as_deref(),
            since: params.since.as_deref(),
            sort: params.sort.as_deref(),
            order: params.order.as_deref(),
            limit,
        })
    })
    .await
    {
        Ok(Ok(records)) => {
            let mut resp = if compact {
                let ist = FixedOffset::east_opt(5 * 3600 + 30 * 60).expect("valid IST offset");
                let lines: Vec<CompactNewsRecord> = records
                    .into_iter()
                    .map(|r| {
                        let tag = r.symbol.as_deref().unwrap_or("MARKET");
                        let badge = if r.importance == "important" { "IMPORTANT" } else { "NORMAL" };
                        let dt_label = DateTime::parse_from_rfc3339(&r.published_at)
                            .map(|dt| dt.with_timezone(&ist).format("%Y-%m-%d %H:%M IST").to_string())
                            .unwrap_or_else(|_| r.published_at.clone());
                        let line = format!("{} | [{}] {} | {} | {} ({})", dt_label, badge, tag, r.category, r.title, r.source);
                        CompactNewsRecord {
                            symbol: r.symbol,
                            isin: r.isin,
                            bse_code: r.bse_code,
                            source: r.source,
                            category: r.category,
                            importance: r.importance,
                            line,
                            url: r.url,
                            published_at: r.published_at,
                        }
                    })
                    .collect();
                (StatusCode::OK, Json(lines)).into_response()
            } else {
                (StatusCode::OK, Json(records)).into_response()
            };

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

/// GET /symbols (Requires X-API-Key header) — collated NSE+BSE symbols by ISIN with BSE Security Code
pub async fn get_symbols(
    State(state): State<AppState>,
    Query(params): Query<SymbolsQuery>,
) -> Response {
    let limit = params.limit.unwrap_or(DEFAULT_LIMIT).clamp(1, MAX_LIMIT);
    let db = state.db.clone();
    match tokio::task::spawn_blocking(move || db.search_symbols(params.q.as_deref(), limit)).await {
        Ok(Ok(records)) => {
            let mut resp = (StatusCode::OK, Json(records)).into_response();
            resp.headers_mut().insert(
                header::CACHE_CONTROL,
                HeaderValue::from_static("public, max-age=300"),
            );
            resp
        }
        Ok(Err(err)) => {
            error!(error = %err, "symbols query failed");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "database query failed" })),
            )
                .into_response()
        }
        Err(err) => {
            error!(error = %err, "symbols query blocking task panicked");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "internal error" })),
            )
                .into_response()
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct IpoDigestsQuery {
    pub digest_type: Option<String>,
    pub limit: Option<usize>,
}

#[derive(Debug, Deserialize)]
pub struct IpoFilingsQuery {
    pub q: Option<String>,
    pub limit: Option<usize>,
}

/// GET /ipo/digests (Requires X-API-Key header)
pub async fn get_ipo_digests(
    State(state): State<AppState>,
    Query(params): Query<IpoDigestsQuery>,
) -> Response {
    let limit = params.limit.unwrap_or(80).clamp(1, MAX_LIMIT);
    let db = state.db.clone();
    match tokio::task::spawn_blocking(move || {
        db.query_ipo_digests(params.digest_type.as_deref(), limit)
    })
    .await
    {
        Ok(Ok(records)) => (StatusCode::OK, Json(records)).into_response(),
        Ok(Err(err)) => {
            error!(error = %err, "ipo digests query failed");
            (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": "database query failed" }))).into_response()
        }
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": "internal error" }))).into_response(),
    }
}

/// GET /ipo/rules (Requires X-API-Key header)
pub async fn get_ipo_rules(State(state): State<AppState>) -> Response {
    let db = state.db.clone();
    match tokio::task::spawn_blocking(move || db.query_ipo_rules(50)).await {
        Ok(Ok(records)) => (StatusCode::OK, Json(records)).into_response(),
        Ok(Err(err)) => {
            error!(error = %err, "ipo rules query failed");
            (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": "database query failed" }))).into_response()
        }
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": "internal error" }))).into_response(),
    }
}

/// GET /ipo/filings (Requires X-API-Key header)
pub async fn get_ipo_filings(
    State(state): State<AppState>,
    Query(params): Query<IpoFilingsQuery>,
) -> Response {
    let limit = params.limit.unwrap_or(100).clamp(1, MAX_LIMIT);
    let db = state.db.clone();
    match tokio::task::spawn_blocking(move || db.query_ipo_filings(params.q.as_deref(), limit)).await {
        Ok(Ok(records)) => (StatusCode::OK, Json(records)).into_response(),
        Ok(Err(err)) => {
            error!(error = %err, "ipo filings query failed");
            (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": "database query failed" }))).into_response()
        }
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": "internal error" }))).into_response(),
    }
}

/// GET /news/ipo/:slug (Requires X-API-Key header)
pub async fn get_ipo_slug_news(
    State(state): State<AppState>,
    axum::extract::Path(slug): axum::extract::Path<String>,
) -> Response {
    let db = state.db.clone();
    match tokio::task::spawn_blocking(move || db.query_news_for_ipo_slug(&slug, 50)).await {
        Ok(Ok(records)) => (StatusCode::OK, Json(records)).into_response(),
        Ok(Err(err)) => {
            error!(error = %err, "ipo slug news query failed");
            (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": "database query failed" }))).into_response()
        }
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": "internal error" }))).into_response(),
    }
}
