mod api;
mod config;
mod db;
mod models;
mod notify;
mod scraper;

use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::{Context, Result};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use crate::api::{build_router, AppState};
use crate::config::Config;
use crate::db::Database;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("news_scraper=info,axum=info"));

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(true)
        .with_ansi(false)
        .init();

    let cfg = Config::from_env();
    if cfg.api_key.is_empty() {
        warn!("API_KEY is empty; GET /news will return 503 until API_KEY is configured");
    }

    let db = Database::open(&cfg.db_path).context("failed to initialize SQLite database")?;
    let initial_rows = db.count_rows().unwrap_or(0);
    info!(
        version = env!("CARGO_PKG_VERSION"),
        db_path = %cfg.db_path,
        initial_rows = initial_rows,
        "database initialized"
    );

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let scraper_handle = tokio::spawn(scraper::run_scraper_loop(
        cfg.clone(),
        db.clone(),
        shutdown_rx,
    ));

    let state = AppState {
        db,
        api_key: Arc::from(cfg.api_key.as_str()),
    };
    let app = build_router(state);

    // Strictly bind to loopback; Cloudflare Tunnel proxies public traffic to 127.0.0.1:<PORT>
    let addr = SocketAddr::from(([127, 0, 0, 1], cfg.port));
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("failed to bind HTTP server on {addr}"))?;

    info!(addr = %addr, "news-scraper API listening");

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal(shutdown_tx))
        .await
        .context("HTTP server exited with error")?;

    let _ = scraper_handle.await;
    info!("news-scraper stopped cleanly");
    Ok(())
}

async fn shutdown_signal(shutdown_tx: watch::Sender<bool>) {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }

    info!("shutdown signal received");
    let _ = shutdown_tx.send(true);
}
