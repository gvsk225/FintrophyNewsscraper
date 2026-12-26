use std::time::Duration;

use reqwest::Client;
use serde_json::json;
use tracing::{debug, warn};

/// Lightweight Telegram Bot API sender (zero extra crates, uses existing reqwest).
#[derive(Clone)]
pub struct TelegramNotifier {
    client: Client,
    bot_token: String,
    chat_id: String,
}

impl TelegramNotifier {
    pub fn from_env_values(bot_token: &str, chat_id: &str) -> Option<Self> {
        let token = bot_token.trim();
        let chat = chat_id.trim();
        if token.is_empty() || chat.is_empty() {
            return None;
        }
        let client = Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .ok()?;
        Some(Self {
            client,
            bot_token: token.to_string(),
            chat_id: chat.to_string(),
        })
    }

    /// Sends an HTML message and returns true only on HTTP 2xx success.
    /// Never logs the bot token URL on request failure.
    pub async fn send_html(&self, message: &str) -> bool {
        let url = format!("https://api.telegram.org/bot{}/sendMessage", self.bot_token);
        let payload = json!({
            "chat_id": self.chat_id,
            "text": message,
            "parse_mode": "HTML",
            "disable_web_page_preview": true,
        });

        match self.client.post(&url).json(&payload).send().await {
            Ok(resp) if resp.status().is_success() => {
                debug!("telegram status notification sent");
                true
            }
            Ok(resp) => {
                warn!(status = %resp.status(), "telegram sendMessage returned non-200");
                false
            }
            Err(err) => {
                warn!(is_timeout = err.is_timeout(), is_connect = err.is_connect(), "telegram sendMessage request failed");
                false
            }
        }
    }
}

pub fn format_hourly_status(
    db_rows: i64,
    new_last_hour: usize,
    important_last_hour: usize,
    symbols_count: i64,
    db_size_bytes: u64,
    health_url: &str,
) -> String {
    let mb = (db_size_bytes as f64) / (1024.0 * 1024.0);
    format!(
        "<b>FinTropy News Scraper (Rust) — Hourly Status</b>\n\
         <b>Total Feed Rows:</b> {db_rows}\n\
         <b>New (last hour):</b> {new_last_hour} ({important_last_hour} important)\n\
         <b>Collated Symbols (NSE+BSE):</b> {symbols_count}\n\
         <b>SQLite DB Size:</b> {mb:.2} MB\n\
         <b>Health:</b> {health_url}"
    )
}
