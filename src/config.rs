use std::env;

#[derive(Debug, Clone)]
pub struct Config {
    pub db_path: String,
    pub port: u16,
    pub api_key: String,
    pub scrape_interval_secs: u64,
    pub nse_base_url: String,
    pub nse_lookback_days: i64,
    pub history_days: i64,
    pub company_queries: usize,
    pub nse_cookie_ttl_secs: u64,
    pub nse_rate_limit_ms: u64,
    pub http_timeout_secs: u64,
    pub user_agent: String,
    pub symbols_csv_path: Option<String>,
    pub telegram_bot_token: String,
    pub telegram_chat_id: String,
    pub notify_interval_secs: u64,
    pub public_health_url: String,
}

impl Config {
    pub fn from_env() -> Self {
        let db_path = env::var("DB_PATH")
            .unwrap_or_else(|_| "/var/lib/news-scraper/news.db".to_string());

        let port = env::var("PORT")
            .ok()
            .and_then(|v| v.parse::<u16>().ok())
            .unwrap_or(8080);

        let api_key = env::var("API_KEY").unwrap_or_default();

        let scrape_interval_secs = env::var("SCRAPE_INTERVAL_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(900);

        let nse_base_url = env::var("NSE_BASE_URL")
            .unwrap_or_else(|_| "https://www.nseindia.com".to_string())
            .trim_end_matches('/')
            .to_string();

        let nse_lookback_days = env::var("NSE_LOOKBACK_DAYS")
            .ok()
            .and_then(|v| v.parse::<i64>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(2);

        let nse_cookie_ttl_secs = env::var("NSE_COOKIE_TTL_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(240);

        let nse_rate_limit_ms = env::var("NSE_RATE_LIMIT_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(500);

        let http_timeout_secs = env::var("HTTP_TIMEOUT_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(25);

        let user_agent = env::var("HTTP_USER_AGENT").unwrap_or_else(|_| {
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 \
             (KHTML, like Gecko) Chrome/128.0 Safari/537.36"
                .to_string()
        });

        let symbols_csv_path = env::var("SYMBOLS_CSV_PATH")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        let telegram_bot_token = env::var("TELEGRAM_BOT_TOKEN").unwrap_or_default();
        let telegram_chat_id = env::var("TELEGRAM_NEWS_CHAT_ID")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| env::var("TELEGRAM_CHAT_ID").ok())
            .unwrap_or_default();

        let notify_interval_secs = env::var("NOTIFY_INTERVAL_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(3600);

        let public_health_url = env::var("PUBLIC_HEALTH_URL")
            .unwrap_or_else(|_| "https://news-api.sureshsoft.space/health".to_string());

        Self {
            db_path,
            port,
            api_key,
            scrape_interval_secs,
            nse_base_url,
            nse_lookback_days,
            history_days: env::var("NEWS_HISTORY_DAYS")
                .ok()
                .and_then(|v| v.parse::<i64>().ok())
                .unwrap_or(90)
                .clamp(0, 180),
            company_queries: env::var("NEWS_COMPANY_QUERIES")
                .ok()
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(12)
                .min(30),
            nse_cookie_ttl_secs,
            nse_rate_limit_ms,
            http_timeout_secs,
            user_agent,
            symbols_csv_path,
            telegram_bot_token,
            telegram_chat_id,
            notify_interval_secs,
            public_health_url,
        }
    }
}
