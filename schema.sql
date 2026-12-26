CREATE TABLE IF NOT EXISTS symbols (
    isin TEXT PRIMARY KEY,
    symbol TEXT NOT NULL,           -- Canonical ticker (prefers NSE symbol)
    bse_symbol TEXT,
    bse_code TEXT,                  -- BSE Security Code (exToken)
    company_name TEXT NOT NULL,
    exchange TEXT NOT NULL,         -- 'NSE+BSE', 'NSE', or 'BSE'
    updated_at TEXT NOT NULL        -- ISO-8601 UTC
);

CREATE INDEX IF NOT EXISTS idx_symbols_symbol ON symbols(symbol);
CREATE INDEX IF NOT EXISTS idx_symbols_bse_code ON symbols(bse_code);

CREATE TABLE IF NOT EXISTS news (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    url TEXT NOT NULL UNIQUE,
    symbol TEXT,                    -- Canonical ticker (nullable for macro RSS)
    isin TEXT,                      -- Unified ISIN mapped from FYERS symbol master
    bse_code TEXT,                  -- BSE Security Code mapped from FYERS symbol master
    source TEXT NOT NULL,           -- e.g., 'NSE', 'NSE Corporate Action', 'Moneycontrol'
    category TEXT NOT NULL DEFAULT 'general',   -- announcement, corporate_action, earnings, dividend, deal, regulatory, board_meeting, shareholders_meeting, general
    importance TEXT NOT NULL DEFAULT 'normal',  -- 'important' or 'normal'
    title TEXT NOT NULL,
    summary TEXT,                   -- Short excerpt only (<= 500 chars)
    published_at TEXT NOT NULL,     -- ISO-8601 UTC (YYYY-MM-DDTHH:MM:SSZ)
    fetched_at TEXT NOT NULL        -- ISO-8601 UTC
);

CREATE INDEX IF NOT EXISTS idx_news_published_at ON news(published_at DESC);
CREATE INDEX IF NOT EXISTS idx_news_symbol_pub ON news(symbol, published_at DESC);
CREATE INDEX IF NOT EXISTS idx_news_isin_pub ON news(isin, published_at DESC);
CREATE INDEX IF NOT EXISTS idx_news_importance_pub ON news(importance, published_at DESC);
CREATE INDEX IF NOT EXISTS idx_news_category_pub ON news(category, published_at DESC);

CREATE TABLE IF NOT EXISTS scrape_progress (
    feed TEXT PRIMARY KEY,
    cursor TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS source_status (
    source TEXT PRIMARY KEY,
    last_attempt_at TEXT,
    last_success_at TEXT,
    last_error TEXT,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    latest_published_at TEXT,
    rows_last_cycle INTEGER NOT NULL DEFAULT 0
);
