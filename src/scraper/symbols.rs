use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;
use std::time::Duration;

use anyhow::{Context, Result};
use chrono::Utc;
use regex::Regex;
use reqwest::Client;
use serde::Deserialize;
use tracing::{info, warn};

use crate::models::SymbolRecord;

const FYERS_NSE_CM_URL: &str = "https://public.fyers.in/sym_details/NSE_CM_sym_master.json";
const FYERS_BSE_CM_URL: &str = "https://public.fyers.in/sym_details/BSE_CM_sym_master.json";

const NSE_EQUITY_SERIES: &[&str] = &["EQ", "BE", "BZ", "SM", "ST"];
const BSE_EQUITY_SERIES: &[&str] = &["A", "B", "T", "X", "XT", "Z", "M", "MT", "P", "MS"];

#[derive(Debug, Deserialize)]
struct FyersEntry {
    #[serde(default)]
    isin: Option<String>,
    #[serde(rename = "exSymbol", default)]
    ex_symbol: Option<String>,
    #[serde(rename = "symDetails", default)]
    sym_details: Option<String>,
    #[serde(rename = "symbolDesc", default)]
    symbol_desc: Option<String>,
    #[serde(rename = "exToken", default)]
    ex_token: Option<serde_json::Value>,
    #[serde(rename = "exSeries", default)]
    ex_series: Option<String>,
    #[serde(rename = "optType", default)]
    opt_type: Option<String>,
    #[serde(rename = "tradeStatus", default)]
    trade_status: Option<i64>,
}

fn company_suffix_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?i)\b(limited|ltd|industries|india|corporation|corp|enterprises|co)\b\.?")
            .expect("valid company suffix regex")
    })
}

fn is_valid_equity_isin(isin: &str) -> bool {
    isin.len() == 12 && isin.starts_with("INE")
}

fn parse_ex_token(val: &Option<serde_json::Value>) -> Option<String> {
    match val {
        Some(serde_json::Value::Number(n)) => Some(n.to_string()),
        Some(serde_json::Value::String(s)) if !s.trim().is_empty() => Some(s.trim().to_string()),
        _ => None,
    }
}

fn is_active_equity(entry: &FyersEntry, allowed_series: &[&str]) -> bool {
    if entry.trade_status != Some(1) {
        return false;
    }
    if let Some(opt) = entry.opt_type.as_deref() {
        if !opt.is_empty() && opt != "XX" {
            return false;
        }
    }
    let Some(series) = entry.ex_series.as_deref() else {
        return false;
    };
    let series_up = series.trim().to_uppercase();
    if !allowed_series.contains(&series_up.as_str()) {
        return false;
    }
    let Some(isin) = entry.isin.as_deref().map(str::trim) else {
        return false;
    };
    is_valid_equity_isin(&isin.to_uppercase())
}

/// Fetches FYERS NSE_CM and BSE_CM JSON symbol masters and collates them by ISIN,
/// removing duplicate tickers that trade on both exchanges while retaining BSE Security Code.
pub async fn fetch_and_collate_fyers_symbols(timeout_secs: u64) -> Result<Vec<SymbolRecord>> {
    let client = Client::builder()
        .timeout(Duration::from_secs(timeout_secs.max(30)))
        .build()
        .context("failed to build FYERS HTTP client")?;

    let now = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();

    info!("fetching FYERS NSE symbol master");
    let nse_map: HashMap<String, FyersEntry> = client
        .get(FYERS_NSE_CM_URL)
        .send()
        .await
        .context("failed to fetch FYERS NSE_CM_sym_master.json")?
        .error_for_status()?
        .json()
        .await
        .context("failed to parse FYERS NSE_CM_sym_master.json")?;

    info!(nse_rows = nse_map.len(), "fetching FYERS BSE symbol master");
    let bse_map: HashMap<String, FyersEntry> = client
        .get(FYERS_BSE_CM_URL)
        .send()
        .await
        .context("failed to fetch FYERS BSE_CM_sym_master.json")?
        .error_for_status()?
        .json()
        .await
        .context("failed to parse FYERS BSE_CM_sym_master.json")?;

    info!(bse_rows = bse_map.len(), "received FYERS BSE symbol master");
    let collated = collate_symbols(nse_map, bse_map, &now);
    info!(
        total_collated = collated.len(),
        "collated FYERS NSE+BSE active equity symbols by ISIN"
    );
    Ok(collated)
}

fn collate_symbols(
    nse_map: HashMap<String, FyersEntry>,
    bse_map: HashMap<String, FyersEntry>,
    updated_at: &str,
) -> Vec<SymbolRecord> {
    let mut by_isin: HashMap<String, SymbolRecord> = HashMap::new();

    // 1. Insert active NSE equities first (NSE symbol takes priority as canonical ticker)
    for entry in nse_map.into_values() {
        if !is_active_equity(&entry, NSE_EQUITY_SERIES) {
            continue;
        }
        let isin = entry.isin.unwrap().trim().to_uppercase();
        let Some(sym) = entry
            .ex_symbol
            .map(|s| s.trim().to_uppercase())
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let company_name = entry
            .symbol_desc
            .or(entry.sym_details)
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| sym.clone());

        by_isin.entry(isin.clone()).or_insert(SymbolRecord {
            isin,
            symbol: sym,
            bse_symbol: None,
            bse_code: None,
            company_name,
            exchange: "NSE".to_string(),
            updated_at: updated_at.to_string(),
        });
    }

    // 2. Merge active BSE equities by ISIN, attaching BSE symbol & Security Code (exToken)
    for entry in bse_map.into_values() {
        if !is_active_equity(&entry, BSE_EQUITY_SERIES) {
            continue;
        }
        let isin = entry.isin.unwrap().trim().to_uppercase();
        let Some(bse_sym) = entry
            .ex_symbol
            .map(|s| s.trim().to_uppercase())
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let bse_code = parse_ex_token(&entry.ex_token);
        let company_name = entry
            .symbol_desc
            .or(entry.sym_details)
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| bse_sym.clone());

        if let Some(existing) = by_isin.get_mut(&isin) {
            if existing.bse_symbol.is_none() {
                existing.bse_symbol = Some(bse_sym);
            }
            if existing.bse_code.is_none() {
                existing.bse_code = bse_code;
            }
            existing.exchange = "NSE+BSE".to_string();
        } else {
            by_isin.insert(
                isin.clone(),
                SymbolRecord {
                    isin,
                    symbol: bse_sym.clone(),
                    bse_symbol: Some(bse_sym),
                    bse_code,
                    company_name,
                    exchange: "BSE".to_string(),
                    updated_at: updated_at.to_string(),
                },
            );
        }
    }

    let mut out: Vec<SymbolRecord> = by_isin.into_values().collect();
    out.sort_by(|a, b| a.symbol.cmp(&b.symbol));
    out
}

/// Fast in-memory symbol index used to enrich scraped news with ISIN and BSE Security Code.
#[derive(Default, Clone)]
pub struct SymbolIndex {
    by_code: HashMap<String, String>,
    canonical: HashMap<String, String>,
    pub company_searches: Vec<(String, String)>,
    names: HashMap<String, String>,
    by_symbol: HashMap<String, (String, Option<String>)>, // SYMBOL -> (ISIN, BSE_CODE)
    name_to_symbol: HashMap<String, String>,              // CLEAN_NAME -> SYMBOL
    all_symbols: HashSet<String>,
}

impl SymbolIndex {
    pub fn from_records(records: &[SymbolRecord]) -> Self {
        let mut idx = Self::default();
        for r in records {
            idx.all_symbols.insert(r.symbol.clone());
            idx.canonical.insert(r.symbol.clone(), r.symbol.clone());
            if let Some(code) = &r.bse_code {
                idx.by_code.insert(code.clone(), r.symbol.clone());
            }
            idx.by_symbol
                .insert(r.symbol.clone(), (r.isin.clone(), r.bse_code.clone()));

            if let Some(ref bse_sym) = r.bse_symbol {
                idx.all_symbols.insert(bse_sym.clone());
                idx.canonical
                    .entry(bse_sym.clone())
                    .or_insert_with(|| r.symbol.clone());
                idx.by_symbol
                    .entry(bse_sym.clone())
                    .or_insert_with(|| (r.isin.clone(), r.bse_code.clone()));
            }

            let cleaned = company_suffix_re()
                .replace_all(&r.company_name, "")
                .trim()
                .to_uppercase();
            let name = cleaned.split_whitespace().collect::<Vec<_>>().join(" ");
            idx.names.insert(r.symbol.clone(), name.clone());
            let query = if r.symbol.len() >= 5 && name.starts_with(&r.symbol) {
                r.symbol.clone()
            } else if name.len() >= 4 && name != r.symbol {
                format!("\"{}\"", name.replace('"', ""))
            } else {
                format!("\"{} shares\"", r.symbol)
            };
            idx.company_searches.push((r.symbol.clone(), query));
            if name.len() >= 4 {
                idx.name_to_symbol
                    .entry(name)
                    .or_insert_with(|| r.symbol.clone());
            }
        }
        idx.company_searches.sort_unstable();
        idx
    }

    pub fn company_name(&self, symbol: &str) -> Option<&str> {
        self.names.get(symbol).map(String::as_str)
    }

    pub fn by_bse_code(&self, code: &str) -> Option<&str> {
        self.by_code.get(code).map(String::as_str)
    }

    pub fn canonical_symbol<'a>(&'a self, symbol: &'a str) -> &'a str {
        self.canonical
            .get(symbol)
            .map(String::as_str)
            .unwrap_or(symbol)
    }

    pub fn lookup_ids(&self, symbol: &str) -> (Option<String>, Option<String>) {
        match self.by_symbol.get(&symbol.trim().to_uppercase()) {
            Some((isin, bse_code)) => (Some(isin.clone()), bse_code.clone()),
            None => (None, None),
        }
    }

    pub fn contains_symbol(&self, symbol: &str) -> bool {
        self.all_symbols.contains(symbol)
    }

    pub fn lookup_by_name(&self, token_or_name: &str) -> Option<&String> {
        self.name_to_symbol.get(token_or_name)
    }

    pub fn names_iter(&self) -> impl Iterator<Item = (&String, &String)> {
        self.name_to_symbol.iter()
    }

    pub fn len(&self) -> usize {
        self.by_symbol.len()
    }

    pub fn is_empty(&self) -> bool {
        self.by_symbol.is_empty()
    }
}

pub async fn try_refresh_symbols(timeout_secs: u64) -> Option<Vec<SymbolRecord>> {
    match fetch_and_collate_fyers_symbols(timeout_secs).await {
        Ok(list) if !list.is_empty() => Some(list),
        Ok(_) => {
            warn!("FYERS symbol master returned 0 active equity symbols");
            None
        }
        Err(err) => {
            warn!(error = %err, "FYERS symbol master refresh failed; keeping existing cached symbols");
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_entry(isin: &str, sym: &str, name: &str, token: i64, series: &str) -> FyersEntry {
        FyersEntry {
            isin: Some(isin.to_string()),
            ex_symbol: Some(sym.to_string()),
            sym_details: Some(name.to_string()),
            symbol_desc: Some(name.to_string()),
            ex_token: Some(serde_json::json!(token)),
            ex_series: Some(series.to_string()),
            opt_type: Some("XX".to_string()),
            trade_status: Some(1),
        }
    }

    #[test]
    fn test_collate_deduplicates_nse_bse_by_isin() {
        let mut nse = HashMap::new();
        nse.insert(
            "NSE:TCS-EQ".to_string(),
            mk_entry(
                "INE467B01029",
                "TCS",
                "Tata Consultancy Services Ltd",
                11536,
                "EQ",
            ),
        );

        let mut bse = HashMap::new();
        bse.insert(
            "BSE:TCS-A".to_string(),
            mk_entry(
                "INE467B01029",
                "TCS",
                "Tata Consultancy Services Ltd",
                532540,
                "A",
            ),
        );
        bse.insert(
            "BSE:UNIQUE-B".to_string(),
            mk_entry("INE999A01011", "UNIQUECO", "Unique BSE Co Ltd", 599999, "B"),
        );

        let collated = collate_symbols(nse, bse, "2026-12-25T04:00:00Z");
        assert_eq!(collated.len(), 2);

        let tcs = collated.iter().find(|s| s.isin == "INE467B01029").unwrap();
        assert_eq!(tcs.symbol, "TCS");
        assert_eq!(tcs.exchange, "NSE+BSE");
        assert_eq!(tcs.bse_code.as_deref(), Some("532540"));

        let bse_only = collated.iter().find(|s| s.isin == "INE999A01011").unwrap();
        assert_eq!(bse_only.exchange, "BSE");
        assert_eq!(bse_only.bse_code.as_deref(), Some("599999"));
    }
}
