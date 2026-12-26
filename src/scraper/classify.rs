use std::sync::OnceLock;

use regex::Regex;

use crate::scraper::quality::is_routine_nse_compliance;

fn shareholder_meeting_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)\b(voting results|scrutinizer|postal ballot|shareholders meeting|annual general meeting|extraordinary general meeting|agm|egm)\b",
        )
        .expect("valid shareholder regex")
    })
}

fn deal_merger_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)\b(amalgamation|merger|acquisition|takeover|joint venture|mou|partnership|order win|bags order|work order|contract award|secures order|stake sale)\b",
        )
        .expect("valid deal regex")
    })
}

fn dividend_split_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)\b(dividend|interim dividend|final dividend|bonus issue|bonus shares|stock split|share split|buyback|record date|rights issue)\b",
        )
        .expect("valid dividend regex")
    })
}

fn earnings_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)\b(earnings conference call|earnings call|financial results|quarterly results|audited results|unaudited results|net profit|ebitda|pat|q[1-4]|quarterly financial|interim financial)\b",
        )
        .expect("valid earnings regex")
    })
}

fn regulatory_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)\b(sebi|rbi|nclt|tax notice|cyber incident|data breach|penalty|enforcement|show cause|investigation|fraud|insolvency|default|regulatory action)\b",
        )
        .expect("valid regulatory regex")
    })
}

fn board_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)\b(board meeting|outcome of board|board of directors|appointment of|resignation of|appointed as|resigned as|re-appointment)\b",
        )
        .expect("valid board regex")
    })
}

/// Classifies an article into (category, importance) where importance is "important" or "normal".
/// Routine boilerplate NSE compliance filings (loss of share certificates, trading window closure,
/// newspaper publications, Reg 74(5), etc.) are downgraded to `("compliance", "normal")` so
/// `importance=important` stays high-signal for portfolio monitoring.
pub fn classify(text: &str, source: &str, default_category: &str) -> (&'static str, &'static str) {
    let src_up = source.to_ascii_uppercase();
    let is_official = src_up.contains("NSE") || src_up.contains("BSE");

    if is_official && default_category == "announcement" && is_routine_nse_compliance(text) {
        return ("compliance", "normal");
    }

    let category = if shareholder_meeting_re().is_match(text) {
        "shareholders_meeting"
    } else if deal_merger_re().is_match(text) {
        "deal"
    } else if dividend_split_re().is_match(text) {
        "dividend"
    } else if earnings_re().is_match(text) {
        "earnings"
    } else if regulatory_re().is_match(text) {
        "regulatory"
    } else if board_re().is_match(text) {
        "board_meeting"
    } else {
        match default_category {
            "corporate_action" => "corporate_action",
            "announcement" => "announcement",
            _ => "general",
        }
    };

    let important = is_official
        || matches!(
            category,
            "earnings" | "dividend" | "deal" | "regulatory" | "corporate_action"
        );

    (category, if important { "important" } else { "normal" })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_classify_corporate_events() {
        assert_eq!(
            classify("TCS declares interim dividend of Rs 10", "Moneycontrol", "general"),
            ("dividend", "important")
        );
        assert_eq!(
            classify("Scrutinizer report for AGM voting results", "NSE", "announcement"),
            ("shareholders_meeting", "important")
        );
        assert_eq!(
            classify("Markets open flat in morning trade", "Livemint", "general"),
            ("general", "normal")
        );
    }
}
