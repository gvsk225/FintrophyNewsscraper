use std::sync::OnceLock;

use regex::Regex;

/// Outcome of evaluating an article through the multi-factor spam & signal filter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QualityVerdict {
    Accept { score: i32 },
    RejectSpam(&'static str),
    RejectLowSignal(i32),
}

/// Expanded blocklist of SEO clickbait farms, broker spam blogs, social networks,
/// auto/gadget portals, and low-signal syndicators.
pub const DISALLOWED_SOURCES: &[&str] = &[
    "alice blue", "kalkine media", "kalkine india", "kalkine", "goodreturns", "good returns",
    "dhanam online", "equitypandit", "bizzbuzz", "insider monkey", "investorgain",
    "facebook", "youtube", "twitter", "x.com", "linkedin", "reddit", "quora", "instagram",
    "telegram", "pinterest", "liquide blog", "liquide", "cardekho", "team-bhp", "bikewale",
    "carwale", "bikeadvice", "ign", "carnewschina", "mezha", "9to5google", "securityweek",
    "cybernews", "prop news time", "multibagg ai", "capital fm africa", "the newsman of india",
    "sarkari result", "jagran josh", "shiksha", "adda247", "testbook", "careerpower",
    "toppr", "vedantu", "byjus", "astrotalk", "ganeshaspeaks", "astrosage", "pinkvilla",
    "bollywood hungama", "koimoi", "filmibeat", "cricbuzz", "espncricinfo", "sportskeeda",
    "mykhel", "gizbot", "mysmartprice", "91mobiles", "gadgets360", "smartprix",
    "upstox", "angel one", "5paisa", "motilal oswal blog", "groww digest",
    "tipranks", "simply wall st", "zacks", "motley fool", "seeking alpha",
    "benzinga", "marketbeat", "yahoo finance", "coinpedia", "coingape", "ambcrypto",
    "watcher.guru", "beincrypto", "cryptonews", "finbold", "analytics insight",
    "inventiva", "startupnews", "timesnownews", "indiatv", "oneindia", "boldsky",
    "drivespark", "greynium", "nativeplanet", "gizmochina",
];

const DISALLOWED_URL_PATHS: &[&str] = &[
    "/horoscope/", "/astrology/", "/zodiac/", "/tarot/", "/rashifal/",
    "/entertainment/", "/bollywood/", "/hollywood/", "/movies/", "/celebrity/",
    "/sports/", "/cricket/", "/ipl/", "/football/", "/tennis/",
    "/lifestyle/", "/fashion/", "/beauty/", "/health/", "/fitness/", "/recipes/", "/food/", "/travel/",
    "/auto/", "/cars/", "/bikes/", "/motorcycles/",
    "/gadgets/", "/smartphones/", "/tech-reviews/", "/reviews/",
    "/education/", "/jobs/", "/careers/", "/exam/", "/recruitment/", "/sarkari/",
    "/web-stories/", "/webstories/", "/photos/", "/photo-gallery/", "/gallery/",
    "/slideshow/", "/videos/", "/video/", "/podcasts/", "/podcast/",
    "/quizzes/", "/quiz/", "/polls/", "/weather/", "/lottery/", "/gaming/",
    "/cryptocurrency/", "/crypto/", "/bitcoin/", "/altcoin/", "/nft/",
    "/personal-finance/credit-cards/", "/personal-finance/insurance/",
    "/mutual-funds/calculator", "/calculators/", "/gold-rate/", "/silver-rate/",
];

fn hard_spam_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)(\b(astrology|horoscope|rashi|rashifal|zodiac|tarot|numerology|vastu|kundli|panchang|shubh muhurat|lucky numbers?)\b|\b(clerk|prelims|admit card|exam result|syllabus|recruitment|hall ticket|vacancy|vacancies|cut[\s-]?off marks|sarkari result|answer key|upsc|ssc cgl|ibps|neet|jee main|cbse board)\b|\b(jackpot (share|stock)|guaranteed (profit|return)|sure[\s-]?shot|multibagger next (week|month)|10x stock|100x stock|target price prediction 20[3-9]\d|penny stocks? (to buy|under|below))\b|\b(cryptocurrency|bitcoin to hit|ethereum price prediction|meme ?coin|dogecoin|shiba inu|best crypto|altcoin|airdrop|nft collection|web3 token)\b|\b(ipo gmp|grey market premium|gmp today|allotment status|how to check allotment|subscription status live)\b|\b(gold (price|rate) today|silver (price|rate) today|petrol price today|diesel price today|lpg price|cng price|weather forecast|rainfall alert|box office collection|ipl 20\d\d|world cup|t20 match|aadhaar card|pan card link|ration card|epfo passbook|ppf interest rate)\b|\b(fd interest rates?|fixed deposit rates?|best credit cards?|personal loan rates?|home loan emi|sip calculator|saving schemes?)\b)",
        )
        .expect("valid hard spam regex")
    })
}

fn retail_listicle_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)(\b(top|best)\s+\d{1,3}\s+(penny\s+)?(stocks?|shares?|picks?|multibaggers?|dividend stocks?)\b|\b\d{1,3}\s+(best\s+)?(stocks?|shares?)\s+(to buy|to watch|to sell|in focus|under rs\.?|under ₹|below rs\.?|below ₹|for 20\d\d)\b|\b(stocks?|shares?)\s+to\s+(buy|watch|sell)\s+(today|tomorrow|this week|next week|now|on monday|on tuesday|on wednesday|on thursday|on friday)\b|\b(trade spotlight|brokerage radar|stock of the day|pick of the week|technical picks?|chart check|buzzing stocks?|hot stocks?|stocks in news today|stocks in focus today|upcoming dividend stocks|multibagger stocks?)\b|\b(top gainers and losers|top gainers|top losers|most active stocks|stocks hitting (upper|lower) circuit|52[\s-]?week (high|low) stocks?)\b)",
        )
        .expect("valid retail listicle regex")
    })
}

fn clickbait_chatter_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)(\b(buy,?\s*sell\s*(or|and)\s*hold|should you (buy|sell|invest|hold|subscribe|apply)|time to buy|right time to buy|what should investors do|worth buying|is .* a good buy)\b|share price today.*(live|chart|nse|bse|target)|^why .{3,60} (share|stock)s? (price )?(is|are|was|were|fell|dropped|jumped|rallied|surged|tanked|crashed|soared|slumped|zoomed) today)",
        )
        .expect("valid clickbait chatter regex")
    })
}

fn hard_catalyst_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)\b(q[1-4]|fy\d{2}|quarterly results?|financial results?|audited|unaudited|net profit|net loss|pat|ebitda|operating margin|revenue|topline|bottomline|eps|earnings|guidance|outlook|dividend|interim dividend|final dividend|special dividend|bonus issue|bonus shares|stock split|share split|buyback|rights issue|record date|ex[\s-]?date|amalgamation|merger|demerger|acquisition|acquires|acquired|takeover|buyout|joint venture|jv|mou|stake sale|divestment|slump sale|order win|wins order|bags order|secures order|work order|contract award|letter of award|loa|tender|capex|expansion|foundation stone|blade factory|manufacturing plant|commissioning|commercial production|capacity addition|usfda|fda approval|dcgi|patent|cyber incident|data breach|sebi|rbi|nclt|ed probe|cbi|penalty|fined|show cause|tax notice|tax demand|gst notice|raid|fraud|default|insolvency|cirp|bankruptcy|debt restructuring|credit rating|crisil|icra|care ratings?|india ratings?|moody|fitch|s&p|upgrade[ds]?|downgrade[ds]?|promoter stake|promoter pledge|bulk deal|block deal|insider|qip|preferential allotment|fpo|ofs|ncd|fccb|fund ?raise|resigns?|resignation|steps? down|appoints?|appointment|auditor|whistleblower|litigation|arbitration|agm|egm|postal ballot|voting results?)\b",
        )
        .expect("valid hard catalyst regex")
    })
}

fn strong_earnings_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)\b(q[1-4]\s*(fy\d{2})?|quarterly results?|financial results?|audited|unaudited|net profit|net loss|\bpat\b|\bebitda\b|operating margin|revenue|topline|bottomline|earnings)\b",
        )
        .expect("valid strong earnings regex")
    })
}

fn capital_action_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)\b(dividend|bonus issue|bonus shares|stock split|share split|buyback|rights issue|record date|ex[\s-]?date|amalgamation|merger|demerger|acquisition|acquires|takeover|buyout|joint venture|stake sale|divestment|slump sale)\b",
        )
        .expect("valid capital action regex")
    })
}

fn order_contract_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)\b(order win|wins?.{0,35}(order|contract|deal|mandate)|bags?.{0,35}(order|contract|deal|mandate)|secures?.{0,35}(order|contract|deal|mandate)|clinches?.{0,35}(order|contract|deal)|work order|contract award|letter of award|\bloa\b|tender win|awarded contract|defense order|railway order|epc contract)\b",
        )
        .expect("valid order contract regex")
    })
}

fn regulatory_risk_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)\b(cyber incident|data breach|sebi|rbi|nclt|ed probe|cbi|penalty|fined|show cause|tax notice|tax demand|gst notice|income tax|raid|fraud|default|insolvency|cirp|bankruptcy|whistleblower|suspension|ban|debar|forensic audit)\b",
        )
        .expect("valid regulatory risk regex")
    })
}

fn institutional_flow_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)\b(promoter stake|promoter pledge|pledge released|bulk deal|block deal|insider|fii|dii|stake buy|stake cut|\bqip\b|preferential allotment|\bofs\b|\bncd\b|\bfccb\b|fund ?raise|debt reduction)\b",
        )
        .expect("valid institutional flow regex")
    })
}

fn strategic_ops_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)\b(capex|expansion|foundation stone|blade factory|manufacturing plant|commissioning|commercial production|capacity addition|guidance|outlook|usfda|fda|dcgi|patent|drug approval|greenfield|brownfield|crisil|icra|care ratings?|india ratings?|moody|fitch|credit rating)\b",
        )
        .expect("valid strategic ops regex")
    })
}

fn leadership_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)\b(ceo|cfo|md|managing director|chairman|whole-time director|statutory auditor|auditor)\b.{0,30}\b(resigns?|resignation|steps? down|appoints?|appointment|quits?|retires?|re-?appoint)\b|\b(resigns?|resignation|appoints?|appointment)\b.{0,30}\b(ceo|cfo|md|managing director|chairman|auditor)\b",
        )
        .expect("valid leadership regex")
    })
}

fn numeric_fact_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)(₹\s*\d|rs\.?\s*\d|\binr\s*\d|\$\s*\d|\b\d[\d,]*(?:\.\d+)?\s*(crore|cr|lakh|lac|billion|bn|million|mn|%)|\b\d+(?:\.\d+)?\s*pct\b)",
        )
        .expect("valid numeric fact regex")
    })
}

fn live_wrap_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)\b(live updates?|live ?blog|morning bell|closing bell|opening bell|market wrap|mid[\s-]?day mood|market highlights|stock market today|sensex today|nifty today|market live|share price live|stock price live)\b",
        )
        .expect("valid live wrap regex")
    })
}

fn price_move_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)\b(zooms?|jumps?|slips?|surges?|plunges?|tanks?|soars?|tumbles?|rallies?|hits? (52[\s-]?week |record )?(high|low)|upper circuit|lower circuit|extends? (gains|losses)|snaps? .* streak|in green|in red)\b",
        )
        .expect("valid price move regex")
    })
}

fn analyst_chatter_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)\b(target price|maintains? (buy|sell|hold|neutral|outperform|underperform)|reiterates? (buy|sell|hold)|brokerage (view|note|report)|sees? \d+% upside|analysts? expect)\b",
        )
        .expect("valid analyst chatter regex")
    })
}

fn listicle_phrase_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)(^|\b)(here are|here's why|explained:|all you need to know|what we know|key things to know|reasons why|things to know)\b",
        )
        .expect("valid listicle phrase regex")
    })
}

fn routine_nse_compliance_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)\b(loss of share certificates?|duplicate share certificates?|issue of duplicate|dematerialis|rematerialis|newspaper (publication|advertisement)|copy of newspaper|closure of trading window|trading window (will remain|shall remain|closed)|intimation of (analyst|investor) meet|schedule of (analyst|investor) meet|analysts?/institutional investors? meet|reconciliation of share capital|regulation 74\(5\)|reg\.?\s*74\(5\)|regulation 39\(3\)|reg\.?\s*39\(3\)|annual secretarial compliance|statement of investor complaints|shareholding pattern|compliance certificate|copy of annual report|notice of (loss|record date reminder)|general updates?|esop allotment|allotment of equity shares under esop|intimation under regulation 30.{0,20}web[\s-]?link|audio recording|transcript of earnings call|press release.{0,20}investor)\b",
        )
        .expect("valid routine compliance regex")
    })
}

pub fn is_disallowed_source(publisher: &str) -> bool {
    let lower = publisher.to_lowercase();
    DISALLOWED_SOURCES.iter().any(|bad| lower.contains(bad))
}

pub fn is_disallowed_url(url: &str) -> bool {
    let lower = url.to_lowercase();
    DISALLOWED_URL_PATHS.iter().any(|p| lower.contains(p))
}

pub fn is_routine_nse_compliance(text: &str) -> bool {
    routine_nse_compliance_re().is_match(text)
}

fn is_malformed_title(title: &str) -> bool {
    let trimmed = title.trim();
    if trimmed.chars().count() < 18 {
        return true;
    }
    let alpha_words = trimmed
        .split_whitespace()
        .filter(|w| w.chars().any(|c| c.is_ascii_alphabetic()))
        .count();
    if alpha_words < 3 {
        return true;
    }
    if trimmed.contains("!!!") || trimmed.contains("???") {
        return true;
    }
    // Reject ALL-CAPS shouting headlines (len >= 24 and > 80% uppercase letters)
    let letters: Vec<char> = trimmed.chars().filter(|c| c.is_ascii_alphabetic()).collect();
    if letters.len() >= 20 {
        let upper = letters.iter().filter(|c| c.is_ascii_uppercase()).count();
        if (upper as f64 / letters.len() as f64) > 0.80 {
            return true;
        }
    }
    false
}

fn is_tier1_source(source: &str) -> bool {
    let s = source.to_ascii_uppercase();
    [
        "ECONOMIC TIMES",
        "BUSINESS STANDARD",
        "MONEYCONTROL",
        "LIVEMINT",
        "REUTERS",
        "BLOOMBERG",
        "CNBC",
        "FINANCIAL EXPRESS",
        "BUSINESSLINE",
        "HINDU BUSINESS",
        "NDTV PROFIT",
        "MINT",
        "PTI",
    ]
    .iter()
    .any(|t| s.contains(t))
}

/// Evaluates an article for spam, clickbait, and portfolio-manager signal quality.
/// Official exchange filings (`NSE`, `NSE Corporate Action`, `BSE`) are always accepted.
pub fn evaluate_article(
    title: &str,
    summary: Option<&str>,
    source: &str,
    url: &str,
    symbol: Option<&str>,
    category: &str,
) -> QualityVerdict {
    let src_up = source.to_ascii_uppercase();
    if src_up.contains("NSE") || src_up.contains("BSE") {
        return QualityVerdict::Accept { score: 100 };
    }

    if is_disallowed_source(source) {
        return QualityVerdict::RejectSpam("disallowed_source");
    }
    if is_disallowed_url(url) {
        return QualityVerdict::RejectSpam("disallowed_url_path");
    }
    if is_malformed_title(title) {
        return QualityVerdict::RejectSpam("malformed_title");
    }

    let combined = match summary {
        Some(s) if !s.is_empty() => format!("{title} {s}"),
        _ => title.to_string(),
    };

    // Hard-reject obvious off-topic/spam regardless of keywords
    if hard_spam_re().is_match(&combined) {
        return QualityVerdict::RejectSpam("hard_spam_keyword");
    }

    let has_catalyst = hard_catalyst_re().is_match(&combined);

    // Reject retail listicles unless backed by a hard event catalyst
    if retail_listicle_re().is_match(title) {
        return QualityVerdict::RejectSpam("retail_listicle");
    }

    // Reject clickbait/price-check questions unless backed by a hard corporate catalyst
    if clickbait_chatter_re().is_match(title) && !has_catalyst {
        return QualityVerdict::RejectSpam("clickbait_chatter");
    }

    // Multi-factor signal score (portfolio-manager perspective)
    let mut score: i32 = 0;

    if strong_earnings_re().is_match(&combined) {
        score += 45;
    }
    if capital_action_re().is_match(&combined) {
        score += 45;
    }
    if regulatory_risk_re().is_match(&combined) {
        score += 45;
    }
    if order_contract_re().is_match(&combined) {
        score += 40;
    }
    if institutional_flow_re().is_match(&combined) {
        score += 35;
    }
    if strategic_ops_re().is_match(&combined) {
        score += 35;
    }
    if leadership_re().is_match(&combined) {
        score += 30;
    }
    if numeric_fact_re().is_match(&combined) {
        score += 15;
    }
    if matches!(
        category,
        "earnings" | "dividend" | "deal" | "regulatory" | "corporate_action" | "board_meeting"
    ) {
        score += 10;
    }
    if symbol.is_some() {
        score += 15;
    }
    if is_tier1_source(source) {
        score += 10;
    }

    // Noise / low-signal penalties
    if title.contains('?') && !has_catalyst {
        score -= 25;
    }
    if live_wrap_re().is_match(title) {
        score -= 20;
    }
    if analyst_chatter_re().is_match(title) && !has_catalyst {
        score -= 20;
    }
    if price_move_re().is_match(title) && !has_catalyst {
        score -= 15;
    }
    if listicle_phrase_re().is_match(title) {
        score -= 15;
    }
    if title.chars().count() < 35 && summary.map(|s| s.is_empty()).unwrap_or(true) {
        score -= 10;
    }
    if src_up == "GOOGLE NEWS" {
        score -= 10;
    }

    let threshold = if symbol.is_some() { 20 } else { 45 };
    if score >= threshold {
        QualityVerdict::Accept { score }
    } else {
        QualityVerdict::RejectLowSignal(score)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hard_spam_and_clickbait_rejected() {
        assert!(matches!(
            evaluate_article(
                "Top 5 penny stocks to buy for multibagger returns",
                None,
                "Economic Times",
                "https://economictimes.com/markets/stocks/news/top-5",
                None,
                "general",
            ),
            QualityVerdict::RejectSpam(_)
        ));

        assert!(matches!(
            evaluate_article(
                "TCS IPO GMP today: Check grey market premium and allotment status",
                None,
                "Livemint",
                "https://livemint.com/market/ipo",
                Some("TCS"),
                "general",
            ),
            QualityVerdict::RejectSpam(_)
        ));

        assert!(matches!(
            evaluate_article(
                "Gold price today rises in Mumbai check rates",
                None,
                "Economic Times",
                "https://economictimes.com/gold-rate/mumbai",
                None,
                "general",
            ),
            QualityVerdict::RejectSpam(_)
        ));

        assert!(matches!(
            evaluate_article(
                "Should you buy Infosys shares today?",
                None,
                "Moneycontrol",
                "https://moneycontrol.com/news/business/infy",
                Some("INFY"),
                "general",
            ),
            QualityVerdict::RejectSpam("clickbait_chatter")
        ));
    }

    #[test]
    fn test_high_signal_catalyst_news_accepted() {
        let verdict = evaluate_article(
            "TCS wins Rs 1,500 crore cloud contract from UK bank",
            Some("Five-year digital transformation order announced"),
            "Economic Times",
            "https://economictimes.com/tech/tcs-order",
            Some("TCS"),
            "deal",
        );
        assert!(matches!(verdict, QualityVerdict::Accept { score } if score >= 50));

        let macro_reg = evaluate_article(
            "SEBI imposes Rs 25 crore penalty for disclosure lapses in Q3 FY26",
            None,
            "Business Standard",
            "https://business-standard.com/markets/sebi-order",
            None,
            "regulatory",
        );
        assert!(matches!(macro_reg, QualityVerdict::Accept { score } if score >= 45));
    }

    #[test]
    fn test_low_signal_price_chatter_rejected() {
        let verdict = evaluate_article(
            "ABC share price zooms 4% in afternoon trade",
            None,
            "Google News",
            "https://news.google.com/rss/articles/abc",
            Some("ABC"),
            "general",
        );
        assert!(matches!(verdict, QualityVerdict::RejectLowSignal(_)));
    }

    #[test]
    fn test_routine_nse_compliance_detected() {
        assert!(is_routine_nse_compliance(
            "Loss of Share Certificate / Issue of Duplicate Share Certificate"
        ));
        assert!(is_routine_nse_compliance(
            "Intimation of Closure of Trading Window for Q3 results"
        ));
        assert!(!is_routine_nse_compliance(
            "Outcome of Board Meeting: Interim Dividend of Rs 10 per share"
        ));
    }
}
