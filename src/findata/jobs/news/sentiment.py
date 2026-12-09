"""
src/findata/jobs/news/sentiment.py
==================================
High-throughput, rule-based Financial Sentiment & Classification Engine.
Features strict whole-word regex matching to eliminate keyword collisions
(e.g., distinguishing 'scrutinizer reports' from 'scrutiny/fraud', and
'voting results' from 'earnings results').
"""

import re

# Positive signal terms (whole-word regex compiled)
POSITIVE_TERMS_RAW = [
    r"\bbeat\b", r"\bbeats\b", r"\bbeating\b", r"\bsurge\b", r"\bsurges\b", r"\bsurging\b",
    r"\bjump\b", r"\bjumps\b", r"\bjumping\b", r"\bprofit rises\b", r"\bprofit jumps\b",
    r"\brevenue growth\b", r"\bstrong growth\b", r"\bdividend\b", r"\border win\b",
    r"\bwins contract\b", r"\bbags order\b", r"\bbuy rating\b", r"\btarget price raised\b",
    r"\boutperform\b", r"\bbullish\b", r"\brecord high\b", r"\ball-time high\b",
    r"\bbonus issue\b", r"\bacquisition\b", r"\bmargin expansion\b", r"\bturnaround\b",
    r"\bupgraded\b", r"\bupgrade\b", r"\bsoars\b", r"\brallies\b", r"\brally\b"
]
POSITIVE_REGEX = re.compile("|".join(POSITIVE_TERMS_RAW), re.IGNORECASE)

# Negative signal terms (specifically avoiding collisions like 'scrutinizer' -> 'scrutiny')
NEGATIVE_TERMS_RAW = [
    r"\bfall\b", r"\bfalls\b", r"\bfalling\b", r"\bdrop\b", r"\bdrops\b", r"\bdropping\b",
    r"\bslump\b", r"\bslumps\b", r"\bslumping\b", r"\bnet loss\b", r"\bprofit falls\b",
    r"\bprofit drops\b", r"\brevenue declines\b", r"\bmisses\b", r"\bmissed\b",
    r"\bdowngrade\b", r"\bdowngraded\b", r"\bbearish\b", r"\bplunge\b", r"\bplunges\b",
    r"\bheadwinds\b", r"\bdebt default\b", r"\binsolvency\b", r"\bnclt\b", r"\bpenalty\b",
    r"\bfined\b", r"\bsebi probe\b", r"\bfraud\b", r"\bregulatory scrutiny\b",
    r"\bunder scrutiny\b", r"\btax notice\b", r"\bsell rating\b", r"\bslashes target\b",
    r"\bweak guidance\b", r"\bcaution\b", r"\bunderperform\b", r"\bresigns\b",
    r"\bresignation\b", r"\bwarning\b", r"\bdrags\b", r"\btumbles\b", r"\btumble\b"
]
NEGATIVE_REGEX = re.compile("|".join(NEGATIVE_TERMS_RAW), re.IGNORECASE)

# Category Classification Patterns (Evaluated with strict priority)
SHAREHOLDER_MEETING_REGEX = re.compile(
    r"\b(voting results|scrutinizer|postal ballot|shareholders meeting|annual general meeting|extraordinary general meeting|agm|egm|scrutinizer report)\b",
    re.IGNORECASE,
)

DEAL_MERGER_REGEX = re.compile(
    r"\b(amalgamation|merger|acquisition|takeover|joint venture|mou|partnership|order win|bags order|work order|contract award|secures order|stake sale)\b",
    re.IGNORECASE,
)

DIVIDEND_SPLIT_REGEX = re.compile(
    r"\b(dividend|interim dividend|final dividend|bonus issue|bonus shares|stock split|share split|buyback|record date)\b",
    re.IGNORECASE,
)

EARNINGS_RESULTS_REGEX = re.compile(
    r"\b(financial results|quarterly results|audited results|unaudited results|net profit|ebitda|\bpat\b|\bq[1-4]\b|quarterly financial|interim financial)\b",
    re.IGNORECASE,
)

REGULATORY_REGEX = re.compile(
    r"\b(sebi\b|rbi\b|nclt\b|tax notice|penalty|enforcement|show cause|investigation|regulatory action)\b",
    re.IGNORECASE,
)

BOARD_DIRECTORS_REGEX = re.compile(
    r"\b(board meeting|outcome of board|board of directors|appointment of|resignation of|appointed as|resigned as|re-appointment)\b",
    re.IGNORECASE,
)

EMERGENCY_REGEX = re.compile(
    r"\b(sebi probe|sebi penalty|fraud|scam|nclt|insolvency|bankruptcy|debt default|default on payment|tax raid|cbi probe|ed probe|suspension of trading|emergency)\b",
    re.IGNORECASE,
)

HIGH_IMPACT_REGEX = re.compile(
    r"\b(quarterly results|financial results|audited results|interim dividend|final dividend|bonus issue|stock split|buyback of shares|major acquisition|merger|amalgamation|order win|contract award)\b",
    re.IGNORECASE,
)


def compute_impact_rating(category: str, text: str, source: str) -> str:
    """
    Computes priority / severity rating for corporate news & announcements.
    """
    if EMERGENCY_REGEX.search(text):
        return "emergency"
    if category in ("earnings", "dividend", "deal") or HIGH_IMPACT_REGEX.search(text):
        return "high"
    if source.upper() in ("NSE", "BSE") or category in ("regulatory", "board_meeting") or "analyst" in text.lower():
        return "medium"
    return "low"


def analyze_sentiment(text: str) -> str:
    """Classifies sentiment as positive, negative, or neutral using whole-word matching."""
    pos_matches = len(POSITIVE_REGEX.findall(text))
    neg_matches = len(NEGATIVE_REGEX.findall(text))

    if pos_matches > neg_matches:
        return "positive"
    elif neg_matches > pos_matches:
        return "negative"
    return "neutral"


def classify_category(text: str, default: str = "announcement") -> str:
    """
    Categorizes announcements into financial event types with strict priority order.
    Ensures shareholder voting/scrutinizer reports are not mistaken for quarterly earnings.
    """
    # 1. Shareholder voting / Scrutinizer reports
    if SHAREHOLDER_MEETING_REGEX.search(text):
        return "shareholders_meeting"

    # 2. Mergers, Acquisitions, Contracts & Deals
    if DEAL_MERGER_REGEX.search(text):
        return "deal"

    # 3. Dividends, Bonus, Buybacks, Stock Splits
    if DIVIDEND_SPLIT_REGEX.search(text):
        return "dividend"

    # 4. Financial Results & Earnings
    if EARNINGS_RESULTS_REGEX.search(text):
        return "earnings"

    # 5. Regulatory & Compliance
    if REGULATORY_REGEX.search(text):
        return "regulatory"

    # 6. Board of Directors Meetings & Executive Changes
    if BOARD_DIRECTORS_REGEX.search(text):
        return "board_meeting"

    return default


def is_important_news(category: str, text: str, source: str) -> bool:
    """
    Identifies high-impact corporate news vs routine commentary.
    """
    if source.upper() in ("NSE", "BSE"):
        return True
    if category in ("earnings", "dividend", "deal", "regulatory"):
        return True
    return bool(HIGH_IMPACT_REGEX.search(text))
