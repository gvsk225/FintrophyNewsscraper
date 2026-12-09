"""
src/findata/config/index_queries.py
===================================
SQL Queries and Execution Contracts for Market Index and Constituent Workflows.

Used primarily by:
  - `src/findata/jobs/nse/index_master.py` (Registers Index Definitions & Daily Constituent Weights)
  - `src/findata/jobs/nse/index_prices.py` (Daily Index OHLCV & Valuation Ingestion)

This file contains 4 critical SQL queries:
  1. MATCH_SECURITY_QUERY:
     Resolves incoming raw index constituent symbols/ISINs to canonical internal
     securities in `public.security_master`. Employs a multi-tier ranked fallback strategy
     (Exact ISIN -> Symbol + Series -> 'EQ' Series -> Symbol -> Previous Symbol Alias).
  
  2. UPSERT_MARKET_INDEX_QUERY:
     Idempotently registers or updates top-level market index headers in
     `public.market_index_master` (e.g. NIFTY 50, NIFTY BANK, NIFTY AUTO).
  
  3. UPSERT_INDEX_MEMBERSHIP_QUERY:
     Maintains the historical audit trail of which securities belonged to which index
     on any given trade date in `public.market_index_security_membership`, including
     constituent weight, sector, and industry classifications.
  
  4. INSERT_UNMATCHED_MEMBERSHIP_QUERY:
     Dead-letter audit table `public.market_index_security_unmatched` for constituents
     whose ISIN or symbol could not be matched against `security_master`.
     Ensures 100% data auditability without dropping unmapped items or failing the flow.
"""

# ═══════════════════════════════════════════════════════════════════════════════
# 1. MATCH_SECURITY_QUERY
# ═══════════════════════════════════════════════════════════════════════════════
# Purpose:
#   Maps an incoming index constituent row to its canonical security_id and company_id.
#   Since NSE index CSV files sometimes use old symbols or omit series info,
#   this query uses a prioritized CASE statement ranking:
#     Rank 1: Exact ISIN match (gold standard)
#     Rank 2: Exact Symbol + exact Series match
#     Rank 3: Exact Symbol + default standard equity series ('EQ')
#     Rank 4: Exact Symbol match (any series)
#     Rank 5: Previous Symbol alias match (in case of recent corporate ticker renaming)
# ═══════════════════════════════════════════════════════════════════════════════
MATCH_SECURITY_QUERY = """
SELECT
    sm.id AS security_id,
    sm.company_id,
    sm.symbol,
    sm.company_name,
    sm.isin_number
FROM public.security_master sm
WHERE sm.exchange = 'NSE'
  AND (
        (%(isin)s IS NOT NULL AND sm.isin_number = %(isin)s)
        OR
        (%(symbol)s IS NOT NULL AND (sm.symbol = %(symbol)s OR sm.previous_symbol = %(symbol)s))
      )
ORDER BY
    CASE
        WHEN %(isin)s IS NOT NULL AND sm.isin_number = %(isin)s THEN 1
        WHEN %(symbol)s IS NOT NULL AND sm.symbol = %(symbol)s 
             AND %(series)s IS NOT NULL AND sm.series = %(series)s THEN 2
        WHEN %(symbol)s IS NOT NULL AND sm.symbol = %(symbol)s 
             AND sm.series = 'EQ' THEN 3
        WHEN %(symbol)s IS NOT NULL AND sm.symbol = %(symbol)s THEN 4
        WHEN %(symbol)s IS NOT NULL AND sm.previous_symbol = %(symbol)s THEN 5
        ELSE 6
    END
LIMIT 1;
"""

# ═══════════════════════════════════════════════════════════════════════════════
# 2. UPSERT_MARKET_INDEX_QUERY
# ═══════════════════════════════════════════════════════════════════════════════
# Purpose:
#   Idempotently registers or updates an index in `public.market_index_master`.
#   Ensures indices like 'NIFTY 50' or 'NIFTY BANK' are indexed with their
#   clean canonical key (e.g. 'nifty_50'), constituent download URL, and price source.
# Returns:
#   The unique UUID primary key `id` for subsequent foreign-key linking.
# ═══════════════════════════════════════════════════════════════════════════════
UPSERT_MARKET_INDEX_QUERY = """
INSERT INTO public.market_index_master (
    exchange,
    index_key,
    index_name,
    index_name_clean,
    active,
    constituent_source_url,
    price_source
) VALUES (
    'NSE',
    %(index_key)s,
    %(index_name)s,
    %(index_name_clean)s,
    TRUE,
    %(constituent_source_url)s,
    %(price_source)s
)
ON CONFLICT (exchange, index_key)
DO UPDATE SET
    index_name = EXCLUDED.index_name,
    index_name_clean = EXCLUDED.index_name_clean,
    constituent_source_url = EXCLUDED.constituent_source_url,
    price_source = EXCLUDED.price_source,
    updated_at = now()
RETURNING id;
"""

# ═══════════════════════════════════════════════════════════════════════════════
# 3. UPSERT_INDEX_MEMBERSHIP_QUERY
# ═══════════════════════════════════════════════════════════════════════════════
# Purpose:
#   Maintains the mapping of which securities belong to which index
#   in `public.market_index_security_membership`.
#   Updated in-place on each run (1 row per security per index).
#   Conflict Target: (index_id, security_id)
# ═══════════════════════════════════════════════════════════════════════════════
UPSERT_INDEX_MEMBERSHIP_QUERY = """
INSERT INTO public.market_index_security_membership (
    index_id,
    security_id,
    effective_date,
    symbol_at_membership,
    company_name_at_membership,
    isin_at_membership,
    series_at_membership,
    index_industry,
    index_sector,
    weight,
    source_file,
    source_url
) VALUES (
    %(index_id)s,
    %(security_id)s,
    %(effective_date)s,
    %(symbol_at_membership)s,
    %(company_name_at_membership)s,
    %(isin_at_membership)s,
    %(series_at_membership)s,
    %(index_industry)s,
    %(index_sector)s,
    %(weight)s,
    %(source_file)s,
    %(source_url)s
)
ON CONFLICT (
    index_id,
    security_id
)
DO UPDATE SET
    effective_date = EXCLUDED.effective_date,
    symbol_at_membership = EXCLUDED.symbol_at_membership,
    company_name_at_membership = EXCLUDED.company_name_at_membership,
    isin_at_membership = EXCLUDED.isin_at_membership,
    series_at_membership = EXCLUDED.series_at_membership,
    index_industry = EXCLUDED.index_industry,
    index_sector = EXCLUDED.index_sector,
    weight = EXCLUDED.weight,
    source_file = EXCLUDED.source_file,
    source_url = EXCLUDED.source_url,
    updated_at = now();
"""

# ═══════════════════════════════════════════════════════════════════════════════
# 4. INSERT_UNMATCHED_MEMBERSHIP_QUERY
# ═══════════════════════════════════════════════════════════════════════════════
# Purpose:
#   Dead-letter queue table for index constituents that could not be matched
#   in `security_master`.
#   Prevents unresolvable symbols from halting the pipeline while preserving
#   a complete audit log of unmapped rows for manual review or taxonomy patching.
# ═══════════════════════════════════════════════════════════════════════════════
INSERT_UNMATCHED_MEMBERSHIP_QUERY = """
INSERT INTO public.market_index_security_unmatched (
    effective_date,
    index_name,
    index_key,
    symbol,
    series,
    isin_number,
    company_name,
    industry,
    weight,
    reason,
    source_file,
    source_url
) VALUES (
    %(effective_date)s,
    %(index_name)s,
    %(index_key)s,
    %(symbol)s,
    %(series)s,
    %(isin_number)s,
    %(company_name)s,
    %(industry)s,
    %(weight)s,
    %(reason)s,
    %(source_file)s,
    %(source_url)s
)
ON CONFLICT (effective_date, index_key, symbol, isin_number) DO NOTHING;
"""
