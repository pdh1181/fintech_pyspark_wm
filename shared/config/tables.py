"""shared/config/tables.py — All tables for the Wealth Management domain."""
from types import SimpleNamespace

RAW = SimpleNamespace(
    PORTFOLIOS      = "wealth_db.raw.portfolios",
    HOLDINGS        = "wealth_db.raw.holdings",
    MANDATES        = "wealth_db.raw.mandates",
    BENCHMARKS      = "wealth_db.raw.benchmarks",
    FEES            = "wealth_db.raw.fees",
    REBALANCE       = "wealth_db.raw.rebalance_orders",
    PRICES          = "wealth_db.raw.market_prices",
    INSTRUMENTS     = "wealth_db.raw.instruments",
    CLIENT_PROFILES = "wealth_db.raw.client_profiles",
    TRANSACTIONS    = "wealth_db.raw.portfolio_transactions",
    TARGETS         = "wealth_db.raw.performance_targets",
)

CURATED = SimpleNamespace(
    PORTFOLIOS      = "wealth_db.curated.portfolios",
    HOLDINGS        = "wealth_db.curated.holdings",
    PERFORMANCE     = "wealth_db.curated.performance",
    ASSET_ALLOC     = "wealth_db.curated.asset_allocation",
    FEES            = "wealth_db.curated.fees",
    BENCHMARKS      = "wealth_db.curated.benchmarks",
    REBALANCE       = "wealth_db.curated.rebalance_signals",
    INSTRUMENTS     = "wealth_db.curated.instruments",
    CLIENT_360      = "wealth_db.curated.client_360",
    TRANSACTIONS    = "wealth_db.curated.portfolio_transactions",
)

ANALYTICS = SimpleNamespace(
    PORTFOLIO_AN    = "wealth_db.analytics.portfolio_analytics",
    PERF_ATTR       = "wealth_db.analytics.performance_attribution",
    RISK_AN         = "wealth_db.analytics.risk_analytics",
    FEE_AN          = "wealth_db.analytics.fee_analytics",
    MANDATE_COMP    = "wealth_db.analytics.mandate_compliance",
    ESG             = "wealth_db.analytics.esg_analytics",
    LIQUIDITY       = "wealth_db.analytics.liquidity_analytics",
)

REPORTING = SimpleNamespace(
    CLIENT_RPT      = "wealth_db.reporting.client_report",
    PORTFOLIO_RPT   = "wealth_db.reporting.portfolio_report",
    PERF_RPT        = "wealth_db.reporting.performance_report",
    REGULATORY_RPT  = "wealth_db.reporting.mifid_report",
)

# ── Cross-domain reads ─────────────────────────────────────────────────────────
CROSS = SimpleNamespace(
    BANKING_CUST360 = "banking_db.curated.customer_360",      # FROM: retail_banking
    COMPLIANCE_KYC  = "compliance_db.curated.kyc_profiles",   # FROM: compliance
    COMPLIANCE_RISK = "compliance_db.curated.risk_ratings",   # FROM: compliance
    RISK_VAR        = "risk_db.curated.var_daily",            # FROM: risk_management
    FX_RATES        = "reference_db.ref.exchange_rates_eod",
)

REF = SimpleNamespace(
    CURRENCIES      = "reference_db.ref.currencies",
    COUNTRIES       = "reference_db.ref.countries",
    FX_RATES        = "reference_db.ref.exchange_rates_eod",
    PRODUCTS        = "reference_db.ref.product_catalogue",
)

MONGO = SimpleNamespace(
    PORTFOLIO_SNAPS = "fintech.portfolio_snapshots",  # Written by portfolio curation
    CUST_PROFILES   = "fintech.customer_profiles",   # Read from retail banking
)
