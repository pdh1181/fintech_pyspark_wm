# 💼 Wealth Management PySpark Pipeline

Domain-isolated PySpark ETL pipeline for **Wealth Management**.
Covers portfolio analytics, performance attribution (Brinson-Hood-Beebower),
risk analytics (VaR, Sharpe, drawdown), fee calculation, ESG scoring,
mandate compliance, and MiFID II reporting.

---

## Architecture & Data Flow

```
Banking (customer_360) ─────────────────────┐
Compliance (kyc_profiles, risk_ratings) ────┼──► WEALTH MANAGEMENT PIPELINE
Risk (var_daily) ────────────────────────────┘
MongoDB (customer_profiles) ─────────────────┘

RAW ──► CURATED ──► ANALYTICS ──► REPORTING
────     ───────     ─────────     ─────────
wm_01   wm_05 portfolios ──► wm_14 port_analytics ──► wm_20 client_report
wm_02   wm_06 benchmarks ──► wm_15 perf_attribution──► wm_21 mifid_report
wm_03   wm_07 instruments──► wm_16 risk_analytics
wm_04   wm_08 fees       ──► wm_17 fee_analytics
        wm_09 txns       ──► wm_18 mandate_compliance
        wm_10 rebalance  ──► wm_19 esg_analytics
        wm_11 client_360
        wm_12 performance
        wm_13 asset_alloc
```

---

## 🔗 Cross-Domain Dependencies

| This job reads from | Source domain | Table |
|---------------------|---------------|-------|
| wm_05, wm_11 | Retail Banking | `banking_db.curated.customer_360` |
| wm_05, wm_21 | Compliance | `compliance_db.curated.kyc_profiles` |
| wm_05 | **MongoDB** | `fintech.customer_profiles` (banking → MongoDB) |
| wm_14, wm_16 | Risk Management | `risk_db.curated.var_daily` |

| This job writes | Consumed by |
|----------------|-------------|
| `fintech.portfolio_snapshots` | MongoDB → client portal APIs |

---

## 📊 Job Summary (21 jobs)

| # | Job | Steps | Key Output |
|---|-----|-------|------------|
| wm_01 | IngestRawPortfolios | 17 | wealth_db.raw.portfolios |
| wm_02 | IngestRawBenchmarks | 17 | wealth_db.raw.benchmarks |
| wm_03 | IngestMarketPrices | 18 | wealth_db.raw.market_prices |
| wm_04 | IngestPortfolioTransactions | 16 | wealth_db.raw.portfolio_transactions |
| wm_05 | CuratedPortfolios | **32** | curated.portfolios + MongoDB snapshots |
| wm_06 | CuratedBenchmarks | 17 | wealth_db.curated.benchmarks |
| wm_07 | CuratedInstruments | 18 | wealth_db.curated.instruments |
| wm_08 | CuratedFees | 19 | wealth_db.curated.fees |
| wm_09 | CuratedPortfolioTransactions | 18 | wealth_db.curated.portfolio_transactions |
| wm_10 | RebalanceSignals | 16 | wealth_db.curated.rebalance_signals |
| wm_11 | Client360 | 19 | wealth_db.curated.client_360 |
| wm_12 | DailyPerformance | 22 | wealth_db.curated.performance |
| wm_13 | AssetAllocation | 20 | wealth_db.curated.asset_allocation |
| wm_14 | PortfolioAnalytics | 23 | wealth_db.analytics.portfolio_analytics |
| wm_15 | PerformanceAttribution | 20 | wealth_db.analytics.performance_attribution |
| wm_16 | WealthRiskAnalytics | 18 | wealth_db.analytics.risk_analytics |
| wm_17 | FeeAnalytics | 18 | wealth_db.analytics.fee_analytics |
| wm_18 | MandateCompliance | 18 | wealth_db.analytics.mandate_compliance |
| wm_19 | EsgAnalytics | 19 | wealth_db.analytics.esg_analytics |
| wm_20 | ClientReport | 18 | wealth_db.reporting.client_report |
| wm_21 | MifidRegulatoryReport | 20 | wealth_db.reporting.mifid_report |

## Key transforms
`compute_market_value()`, `compute_unrealised_pnl()`, `compute_portfolio_weight()`,
`compute_daily_return()`, `compute_period_return()`, `compute_volatility()`,
`compute_sharpe_ratio()`, `compute_max_drawdown()`, `compute_tracking_error()`,
`compute_information_ratio()`, `compute_brinson_attribution()`,
`compute_fee()`, `compute_performance_fee()`, `check_mandate_constraint()`,
`assign_risk_profile()`, `compute_clv()`, `asset_class_breakdown()`, `compute_duration()`
