#!/usr/bin/env bash
set -euo pipefail
DATE=${1:-$(date +%Y-%m-%d)}; ENV=${2:-dev}; MASTER=${SPARK_MASTER:-local[*]}
run() { echo "━━━ $1"; spark-submit --master "$MASTER" "jobs/${1}.py" --date "$DATE" --env "$ENV"; }
run wm_01_ingest_raw_portfolios; run wm_02_ingest_raw_benchmarks
run wm_03_ingest_market_prices; run wm_04_ingest_portfolio_transactions
run wm_05_curated_portfolios; run wm_06_curated_benchmarks
run wm_07_curated_instruments; run wm_08_curated_fees
run wm_09_curated_transactions; run wm_10_rebalance_signals; run wm_11_client_360
run wm_12_daily_performance; run wm_13_asset_allocation
run wm_14_portfolio_analytics; run wm_15_performance_attribution
run wm_16_risk_analytics; run wm_17_fee_analytics
run wm_18_mandate_compliance; run wm_19_esg_analytics
run wm_20_client_report; run wm_21_mifid_regulatory_report
echo "✅ Done: $DATE"
