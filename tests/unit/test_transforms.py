"""tests/unit/test_transforms.py — Unit tests for wealth management transforms."""
import pytest, sys
sys.path.insert(0, ".")
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from shared.utils.transforms import (
    compute_market_value, compute_unrealised_pnl, compute_portfolio_weight,
    compute_daily_return, compute_sharpe_ratio, compute_max_drawdown,
    compute_brinson_attribution, compute_duration, check_mandate_constraint,
    compute_fee, compute_performance_fee, assign_risk_profile, compute_clv,
)

@pytest.fixture(scope="session")
def spark():
    s = SparkSession.builder.master("local[2]").appName("test-wm") \
        .config("spark.sql.shuffle.partitions","2").config("spark.ui.enabled","false").getOrCreate()
    yield s; s.stop()

# ── compute_market_value ──────────────────────────────────────────────────────
def test_market_value_calculation(spark):
    df = spark.createDataFrame([(100.0, 25.50)], ["quantity","close_price"])
    result = compute_market_value(df).collect()[0]["market_value"]
    assert float(result) == pytest.approx(2550.0)

def test_market_value_zero_price(spark):
    df = spark.createDataFrame([(100.0, 0.0)], ["quantity","close_price"])
    result = compute_market_value(df).collect()[0]["market_value"]
    assert float(result) == pytest.approx(0.0)

# ── compute_unrealised_pnl ────────────────────────────────────────────────────
def test_unrealised_pnl_profit(spark):
    df = spark.createDataFrame([(10000.0, 8000.0)], ["market_value","cost_basis"])
    row = compute_unrealised_pnl(df).collect()[0]
    assert float(row["unrealised_pnl"]) == pytest.approx(2000.0)
    assert float(row["unrealised_pnl_pct"]) == pytest.approx(25.0)

def test_unrealised_pnl_loss(spark):
    df = spark.createDataFrame([(7000.0, 10000.0)], ["market_value","cost_basis"])
    result = compute_unrealised_pnl(df).collect()[0]
    assert float(result["unrealised_pnl"]) == pytest.approx(-3000.0)

# ── compute_portfolio_weight ──────────────────────────────────────────────────
def test_portfolio_weights_sum_to_one(spark):
    data = [("P1","A",60000.0),("P1","B",30000.0),("P1","C",10000.0)]
    df = spark.createDataFrame(data, ["portfolio_id","security_id","market_value"])
    result = compute_portfolio_weight(df).collect()
    total_weight = sum(float(r["portfolio_weight"]) for r in result)
    assert total_weight == pytest.approx(1.0, abs=0.001)

# ── compute_sharpe_ratio ──────────────────────────────────────────────────────
def test_sharpe_ratio_positive(spark):
    df = spark.createDataFrame([(0.12, 0.08)], ["annualised_return_pct","annualised_volatility"])
    result = compute_sharpe_ratio(df, risk_free_rate=0.05).collect()[0]["sharpe_ratio"]
    # (0.12 - 0.05) / 0.08 = 0.875
    assert float(result) == pytest.approx(0.875, abs=0.001)

def test_sharpe_ratio_zero_vol(spark):
    df = spark.createDataFrame([(0.10, 0.0)], ["annualised_return_pct","annualised_volatility"])
    result = compute_sharpe_ratio(df).collect()[0]["sharpe_ratio"]
    assert result is None

# ── compute_max_drawdown ──────────────────────────────────────────────────────
def test_max_drawdown_detected(spark):
    from datetime import date
    data = [("P1", date(2024,1,1), 100.0),
            ("P1", date(2024,1,2), 110.0),
            ("P1", date(2024,1,3), 95.0),
            ("P1", date(2024,1,4), 90.0)]
    df = spark.createDataFrame(data, ["portfolio_id","price_date","market_value"])
    result = compute_max_drawdown(df).collect()
    drawdowns = [float(r["drawdown_pct"]) for r in result if r["drawdown_pct"] is not None]
    assert min(drawdowns) < 0  # has a drawdown

# ── compute_brinson_attribution ───────────────────────────────────────────────
def test_brinson_effects_sum_to_active_return(spark):
    data = [("P1","EQUITY",0.60,0.50,0.12,0.10),
            ("P1","BONDS", 0.40,0.50,0.04,0.05)]
    df = spark.createDataFrame(data,
        ["portfolio_id","asset_class","portfolio_weight","benchmark_weight",
         "asset_return_pct","benchmark_return_pct"])
    result = compute_brinson_attribution(df).collect()
    for r in result:
        total = (float(r["allocation_effect"] or 0) +
                 float(r["selection_effect"] or 0) +
                 float(r["interaction_effect"] or 0))
        assert abs(total - float(r["total_active_return"] or 0)) < 0.0001

# ── compute_fee ───────────────────────────────────────────────────────────────
def test_management_fee_daily_accrual(spark):
    # 1% annual fee on 1M AUM = 10,000/year = ~27.40/day
    df = spark.createDataFrame([(1_000_000.0, 0.01)], ["total_aum","management_fee_rate"])
    result = compute_fee(df).collect()[0]["daily_management_fee"]
    assert float(result) == pytest.approx(1_000_000 * 0.01 / 365, rel=0.001)

# ── compute_performance_fee ───────────────────────────────────────────────────
def test_performance_fee_above_hurdle(spark):
    # 20% perf fee on 5% excess return (10% return - 5% hurdle) on 1M AUM
    df = spark.createDataFrame([(10.0, 0.05, 0.20, 1_000_000.0)],
        ["ytd_return_pct","hurdle_rate","performance_fee_rate","total_aum"])
    result = compute_performance_fee(df).collect()[0]["performance_fee"]
    # 1M × 0.20 × (0.10 - 0.05) = 10,000
    assert float(result) == pytest.approx(10_000.0, rel=0.001)

def test_performance_fee_below_hurdle(spark):
    df = spark.createDataFrame([(3.0, 0.05, 0.20, 1_000_000.0)],
        ["ytd_return_pct","hurdle_rate","performance_fee_rate","total_aum"])
    result = compute_performance_fee(df).collect()[0]["performance_fee"]
    assert float(result) == pytest.approx(0.0)

# ── assign_risk_profile ───────────────────────────────────────────────────────
def test_risk_profile_conservative(spark):
    df = spark.createDataFrame([(0.03,)], ["annualised_volatility"])
    assert assign_risk_profile(df).collect()[0]["risk_profile"] == "CONSERVATIVE"

def test_risk_profile_aggressive(spark):
    df = spark.createDataFrame([(0.25,)], ["annualised_volatility"])
    assert assign_risk_profile(df).collect()[0]["risk_profile"] == "AGGRESSIVE"

# ── compute_clv ───────────────────────────────────────────────────────────────
def test_clv_formula(spark):
    # CLV = monthly_revenue / churn_rate = 5000 / 0.015 = 333,333
    df = spark.createDataFrame([(5000.0,)], ["avg_monthly_revenue"])
    result = compute_clv(df, churn_rate=0.015).collect()[0]["client_lifetime_value"]
    assert float(result) == pytest.approx(5000.0 / 0.015, rel=0.001)

# ── check_mandate_constraint ──────────────────────────────────────────────────
def test_mandate_breach_flagged(spark):
    df = spark.createDataFrame([(0.15, 0.10)], ["portfolio_weight","max_weight_limit"])
    result = check_mandate_constraint(df).collect()[0]["mandate_breach"]
    assert result == True

def test_mandate_no_breach(spark):
    df = spark.createDataFrame([(0.08, 0.10)], ["portfolio_weight","max_weight_limit"])
    result = check_mandate_constraint(df).collect()[0]["mandate_breach"]
    assert result == False
