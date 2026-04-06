"""shared/utils/transforms.py — PySpark transforms for Wealth Management domain."""
from __future__ import annotations
from typing import List, Optional
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, IntegerType, StringType, DateType
import structlog
log = structlog.get_logger(__name__)

# ── Generic utilities ─────────────────────────────────────────────────────────
def normalise_cols(df: DataFrame) -> DataFrame:
    return df.toDF(*[c.strip().lower().replace(" ","_") for c in df.columns])

def cast_decimal(df: DataFrame, *cols, scale: int = 4) -> DataFrame:
    for c in cols:
        if c in df.columns: df = df.withColumn(c, F.col(c).cast(DecimalType(18, scale)))
    return df

def cast_rate(df: DataFrame, *cols) -> DataFrame:
    for c in cols:
        if c in df.columns: df = df.withColumn(c, F.col(c).cast(DecimalType(10, 8)))
    return df

def cast_int(df: DataFrame, *cols) -> DataFrame:
    for c in cols:
        if c in df.columns: df = df.withColumn(c, F.col(c).cast(IntegerType()))
    return df

def trim_upper(df: DataFrame, *cols) -> DataFrame:
    for c in cols:
        if c in df.columns: df = df.withColumn(c, F.upper(F.trim(F.col(c))))
    return df

def null_to_zero(df: DataFrame, *cols) -> DataFrame:
    for c in cols:
        if c in df.columns: df = df.withColumn(c, F.coalesce(F.col(c), F.lit(0)))
    return df

def null_to_str(df: DataFrame, val: str, *cols) -> DataFrame:
    for c in cols:
        if c in df.columns: df = df.withColumn(c, F.coalesce(F.col(c).cast(StringType()), F.lit(val)))
    return df

def deduplicate(df: DataFrame, key_cols: List[str], order_col: str = "updated_at") -> DataFrame:
    w = Window.partitionBy(*key_cols).orderBy(F.col(order_col).desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn")==1).drop("_rn")

def row_hash(df: DataFrame, *cols, alias: str = "row_hash") -> DataFrame:
    expr = F.concat_ws("|", *[F.coalesce(F.col(c).cast(StringType()), F.lit("")) for c in cols])
    return df.withColumn(alias, F.sha2(expr, 256))

def audit_cols(df: DataFrame, job_name: str, process_date: str) -> DataFrame:
    return (df.withColumn("_job", F.lit(job_name))
              .withColumn("_process_date", F.lit(process_date).cast(DateType()))
              .withColumn("_loaded_at", F.current_timestamp()))

def parse_dt(df: DataFrame, col: str, fmt: str = "yyyy-MM-dd") -> DataFrame:
    return df.withColumn(col, F.to_date(F.col(col), fmt))

def parse_ts(df: DataFrame, col: str) -> DataFrame:
    return df.withColumn(col, F.to_timestamp(F.col(col)))

def fx_convert(df: DataFrame, amt_col: str, rate_col: str, alias: str) -> DataFrame:
    return df.withColumn(alias, (F.col(amt_col) * F.col(rate_col)).cast(DecimalType(18,4)))

def pct_change(df: DataFrame, val: str, parts: List[str], ord_col: str, alias: str) -> DataFrame:
    w = Window.partitionBy(*parts).orderBy(ord_col)
    prev = F.lag(val).over(w)
    return df.withColumn(alias, F.when(prev.isNotNull()&(prev!=0),((F.col(val)-prev)/F.abs(prev)*100).cast(DecimalType(10,6))).otherwise(None))

def rank_desc(df: DataFrame, val: str, parts: List[str], alias: str) -> DataFrame:
    w = Window.partitionBy(*parts).orderBy(F.col(val).desc())
    return df.withColumn(alias, F.rank().over(w))

def rolling_avg(df: DataFrame, val: str, parts: List[str], ord_col: str, days: int, alias: str) -> DataFrame:
    w = Window.partitionBy(*parts).orderBy(F.col(ord_col).cast("long")).rangeBetween(-days*86400, 0)
    return df.withColumn(alias, F.avg(val).over(w).cast(DecimalType(18,4)))

def weighted_avg(df: DataFrame, val: str, wt: str, parts: List[str], alias: str) -> DataFrame:
    w = Window.partitionBy(*parts)
    numer = F.sum(F.col(val)*F.col(wt)).over(w)
    denom = F.sum(F.col(wt)).over(w)
    return df.withColumn(alias, (numer/F.when(denom!=0,denom).otherwise(1)).cast(DecimalType(18,6)))

def add_reporting_period(df: DataFrame, process_date: str) -> DataFrame:
    return (df.withColumn("reporting_date", F.lit(process_date).cast(DateType()))
              .withColumn("reporting_month", F.date_format(F.lit(process_date),"yyyy-MM"))
              .withColumn("reporting_quarter",
                F.concat(F.year(F.lit(process_date).cast(DateType())).cast(StringType()),
                         F.lit("-Q"),
                         F.quarter(F.lit(process_date).cast(DateType())).cast(StringType()))))

def dq_check(df: DataFrame, col: str, check: str, job: str) -> DataFrame:
    if check == "not_null":
        n = df.filter(F.col(col).isNull()).count()
        if n: log.warning("dq_null", col=col, count=n, job=job)
    elif check == "positive":
        n = df.filter(F.col(col)<0).count()
        if n: log.warning("dq_neg", col=col, count=n, job=job)
    return df

# ── Portfolio analytics transforms ────────────────────────────────────────────

def compute_market_value(df: DataFrame,
                          qty_col: str = "quantity",
                          price_col: str = "close_price") -> DataFrame:
    """Market value = quantity × close price."""
    if not all(c in df.columns for c in [qty_col, price_col]):
        return df.withColumn("market_value", F.lit(0.0).cast(DecimalType(18,4)))
    return df.withColumn("market_value",
        (F.col(qty_col) * F.col(price_col)).cast(DecimalType(18,4)))

def compute_unrealised_pnl(df: DataFrame,
                            mv_col: str = "market_value",
                            cost_col: str = "cost_basis") -> DataFrame:
    """Unrealised P&L = market value - cost basis."""
    if not all(c in df.columns for c in [mv_col, cost_col]):
        return df.withColumn("unrealised_pnl", F.lit(0.0).cast(DecimalType(18,4)))
    return (df.withColumn("unrealised_pnl", (F.col(mv_col)-F.col(cost_col)).cast(DecimalType(18,4)))
              .withColumn("unrealised_pnl_pct",
                F.when(F.col(cost_col)!=0, F.col("unrealised_pnl")/F.abs(F.col(cost_col))*100)
                 .otherwise(None).cast(DecimalType(10,4))))

def compute_portfolio_weight(df: DataFrame,
                              mv_col: str = "market_value",
                              portfolio_col: str = "portfolio_id") -> DataFrame:
    """Weight of each holding within its portfolio."""
    w = Window.partitionBy(portfolio_col)
    total_mv = F.sum(mv_col).over(w)
    return df.withColumn("portfolio_weight",
        F.when(total_mv > 0, F.col(mv_col)/total_mv)
         .otherwise(0).cast(DecimalType(10,6)))

def compute_daily_return(df: DataFrame,
                          mv_col: str = "market_value",
                          parts: Optional[List[str]] = None,
                          date_col: str = "price_date") -> DataFrame:
    """Daily return = (MV_today - MV_yesterday) / MV_yesterday."""
    parts = parts or ["portfolio_id"]
    w = Window.partitionBy(*parts).orderBy(date_col)
    prev_mv = F.lag(mv_col).over(w)
    return df.withColumn("daily_return_pct",
        F.when(prev_mv.isNotNull() & (prev_mv != 0),
               (F.col(mv_col)-prev_mv)/F.abs(prev_mv)*100)
         .otherwise(None).cast(DecimalType(10,6)))

def compute_period_return(df: DataFrame,
                           mv_col: str = "market_value",
                           parts: List[str] = None,
                           date_col: str = "price_date",
                           label: str = "mtd") -> DataFrame:
    """Period return: first vs last market value within the window."""
    parts = parts or ["portfolio_id"]
    w = Window.partitionBy(*parts).orderBy(date_col)
    first_mv = F.first(mv_col, ignorenulls=True).over(w.rowsBetween(Window.unboundedPreceding, 0))
    return df.withColumn(f"{label}_return_pct",
        F.when(first_mv.isNotNull() & (first_mv != 0),
               (F.col(mv_col)-first_mv)/F.abs(first_mv)*100)
         .otherwise(None).cast(DecimalType(10,6)))

def compute_volatility(df: DataFrame,
                        return_col: str = "daily_return_pct",
                        parts: List[str] = None,
                        date_col: str = "price_date",
                        window_days: int = 252) -> DataFrame:
    """Annualised volatility = stddev of daily returns × sqrt(252)."""
    parts = parts or ["portfolio_id"]
    w = Window.partitionBy(*parts).orderBy(F.col(date_col).cast("long")).rangeBetween(-window_days*86400, 0)
    return df.withColumn("annualised_volatility",
        (F.stddev(return_col).over(w) * F.lit(252**0.5)).cast(DecimalType(10,6)))

def compute_sharpe_ratio(df: DataFrame,
                          return_col: str = "annualised_return_pct",
                          vol_col: str = "annualised_volatility",
                          risk_free_rate: float = 0.05) -> DataFrame:
    """Sharpe = (portfolio return - risk-free rate) / volatility."""
    if not all(c in df.columns for c in [return_col, vol_col]):
        return df.withColumn("sharpe_ratio", F.lit(None).cast(DecimalType(10,4)))
    return df.withColumn("sharpe_ratio",
        F.when(F.col(vol_col) > 0,
               (F.col(return_col)/100 - F.lit(risk_free_rate)) / F.col(vol_col))
         .otherwise(None).cast(DecimalType(10,4)))

def compute_max_drawdown(df: DataFrame,
                          mv_col: str = "market_value",
                          parts: List[str] = None,
                          date_col: str = "price_date") -> DataFrame:
    """Maximum drawdown: largest peak-to-trough decline."""
    parts = parts or ["portfolio_id"]
    w = Window.partitionBy(*parts).orderBy(date_col).rowsBetween(Window.unboundedPreceding, 0)
    rolling_max = F.max(mv_col).over(w)
    return (df.withColumn("rolling_peak", rolling_max)
              .withColumn("drawdown_pct",
                F.when(F.col("rolling_peak") > 0,
                       (F.col(mv_col)-F.col("rolling_peak"))/F.col("rolling_peak")*100)
                 .otherwise(0).cast(DecimalType(10,4)))
              .withColumn("is_in_drawdown", F.col("drawdown_pct") < 0))

def compute_tracking_error(df: DataFrame,
                            active_return_col: str = "active_return_pct",
                            parts: List[str] = None,
                            date_col: str = "price_date") -> DataFrame:
    """Tracking error = annualised std of active returns vs benchmark."""
    parts = parts or ["portfolio_id"]
    w = Window.partitionBy(*parts).orderBy(F.col(date_col).cast("long")).rangeBetween(-252*86400, 0)
    return df.withColumn("tracking_error",
        (F.stddev(active_return_col).over(w) * F.lit(252**0.5)).cast(DecimalType(10,6)))

def compute_information_ratio(df: DataFrame,
                               active_return_col: str = "active_return_pct",
                               te_col: str = "tracking_error") -> DataFrame:
    """Information ratio = active return / tracking error."""
    if not all(c in df.columns for c in [active_return_col, te_col]):
        return df.withColumn("information_ratio", F.lit(None).cast(DecimalType(10,4)))
    return df.withColumn("information_ratio",
        F.when(F.col(te_col) > 0, F.col(active_return_col)/F.col(te_col))
         .otherwise(None).cast(DecimalType(10,4)))

def compute_var_portfolio(df: DataFrame,
                           return_col: str = "daily_return_pct",
                           mv_col: str = "market_value",
                           confidence: float = 0.95) -> DataFrame:
    """Parametric VaR = market value × z-score × daily volatility."""
    if not all(c in df.columns for c in [return_col, mv_col]):
        return df.withColumn("portfolio_var", F.lit(0.0).cast(DecimalType(18,4)))
    z = 1.645  # 95% one-tailed
    w = Window.partitionBy("portfolio_id")
    daily_vol = F.stddev(return_col).over(w)
    return df.withColumn("portfolio_var",
        (F.col(mv_col) * F.lit(z) * daily_vol / 100).cast(DecimalType(18,4)))

def compute_brinson_attribution(df: DataFrame) -> DataFrame:
    """Brinson attribution: allocation + selection + interaction effects."""
    required = ["portfolio_weight","benchmark_weight","asset_return_pct","benchmark_return_pct"]
    if not all(c in df.columns for c in required):
        return (df.withColumn("allocation_effect", F.lit(0.0).cast(DecimalType(10,6)))
                  .withColumn("selection_effect", F.lit(0.0).cast(DecimalType(10,6)))
                  .withColumn("interaction_effect", F.lit(0.0).cast(DecimalType(10,6))))
    bench_ret = F.col("benchmark_return_pct")
    port_wt   = F.col("portfolio_weight")
    bench_wt  = F.col("benchmark_weight")
    port_ret  = F.col("asset_return_pct")
    w = Window.partitionBy("portfolio_id")
    total_bench_ret = F.avg("benchmark_return_pct").over(w)
    return (df.withColumn("allocation_effect",
                ((port_wt - bench_wt) * (bench_ret - total_bench_ret)).cast(DecimalType(10,6)))
              .withColumn("selection_effect",
                (bench_wt * (port_ret - bench_ret)).cast(DecimalType(10,6)))
              .withColumn("interaction_effect",
                ((port_wt - bench_wt) * (port_ret - bench_ret)).cast(DecimalType(10,6)))
              .withColumn("total_active_return",
                (F.col("allocation_effect") + F.col("selection_effect") + F.col("interaction_effect"))
                .cast(DecimalType(10,6))))

def compute_duration(df: DataFrame,
                      maturity_col: str = "maturity_date",
                      coupon_col: str = "coupon_rate") -> DataFrame:
    """Modified duration approximation for fixed-income holdings."""
    if maturity_col not in df.columns:
        return df.withColumn("modified_duration", F.lit(None).cast(DecimalType(10,4)))
    ytm = F.coalesce(F.col(coupon_col), F.lit(0.05)) if coupon_col in df.columns else F.lit(0.05)
    years_to_maturity = F.datediff(F.col(maturity_col), F.current_date()) / F.lit(365.25)
    return df.withColumn("modified_duration",
        (years_to_maturity / (F.lit(1) + ytm)).cast(DecimalType(10,4)))

def check_mandate_constraint(df: DataFrame,
                              weight_col: str = "portfolio_weight",
                              limit_col: str = "max_weight_limit",
                              alias: str = "mandate_breach") -> DataFrame:
    """Flag holdings exceeding mandate weight limits."""
    if not all(c in df.columns for c in [weight_col, limit_col]):
        return df.withColumn(alias, F.lit(False))
    return df.withColumn(alias, F.col(weight_col) > F.col(limit_col))

def compute_fee(df: DataFrame,
                aum_col: str = "total_aum",
                fee_rate_col: str = "management_fee_rate") -> DataFrame:
    """Daily management fee accrual = AUM × annual rate / 365."""
    if not all(c in df.columns for c in [aum_col, fee_rate_col]):
        return df.withColumn("daily_management_fee", F.lit(0.0).cast(DecimalType(18,6)))
    return df.withColumn("daily_management_fee",
        (F.col(aum_col) * F.col(fee_rate_col) / F.lit(365)).cast(DecimalType(18,6)))

def compute_performance_fee(df: DataFrame,
                             return_col: str = "ytd_return_pct",
                             hurdle_col: str = "hurdle_rate",
                             rate_col: str = "performance_fee_rate",
                             aum_col: str = "total_aum") -> DataFrame:
    """Performance fee = AUM × perf rate × max(0, return - hurdle)."""
    req = [return_col, aum_col, rate_col]
    if not all(c in df.columns for c in req):
        return df.withColumn("performance_fee", F.lit(0.0).cast(DecimalType(18,4)))
    hurdle = F.col(hurdle_col) if hurdle_col in df.columns else F.lit(0.0)
    excess = F.greatest(F.lit(0.0), F.col(return_col)/100 - hurdle)
    return df.withColumn("performance_fee",
        (F.col(aum_col) * F.col(rate_col) * excess).cast(DecimalType(18,4)))

def compute_clv(df: DataFrame,
                monthly_rev_col: str = "avg_monthly_revenue",
                churn_rate: float = 0.015) -> DataFrame:
    """Client lifetime value = monthly revenue / monthly churn rate."""
    if monthly_rev_col not in df.columns:
        return df.withColumn("client_lifetime_value", F.lit(0.0).cast(DecimalType(18,4)))
    return df.withColumn("client_lifetime_value",
        (F.col(monthly_rev_col) / F.lit(churn_rate)).cast(DecimalType(18,4)))

def assign_risk_profile(df: DataFrame, vol_col: str = "annualised_volatility") -> DataFrame:
    """Assign client risk profile from portfolio volatility."""
    if vol_col not in df.columns:
        return df.withColumn("risk_profile", F.lit("BALANCED"))
    return df.withColumn("risk_profile",
        F.when(F.col(vol_col) < 0.05, "CONSERVATIVE")
         .when(F.col(vol_col) < 0.10, "MODERATELY_CONSERVATIVE")
         .when(F.col(vol_col) < 0.15, "BALANCED")
         .when(F.col(vol_col) < 0.20, "MODERATELY_AGGRESSIVE")
         .otherwise("AGGRESSIVE"))

def asset_class_breakdown(df: DataFrame, mv_col: str = "market_value") -> DataFrame:
    """Summarise portfolio by asset class."""
    ac_col = next((c for c in df.columns if "asset_class" in c or "asset_type" in c), None)
    if not ac_col or mv_col not in df.columns:
        return df
    w = Window.partitionBy("portfolio_id")
    total = F.sum(mv_col).over(w)
    return df.withColumn("asset_class_weight",
        F.when(total>0, F.col(mv_col)/total).otherwise(0).cast(DecimalType(10,6)))
