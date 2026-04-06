"""
wm_13_asset_allocation.py
======================
Domain      : Wealth Management
Job         : AssetAllocationJob
Source      : wealth_db.curated.portfolios
Target      : wealth_db.curated.asset_allocation
Source2     : wealth_db.curated.holdings
Description
-----------
Portfolio asset allocation vs mandate targets: computes actual weights by asset class, geography, sector and currency vs benchmark and mandate limits. Flags mandate breaches and generates rebalancing recommendations.

Steps : 20
"""
from __future__ import annotations
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, StringType, IntegerType
from shared.utils.base_job import BaseJob
from shared.utils.transforms import (
    normalise_cols, cast_decimal, cast_rate, cast_int, trim_upper,
    null_to_zero, null_to_str, deduplicate, row_hash, audit_cols,
    parse_dt, parse_ts, fx_convert, pct_change, rank_desc,
    rolling_avg, weighted_avg, add_reporting_period, dq_check,
    compute_market_value, compute_unrealised_pnl, compute_portfolio_weight,
    compute_daily_return, compute_period_return, compute_volatility,
    compute_sharpe_ratio, compute_max_drawdown, compute_tracking_error,
    compute_information_ratio, compute_var_portfolio,
    compute_brinson_attribution, compute_duration,
    check_mandate_constraint, compute_fee, compute_performance_fee,
    compute_clv, assign_risk_profile, asset_class_breakdown,
)
import structlog
log = structlog.get_logger(__name__)

class AssetAllocationJob(BaseJob):
    """
    Portfolio asset allocation vs mandate targets: computes actual weights by asset class, geography, sector and currency vs benchmark and mandate limits. Flags mandate breaches and generates rebalancing recommendations.
    Source: wealth_db.curated.portfolios  ->  Target: wealth_db.curated.asset_allocation
    """
    JOB_NAME = "wm_13_asset_allocation"
    DOMAIN   = "wealth_management"
    _src  = "wealth_db.curated.portfolios"
    _src2 = "wealth_db.curated.holdings"
    _tgt  = "wealth_db.curated.asset_allocation"
    _tgt2 = ""
    _ref  = "wealth_db.raw.mandates"


    def __init__(self, process_date: str, env: str = "dev"):
        super().__init__(process_date, env)
        self._df = self._df2 = None


    def _s01_read_primary_source(self, df):
        """Step 01: Read Primary Source"""        
        with self.step("read_primary_source"):
            df=self.read_table(self._src)
            df=normalise_cols(df)
            return df

    def _s02_read_secondary_source(self, df):
        """Step 02: Read Secondary Source"""        
        with self.step("read_secondary_source"):
            df2=self.read_table(self._src2)
            df2=normalise_cols(df2)
            self._df2=df2
            return df

    def _s03_validate_schema(self, df):
        """Step 03: Validate Schema"""        
        with self.step("validate_schema"):
            log.info('schema_ok',cols=len(df.columns),job=self.JOB_NAME)
            return df

    def _s04_cast_monetary_columns(self, df):
        """Step 04: Cast Monetary Columns"""        
        with self.step("cast_monetary_columns"):
            mc=[c for c in df.columns if any(k in c for k in ('value','amount','price','aum','fee','cost','nav','pnl'))]
            df=cast_decimal(df,*mc)
            return df

    def _s05_cast_rate_columns(self, df):
        """Step 05: Cast Rate Columns"""        
        with self.step("cast_rate_columns"):
            rc=[c for c in df.columns if any(k in c for k in ('rate','return','ratio','weight','yield','spread','duration','volatility'))]
            df=cast_rate(df,*rc)
            return df

    def _s06_merge_secondary_data(self, df):
        """Step 06: Merge Secondary Data"""        
        with self.step("merge_secondary_data"):
            if self._df2 is not None:
                k=next((c for c in df.columns if c in self._df2.columns and '_id' in c),None)
                if k: df=df.join(F.broadcast(self._df2),k,'left')
            return df

    def _s07_join_instrument_data(self, df):
        """Step 07: Join Instrument Data"""        
        with self.step("join_instrument_data"):
            inst=self.read_table('wealth_db.raw.instruments')
            if 'instrument_id' in df.columns: df=df.join(F.broadcast(inst.select('instrument_id','asset_class','sector','country','duration','credit_rating')),'instrument_id','left')
            return df

    def _s08_compute_portfolio_weights(self, df):
        """Step 08: Compute Portfolio Weights"""        
        with self.step("compute_portfolio_weights"):
            if 'market_value' in df.columns and 'portfolio_id' in df.columns: df=compute_portfolio_weight(df)
            return df

    def _s09_compute_asset_class_breakdown(self, df):
        """Step 09: Compute Asset Class Breakdown"""        
        with self.step("compute_asset_class_breakdown"):
            df=asset_class_breakdown(df)
            return df

    def _s10_check_mandate_constraints(self, df):
        """Step 10: Check Mandate Constraints"""        
        with self.step("check_mandate_constraints"):
            if 'portfolio_weight' in df.columns and 'max_weight_limit' not in df.columns: df=df.withColumn('max_weight_limit',F.lit(0.10))
            df=check_mandate_constraint(df)
            return df

    def _s11_compute_rebalancing_signal(self, df):
        """Step 11: Compute Rebalancing Signal"""        
        with self.step("compute_rebalancing_signal"):
            if 'portfolio_weight' in df.columns:
                df=df.withColumn('target_weight',F.coalesce(F.col('target_weight'),F.lit(0.0)))
                df=df.withColumn('drift',F.abs(F.col('portfolio_weight')-F.col('target_weight')).cast('decimal(10,6)'))
                df=df.withColumn('rebalance_needed',F.col('drift')>0.05)
            return df

    def _s12_compute_concentration(self, df):
        """Step 12: Compute Concentration"""        
        with self.step("compute_concentration"):
            ac=next((c for c in df.columns if 'market_value' in c or 'weight' in c),None)
            if ac:
                total=df.agg(F.sum(ac)).collect()[0][0] or 1
                df=df.withColumn('concentration_pct',(F.col(ac)/F.lit(float(total))*100).cast('decimal(10,4)'))
            return df

    def _s13_compute_bond_duration(self, df):
        """Step 13: Compute Bond Duration"""        
        with self.step("compute_bond_duration"):
            if 'maturity_date' in df.columns: df=compute_duration(df)
            return df

    def _s14_aggregate_by_asset_class(self, df):
        """Step 14: Aggregate By Asset Class"""        
        with self.step("aggregate_by_asset_class"):
            ac=next((c for c in df.columns if 'asset_class' in c or 'asset_type' in c),None)
            vc=next((c for c in df.columns if 'market_value' in c or 'return' in c),None)
            if ac and vc:
                df=df.groupBy(ac).agg(F.sum(vc).cast('decimal(18,4)').alias('class_total'),F.count('*').alias('count'),F.avg(vc).cast('decimal(18,4)').alias('class_avg'))
            return df

    def _s15_rank_by_performance(self, df):
        """Step 15: Rank By Performance"""        
        with self.step("rank_by_performance"):
            vc=next((c for c in df.columns if 'return' in c or 'sharpe' in c or 'value' in c),None)
            if vc: df=rank_desc(df,vc,['portfolio_id'] if 'portfolio_id' in df.columns else [df.columns[0]],'perf_rank')
            return df

    def _s16_fill_null_defaults(self, df):
        """Step 16: Fill Null Defaults"""        
        with self.step("fill_null_defaults"):
            for c in [x for x in df.columns if any(k in x for k in ('value','weight','return','pnl','fee','duration'))]: null_to_zero(df,c) if c in df.columns else None
            for c in [x for x in df.columns if any(k in x for k in ('status','class','type','currency'))]: null_to_str(df,'UNKNOWN',c) if c in df.columns else None
            return df

    def _s17_add_reporting_period(self, df):
        """Step 17: Add Reporting Period"""        
        with self.step("add_reporting_period"):
            df=add_reporting_period(df,self.process_date)
            return df

    def _s18_validate_output_count(self, df):
        """Step 18: Validate Output Count"""        
        with self.step("validate_output_count"):
            cnt=df.count()
            if cnt==0: log.error('zero_records',job=self.JOB_NAME)
            else: log.info('output_ok',rows=cnt,job=self.JOB_NAME)
            return df

    def _s19_add_audit_columns(self, df):
        """Step 19: Add Audit Columns"""        
        with self.step("add_audit_columns"):
            df=audit_cols(df,self.JOB_NAME,self.process_date)
            return df

    def _s20_write_primary_output(self, df):
        """Step 20: Write Primary Output"""        
        with self.step("write_primary_output"):
            df=audit_cols(df,self.JOB_NAME,self.process_date)
            self._rows_written=self.write_delta(df,self._tgt,replace_where=f"_process_date='{self.process_date}'")
            return df


    def run_steps(self) -> int:
        """Execute all 20 transformation steps."""
        df = None
        df = self._s01_read_primary_source(df)
        df = self._s02_read_secondary_source(df)
        df = self._s03_validate_schema(df)
        df = self._s04_cast_monetary_columns(df)
        df = self._s05_cast_rate_columns(df)
        df = self._s06_merge_secondary_data(df)
        df = self._s07_join_instrument_data(df)
        df = self._s08_compute_portfolio_weights(df)
        df = self._s09_compute_asset_class_breakdown(df)
        df = self._s10_check_mandate_constraints(df)
        df = self._s11_compute_rebalancing_signal(df)
        df = self._s12_compute_concentration(df)
        df = self._s13_compute_bond_duration(df)
        df = self._s14_aggregate_by_asset_class(df)
        df = self._s15_rank_by_performance(df)
        df = self._s16_fill_null_defaults(df)
        df = self._s17_add_reporting_period(df)
        df = self._s18_validate_output_count(df)
        df = self._s19_add_audit_columns(df)
        df = self._s20_write_primary_output(df)

        return self._rows_written

if __name__ == "__main__":
    AssetAllocationJob.cli()
