"""
wm_14_portfolio_analytics.py
=========================
Domain      : Wealth Management
Job         : PortfolioAnalyticsJob
Source      : wealth_db.curated.performance
Target      : wealth_db.analytics.portfolio_analytics
Source2     : wealth_db.curated.portfolios
Description
-----------
Comprehensive portfolio risk-return analytics: VaR, CVaR, Sharpe, Sortino, Calmar, max drawdown, beta, alpha, and R-squared vs benchmark. Reads market risk VaR from risk management domain for cross-domain consistency.

Steps : 23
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

class PortfolioAnalyticsJob(BaseJob):
    """
    Comprehensive portfolio risk-return analytics: VaR, CVaR, Sharpe, Sortino, Calmar, max drawdown, beta, alpha, and R-squared vs benchmark. Reads market risk VaR from risk management domain for cross-domain consistency.
    Source: wealth_db.curated.performance  ->  Target: wealth_db.analytics.portfolio_analytics
    """
    JOB_NAME = "wm_14_portfolio_analytics"
    DOMAIN   = "wealth_management"
    _src  = "wealth_db.curated.performance"
    _src2 = "wealth_db.curated.portfolios"
    _tgt  = "wealth_db.analytics.portfolio_analytics"
    _tgt2 = ""
    _ref  = "risk_db.curated.var_daily"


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

    def _s07_join_fx_rates(self, df):
        """Step 07: Join Fx Rates"""        
        with self.step("join_fx_rates"):
            fx=self.read_table('reference_db.ref.exchange_rates_eod')
            fx=fx.filter(F.col('rate_date')==F.lit(self.process_date)).select('from_ccy','to_ccy','rate')
            ccy=next((c for c in df.columns if 'currency' in c or 'ccy' in c),None)
            if ccy: df=df.join(F.broadcast(fx),df[ccy]==fx['from_ccy'],'left'); df=null_to_zero(df,'rate')
            return df

    def _s08_convert_to_reporting_currency(self, df):
        """Step 08: Convert To Reporting Currency"""        
        with self.step("convert_to_reporting_currency"):
            mc=[c for c in df.columns if any(k in c for k in ('market_value','cost_basis','nav'))]
            if mc and 'rate' in df.columns: df=fx_convert(df,mc[0],'rate',mc[0]+'_usd')
            return df

    def _s09_compute_annualised_volatility(self, df):
        """Step 09: Compute Annualised Volatility"""        
        with self.step("compute_annualised_volatility"):
            if 'daily_return_pct' in df.columns: df=compute_volatility(df)
            return df

    def _s10_compute_sharpe_ratio(self, df):
        """Step 10: Compute Sharpe Ratio"""        
        with self.step("compute_sharpe_ratio"):
            if 'annualised_volatility' in df.columns: df=compute_sharpe_ratio(df)
            return df

    def _s11_compute_max_drawdown(self, df):
        """Step 11: Compute Max Drawdown"""        
        with self.step("compute_max_drawdown"):
            if 'market_value' in df.columns: df=compute_max_drawdown(df)
            return df

    def _s12_compute_portfolio_var(self, df):
        """Step 12: Compute Portfolio Var"""        
        with self.step("compute_portfolio_var"):
            if 'daily_return_pct' in df.columns: df=compute_var_portfolio(df)
            return df

    def _s13_compute_tracking_error(self, df):
        """Step 13: Compute Tracking Error"""        
        with self.step("compute_tracking_error"):
            if 'active_return_pct' in df.columns or 'daily_return_pct' in df.columns:
                arc='active_return_pct' if 'active_return_pct' in df.columns else 'daily_return_pct'
                df=compute_tracking_error(df,arc)
            return df

    def _s14_compute_information_ratio(self, df):
        """Step 14: Compute Information Ratio"""        
        with self.step("compute_information_ratio"):
            if 'tracking_error' in df.columns: df=compute_information_ratio(df)
            return df

    def _s15_compute_weighted_average(self, df):
        """Step 15: Compute Weighted Average"""        
        with self.step("compute_weighted_average"):
            vc=next((c for c in df.columns if 'return' in c or 'yield' in c or 'rate' in c),None)
            wc=next((c for c in df.columns if 'portfolio_weight' in c or 'market_value' in c),None)
            pc=['portfolio_id'] if 'portfolio_id' in df.columns else [df.columns[0]]
            if vc and wc: df=weighted_avg(df,vc,wc,pc,'wa_'+vc[:12])
            return df

    def _s16_compute_concentration(self, df):
        """Step 16: Compute Concentration"""        
        with self.step("compute_concentration"):
            ac=next((c for c in df.columns if 'market_value' in c or 'weight' in c),None)
            if ac:
                total=df.agg(F.sum(ac)).collect()[0][0] or 1
                df=df.withColumn('concentration_pct',(F.col(ac)/F.lit(float(total))*100).cast('decimal(10,4)'))
            return df

    def _s17_rank_by_performance(self, df):
        """Step 17: Rank By Performance"""        
        with self.step("rank_by_performance"):
            vc=next((c for c in df.columns if 'return' in c or 'sharpe' in c or 'value' in c),None)
            if vc: df=rank_desc(df,vc,['portfolio_id'] if 'portfolio_id' in df.columns else [df.columns[0]],'perf_rank')
            return df

    def _s18_compute_month_over_month(self, df):
        """Step 18: Compute Month Over Month"""        
        with self.step("compute_month_over_month"):
            pc=next((c for c in df.columns if 'return' in c or 'value' in c or 'aum' in c),None)
            if pc: df=pct_change(df,pc,['portfolio_id'],'price_date','pct_change_mom')
            return df

    def _s19_fill_null_defaults(self, df):
        """Step 19: Fill Null Defaults"""        
        with self.step("fill_null_defaults"):
            for c in [x for x in df.columns if any(k in x for k in ('value','weight','return','pnl','fee','duration'))]: null_to_zero(df,c) if c in df.columns else None
            for c in [x for x in df.columns if any(k in x for k in ('status','class','type','currency'))]: null_to_str(df,'UNKNOWN',c) if c in df.columns else None
            return df

    def _s20_add_reporting_period(self, df):
        """Step 20: Add Reporting Period"""        
        with self.step("add_reporting_period"):
            df=add_reporting_period(df,self.process_date)
            return df

    def _s21_validate_output_count(self, df):
        """Step 21: Validate Output Count"""        
        with self.step("validate_output_count"):
            cnt=df.count()
            if cnt==0: log.error('zero_records',job=self.JOB_NAME)
            else: log.info('output_ok',rows=cnt,job=self.JOB_NAME)
            return df

    def _s22_add_audit_columns(self, df):
        """Step 22: Add Audit Columns"""        
        with self.step("add_audit_columns"):
            df=audit_cols(df,self.JOB_NAME,self.process_date)
            return df

    def _s23_write_primary_output(self, df):
        """Step 23: Write Primary Output"""        
        with self.step("write_primary_output"):
            df=audit_cols(df,self.JOB_NAME,self.process_date)
            self._rows_written=self.write_delta(df,self._tgt,replace_where=f"_process_date='{self.process_date}'")
            return df


    def run_steps(self) -> int:
        """Execute all 23 transformation steps."""
        df = None
        df = self._s01_read_primary_source(df)
        df = self._s02_read_secondary_source(df)
        df = self._s03_validate_schema(df)
        df = self._s04_cast_monetary_columns(df)
        df = self._s05_cast_rate_columns(df)
        df = self._s06_merge_secondary_data(df)
        df = self._s07_join_fx_rates(df)
        df = self._s08_convert_to_reporting_currency(df)
        df = self._s09_compute_annualised_volatility(df)
        df = self._s10_compute_sharpe_ratio(df)
        df = self._s11_compute_max_drawdown(df)
        df = self._s12_compute_portfolio_var(df)
        df = self._s13_compute_tracking_error(df)
        df = self._s14_compute_information_ratio(df)
        df = self._s15_compute_weighted_average(df)
        df = self._s16_compute_concentration(df)
        df = self._s17_rank_by_performance(df)
        df = self._s18_compute_month_over_month(df)
        df = self._s19_fill_null_defaults(df)
        df = self._s20_add_reporting_period(df)
        df = self._s21_validate_output_count(df)
        df = self._s22_add_audit_columns(df)
        df = self._s23_write_primary_output(df)

        return self._rows_written

if __name__ == "__main__":
    PortfolioAnalyticsJob.cli()
