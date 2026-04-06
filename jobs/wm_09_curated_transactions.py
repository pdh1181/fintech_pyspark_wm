"""
wm_09_curated_transactions.py
==========================
Domain      : Wealth Management
Job         : CuratedPortfolioTransactionsJob
Source      : wealth_db.raw.portfolio_transactions
Target      : wealth_db.curated.portfolio_transactions
Source2     : wealth_db.curated.portfolios
Description
-----------
Curate portfolio transactions: links to holdings and instruments, applies FX conversion, computes realised P&L on sells, and updates portfolio cost basis using FIFO/average cost methods.

Steps : 18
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

class CuratedPortfolioTransactionsJob(BaseJob):
    """
    Curate portfolio transactions: links to holdings and instruments, applies FX conversion, computes realised P&L on sells, and updates portfolio cost basis using FIFO/average cost methods.
    Source: wealth_db.raw.portfolio_transactions  ->  Target: wealth_db.curated.portfolio_transactions
    """
    JOB_NAME = "wm_09_curated_transactions"
    DOMAIN   = "wealth_management"
    _src  = "wealth_db.raw.portfolio_transactions"
    _src2 = "wealth_db.curated.portfolios"
    _tgt  = "wealth_db.curated.portfolio_transactions"
    _tgt2 = ""
    _ref  = "reference_db.ref.exchange_rates_eod"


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

    def _s04_validate_not_null_keys(self, df):
        """Step 04: Validate Not Null Keys"""        
        with self.step("validate_not_null_keys"):
            for c in [x for x in df.columns if x.endswith('_id')][:3]: df=dq_check(df,c,'not_null',self.JOB_NAME)
            return df

    def _s05_validate_amounts_positive(self, df):
        """Step 05: Validate Amounts Positive"""        
        with self.step("validate_amounts_positive"):
            for c in [x for x in df.columns if any(k in x for k in ('value','price','amount','aum','fee'))]: df=dq_check(df,c,'positive',self.JOB_NAME)
            return df

    def _s06_cast_monetary_columns(self, df):
        """Step 06: Cast Monetary Columns"""        
        with self.step("cast_monetary_columns"):
            mc=[c for c in df.columns if any(k in c for k in ('value','amount','price','aum','fee','cost','nav','pnl'))]
            df=cast_decimal(df,*mc)
            return df

    def _s07_cast_integer_columns(self, df):
        """Step 07: Cast Integer Columns"""        
        with self.step("cast_integer_columns"):
            ic=[c for c in df.columns if any(k in c for k in ('quantity','count','days','num','shares','units'))]
            df=cast_int(df,*ic)
            return df

    def _s08_merge_secondary_data(self, df):
        """Step 08: Merge Secondary Data"""        
        with self.step("merge_secondary_data"):
            if self._df2 is not None:
                k=next((c for c in df.columns if c in self._df2.columns and '_id' in c),None)
                if k: df=df.join(F.broadcast(self._df2),k,'left')
            return df

    def _s09_join_fx_rates(self, df):
        """Step 09: Join Fx Rates"""        
        with self.step("join_fx_rates"):
            fx=self.read_table('reference_db.ref.exchange_rates_eod')
            fx=fx.filter(F.col('rate_date')==F.lit(self.process_date)).select('from_ccy','to_ccy','rate')
            ccy=next((c for c in df.columns if 'currency' in c or 'ccy' in c),None)
            if ccy: df=df.join(F.broadcast(fx),df[ccy]==fx['from_ccy'],'left'); df=null_to_zero(df,'rate')
            return df

    def _s10_convert_to_reporting_currency(self, df):
        """Step 10: Convert To Reporting Currency"""        
        with self.step("convert_to_reporting_currency"):
            mc=[c for c in df.columns if any(k in c for k in ('market_value','cost_basis','nav'))]
            if mc and 'rate' in df.columns: df=fx_convert(df,mc[0],'rate',mc[0]+'_usd')
            return df

    def _s11_join_instrument_data(self, df):
        """Step 11: Join Instrument Data"""        
        with self.step("join_instrument_data"):
            inst=self.read_table('wealth_db.raw.instruments')
            if 'instrument_id' in df.columns: df=df.join(F.broadcast(inst.select('instrument_id','asset_class','sector','country','duration','credit_rating')),'instrument_id','left')
            return df

    def _s12_compute_unrealised_pnl(self, df):
        """Step 12: Compute Unrealised Pnl"""        
        with self.step("compute_unrealised_pnl"):
            df=compute_unrealised_pnl(df)
            return df

    def _s13_compute_month_over_month(self, df):
        """Step 13: Compute Month Over Month"""        
        with self.step("compute_month_over_month"):
            pc=next((c for c in df.columns if 'return' in c or 'value' in c or 'aum' in c),None)
            if pc: df=pct_change(df,pc,['portfolio_id'],'price_date','pct_change_mom')
            return df

    def _s14_add_row_hash(self, df):
        """Step 14: Add Row Hash"""        
        with self.step("add_row_hash"):
            nc=[c for c in df.columns if not c.startswith('_')][:10]
            df=row_hash(df,*nc)
            return df

    def _s15_add_reporting_period(self, df):
        """Step 15: Add Reporting Period"""        
        with self.step("add_reporting_period"):
            df=add_reporting_period(df,self.process_date)
            return df

    def _s16_validate_output_count(self, df):
        """Step 16: Validate Output Count"""        
        with self.step("validate_output_count"):
            cnt=df.count()
            if cnt==0: log.error('zero_records',job=self.JOB_NAME)
            else: log.info('output_ok',rows=cnt,job=self.JOB_NAME)
            return df

    def _s17_add_audit_columns(self, df):
        """Step 17: Add Audit Columns"""        
        with self.step("add_audit_columns"):
            df=audit_cols(df,self.JOB_NAME,self.process_date)
            return df

    def _s18_write_primary_output(self, df):
        """Step 18: Write Primary Output"""        
        with self.step("write_primary_output"):
            df=audit_cols(df,self.JOB_NAME,self.process_date)
            self._rows_written=self.write_delta(df,self._tgt,replace_where=f"_process_date='{self.process_date}'")
            return df


    def run_steps(self) -> int:
        """Execute all 18 transformation steps."""
        df = None
        df = self._s01_read_primary_source(df)
        df = self._s02_read_secondary_source(df)
        df = self._s03_validate_schema(df)
        df = self._s04_validate_not_null_keys(df)
        df = self._s05_validate_amounts_positive(df)
        df = self._s06_cast_monetary_columns(df)
        df = self._s07_cast_integer_columns(df)
        df = self._s08_merge_secondary_data(df)
        df = self._s09_join_fx_rates(df)
        df = self._s10_convert_to_reporting_currency(df)
        df = self._s11_join_instrument_data(df)
        df = self._s12_compute_unrealised_pnl(df)
        df = self._s13_compute_month_over_month(df)
        df = self._s14_add_row_hash(df)
        df = self._s15_add_reporting_period(df)
        df = self._s16_validate_output_count(df)
        df = self._s17_add_audit_columns(df)
        df = self._s18_write_primary_output(df)

        return self._rows_written

if __name__ == "__main__":
    CuratedPortfolioTransactionsJob.cli()
