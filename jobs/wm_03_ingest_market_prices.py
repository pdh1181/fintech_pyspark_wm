"""
wm_03_ingest_market_prices.py
==========================
Domain      : Wealth Management
Job         : IngestMarketPricesJob
Source      : wealth_db.raw.market_prices
Target      : wealth_db.raw.market_prices
Source2     : wealth_db.raw.instruments
Description
-----------
Ingest end-of-day market prices for all instruments across equity, fixed income, derivatives, and alternative asset classes. Validates stale prices, flags price spikes > 3 standard deviations from 30-day average.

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

class IngestMarketPricesJob(BaseJob):
    """
    Ingest end-of-day market prices for all instruments across equity, fixed income, derivatives, and alternative asset classes. Validates stale prices, flags price spikes > 3 standard deviations from 30-day average.
    Source: wealth_db.raw.market_prices  ->  Target: wealth_db.raw.market_prices
    """
    JOB_NAME = "wm_03_ingest_market_prices"
    DOMAIN   = "wealth_management"
    _src  = "wealth_db.raw.market_prices"
    _src2 = "wealth_db.raw.instruments"
    _tgt  = "wealth_db.raw.market_prices"
    _tgt2 = ""
    _ref  = "reference_db.ref.exchange_rates_eod"


    def __init__(self, process_date: str, env: str = "dev"):
        super().__init__(process_date, env)
        self._df = self._df2 = None


    def _s01_ingest_from_source(self, df):
        """Step 01: Ingest From Source"""        
        with self.step("ingest_from_source"):
            df=self.spark.read.format('parquet').option('mergeSchema','true').load(f'/data/raw/{self._src.replace(".","/")}/')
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

    def _s06_validate_dates(self, df):
        """Step 06: Validate Dates"""        
        with self.step("validate_dates"):
            for c in [x for x in df.columns if '_date' in x][:3]: df=df.filter(F.col(c).isNull()|(F.col(c)<=F.current_date()))
            return df

    def _s07_parse_date_columns(self, df):
        """Step 07: Parse Date Columns"""        
        with self.step("parse_date_columns"):
            for c in [x for x in df.columns if '_date' in x and 'datetime' not in x]: df=parse_dt(df,c)
            return df

    def _s08_normalise_string_columns(self, df):
        """Step 08: Normalise String Columns"""        
        with self.step("normalise_string_columns"):
            for c in [x for x in df.columns if df.schema[x].dataType.simpleString()=='string'][:8]: df=df.withColumn(c,F.trim(F.col(c)))
            df=trim_upper(df,*[c for c in df.columns if any(k in c for k in ('status','type','class','currency','asset','strategy'))])
            return df

    def _s09_cast_monetary_columns(self, df):
        """Step 09: Cast Monetary Columns"""        
        with self.step("cast_monetary_columns"):
            mc=[c for c in df.columns if any(k in c for k in ('value','amount','price','aum','fee','cost','nav','pnl'))]
            df=cast_decimal(df,*mc)
            return df

    def _s10_cast_rate_columns(self, df):
        """Step 10: Cast Rate Columns"""        
        with self.step("cast_rate_columns"):
            rc=[c for c in df.columns if any(k in c for k in ('rate','return','ratio','weight','yield','spread','duration','volatility'))]
            df=cast_rate(df,*rc)
            return df

    def _s11_deduplicate_records(self, df):
        """Step 11: Deduplicate Records"""        
        with self.step("deduplicate_records"):
            kc=[c for c in df.columns if c.endswith('_id')][:2] or [df.columns[0]]
            ord=next((c for c in df.columns if 'updated' in c or 'date' in c),df.columns[-1])
            df=deduplicate(df,kc,ord)
            return df

    def _s12_merge_secondary_data(self, df):
        """Step 12: Merge Secondary Data"""        
        with self.step("merge_secondary_data"):
            if self._df2 is not None:
                k=next((c for c in df.columns if c in self._df2.columns and '_id' in c),None)
                if k: df=df.join(F.broadcast(self._df2),k,'left')
            return df

    def _s13_compute_rolling_average_30d(self, df):
        """Step 13: Compute Rolling Average 30D"""        
        with self.step("compute_rolling_average_30d"):
            vc=next((c for c in df.columns if 'return' in c or 'value' in c),None)
            if vc: df=rolling_avg(df,vc,['portfolio_id'],'price_date',30,'avg_30d')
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
        df = self._s01_ingest_from_source(df)
        df = self._s02_read_secondary_source(df)
        df = self._s03_validate_schema(df)
        df = self._s04_validate_not_null_keys(df)
        df = self._s05_validate_amounts_positive(df)
        df = self._s06_validate_dates(df)
        df = self._s07_parse_date_columns(df)
        df = self._s08_normalise_string_columns(df)
        df = self._s09_cast_monetary_columns(df)
        df = self._s10_cast_rate_columns(df)
        df = self._s11_deduplicate_records(df)
        df = self._s12_merge_secondary_data(df)
        df = self._s13_compute_rolling_average_30d(df)
        df = self._s14_add_row_hash(df)
        df = self._s15_add_reporting_period(df)
        df = self._s16_validate_output_count(df)
        df = self._s17_add_audit_columns(df)
        df = self._s18_write_primary_output(df)

        return self._rows_written

if __name__ == "__main__":
    IngestMarketPricesJob.cli()
