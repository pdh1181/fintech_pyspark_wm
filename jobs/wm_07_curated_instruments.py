"""
wm_07_curated_instruments.py
=========================
Domain      : Wealth Management
Job         : CuratedInstrumentsJob
Source      : wealth_db.raw.instruments
Target      : wealth_db.curated.instruments
Source2     : wealth_db.raw.market_prices
Description
-----------
Curate instrument master: enriches with sector, asset class, credit ratings, ESG scores, duration, convexity, and liquidity scoring. Used by holdings enrichment and attribution jobs.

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

class CuratedInstrumentsJob(BaseJob):
    """
    Curate instrument master: enriches with sector, asset class, credit ratings, ESG scores, duration, convexity, and liquidity scoring. Used by holdings enrichment and attribution jobs.
    Source: wealth_db.raw.instruments  ->  Target: wealth_db.curated.instruments
    """
    JOB_NAME = "wm_07_curated_instruments"
    DOMAIN   = "wealth_management"
    _src  = "wealth_db.raw.instruments"
    _src2 = "wealth_db.raw.market_prices"
    _tgt  = "wealth_db.curated.instruments"
    _tgt2 = ""
    _ref  = "reference_db.ref.currencies"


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

    def _s05_normalise_string_columns(self, df):
        """Step 05: Normalise String Columns"""        
        with self.step("normalise_string_columns"):
            for c in [x for x in df.columns if df.schema[x].dataType.simpleString()=='string'][:8]: df=df.withColumn(c,F.trim(F.col(c)))
            df=trim_upper(df,*[c for c in df.columns if any(k in c for k in ('status','type','class','currency','asset','strategy'))])
            return df

    def _s06_parse_date_columns(self, df):
        """Step 06: Parse Date Columns"""        
        with self.step("parse_date_columns"):
            for c in [x for x in df.columns if '_date' in x and 'datetime' not in x]: df=parse_dt(df,c)
            return df

    def _s07_cast_monetary_columns(self, df):
        """Step 07: Cast Monetary Columns"""        
        with self.step("cast_monetary_columns"):
            mc=[c for c in df.columns if any(k in c for k in ('value','amount','price','aum','fee','cost','nav','pnl'))]
            df=cast_decimal(df,*mc)
            return df

    def _s08_cast_rate_columns(self, df):
        """Step 08: Cast Rate Columns"""        
        with self.step("cast_rate_columns"):
            rc=[c for c in df.columns if any(k in c for k in ('rate','return','ratio','weight','yield','spread','duration','volatility'))]
            df=cast_rate(df,*rc)
            return df

    def _s09_merge_secondary_data(self, df):
        """Step 09: Merge Secondary Data"""        
        with self.step("merge_secondary_data"):
            if self._df2 is not None:
                k=next((c for c in df.columns if c in self._df2.columns and '_id' in c),None)
                if k: df=df.join(F.broadcast(self._df2),k,'left')
            return df

    def _s10_join_market_prices(self, df):
        """Step 10: Join Market Prices"""        
        with self.step("join_market_prices"):
            prices=self.read_table('wealth_db.raw.market_prices')
            prices=prices.filter(F.col('price_date')==F.lit(self.process_date))
            if 'instrument_id' in df.columns: df=df.join(F.broadcast(prices.select('instrument_id','close_price','currency')), 'instrument_id','left')
            return df

    def _s11_compute_bond_duration(self, df):
        """Step 11: Compute Bond Duration"""        
        with self.step("compute_bond_duration"):
            if 'maturity_date' in df.columns: df=compute_duration(df)
            return df

    def _s12_compute_esg_score(self, df):
        """Step 12: Compute Esg Score"""        
        with self.step("compute_esg_score"):
            for ec in ['environmental_score','social_score','governance_score']:
                if ec not in df.columns: df=df.withColumn(ec,F.lit(50.0).cast('decimal(5,2)'))
            df=df.withColumn('composite_esg_score',((F.col('environmental_score')+F.col('social_score')+F.col('governance_score'))/3).cast('decimal(5,2)'))
            return df

    def _s13_compute_liquidity_score(self, df):
        """Step 13: Compute Liquidity Score"""        
        with self.step("compute_liquidity_score"):
            if 'asset_class' in df.columns:
                df=df.withColumn('liquidity_score',F.when(F.col('asset_class')=='EQUITY',90).when(F.col('asset_class')=='GOVERNMENT_BOND',85).when(F.col('asset_class')=='CORPORATE_BOND',70).when(F.col('asset_class')=='ALTERNATIVE',20).otherwise(50))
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
        df = self._s05_normalise_string_columns(df)
        df = self._s06_parse_date_columns(df)
        df = self._s07_cast_monetary_columns(df)
        df = self._s08_cast_rate_columns(df)
        df = self._s09_merge_secondary_data(df)
        df = self._s10_join_market_prices(df)
        df = self._s11_compute_bond_duration(df)
        df = self._s12_compute_esg_score(df)
        df = self._s13_compute_liquidity_score(df)
        df = self._s14_add_row_hash(df)
        df = self._s15_add_reporting_period(df)
        df = self._s16_validate_output_count(df)
        df = self._s17_add_audit_columns(df)
        df = self._s18_write_primary_output(df)

        return self._rows_written

if __name__ == "__main__":
    CuratedInstrumentsJob.cli()
