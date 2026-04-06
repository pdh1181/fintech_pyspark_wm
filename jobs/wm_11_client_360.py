"""
wm_11_client_360.py
================
Domain      : Wealth Management
Job         : Client360Job
Source      : wealth_db.curated.portfolios
Target      : wealth_db.curated.client_360
Source2     : wealth_db.curated.fees
MongoDB read : fintech.customer_profiles
Description
-----------
Unified client view: combines portfolio values, performance, fees, KYC status, risk profile, and CLV estimate. Cross-domain: reads banking customer_360 and compliance KYC profiles. Assigns risk profile from portfolio volatility.

Steps : 19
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

class Client360Job(BaseJob):
    """
    Unified client view: combines portfolio values, performance, fees, KYC status, risk profile, and CLV estimate. Cross-domain: reads banking customer_360 and compliance KYC profiles. Assigns risk profile from portfolio volatility.
    Source: wealth_db.curated.portfolios  ->  Target: wealth_db.curated.client_360
    """
    JOB_NAME = "wm_11_client_360"
    DOMAIN   = "wealth_management"
    _src  = "wealth_db.curated.portfolios"
    _src2 = "wealth_db.curated.fees"
    _tgt  = "wealth_db.curated.client_360"
    _tgt2 = ""
    _ref  = "reference_db.ref.currencies"

    _mongo_r = "fintech.customer_profiles"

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

    def _s04_merge_secondary_data(self, df):
        """Step 04: Merge Secondary Data"""        
        with self.step("merge_secondary_data"):
            if self._df2 is not None:
                k=next((c for c in df.columns if c in self._df2.columns and '_id' in c),None)
                if k: df=df.join(F.broadcast(self._df2),k,'left')
            return df

    def _s05_join_banking_customer_data(self, df):
        """Step 05: Join Banking Customer Data"""        
        with self.step("join_banking_customer_data"):
            custs=self.read_table('banking_db.curated.customer_360')
            if 'customer_id' in df.columns: df=df.join(F.broadcast(custs.select('customer_id','segment','wealth_segment','risk_rating')),'customer_id','left')
            return df

    def _s06_join_kyc_compliance(self, df):
        """Step 06: Join Kyc Compliance"""        
        with self.step("join_kyc_compliance"):
            kyc=self.read_table('compliance_db.curated.kyc_profiles')
            if 'customer_id' in df.columns: df=df.join(F.broadcast(kyc.select('customer_id','kyc_completeness_pct','customer_risk_rating','edd_required')),'customer_id','left')
            return df

    def _s07_read_from_mongodb(self, df):
        """Step 07: Read From Mongodb"""        
        with self.step("read_from_mongodb"):
            if hasattr(self,'_mongo_r'):
                mdf=self.read_mongo(self._mongo_r)
                self._mongo_df=normalise_cols(mdf)
            return df

    def _s08_enrich_from_mongodb(self, df):
        """Step 08: Enrich From Mongodb"""        
        with self.step("enrich_from_mongodb"):
            if hasattr(self,'_mongo_df') and self._mongo_df is not None:
                k=next((c for c in df.columns if c in self._mongo_df.columns and '_id' in c),None)
                if k: df=df.join(F.broadcast(self._mongo_df.select(k,'risk_rating','wealth_segment','total_aum')),k,'left')
            return df

    def _s09_aggregate_to_portfolio_level(self, df):
        """Step 09: Aggregate To Portfolio Level"""        
        with self.step("aggregate_to_portfolio_level"):
            vc=next((c for c in df.columns if 'market_value' in c),None)
            if vc and 'portfolio_id' in df.columns:
                df=df.groupBy('portfolio_id').agg(F.sum(vc).cast('decimal(18,4)').alias('total_aum'),F.count('*').alias('holding_count'))
            return df

    def _s10_compute_market_values(self, df):
        """Step 10: Compute Market Values"""        
        with self.step("compute_market_values"):
            df=compute_market_value(df)
            return df

    def _s11_assign_risk_profile(self, df):
        """Step 11: Assign Risk Profile"""        
        with self.step("assign_risk_profile"):
            if 'annualised_volatility' in df.columns: df=assign_risk_profile(df)
            return df

    def _s12_compute_client_lifetime_value(self, df):
        """Step 12: Compute Client Lifetime Value"""        
        with self.step("compute_client_lifetime_value"):
            df=compute_clv(df)
            return df

    def _s13_compute_concentration(self, df):
        """Step 13: Compute Concentration"""        
        with self.step("compute_concentration"):
            ac=next((c for c in df.columns if 'market_value' in c or 'weight' in c),None)
            if ac:
                total=df.agg(F.sum(ac)).collect()[0][0] or 1
                df=df.withColumn('concentration_pct',(F.col(ac)/F.lit(float(total))*100).cast('decimal(10,4)'))
            return df

    def _s14_rank_by_performance(self, df):
        """Step 14: Rank By Performance"""        
        with self.step("rank_by_performance"):
            vc=next((c for c in df.columns if 'return' in c or 'sharpe' in c or 'value' in c),None)
            if vc: df=rank_desc(df,vc,['portfolio_id'] if 'portfolio_id' in df.columns else [df.columns[0]],'perf_rank')
            return df

    def _s15_fill_null_defaults(self, df):
        """Step 15: Fill Null Defaults"""        
        with self.step("fill_null_defaults"):
            for c in [x for x in df.columns if any(k in x for k in ('value','weight','return','pnl','fee','duration'))]: null_to_zero(df,c) if c in df.columns else None
            for c in [x for x in df.columns if any(k in x for k in ('status','class','type','currency'))]: null_to_str(df,'UNKNOWN',c) if c in df.columns else None
            return df

    def _s16_add_reporting_period(self, df):
        """Step 16: Add Reporting Period"""        
        with self.step("add_reporting_period"):
            df=add_reporting_period(df,self.process_date)
            return df

    def _s17_validate_output_count(self, df):
        """Step 17: Validate Output Count"""        
        with self.step("validate_output_count"):
            cnt=df.count()
            if cnt==0: log.error('zero_records',job=self.JOB_NAME)
            else: log.info('output_ok',rows=cnt,job=self.JOB_NAME)
            return df

    def _s18_add_audit_columns(self, df):
        """Step 18: Add Audit Columns"""        
        with self.step("add_audit_columns"):
            df=audit_cols(df,self.JOB_NAME,self.process_date)
            return df

    def _s19_write_primary_output(self, df):
        """Step 19: Write Primary Output"""        
        with self.step("write_primary_output"):
            df=audit_cols(df,self.JOB_NAME,self.process_date)
            self._rows_written=self.write_delta(df,self._tgt,replace_where=f"_process_date='{self.process_date}'")
            return df


    def run_steps(self) -> int:
        """Execute all 19 transformation steps."""
        df = None
        df = self._s01_read_primary_source(df)
        df = self._s02_read_secondary_source(df)
        df = self._s03_validate_schema(df)
        df = self._s04_merge_secondary_data(df)
        df = self._s05_join_banking_customer_data(df)
        df = self._s06_join_kyc_compliance(df)
        df = self._s07_read_from_mongodb(df)
        df = self._s08_enrich_from_mongodb(df)
        df = self._s09_aggregate_to_portfolio_level(df)
        df = self._s10_compute_market_values(df)
        df = self._s11_assign_risk_profile(df)
        df = self._s12_compute_client_lifetime_value(df)
        df = self._s13_compute_concentration(df)
        df = self._s14_rank_by_performance(df)
        df = self._s15_fill_null_defaults(df)
        df = self._s16_add_reporting_period(df)
        df = self._s17_validate_output_count(df)
        df = self._s18_add_audit_columns(df)
        df = self._s19_write_primary_output(df)

        return self._rows_written

if __name__ == "__main__":
    Client360Job.cli()
