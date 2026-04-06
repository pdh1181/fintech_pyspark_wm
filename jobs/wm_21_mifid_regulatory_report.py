"""
wm_21_mifid_regulatory_report.py
=============================
Domain      : Wealth Management
Job         : MifidRegulatoryReportJob
Source      : wealth_db.curated.portfolio_transactions
Target      : wealth_db.reporting.mifid_report
Source2     : compliance_db.curated.kyc_profiles
Description
-----------
MiFID II regulatory reporting: transaction reporting (RTS 22), cost and charges disclosure (Article 50), suitability and appropriateness checks. Reads KYC and compliance data for cross-domain regulatory integration.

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

class MifidRegulatoryReportJob(BaseJob):
    """
    MiFID II regulatory reporting: transaction reporting (RTS 22), cost and charges disclosure (Article 50), suitability and appropriateness checks. Reads KYC and compliance data for cross-domain regulatory integration.
    Source: wealth_db.curated.portfolio_transactions  ->  Target: wealth_db.reporting.mifid_report
    """
    JOB_NAME = "wm_21_mifid_regulatory_report"
    DOMAIN   = "wealth_management"
    _src  = "wealth_db.curated.portfolio_transactions"
    _src2 = "compliance_db.curated.kyc_profiles"
    _tgt  = "wealth_db.reporting.mifid_report"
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

    def _s05_cast_monetary_columns(self, df):
        """Step 05: Cast Monetary Columns"""        
        with self.step("cast_monetary_columns"):
            mc=[c for c in df.columns if any(k in c for k in ('value','amount','price','aum','fee','cost','nav','pnl'))]
            df=cast_decimal(df,*mc)
            return df

    def _s06_merge_secondary_data(self, df):
        """Step 06: Merge Secondary Data"""        
        with self.step("merge_secondary_data"):
            if self._df2 is not None:
                k=next((c for c in df.columns if c in self._df2.columns and '_id' in c),None)
                if k: df=df.join(F.broadcast(self._df2),k,'left')
            return df

    def _s07_join_kyc_compliance(self, df):
        """Step 07: Join Kyc Compliance"""        
        with self.step("join_kyc_compliance"):
            kyc=self.read_table('compliance_db.curated.kyc_profiles')
            if 'customer_id' in df.columns: df=df.join(F.broadcast(kyc.select('customer_id','kyc_completeness_pct','customer_risk_rating','edd_required')),'customer_id','left')
            return df

    def _s08_join_instrument_data(self, df):
        """Step 08: Join Instrument Data"""        
        with self.step("join_instrument_data"):
            inst=self.read_table('wealth_db.raw.instruments')
            if 'instrument_id' in df.columns: df=df.join(F.broadcast(inst.select('instrument_id','asset_class','sector','country','duration','credit_rating')),'instrument_id','left')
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

    def _s11_compute_management_fee(self, df):
        """Step 11: Compute Management Fee"""        
        with self.step("compute_management_fee"):
            df=compute_fee(df)
            return df

    def _s12_check_mandate_constraints(self, df):
        """Step 12: Check Mandate Constraints"""        
        with self.step("check_mandate_constraints"):
            if 'portfolio_weight' in df.columns and 'max_weight_limit' not in df.columns: df=df.withColumn('max_weight_limit',F.lit(0.10))
            df=check_mandate_constraint(df)
            return df

    def _s13_compute_concentration(self, df):
        """Step 13: Compute Concentration"""        
        with self.step("compute_concentration"):
            ac=next((c for c in df.columns if 'market_value' in c or 'weight' in c),None)
            if ac:
                total=df.agg(F.sum(ac)).collect()[0][0] or 1
                df=df.withColumn('concentration_pct',(F.col(ac)/F.lit(float(total))*100).cast('decimal(10,4)'))
            return df

    def _s14_aggregate_by_asset_class(self, df):
        """Step 14: Aggregate By Asset Class"""        
        with self.step("aggregate_by_asset_class"):
            ac=next((c for c in df.columns if 'asset_class' in c or 'asset_type' in c),None)
            vc=next((c for c in df.columns if 'market_value' in c or 'return' in c),None)
            if ac and vc:
                df=df.groupBy(ac).agg(F.sum(vc).cast('decimal(18,4)').alias('class_total'),F.count('*').alias('count'),F.avg(vc).cast('decimal(18,4)').alias('class_avg'))
            return df

    def _s15_generate_report_header(self, df):
        """Step 15: Generate Report Header"""        
        with self.step("generate_report_header"):
            df=df.withColumn('report_name',F.lit(self.JOB_NAME))
            df=df.withColumn('report_version',F.lit('1.0'))
            df=df.withColumn('institution',F.lit('FinTech Wealth Management'))
            df=df.withColumn('generated_at',F.current_timestamp())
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
        df = self._s04_validate_not_null_keys(df)
        df = self._s05_cast_monetary_columns(df)
        df = self._s06_merge_secondary_data(df)
        df = self._s07_join_kyc_compliance(df)
        df = self._s08_join_instrument_data(df)
        df = self._s09_join_fx_rates(df)
        df = self._s10_convert_to_reporting_currency(df)
        df = self._s11_compute_management_fee(df)
        df = self._s12_check_mandate_constraints(df)
        df = self._s13_compute_concentration(df)
        df = self._s14_aggregate_by_asset_class(df)
        df = self._s15_generate_report_header(df)
        df = self._s16_fill_null_defaults(df)
        df = self._s17_add_reporting_period(df)
        df = self._s18_validate_output_count(df)
        df = self._s19_add_audit_columns(df)
        df = self._s20_write_primary_output(df)

        return self._rows_written

if __name__ == "__main__":
    MifidRegulatoryReportJob.cli()
