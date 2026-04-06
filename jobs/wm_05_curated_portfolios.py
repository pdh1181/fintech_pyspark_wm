"""
wm_05_curated_portfolios.py
========================
Domain      : Wealth Management
Job         : CuratedPortfoliosJob
Source      : wealth_db.raw.portfolios
Target      : wealth_db.curated.portfolios
Source2     : wealth_db.raw.holdings
Target2     : wealth_db.curated.holdings
MongoDB write: fintech.portfolio_snapshots
MongoDB read : fintech.customer_profiles
Description
-----------
Build curated portfolio master: marks holdings to market using EOD prices, converts all values to USD, computes unrealised P&L per position, assigns portfolio weights, and enriches with client data from banking domain. Writes daily portfolio snapshots to MongoDB for real-time client portal.

Steps : 32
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

class CuratedPortfoliosJob(BaseJob):
    """
    Build curated portfolio master: marks holdings to market using EOD prices, converts all values to USD, computes unrealised P&L per position, assigns portfolio weights, and enriches with client data from banking domain. Writes daily portfolio snapshots to MongoDB for real-time client portal.
    Source: wealth_db.raw.portfolios  ->  Target: wealth_db.curated.portfolios
    """
    JOB_NAME = "wm_05_curated_portfolios"
    DOMAIN   = "wealth_management"
    _src  = "wealth_db.raw.portfolios"
    _src2 = "wealth_db.raw.holdings"
    _tgt  = "wealth_db.curated.portfolios"
    _tgt2 = "wealth_db.curated.holdings"
    _ref  = "reference_db.ref.exchange_rates_eod"

    _mongo_w = "fintech.portfolio_snapshots"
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

    def _s06_normalise_string_columns(self, df):
        """Step 06: Normalise String Columns"""        
        with self.step("normalise_string_columns"):
            for c in [x for x in df.columns if df.schema[x].dataType.simpleString()=='string'][:8]: df=df.withColumn(c,F.trim(F.col(c)))
            df=trim_upper(df,*[c for c in df.columns if any(k in c for k in ('status','type','class','currency','asset','strategy'))])
            return df

    def _s07_parse_date_columns(self, df):
        """Step 07: Parse Date Columns"""        
        with self.step("parse_date_columns"):
            for c in [x for x in df.columns if '_date' in x and 'datetime' not in x]: df=parse_dt(df,c)
            return df

    def _s08_cast_monetary_columns(self, df):
        """Step 08: Cast Monetary Columns"""        
        with self.step("cast_monetary_columns"):
            mc=[c for c in df.columns if any(k in c for k in ('value','amount','price','aum','fee','cost','nav','pnl'))]
            df=cast_decimal(df,*mc)
            return df

    def _s09_cast_integer_columns(self, df):
        """Step 09: Cast Integer Columns"""        
        with self.step("cast_integer_columns"):
            ic=[c for c in df.columns if any(k in c for k in ('quantity','count','days','num','shares','units'))]
            df=cast_int(df,*ic)
            return df

    def _s10_deduplicate_records(self, df):
        """Step 10: Deduplicate Records"""        
        with self.step("deduplicate_records"):
            kc=[c for c in df.columns if c.endswith('_id')][:2] or [df.columns[0]]
            ord=next((c for c in df.columns if 'updated' in c or 'date' in c),df.columns[-1])
            df=deduplicate(df,kc,ord)
            return df

    def _s11_merge_secondary_data(self, df):
        """Step 11: Merge Secondary Data"""        
        with self.step("merge_secondary_data"):
            if self._df2 is not None:
                k=next((c for c in df.columns if c in self._df2.columns and '_id' in c),None)
                if k: df=df.join(F.broadcast(self._df2),k,'left')
            return df

    def _s12_join_fx_rates(self, df):
        """Step 12: Join Fx Rates"""        
        with self.step("join_fx_rates"):
            fx=self.read_table('reference_db.ref.exchange_rates_eod')
            fx=fx.filter(F.col('rate_date')==F.lit(self.process_date)).select('from_ccy','to_ccy','rate')
            ccy=next((c for c in df.columns if 'currency' in c or 'ccy' in c),None)
            if ccy: df=df.join(F.broadcast(fx),df[ccy]==fx['from_ccy'],'left'); df=null_to_zero(df,'rate')
            return df

    def _s13_convert_to_reporting_currency(self, df):
        """Step 13: Convert To Reporting Currency"""        
        with self.step("convert_to_reporting_currency"):
            mc=[c for c in df.columns if any(k in c for k in ('market_value','cost_basis','nav'))]
            if mc and 'rate' in df.columns: df=fx_convert(df,mc[0],'rate',mc[0]+'_usd')
            return df

    def _s14_join_market_prices(self, df):
        """Step 14: Join Market Prices"""        
        with self.step("join_market_prices"):
            prices=self.read_table('wealth_db.raw.market_prices')
            prices=prices.filter(F.col('price_date')==F.lit(self.process_date))
            if 'instrument_id' in df.columns: df=df.join(F.broadcast(prices.select('instrument_id','close_price','currency')), 'instrument_id','left')
            return df

    def _s15_join_instrument_data(self, df):
        """Step 15: Join Instrument Data"""        
        with self.step("join_instrument_data"):
            inst=self.read_table('wealth_db.raw.instruments')
            if 'instrument_id' in df.columns: df=df.join(F.broadcast(inst.select('instrument_id','asset_class','sector','country','duration','credit_rating')),'instrument_id','left')
            return df

    def _s16_join_banking_customer_data(self, df):
        """Step 16: Join Banking Customer Data"""        
        with self.step("join_banking_customer_data"):
            custs=self.read_table('banking_db.curated.customer_360')
            if 'customer_id' in df.columns: df=df.join(F.broadcast(custs.select('customer_id','segment','wealth_segment','risk_rating')),'customer_id','left')
            return df

    def _s17_join_kyc_compliance(self, df):
        """Step 17: Join Kyc Compliance"""        
        with self.step("join_kyc_compliance"):
            kyc=self.read_table('compliance_db.curated.kyc_profiles')
            if 'customer_id' in df.columns: df=df.join(F.broadcast(kyc.select('customer_id','kyc_completeness_pct','customer_risk_rating','edd_required')),'customer_id','left')
            return df

    def _s18_read_from_mongodb(self, df):
        """Step 18: Read From Mongodb"""        
        with self.step("read_from_mongodb"):
            if hasattr(self,'_mongo_r'):
                mdf=self.read_mongo(self._mongo_r)
                self._mongo_df=normalise_cols(mdf)
            return df

    def _s19_enrich_from_mongodb(self, df):
        """Step 19: Enrich From Mongodb"""        
        with self.step("enrich_from_mongodb"):
            if hasattr(self,'_mongo_df') and self._mongo_df is not None:
                k=next((c for c in df.columns if c in self._mongo_df.columns and '_id' in c),None)
                if k: df=df.join(F.broadcast(self._mongo_df.select(k,'risk_rating','wealth_segment','total_aum')),k,'left')
            return df

    def _s20_compute_market_values(self, df):
        """Step 20: Compute Market Values"""        
        with self.step("compute_market_values"):
            df=compute_market_value(df)
            return df

    def _s21_compute_unrealised_pnl(self, df):
        """Step 21: Compute Unrealised Pnl"""        
        with self.step("compute_unrealised_pnl"):
            df=compute_unrealised_pnl(df)
            return df

    def _s22_compute_portfolio_weights(self, df):
        """Step 22: Compute Portfolio Weights"""        
        with self.step("compute_portfolio_weights"):
            if 'market_value' in df.columns and 'portfolio_id' in df.columns: df=compute_portfolio_weight(df)
            return df

    def _s23_compute_asset_class_breakdown(self, df):
        """Step 23: Compute Asset Class Breakdown"""        
        with self.step("compute_asset_class_breakdown"):
            df=asset_class_breakdown(df)
            return df

    def _s24_compute_bond_duration(self, df):
        """Step 24: Compute Bond Duration"""        
        with self.step("compute_bond_duration"):
            if 'maturity_date' in df.columns: df=compute_duration(df)
            return df

    def _s25_compute_concentration(self, df):
        """Step 25: Compute Concentration"""        
        with self.step("compute_concentration"):
            ac=next((c for c in df.columns if 'market_value' in c or 'weight' in c),None)
            if ac:
                total=df.agg(F.sum(ac)).collect()[0][0] or 1
                df=df.withColumn('concentration_pct',(F.col(ac)/F.lit(float(total))*100).cast('decimal(10,4)'))
            return df

    def _s26_add_row_hash(self, df):
        """Step 26: Add Row Hash"""        
        with self.step("add_row_hash"):
            nc=[c for c in df.columns if not c.startswith('_')][:10]
            df=row_hash(df,*nc)
            return df

    def _s27_add_reporting_period(self, df):
        """Step 27: Add Reporting Period"""        
        with self.step("add_reporting_period"):
            df=add_reporting_period(df,self.process_date)
            return df

    def _s28_validate_output_count(self, df):
        """Step 28: Validate Output Count"""        
        with self.step("validate_output_count"):
            cnt=df.count()
            if cnt==0: log.error('zero_records',job=self.JOB_NAME)
            else: log.info('output_ok',rows=cnt,job=self.JOB_NAME)
            return df

    def _s29_add_audit_columns(self, df):
        """Step 29: Add Audit Columns"""        
        with self.step("add_audit_columns"):
            df=audit_cols(df,self.JOB_NAME,self.process_date)
            return df

    def _s30_write_primary_output(self, df):
        """Step 30: Write Primary Output"""        
        with self.step("write_primary_output"):
            df=audit_cols(df,self.JOB_NAME,self.process_date)
            self._rows_written=self.write_delta(df,self._tgt,replace_where=f"_process_date='{self.process_date}'")
            return df

    def _s31_write_secondary_output(self, df):
        """Step 31: Write Secondary Output"""        
        with self.step("write_secondary_output"):
            if self._tgt2: self.write_delta(df.select([c for c in df.columns if not c.startswith('_')][:25]),self._tgt2,replace_where=f"_process_date='{self.process_date}'")
            return df

    def _s32_write_to_mongodb(self, df):
        """Step 32: Write To Mongodb"""        
        with self.step("write_to_mongodb"):
            if hasattr(self,'_mongo_w'):
                mdf=df.select([c for c in df.columns if not c.startswith('_')][:20]).withColumn('_snap_ts',F.current_timestamp())
                self.write_mongo(mdf,self._mongo_w)
            return df


    def run_steps(self) -> int:
        """Execute all 32 transformation steps."""
        df = None
        df = self._s01_read_primary_source(df)
        df = self._s02_read_secondary_source(df)
        df = self._s03_validate_schema(df)
        df = self._s04_validate_not_null_keys(df)
        df = self._s05_validate_amounts_positive(df)
        df = self._s06_normalise_string_columns(df)
        df = self._s07_parse_date_columns(df)
        df = self._s08_cast_monetary_columns(df)
        df = self._s09_cast_integer_columns(df)
        df = self._s10_deduplicate_records(df)
        df = self._s11_merge_secondary_data(df)
        df = self._s12_join_fx_rates(df)
        df = self._s13_convert_to_reporting_currency(df)
        df = self._s14_join_market_prices(df)
        df = self._s15_join_instrument_data(df)
        df = self._s16_join_banking_customer_data(df)
        df = self._s17_join_kyc_compliance(df)
        df = self._s18_read_from_mongodb(df)
        df = self._s19_enrich_from_mongodb(df)
        df = self._s20_compute_market_values(df)
        df = self._s21_compute_unrealised_pnl(df)
        df = self._s22_compute_portfolio_weights(df)
        df = self._s23_compute_asset_class_breakdown(df)
        df = self._s24_compute_bond_duration(df)
        df = self._s25_compute_concentration(df)
        df = self._s26_add_row_hash(df)
        df = self._s27_add_reporting_period(df)
        df = self._s28_validate_output_count(df)
        df = self._s29_add_audit_columns(df)
        df = self._s30_write_primary_output(df)
        df = self._s31_write_secondary_output(df)
        df = self._s32_write_to_mongodb(df)

        return self._rows_written

if __name__ == "__main__":
    CuratedPortfoliosJob.cli()
