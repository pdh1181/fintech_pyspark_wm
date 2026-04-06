"""dags/wealth_management_dag.py"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
ARGS={"owner":"wealth-eng","retries":2,"retry_delay":timedelta(minutes=5)}
CONF={"spark.sql.shuffle.partitions":"200"}
with DAG("wealth_management_pipeline",default_args=ARGS,schedule_interval="0 5 * * 1-5",
         start_date=datetime(2024,1,1),catchup=False,tags=["wealth","portfolio"]) as dag:
    def J(n): return SparkSubmitOperator(task_id=n,application=f"jobs/{n}.py",
        application_args=["--date","{{ ds }}","--env","prod"],conf=CONF)
    t01=J("wm_01_ingest_raw_portfolios"); t02=J("wm_02_ingest_raw_benchmarks")
    t03=J("wm_03_ingest_market_prices"); t04=J("wm_04_ingest_portfolio_transactions")
    t05=J("wm_05_curated_portfolios"); t06=J("wm_06_curated_benchmarks")
    t07=J("wm_07_curated_instruments"); t08=J("wm_08_curated_fees")
    t09=J("wm_09_curated_transactions"); t10=J("wm_10_rebalance_signals")
    t11=J("wm_11_client_360"); t12=J("wm_12_daily_performance")
    t13=J("wm_13_asset_allocation"); t14=J("wm_14_portfolio_analytics")
    t15=J("wm_15_performance_attribution"); t16=J("wm_16_risk_analytics")
    t17=J("wm_17_fee_analytics"); t18=J("wm_18_mandate_compliance")
    t19=J("wm_19_esg_analytics"); t20=J("wm_20_client_report")
    t21=J("wm_21_mifid_regulatory_report")
    [t01,t02,t03] >> t05; t02 >> t06; [t03,t01] >> t07
    t05 >> [t08,t09,t10,t11,t12,t13]
    [t12,t13] >> t14; [t12,t06] >> t15; t14 >> t16
    t08 >> t17; t13 >> t18; [t05,t07] >> t19
    [t11,t15,t17] >> t20; t05 >> t21
