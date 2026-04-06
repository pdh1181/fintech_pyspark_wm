"""shared/utils/base_job.py — Wealth Management domain base job."""
from __future__ import annotations
import argparse, time, uuid
from abc import ABC, abstractmethod
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import List, Optional
import structlog
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

log = structlog.get_logger(__name__)

def build_spark(app_name: str, env: str = "dev") -> SparkSession:
    mongo_uri = {"dev":"mongodb://localhost:27017","staging":"mongodb://mongo-staging:27017","prod":"mongodb://mongo-prod:27017"}.get(env,"mongodb://localhost:27017")
    return (SparkSession.builder.appName(app_name)
        .config("spark.serializer","org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.adaptive.enabled","true")
        .config("spark.sql.shuffle.partitions","200" if env=="prod" else "50")
        .config("spark.sql.session.timeZone","UTC")
        .config("spark.mongodb.input.uri",mongo_uri)
        .config("spark.mongodb.output.uri",mongo_uri)
        .getOrCreate())

class BaseJob(ABC):
    JOB_NAME: str = "base"; DOMAIN: str = "wealth_management"
    def __init__(self, process_date: str, env: str = "dev"):
        self.process_date = process_date; self.env = env
        self.run_id = str(uuid.uuid4()); self.spark: SparkSession = None
        self._step_num = 0; self._rows_written = 0
    @contextmanager
    def step(self, name: str):
        self._step_num += 1; n = self._step_num
        log.info("step_start", n=n, name=name, job=self.JOB_NAME); t0 = time.perf_counter()
        try: yield
        finally: log.info("step_done", n=n, name=name, elapsed_sec=round(time.perf_counter()-t0,3))
    def read_table(self, table: str) -> DataFrame:
        return self.spark.table(table)
    def write_delta(self, df: DataFrame, table: str, mode: str = "overwrite",
                    partition_cols: Optional[List[str]] = None, replace_where: Optional[str] = None) -> int:
        w = df.write.format("delta").mode(mode)
        if partition_cols: w = w.partitionBy(*partition_cols)
        if replace_where: w = w.option("replaceWhere", replace_where)
        w.saveAsTable(table); count = df.count()
        log.info("write_delta", table=table, rows=count); return count
    def write_mongo(self, df: DataFrame, collection: str) -> None:
        db, coll = collection.split(".")
        df.write.format("mongodb").mode("append").option("spark.mongodb.output.database",db).option("spark.mongodb.output.collection",coll).save()
        log.info("write_mongo", collection=collection)
    def read_mongo(self, collection: str) -> DataFrame:
        db, coll = collection.split(".")
        return self.spark.read.format("mongodb").option("spark.mongodb.input.database",db).option("spark.mongodb.input.collection",coll).load()
    @abstractmethod
    def run_steps(self) -> int: ...
    def execute(self) -> None:
        log.info("job_start", job=self.JOB_NAME, date=self.process_date, run_id=self.run_id)
        self.spark = build_spark(f"wealth_management.{self.JOB_NAME}", self.env)
        try:
            rows = self.run_steps(); log.info("job_success", job=self.JOB_NAME, rows=rows, steps=self._step_num)
        except Exception as exc:
            log.error("job_failed", job=self.JOB_NAME, error=str(exc)); raise
        finally:
            if self.spark: self.spark.stop()
    @classmethod
    def cli(cls):
        p = argparse.ArgumentParser(); p.add_argument("--date", required=True); p.add_argument("--env", default="dev")
        a = p.parse_args(); cls(process_date=a.date, env=a.env).execute()
