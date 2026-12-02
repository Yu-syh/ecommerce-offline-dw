# -*- coding: utf-8 -*-
"""SparkSession 构建：集群模式读取 hive-site.xml，本地模式使用内置 Hive + Derby。"""
import os
from pathlib import Path

from pyspark.sql import SparkSession

REPO_ROOT = Path(__file__).resolve().parents[2]


def _as_uri(path: Path) -> str:
    return path.resolve().as_uri()


def build_spark(app_name: str = "retail_dw", local: bool = False,
                workdir: str = None, shuffle_partitions: int = None) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "Asia/Shanghai")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.parquet.writeLegacyFormat", "false")
        .config("spark.hadoop.hive.exec.dynamic.partition", "true")
        .config("spark.hadoop.hive.exec.dynamic.partition.mode", "nonstrict")
        .enableHiveSupport()
    )

    if local:
        wd = Path(workdir).resolve() if workdir else (REPO_ROOT / "_local")
        (wd / "warehouse").mkdir(parents=True, exist_ok=True)
        (wd / "derby").mkdir(parents=True, exist_ok=True)
        builder.master("local[4]")
        builder.config("spark.sql.warehouse.dir", _as_uri(wd / "warehouse"))
        builder.config(
            "spark.driver.extraJavaOptions",
            "-Dderby.system.home=%s" % (wd / "derby").as_posix(),
        )
        builder.config("spark.sql.shuffle.partitions", str(shuffle_partitions or 8))
        builder.config("spark.default.parallelism", str(shuffle_partitions or 8))

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark