# -*- coding: utf-8 -*-
"""去重逻辑单元测试：最新记录保留、同时间冲突隔离、完全相同重复去重。"""
import shutil
import sys
from pathlib import Path

from pyspark.sql import functions as F

THIS_DIR = Path(__file__).resolve().parent
ROOT = THIS_DIR.parents[1]
sys.path.insert(0, str(ROOT / "spark"))

from common.dedup import deduplicate
from common.session import build_spark


def main():
    workdir = ROOT / "_local_dedup_test"
    if workdir.exists():
        shutil.rmtree(workdir)
    spark = build_spark("dedup_test", local=True, workdir=str(workdir))

    rows = [
        (1, "A", 100, "2026-07-01 10:00:00"),
        (1, "A", 100, "2026-07-01 10:00:00"),
        (1, "B", 200, "2026-07-02 10:00:00"),
        (2, "C", 300, "2026-07-01 10:00:00"),
        (2, "D", 400, "2026-07-01 10:00:00"),
        (3, "E", 500, "2026-07-01 10:00:00"),
        (3, "E", 500, "2026-07-01 10:00:00"),
    ]
    df = spark.createDataFrame(rows, ["order_id", "status", "amount", "update_time"])
    df = df.withColumn("update_time", F.to_timestamp("update_time", "yyyy-MM-dd HH:mm:ss"))

    result = deduplicate(df, "order_id", "update_time",
                         ["status", "amount", "update_time"]).cache()
    kept = result.where("_rn = 1 AND _conflict = 0").orderBy("order_id")
    print("[TEST] 去重后保留记录:")
    kept.select("order_id", "status", "amount", "update_time", "_dup_cnt", "_conflict").show(truncate=False)

    assert kept.count() == 2, "应保留 order_id=1 的最新记录和 order_id=3 的一条记录"
    row1 = kept.where("order_id = 1").collect()[0]
    assert row1.status == "B" and float(row1.amount) == 200.0, "应保留 update_time 最新的记录"

    conflict2 = result.where("order_id = 2 AND _conflict = 1").count()
    assert conflict2 == 2, "同一 update_time 内容冲突应整组隔离"

    row3 = kept.where("order_id = 3").collect()[0]
    assert row3["_dup_cnt"] == 2 and row3["_conflict"] == 0, "完全相同重复应去重且不隔离"

    print("[TEST] PASS: 最新记录保留 / 同时间冲突隔离 / 相同内容去重")
    spark.stop()
    shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    main()