# -*- coding: utf-8 -*-
"""主键去重：按 update_time 取最新；相同 update_time 且内容冲突时整组隔离。"""
from pyspark.sql import DataFrame, functions as F, Window


def deduplicate(df: DataFrame, pk: str, update_col: str = "update_time",
                compare_cols=None) -> DataFrame:
    """
    返回增加以下辅助列的 DataFrame：
      _rn        按 update_col 倒序的行号，1 为最新
      _dup_cnt   该主键的原始记录数
      _conflict  1 表示同一主键、同一更新时间存在内容冲突，整组需隔离
    调用方应保留 `_rn = 1 AND _conflict = 0` 的记录。
    """
    compare_cols = compare_cols or []

    window = Window.partitionBy(pk).orderBy(F.col(update_col).desc_nulls_last())
    ranked = df.withColumn("_rn", F.row_number().over(window))

    dup = df.groupBy(pk).agg(F.count(F.lit(1)).alias("_dup_cnt"))
    ranked = ranked.join(dup, on=pk, how="left")

    if compare_cols:
        normalized = [
            F.coalesce(F.col(c).cast("string"), F.lit("<NULL>")) for c in compare_cols
        ]
        content_hash = F.md5(F.concat_ws("\u0001", *normalized))
        conflict = (
            df.groupBy(pk, update_col)
            .agg(
                F.count(F.lit(1)).alias("_cnt"),
                F.min(content_hash).alias("_min_hash"),
                F.max(content_hash).alias("_max_hash"),
            )
            .where("_cnt > 1 AND _min_hash <> _max_hash")
            .select(pk)
            .withColumn("_conflict", F.lit(1))
        )
        ranked = ranked.join(conflict, on=pk, how="left")
        ranked = ranked.withColumn("_conflict", F.coalesce(F.col("_conflict"), F.lit(0)))
    else:
        ranked = ranked.withColumn("_conflict", F.lit(0))

    return ranked