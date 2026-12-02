# -*- coding: utf-8 -*-
"""将 ADS 结果导出到 MySQL，供 FineBI 连接。

示例：
  spark-submit --jars mysql-connector-java-8.0.30.jar \
    spark/jobs/export_ads_mysql.py --db retail_dw --dt 2026-09-30 \
    --url jdbc:mysql://127.0.0.1:3306/retail_bi --user bi --password '******'
"""
import argparse
import sys
from pathlib import Path

THIS_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(THIS_DIR.parent))

from common.session import build_spark

TABLE_COLUMNS = {
    "ads_daily_operation_metrics": [
        "stat_date", "pay_amount", "pay_order_cnt", "pay_user_cnt", "pay_item_qty",
        "avg_order_value", "avg_user_value", "refund_amount", "net_receipt_amount",
        "new_pay_user_cnt", "old_pay_user_cnt", "old_pay_user_ratio",
    ],
    "ads_region_daily": [
        "stat_date", "province", "pay_amount", "pay_order_cnt", "pay_user_cnt", "pay_item_qty",
    ],
    "ads_category_daily": ["stat_date", "category", "pay_amount", "pay_item_qty"],
    "ads_region_category_daily": [
        "stat_date", "province", "category", "pay_amount", "pay_item_qty",
    ],
    "ads_user_pay_daily": [
        "stat_date", "user_id", "pay_amount", "pay_order_cnt", "pay_item_qty", "first_pay_date",
    ],
}


def run(spark, db, dt, url, user, password):
    date_columns = {"stat_date", "first_pay_date"}
    for table, columns in TABLE_COLUMNS.items():
        select_exprs = [
            "TO_DATE(%s) AS %s" % (c, c) if c in date_columns else c
            for c in columns
        ]
        df = spark.sql(
            "SELECT %s FROM %s.%s WHERE dt = '%s'"
            % (", ".join(select_exprs), db, table, dt)
        )
        (
            df.write.format("jdbc")
            .option("url", url)
            .option("dbtable", table)
            .option("user", user)
            .option("password", password)
            .option("driver", "com.mysql.cj.jdbc.Driver")
            .option("truncate", "true")
            .mode("append")
            .save()
        )
        print("[EXPORT] %-32s %d rows -> MySQL" % (table, df.count()))


def main():
    parser = argparse.ArgumentParser(description="Export ADS tables to MySQL")
    parser.add_argument("--db", default="retail_dw")
    parser.add_argument("--dt", default="2026-09-30")
    parser.add_argument("--local", action="store_true")
    parser.add_argument("--workdir", default=None)
    parser.add_argument("--url", required=True)
    parser.add_argument("--user", required=True)
    parser.add_argument("--password", required=True)
    args = parser.parse_args()

    spark = build_spark("export_ads_%s" % args.dt, local=args.local, workdir=args.workdir)
    run(spark, args.db, args.dt, args.url, args.user, args.password)
    spark.stop()


if __name__ == "__main__":
    main()