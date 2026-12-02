# -*- coding: utf-8 -*-
"""ADS 应用层：92 天经营指标、地区/品类分析、日期×用户去重数据源。"""
import sys
from pathlib import Path

THIS_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(THIS_DIR.parent))

from common.cli import parse_args
from common.session import build_spark

START_DATE = "2026-07-01"
END_DATE = "2026-09-30"


def run(spark, db, dt):
    spark.sql("""
        CREATE OR REPLACE TEMP VIEW v_date_spine AS
        SELECT date_format(d, 'yyyy-MM-dd') AS stat_date
        FROM (
            SELECT explode(sequence(to_date('{start}'), to_date('{end}'), interval 1 day)) AS d
        )
    """.format(start=START_DATE, end=END_DATE))

    spark.sql("""
        CREATE OR REPLACE TEMP VIEW v_pay_daily AS
        SELECT stat_date,
               SUM(pay_amount) AS pay_amount,
               SUM(pay_order_cnt) AS pay_order_cnt,
               COUNT(DISTINCT user_id) AS pay_user_cnt,
               SUM(pay_item_qty) AS pay_item_qty,
               SUM(CASE WHEN first_pay_date = stat_date THEN 1 ELSE 0 END) AS new_pay_user_cnt
        FROM {db}.dws_user_pay_daily
        WHERE dt = '{dt}'
        GROUP BY stat_date
    """.format(db=db, dt=dt))

    spark.sql("""
        CREATE OR REPLACE TEMP VIEW v_refund_daily AS
        SELECT stat_date, SUM(refund_amount) AS refund_amount
        FROM {db}.dws_refund_daily
        WHERE dt = '{dt}'
        GROUP BY stat_date
    """.format(db=db, dt=dt))

    spark.sql("""
        INSERT OVERWRITE TABLE {db}.ads_daily_operation_metrics PARTITION (dt = '{dt}')
        SELECT d.stat_date,
               CAST(COALESCE(p.pay_amount, 0) AS DECIMAL(18,2)) AS pay_amount,
               CAST(COALESCE(p.pay_order_cnt, 0) AS BIGINT) AS pay_order_cnt,
               CAST(COALESCE(p.pay_user_cnt, 0) AS BIGINT) AS pay_user_cnt,
               CAST(COALESCE(p.pay_item_qty, 0) AS BIGINT) AS pay_item_qty,
               CASE WHEN COALESCE(p.pay_order_cnt, 0) = 0 THEN NULL
                    ELSE CAST(p.pay_amount / p.pay_order_cnt AS DECIMAL(18,4)) END AS avg_order_value,
               CASE WHEN COALESCE(p.pay_user_cnt, 0) = 0 THEN NULL
                    ELSE CAST(p.pay_amount / p.pay_user_cnt AS DECIMAL(18,4)) END AS avg_user_value,
               CAST(COALESCE(r.refund_amount, 0) AS DECIMAL(18,2)) AS refund_amount,
               CAST(COALESCE(p.pay_amount, 0) - COALESCE(r.refund_amount, 0) AS DECIMAL(18,2)) AS net_receipt_amount,
               CAST(COALESCE(p.new_pay_user_cnt, 0) AS BIGINT) AS new_pay_user_cnt,
               CAST(COALESCE(p.pay_user_cnt, 0) - COALESCE(p.new_pay_user_cnt, 0) AS BIGINT) AS old_pay_user_cnt,
               CASE WHEN COALESCE(p.pay_user_cnt, 0) = 0 THEN NULL
                    ELSE CAST((p.pay_user_cnt - p.new_pay_user_cnt) / p.pay_user_cnt AS DECIMAL(18,4)) END AS old_pay_user_ratio,
               current_timestamp() AS etl_time
        FROM v_date_spine d
        LEFT JOIN v_pay_daily p ON d.stat_date = p.stat_date
        LEFT JOIN v_refund_daily r ON d.stat_date = r.stat_date
    """.format(db=db, dt=dt))

    spark.sql("""
        CREATE OR REPLACE TEMP VIEW v_pay_order AS
        SELECT p.payment_date AS stat_date,
               o.province,
               p.order_id,
               p.payment_amount,
               o.user_id
        FROM {db}.dwd_fact_payment p
        JOIN {db}.dwd_fact_order o ON p.order_id = o.order_id
        WHERE p.payment_status = 'SUCCESS'
    """.format(db=db))

    spark.sql("""
        CREATE OR REPLACE TEMP VIEW v_order_item_qty AS
        SELECT order_id, SUM(quantity) AS qty
        FROM {db}.dwd_fact_order_item
        GROUP BY order_id
    """.format(db=db))

    spark.sql("""
        INSERT OVERWRITE TABLE {db}.ads_region_daily PARTITION (dt = '{dt}')
        SELECT r.stat_date,
               r.province,
               CAST(SUM(r.payment_amount) AS DECIMAL(18,2)) AS pay_amount,
               COUNT(DISTINCT r.order_id) AS pay_order_cnt,
               COUNT(DISTINCT r.user_id) AS pay_user_cnt,
               CAST(SUM(COALESCE(q.qty, 0)) AS BIGINT) AS pay_item_qty,
               current_timestamp()
        FROM v_pay_order r
        LEFT JOIN v_order_item_qty q ON r.order_id = q.order_id
        GROUP BY r.stat_date, r.province
    """.format(db=db, dt=dt))

    spark.sql("""
        INSERT OVERWRITE TABLE {db}.ads_category_daily PARTITION (dt = '{dt}')
        SELECT p.payment_date AS stat_date,
               COALESCE(pr.category, 'UNKNOWN') AS category,
               CAST(SUM(i.line_amount) AS DECIMAL(18,2)) AS pay_amount,
               CAST(SUM(i.quantity) AS BIGINT) AS pay_item_qty,
               current_timestamp()
        FROM {db}.dwd_fact_payment p
        JOIN {db}.dwd_fact_order_item i ON p.order_id = i.order_id
        LEFT JOIN (
            SELECT product_id, category
            FROM {db}.dwd_dim_product
            WHERE dt = '{dt}'
        ) pr ON i.product_id = pr.product_id
        WHERE p.payment_status = 'SUCCESS'
        GROUP BY p.payment_date, COALESCE(pr.category, 'UNKNOWN')
    """.format(db=db, dt=dt))

    spark.sql("""
        INSERT OVERWRITE TABLE {db}.ads_region_category_daily PARTITION (dt = '{dt}')
        SELECT p.payment_date AS stat_date,
               o.province,
               COALESCE(pr.category, 'UNKNOWN') AS category,
               CAST(SUM(i.line_amount) AS DECIMAL(18,2)) AS pay_amount,
               CAST(SUM(i.quantity) AS BIGINT) AS pay_item_qty,
               current_timestamp()
        FROM {db}.dwd_fact_payment p
        JOIN {db}.dwd_fact_order o ON p.order_id = o.order_id
        JOIN {db}.dwd_fact_order_item i ON p.order_id = i.order_id
        LEFT JOIN (
            SELECT product_id, category
            FROM {db}.dwd_dim_product
            WHERE dt = '{dt}'
        ) pr ON i.product_id = pr.product_id
        WHERE p.payment_status = 'SUCCESS'
        GROUP BY p.payment_date, o.province, COALESCE(pr.category, 'UNKNOWN')
    """.format(db=db, dt=dt))

    spark.sql("""
        INSERT OVERWRITE TABLE {db}.ads_user_pay_daily PARTITION (dt = '{dt}')
        SELECT stat_date, user_id, pay_amount, pay_order_cnt, pay_item_qty,
               first_pay_date, current_timestamp()
        FROM {db}.dws_user_pay_daily
        WHERE dt = '{dt}'
    """.format(db=db, dt=dt))

    counts = {
        "ads_daily_operation_metrics": spark.table("%s.ads_daily_operation_metrics" % db).where("dt = '%s'" % dt).count(),
        "ads_region_daily": spark.table("%s.ads_region_daily" % db).where("dt = '%s'" % dt).count(),
        "ads_category_daily": spark.table("%s.ads_category_daily" % db).where("dt = '%s'" % dt).count(),
        "ads_region_category_daily": spark.table("%s.ads_region_category_daily" % db).where("dt = '%s'" % dt).count(),
        "ads_user_pay_daily": spark.table("%s.ads_user_pay_daily" % db).where("dt = '%s'" % dt).count(),
    }
    for table, cnt in counts.items():
        print("[ADS] %-32s %d" % (table, cnt))
    return counts


def main():
    args = parse_args("Build ADS layer")
    spark = build_spark("ads_%s" % args.dt, local=args.local, workdir=args.workdir)
    run(spark, args.db, args.dt)
    spark.stop()


if __name__ == "__main__":
    main()