# -*- coding: utf-8 -*-
"""DWS 轻度汇总层：日期×用户、日期×省份×品类、每日退款。"""
import sys
from pathlib import Path

THIS_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(THIS_DIR.parent))

from common.cli import parse_args
from common.session import build_spark


def run(spark, db, dt):
    pay = spark.sql("""
        SELECT p.payment_id, p.order_id, p.payment_amount,
               o.user_id, o.province,
               date_format(p.payment_time, 'yyyy-MM-dd') AS stat_date
        FROM {db}.dwd_fact_payment p
        JOIN {db}.dwd_fact_order o ON p.order_id = o.order_id
        WHERE p.payment_status = 'SUCCESS'
    """.format(db=db)).cache()
    pay.createOrReplaceTempView("v_pay")

    spark.sql("""
        CREATE OR REPLACE TEMP VIEW v_pay_item_qty AS
        SELECT order_id, SUM(quantity) AS qty
        FROM {db}.dwd_fact_order_item
        GROUP BY order_id
    """.format(db=db))

    spark.sql("""
        CREATE OR REPLACE TEMP VIEW v_first_pay AS
        SELECT user_id, MIN(stat_date) AS first_pay_date
        FROM v_pay
        GROUP BY user_id
    """)

    spark.sql("""
        INSERT OVERWRITE TABLE {db}.dws_user_pay_daily PARTITION (dt = '{dt}')
        SELECT a.stat_date, a.user_id, a.pay_amount, a.pay_order_cnt, a.pay_item_qty,
               f.first_pay_date, current_timestamp()
        FROM (
            SELECT p.stat_date,
                   p.user_id,
                   SUM(p.payment_amount) AS pay_amount,
                   COUNT(DISTINCT p.order_id) AS pay_order_cnt,
                   SUM(COALESCE(q.qty, 0)) AS pay_item_qty
            FROM v_pay p
            LEFT JOIN v_pay_item_qty q ON p.order_id = q.order_id
            GROUP BY p.stat_date, p.user_id
        ) a
        JOIN v_first_pay f ON a.user_id = f.user_id
    """.format(db=db, dt=dt))

    spark.sql("""
        INSERT OVERWRITE TABLE {db}.dws_region_category_pay_daily PARTITION (dt = '{dt}')
        SELECT p.stat_date,
               p.province,
               COALESCE(pr.category, 'UNKNOWN') AS category,
               SUM(i.line_amount) AS pay_amount,
               SUM(i.quantity) AS pay_item_qty,
               current_timestamp()
        FROM v_pay p
        JOIN {db}.dwd_fact_order_item i ON p.order_id = i.order_id
        LEFT JOIN (
            SELECT product_id, category
            FROM {db}.dwd_dim_product
            WHERE dt = '{dt}'
        ) pr ON i.product_id = pr.product_id
        GROUP BY p.stat_date, p.province, COALESCE(pr.category, 'UNKNOWN')
    """.format(db=db, dt=dt))

    spark.sql("""
        INSERT OVERWRITE TABLE {db}.dws_refund_daily PARTITION (dt = '{dt}')
        SELECT date_format(refund_time, 'yyyy-MM-dd') AS stat_date,
               SUM(refund_amount) AS refund_amount,
               COUNT(1) AS refund_cnt,
               COUNT(DISTINCT order_id) AS refund_order_cnt,
               current_timestamp()
        FROM {db}.dwd_fact_refund
        WHERE refund_status = 'SUCCESS'
        GROUP BY date_format(refund_time, 'yyyy-MM-dd')
    """.format(db=db, dt=dt))

    pay.unpersist()

    counts = {
        "dws_user_pay_daily": spark.table("%s.dws_user_pay_daily" % db).where("dt = '%s'" % dt).count(),
        "dws_region_category_pay_daily": spark.table("%s.dws_region_category_pay_daily" % db).where("dt = '%s'" % dt).count(),
        "dws_refund_daily": spark.table("%s.dws_refund_daily" % db).where("dt = '%s'" % dt).count(),
    }
    for table, cnt in counts.items():
        print("[DWS] %-32s %d" % (table, cnt))
    return counts


def main():
    args = parse_args("Build DWS layer")
    spark = build_spark("dws_%s" % args.dt, local=args.local, workdir=args.workdir)
    run(spark, args.db, args.dt)
    spark.stop()


if __name__ == "__main__":
    main()