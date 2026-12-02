# -*- coding: utf-8 -*-
"""数据质量校验：行数、主键、金额一致性、退款上限、指标勾稽与幂等。"""
import sys
from decimal import Decimal
from pathlib import Path

from pyspark.sql import Row

THIS_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(THIS_DIR.parent))

from common.cli import parse_args
from common.session import build_spark
from common.sql_utils import scalar

EXPECTED_ROWS = {
    "users": 3000,
    "products": 120,
    "orders": 12000,
    "order_items": 21172,
    "payments": 11345,
    "refunds": 1157,
}


def _amount(value):
    if value is None:
        return Decimal("0.00")
    return Decimal(str(value)).quantize(Decimal("0.01"))


def run(spark, db, dt):
    checks = []

    def add(name, expected, actual, passed, detail=""):
        checks.append({
            "check_name": name,
            "expected_value": str(expected),
            "actual_value": str(actual),
            "status": "PASS" if passed else "FAIL",
            "detail": detail,
        })

    def add_amount(name, expected, actual, detail=""):
        add(name, _amount(expected), _amount(actual),
            abs(_amount(expected) - _amount(actual)) <= Decimal("0.01"), detail)

    def add_equal(name, expected, actual, detail=""):
        add(name, expected, actual, str(expected) == str(actual), detail)

    # 1. ODS 行数
    for table, expected in EXPECTED_ROWS.items():
        actual = scalar(spark, "SELECT COUNT(1) FROM %s.ods_%s WHERE dt = '%s'" % (db, table, dt))
        add_equal("ODS 行数-%s" % table, expected, actual, "MySQL 源表行数")

    # 2. DWD 行数
    dwd_expected = {
        "dwd_dim_user": 3000,
        "dwd_dim_product": 120,
        "dwd_fact_order": 12000,
        "dwd_fact_order_item": 21172,
        "dwd_fact_payment": 11345,
        "dwd_fact_refund": 1157,
    }
    for table, expected in dwd_expected.items():
        actual = scalar(spark, "SELECT COUNT(1) FROM %s.%s" % (db, table))
        add_equal("DWD 行数-%s" % table, expected, actual, "清洗去重后应等于源表")

    quarantine = scalar(spark, "SELECT COUNT(1) FROM %s.dwd_quarantine WHERE dt = '%s'" % (db, dt))
    add_equal("DWD 异常隔离行数", 0, quarantine, "本次样例无脏数据")

    # 3. 主键唯一性
    for table, pk in [("dwd_dim_user", "user_id"), ("dwd_dim_product", "product_id"),
                      ("dwd_fact_order", "order_id"), ("dwd_fact_order_item", "item_id"),
                      ("dwd_fact_payment", "payment_id"), ("dwd_fact_refund", "refund_id")]:
        dup = scalar(spark, "SELECT COUNT(1) - COUNT(DISTINCT %s) FROM %s.%s" % (pk, db, table))
        add_equal("主键唯一-%s" % table, 0, dup, "按主键去重后不应有重复")

    # 4. 订单金额 = 明细金额之和
    bad_order_amount = scalar(spark, """
        SELECT COUNT(1) FROM (
            SELECT o.order_id
            FROM {db}.dwd_fact_order o
            LEFT JOIN {db}.dwd_fact_order_item i ON o.order_id = i.order_id
            GROUP BY o.order_id, o.order_amount
            HAVING ABS(o.order_amount - COALESCE(SUM(i.line_amount), 0)) > 0.01
        ) t
    """.format(db=db))
    add_equal("订单金额与明细汇总一致", 0, bad_order_amount, "逐单校验 order_amount = sum(line_amount)")

    # 5. 成功支付金额 = 订单金额
    bad_payment = scalar(spark, """
        SELECT COUNT(1)
        FROM {db}.dwd_fact_payment p
        JOIN {db}.dwd_fact_order o ON p.order_id = o.order_id
        WHERE p.payment_status = 'SUCCESS'
          AND ABS(p.payment_amount - o.order_amount) > 0.01
    """.format(db=db))
    add_equal("成功支付金额与订单金额一致", 0, bad_payment, "每单最多一笔成功支付")

    # 6. 累计成功退款不超过订单金额
    refund_over_order = scalar(spark, """
        SELECT COUNT(1) FROM (
            SELECT r.order_id, SUM(r.refund_amount) AS refund_sum
            FROM {db}.dwd_fact_refund r
            WHERE r.refund_status = 'SUCCESS'
            GROUP BY r.order_id
        ) r
        JOIN {db}.dwd_fact_order o ON r.order_id = o.order_id
        WHERE r.refund_sum > o.order_amount + 0.01
    """.format(db=db))
    add_equal("累计退款不超过订单金额", 0, refund_over_order, "多次部分退款累计上限")

    # 7. 累计成功退款不超过成功支付金额
    refund_over_pay = scalar(spark, """
        SELECT COUNT(1) FROM (
            SELECT r.order_id, SUM(r.refund_amount) AS refund_sum
            FROM {db}.dwd_fact_refund r
            WHERE r.refund_status = 'SUCCESS'
            GROUP BY r.order_id
        ) r
        JOIN (
            SELECT order_id, SUM(payment_amount) AS pay_sum
            FROM {db}.dwd_fact_payment
            WHERE payment_status = 'SUCCESS'
            GROUP BY order_id
        ) p ON r.order_id = p.order_id
        WHERE r.refund_sum > p.pay_sum + 0.01
    """.format(db=db))
    add_equal("累计退款不超过成功支付金额", 0, refund_over_pay, "退款上限")

    # 8. 退款明细归属
    refund_orphan = scalar(spark, """
        SELECT COUNT(1)
        FROM {db}.dwd_fact_refund r
        LEFT JOIN {db}.dwd_fact_order_item i
          ON r.item_id = i.item_id AND r.order_id = i.order_id
        WHERE i.item_id IS NULL
    """.format(db=db))
    add_equal("退款明细归属正确", 0, refund_orphan, "refund.item_id 必须属于同一订单")

    # 9. ADS 日期完整性
    days = scalar(spark, "SELECT COUNT(1) FROM %s.ads_daily_operation_metrics WHERE dt = '%s'" % (db, dt))
    add_equal("ADS 日期行数", 92, days, "2026-07-01 至 2026-09-30")
    min_day, max_day = spark.sql(
        "SELECT MIN(stat_date), MAX(stat_date) FROM %s.ads_daily_operation_metrics WHERE dt = '%s'" % (db, dt)
    ).collect()[0]
    add_equal("ADS 起始日期", "2026-07-01", min_day)
    add_equal("ADS 结束日期", "2026-09-30", max_day)
    continuity = scalar(spark, """
        SELECT DATEDIFF(TO_DATE(MAX(stat_date)), TO_DATE(MIN(stat_date))) + 1
        FROM {db}.ads_daily_operation_metrics WHERE dt = '{dt}'
    """.format(db=db, dt=dt))
    add_equal("ADS 日期连续天数", 92, continuity, "无缺失日期")

    # 10. 指标勾稽
    success_pay = scalar(spark, """
        SELECT ROUND(SUM(payment_amount), 2) FROM {db}.dwd_fact_payment
        WHERE payment_status = 'SUCCESS'
    """.format(db=db))
    success_refund = scalar(spark, """
        SELECT ROUND(SUM(refund_amount), 2) FROM {db}.dwd_fact_refund
        WHERE refund_status = 'SUCCESS'
    """.format(db=db))
    ads_pay = scalar(spark, "SELECT ROUND(SUM(pay_amount), 2) FROM %s.ads_daily_operation_metrics WHERE dt = '%s'" % (db, dt))
    ads_refund = scalar(spark, "SELECT ROUND(SUM(refund_amount), 2) FROM %s.ads_daily_operation_metrics WHERE dt = '%s'" % (db, dt))
    add_amount("ADS 支付金额勾稽", success_pay, ads_pay, "ADS 合计 = DWD 成功支付合计")
    add_amount("ADS 退款金额勾稽", success_refund, ads_refund, "ADS 合计 = DWD 成功退款合计")

    dws_pay = scalar(spark, "SELECT ROUND(SUM(pay_amount), 2) FROM %s.dws_user_pay_daily WHERE dt = '%s'" % (db, dt))
    add_amount("DWS 支付金额勾稽", success_pay, dws_pay, "DWS 合计 = DWD 成功支付合计")

    region_pay = scalar(spark, "SELECT ROUND(SUM(pay_amount), 2) FROM %s.ads_region_daily WHERE dt = '%s'" % (db, dt))
    category_pay = scalar(spark, "SELECT ROUND(SUM(pay_amount), 2) FROM %s.ads_category_daily WHERE dt = '%s'" % (db, dt))
    region_category_pay = scalar(spark, "SELECT ROUND(SUM(pay_amount), 2) FROM %s.ads_region_category_daily WHERE dt = '%s'" % (db, dt))
    add_amount("地区表支付金额勾稽", success_pay, region_pay, "省份金额不做跨粒度相加")
    add_amount("品类表支付金额勾稽", success_pay, category_pay, "品类金额取明细 line_amount")
    add_amount("省份×品类金额勾稽", success_pay, region_category_pay, "避免订单金额重复分摊")

    # 11. 新老客勾稽
    new_sum = scalar(spark, "SELECT SUM(new_pay_user_cnt) FROM %s.ads_daily_operation_metrics WHERE dt = '%s'" % (db, dt))
    distinct_users = scalar(spark, "SELECT COUNT(DISTINCT user_id) FROM %s.ads_user_pay_daily WHERE dt = '%s'" % (db, dt))
    add_equal("新支付用户数勾稽", distinct_users, new_sum, "每个用户只在首次支付日计一次")

    first_date_bad = scalar(spark, """
        SELECT COUNT(1) FROM (
            SELECT user_id, MIN(stat_date) AS min_pay_date, MIN(first_pay_date) AS first_pay_date
            FROM {db}.ads_user_pay_daily
            GROUP BY user_id
        ) t WHERE min_pay_date <> first_pay_date
    """.format(db=db))
    add_equal("首次支付日期正确", 0, first_date_bad, "首次支付日期 = 历史最早成功支付日")

    # 12. 派生指标复算
    net_bad = scalar(spark, """
        SELECT COUNT(1) FROM {db}.ads_daily_operation_metrics
        WHERE ABS(net_receipt_amount - (pay_amount - refund_amount)) > 0.01
    """.format(db=db))
    add_equal("净收款金额复算", 0, net_bad, "支付金额 - 退款金额")

    ratio_bad = scalar(spark, """
        SELECT COUNT(1) FROM {db}.ads_daily_operation_metrics
        WHERE pay_user_cnt > 0
          AND ABS(old_pay_user_ratio - ROUND(old_pay_user_cnt / pay_user_cnt, 4)) > 0.0001
    """.format(db=db))
    add_equal("老客占比复算", 0, ratio_bad, "老客用户数 ÷ 当日支付用户数")

    aov_bad = scalar(spark, """
        SELECT COUNT(1) FROM {db}.ads_daily_operation_metrics
        WHERE pay_order_cnt > 0
          AND ABS(avg_order_value - ROUND(pay_amount / pay_order_cnt, 4)) > 0.0001
    """.format(db=db))
    add_equal("客单价复算", 0, aov_bad, "支付金额 ÷ 支付订单数")

    ratio_range_bad = scalar(spark, """
        SELECT COUNT(1) FROM {db}.ads_daily_operation_metrics
        WHERE old_pay_user_ratio < 0 OR old_pay_user_ratio > 1
    """.format(db=db))
    add_equal("老客占比取值范围", 0, ratio_range_bad, "应在 [0,1] 内")

    # 13. 写入结果表
    rows = []
    for idx, c in enumerate(checks, start=1):
        rows.append(Row(
            check_id=idx,
            check_name=c["check_name"],
            expected_value=c["expected_value"],
            actual_value=c["actual_value"],
            status=c["status"],
            detail=c["detail"],
        ))
    df = spark.createDataFrame(rows)
    df.createOrReplaceTempView("v_dq_checks")
    spark.sql("""
        INSERT OVERWRITE TABLE {db}.dq_check_result PARTITION (dt = '{dt}')
        SELECT check_id, check_name, expected_value, actual_value, status, detail, current_timestamp()
        FROM v_dq_checks
    """.format(db=db, dt=dt))

    failed = [c for c in checks if c["status"] == "FAIL"]
    for c in checks:
        print("[DQ] %-3s %-44s expected=%-14s actual=%-14s %s" % (
            c["status"], c["check_name"], c["expected_value"], c["actual_value"], c["detail"]
        ))
    print("[DQ] 通过 %d / %d，失败 %d" % (len(checks) - len(failed), len(checks), len(failed)))
    if failed:
        raise SystemExit("数据质量校验失败: %s" % ", ".join(c["check_name"] for c in failed))
    return checks


def main():
    args = parse_args("Run data quality checks")
    spark = build_spark("dq_%s" % args.dt, local=args.local, workdir=args.workdir)
    run(spark, args.db, args.dt)
    spark.stop()


if __name__ == "__main__":
    main()