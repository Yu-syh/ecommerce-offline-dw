# -*- coding: utf-8 -*-
"""本地全链路复现：MySQL dump -> ODS 文本 -> DWD -> DWS -> ADS -> 结果导出。

该脚本用于在没有 Hadoop/DataX 的机器上验证数仓口径；生产环境请使用 DataX
配置（datax/full）+ scripts/run_all.sh。
"""
import argparse
import csv
import json
import re
import shutil
import sys
from pathlib import Path

THIS_DIR = Path(__file__).resolve().parent
ROOT = THIS_DIR.parent
sys.path.insert(0, str(ROOT / "spark"))

from common.session import build_spark
from common.sql_utils import run_sql_file, scalar
from jobs.build_ads import run as run_ads
from jobs.build_dwd import run as run_dwd
from jobs.build_dws import run as run_dws
from jobs.run_dq_checks import run as run_dq

SCHEMAS = {
    "users": ["user_id", "user_name", "province", "register_time", "update_time"],
    "products": ["product_id", "product_name", "category", "sale_price", "update_time"],
    "orders": ["order_id", "user_id", "order_time", "order_status", "order_amount", "province", "update_time"],
    "order_items": ["item_id", "order_id", "product_id", "quantity", "unit_price",
                    "discount_amount", "line_amount", "update_time"],
    "payments": ["payment_id", "order_id", "payment_time", "payment_status",
                 "payment_amount", "channel", "update_time"],
    "refunds": ["refund_id", "order_id", "item_id", "refund_time",
                "refund_status", "refund_amount", "update_time"],
}


def _split_rows(values):
    rows, buf, depth, in_quote, i = [], [], 0, False, 0
    while i < len(values):
        ch = values[i]
        if in_quote:
            buf.append(ch)
            if ch == "'":
                if i + 1 < len(values) and values[i + 1] == "'":
                    buf.append("'")
                    i += 2
                    continue
                in_quote = False
            i += 1
            continue
        if ch == "'":
            in_quote = True
            buf.append(ch)
        elif ch == "(":
            depth += 1
            if depth == 1:
                buf = []
            else:
                buf.append(ch)
        elif ch == ")":
            depth -= 1
            if depth == 0:
                rows.append("".join(buf))
            else:
                buf.append(ch)
        else:
            if depth >= 1:
                buf.append(ch)
        i += 1
    return rows


def _split_fields(row):
    fields, buf, in_quote, i = [], [], False, 0
    while i < len(row):
        ch = row[i]
        if in_quote:
            if ch == "'":
                if i + 1 < len(row) and row[i + 1] == "'":
                    buf.append("'")
                    i += 2
                    continue
                in_quote = False
                i += 1
                continue
            buf.append(ch)
            i += 1
            continue
        if ch == "'":
            in_quote = True
            i += 1
            continue
        if ch == ",":
            fields.append("".join(buf).strip())
            buf = []
            i += 1
            continue
        buf.append(ch)
        i += 1
    fields.append("".join(buf).strip())
    return fields


def _file_uri(path):
    """构造不经 URL 编码的本地文件 URI，避免 dt=2026-09-30 被编码为 dt%3D...。"""
    return "file:///" + Path(path).resolve().as_posix().lstrip("/")


def parse_mysql_dump(path):
    text = Path(path).read_text(encoding="utf-8")
    data = {}
    pattern = re.compile(r"INSERT INTO (\w+) \([^)]*\) VALUES(.*?);", re.S)
    for match in pattern.finditer(text):
        table = match.group(1)
        if table not in SCHEMAS:
            continue
        rows = [_split_fields(r) for r in _split_rows(match.group(2))]
        data.setdefault(table, []).extend(rows)
    for table, columns in SCHEMAS.items():
        rows = data.get(table, [])
        if not rows:
            raise RuntimeError("未解析到表 %s 的数据" % table)
        for row in rows:
            if len(row) != len(columns):
                raise RuntimeError("表 %s 字段数不一致: %s" % (table, row))
        data[table] = rows
    return data


def write_ods_csv(data, workdir, dt):
    for table, columns in SCHEMAS.items():
        target = workdir / "staging" / table
        target.mkdir(parents=True, exist_ok=True)
        file_path = target / ("%s.csv" % table)
        with open(file_path, "w", encoding="utf-8", newline="") as fh:
            writer = csv.writer(fh, lineterminator="\n")
            for row in data[table]:
                for value in row:
                    if any(ch in value for ch in [",", "\n", "\r", '"']):
                        raise RuntimeError("字段包含分隔符/引号，需调整 ODS 格式: %s" % value)
                writer.writerow(row)
        print("[ODS] %-14s %6d rows -> %s" % (table, len(data[table]), file_path))


def load_ods(spark, workdir, db, dt):
    for table in SCHEMAS:
        csv_path = (workdir / "staging" / table / ("%s.csv" % table)).resolve()
        try:
            spark.sql(
                "LOAD DATA LOCAL INPATH '{path}' OVERWRITE INTO TABLE {db}.ods_{table} "
                "PARTITION (dt = '{dt}')".format(
                    path=_file_uri(csv_path), db=db, table=table, dt=dt
                )
            )
        except Exception as exc:  # 兼容不同 Spark 版本对 LOCAL URI 的处理
            print("[ODS] LOAD DATA 失败，改用 DataFrame 写入: %s" % exc)
            schema = ", ".join("`%s` STRING" % c for c in SCHEMAS[table])
            df = (spark.read.option("header", False).option("sep", ",")
                  .schema(schema).csv(_file_uri(csv_path)))
            df.createOrReplaceTempView("v_load_%s" % table)
            cols = ", ".join("`%s`" % c for c in SCHEMAS[table])
            spark.sql(
                "INSERT OVERWRITE TABLE {db}.ods_{table} PARTITION (dt = '{dt}') "
                "SELECT {cols} FROM v_load_{table}".format(
                    db=db, table=table, dt=dt, cols=cols
                )
            )
        actual = scalar(spark, "SELECT COUNT(1) FROM %s.ods_%s WHERE dt = '%s'" % (db, table, dt))
        print("[ODS] %-14s loaded %d rows" % (table, actual))


def export_results(spark, db, dt, output_dir):
    output_dir.mkdir(parents=True, exist_ok=True)
    statements = {
        "ads_daily_operation_metrics": """
            SELECT stat_date, pay_amount, pay_order_cnt, pay_user_cnt, pay_item_qty,
                   avg_order_value, avg_user_value, refund_amount, net_receipt_amount,
                   new_pay_user_cnt, old_pay_user_cnt, old_pay_user_ratio
            FROM {db}.ads_daily_operation_metrics WHERE dt = '{dt}' ORDER BY stat_date
        """,
        "ads_region_daily": """
            SELECT stat_date, province, pay_amount, pay_order_cnt, pay_user_cnt, pay_item_qty
            FROM {db}.ads_region_daily WHERE dt = '{dt}' ORDER BY stat_date, province
        """,
        "ads_category_daily": """
            SELECT stat_date, category, pay_amount, pay_item_qty
            FROM {db}.ads_category_daily WHERE dt = '{dt}' ORDER BY stat_date, category
        """,
        "ads_region_category_daily": """
            SELECT stat_date, province, category, pay_amount, pay_item_qty
            FROM {db}.ads_region_category_daily WHERE dt = '{dt}'
            ORDER BY stat_date, province, category
        """,
        "ads_user_pay_daily": """
            SELECT stat_date, user_id, pay_amount, pay_order_cnt, pay_item_qty, first_pay_date
            FROM {db}.ads_user_pay_daily WHERE dt = '{dt}' ORDER BY stat_date, user_id
        """,
        "dq_check_result": """
            SELECT check_id, check_name, expected_value, actual_value, status, detail
            FROM {db}.dq_check_result WHERE dt = '{dt}' ORDER BY check_id
        """,
    }
    for name, sql in statements.items():
        pdf = spark.sql(sql.format(db=db, dt=dt)).toPandas()
        path = output_dir / ("%s.csv" % name)
        pdf.to_csv(path, index=False, encoding="utf-8-sig")
        print("[EXPORT] %-32s %6d rows -> %s" % (name, len(pdf), path))


def main():
    parser = argparse.ArgumentParser(description="Local end-to-end pipeline")
    parser.add_argument("--dt", default="2026-09-30")
    parser.add_argument("--db", default="retail_dw")
    parser.add_argument("--workdir", default=str(ROOT / "_local"))
    parser.add_argument("--mysql-sql", default=str(ROOT / "sql" / "mysql" / "01_business_data.sql"))
    parser.add_argument("--output", default=str(ROOT / "docs" / "results"))
    parser.add_argument("--reset", action="store_true", help="删除本地工作目录后重建")
    parser.add_argument("--skip-rerun", action="store_true", help="跳过重复运行验证")
    args = parser.parse_args()

    workdir = Path(args.workdir).resolve()
    if args.reset and workdir.exists():
        shutil.rmtree(workdir)
    workdir.mkdir(parents=True, exist_ok=True)

    data = parse_mysql_dump(args.mysql_sql)
    write_ods_csv(data, workdir, args.dt)

    spark = build_spark("retail_dw_local", local=True, workdir=str(workdir))
    params = {"DB": args.db, "ODS_BASE": _file_uri(workdir / "ods")}
    for ddl in ["00_create_database.sql", "01_ods_ddl.sql", "02_dwd_ddl.sql",
                "03_dws_ddl.sql", "04_ads_ddl.sql", "05_dq_ddl.sql"]:
        run_sql_file(spark, ROOT / "sql" / "hive" / ddl, params)
        print("[DDL] %s" % ddl)

    load_ods(spark, workdir, args.db, args.dt)

    print("=" * 72)
    print("DWD")
    dwd_counts = run_dwd(spark, args.db, args.dt)
    print("DWS")
    dws_counts = run_dws(spark, args.db, args.dt)
    print("ADS")
    ads_counts = run_ads(spark, args.db, args.dt)
    print("DQ")
    checks = run_dq(spark, args.db, args.dt)

    totals = spark.sql("""
        SELECT ROUND(SUM(pay_amount), 2) AS pay_amount,
               ROUND(SUM(refund_amount), 2) AS refund_amount,
               ROUND(SUM(net_receipt_amount), 2) AS net_receipt_amount
        FROM {db}.ads_daily_operation_metrics WHERE dt = '{dt}'
    """.format(db=args.db, dt=args.dt)).collect()[0]

    idempotent = None
    if not args.skip_rerun:
        print("=" * 72)
        print("重复运行验证")
        rerun_dwd = run_dwd(spark, args.db, args.dt)
        rerun_dws = run_dws(spark, args.db, args.dt)
        rerun_ads = run_ads(spark, args.db, args.dt)
        rerun_totals = spark.sql("""
            SELECT ROUND(SUM(pay_amount), 2) AS pay_amount,
                   ROUND(SUM(refund_amount), 2) AS refund_amount,
                   ROUND(SUM(net_receipt_amount), 2) AS net_receipt_amount
            FROM {db}.ads_daily_operation_metrics WHERE dt = '{dt}'
        """.format(db=args.db, dt=args.dt)).collect()[0]
        idempotent = (dwd_counts == rerun_dwd and dws_counts == rerun_dws
                      and ads_counts == rerun_ads and totals == rerun_totals)
        print("[IDEMPOTENCY] %s" % ("PASS" if idempotent else "FAIL"))
        if not idempotent:
            raise SystemExit("重复运行验证失败")

    export_results(spark, args.db, args.dt, Path(args.output))

    summary = {
        "dt": args.dt,
        "source_rows": {k: len(v) for k, v in data.items()},
        "dwd_counts": dwd_counts,
        "dws_counts": dws_counts,
        "ads_counts": ads_counts,
        "totals": {k: str(v) for k, v in totals.asDict().items()},
        "dq": {
            "total": len(checks),
            "passed": sum(1 for c in checks if c["status"] == "PASS"),
            "failed": sum(1 for c in checks if c["status"] == "FAIL"),
        },
        "idempotent": idempotent,
    }
    summary_path = Path(args.output) / "run_summary.json"
    summary_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print("[SUMMARY] %s" % summary_path)
    spark.stop()


if __name__ == "__main__":
    main()