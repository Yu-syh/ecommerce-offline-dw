# -*- coding: utf-8 -*-
"""DWD 明细层构建：类型规范、主键去重、状态/金额校验、异常隔离。"""
import sys
from functools import reduce
from pathlib import Path

from pyspark.sql import functions as F

THIS_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(THIS_DIR.parent))

from common.cli import parse_args
from common.dedup import deduplicate
from common.session import build_spark

VALID_ORDER_STATUS = ("UNPAID", "CANCELLED", "PAID", "REFUNDED")
VALID_PAYMENT_STATUS = ("SUCCESS", "FAILED")
VALID_REFUND_STATUS = ("SUCCESS", "PENDING")


def _read_ods(spark, db, dt, table):
    return spark.table("%s.ods_%s" % (db, table)).where(F.col("dt") == dt)


def _typed_orders(spark, db, dt):
    return _read_ods(spark, db, dt, "orders").select(
        F.col("order_id").cast("bigint").alias("order_id"),
        F.col("user_id").cast("bigint").alias("user_id"),
        F.to_timestamp("order_time", "yyyy-MM-dd HH:mm:ss").alias("order_time"),
        F.trim("order_status").alias("order_status"),
        F.col("order_amount").cast("decimal(18,2)").alias("order_amount"),
        F.trim("province").alias("province"),
        F.to_timestamp("update_time", "yyyy-MM-dd HH:mm:ss").alias("update_time"),
    )


def _typed_items(spark, db, dt):
    return _read_ods(spark, db, dt, "order_items").select(
        F.col("item_id").cast("bigint").alias("item_id"),
        F.col("order_id").cast("bigint").alias("order_id"),
        F.col("product_id").cast("bigint").alias("product_id"),
        F.col("quantity").cast("int").alias("quantity"),
        F.col("unit_price").cast("decimal(18,2)").alias("unit_price"),
        F.col("discount_amount").cast("decimal(18,2)").alias("discount_amount"),
        F.col("line_amount").cast("decimal(18,2)").alias("line_amount"),
        F.to_timestamp("update_time", "yyyy-MM-dd HH:mm:ss").alias("update_time"),
    )


def _quarantine(df, source, pk, reason, detail):
    return df.select(
        F.lit(source).alias("source_table"),
        F.lit(pk).alias("pk_name"),
        F.col(pk).cast("string").alias("pk_value"),
        F.lit(reason).alias("reason"),
        detail.alias("detail"),
        F.current_timestamp().alias("etl_time"),
    )


def run(spark, db, dt):
    # ---------------- 类型规范 ----------------
    users = _read_ods(spark, db, dt, "users").select(
        F.col("user_id").cast("bigint").alias("user_id"),
        F.trim("user_name").alias("user_name"),
        F.trim("province").alias("province"),
        F.to_timestamp("register_time", "yyyy-MM-dd HH:mm:ss").alias("register_time"),
        F.to_timestamp("update_time", "yyyy-MM-dd HH:mm:ss").alias("update_time"),
    )
    products = _read_ods(spark, db, dt, "products").select(
        F.col("product_id").cast("bigint").alias("product_id"),
        F.trim("product_name").alias("product_name"),
        F.trim("category").alias("category"),
        F.col("sale_price").cast("decimal(18,2)").alias("sale_price"),
        F.to_timestamp("update_time", "yyyy-MM-dd HH:mm:ss").alias("update_time"),
    )
    orders = _typed_orders(spark, db, dt)
    items = _typed_items(spark, db, dt)
    payments = _read_ods(spark, db, dt, "payments").select(
        F.col("payment_id").cast("bigint").alias("payment_id"),
        F.col("order_id").cast("bigint").alias("order_id"),
        F.to_timestamp("payment_time", "yyyy-MM-dd HH:mm:ss").alias("payment_time"),
        F.trim("payment_status").alias("payment_status"),
        F.col("payment_amount").cast("decimal(18,2)").alias("payment_amount"),
        F.trim("channel").alias("channel"),
        F.to_timestamp("update_time", "yyyy-MM-dd HH:mm:ss").alias("update_time"),
    )
    refunds = _read_ods(spark, db, dt, "refunds").select(
        F.col("refund_id").cast("bigint").alias("refund_id"),
        F.col("order_id").cast("bigint").alias("order_id"),
        F.col("item_id").cast("bigint").alias("item_id"),
        F.to_timestamp("refund_time", "yyyy-MM-dd HH:mm:ss").alias("refund_time"),
        F.trim("refund_status").alias("refund_status"),
        F.col("refund_amount").cast("decimal(18,2)").alias("refund_amount"),
        F.to_timestamp("update_time", "yyyy-MM-dd HH:mm:ss").alias("update_time"),
    )

    # ---------------- 主键去重 ----------------
    users_d = deduplicate(users, "user_id", "update_time",
                          ["user_name", "province", "register_time", "update_time"]).cache()
    products_d = deduplicate(products, "product_id", "update_time",
                             ["product_name", "category", "sale_price", "update_time"]).cache()
    orders_d = deduplicate(orders, "order_id", "update_time",
                           ["user_id", "order_time", "order_status", "order_amount",
                            "province", "update_time"]).cache()
    items_d = deduplicate(items, "item_id", "update_time",
                          ["order_id", "product_id", "quantity", "unit_price",
                           "discount_amount", "line_amount", "update_time"]).cache()
    payments_d = deduplicate(payments, "payment_id", "update_time",
                             ["order_id", "payment_time", "payment_status",
                              "payment_amount", "channel", "update_time"]).cache()
    refunds_d = deduplicate(refunds, "refund_id", "update_time",
                            ["order_id", "item_id", "refund_time", "refund_status",
                             "refund_amount", "update_time"]).cache()

    # ---------------- 基础有效性 ----------------
    users_ok = users_d.where(
        "_rn = 1 AND _conflict = 0 AND user_id IS NOT NULL AND user_name IS NOT NULL"
    )
    products_ok = products_d.where(
        "_rn = 1 AND _conflict = 0 AND product_id IS NOT NULL AND category IS NOT NULL"
    )

    items_d = items_d.withColumn(
        "_invalid_amount",
        F.when(
            F.col("quantity").isNull() | (F.col("quantity") <= 0) |
            F.col("line_amount").isNull() | (F.col("line_amount") < 0) |
            (F.abs(F.col("line_amount") -
                   (F.col("quantity") * F.col("unit_price") - F.col("discount_amount"))) > 0.01),
            F.lit(1),
        ).otherwise(F.lit(0)),
    )
    items_valid = items_d.where(
        "_rn = 1 AND _conflict = 0 AND item_id IS NOT NULL AND order_id IS NOT NULL "
        "AND product_id IS NOT NULL AND _invalid_amount = 0"
    ).cache()

    item_sum = items_valid.groupBy("order_id").agg(
        F.sum("line_amount").alias("_item_amount"),
        F.sum("quantity").alias("_item_qty"),
    )

    orders_d = orders_d.withColumn(
        "_invalid_status",
        F.when(~F.col("order_status").isin(*VALID_ORDER_STATUS), F.lit(1)).otherwise(F.lit(0)),
    )
    orders_checked = orders_d.join(item_sum, on="order_id", how="left").withColumn(
        "_amount_mismatch",
        F.when(
            F.col("order_amount").isNull() |
            (F.abs(F.col("order_amount") - F.coalesce(F.col("_item_amount"), F.lit(0))) > 0.01),
            F.lit(1),
        ).otherwise(F.lit(0)),
    )
    orders_valid = orders_checked.where(
        "_rn = 1 AND _conflict = 0 AND order_id IS NOT NULL AND user_id IS NOT NULL "
        "AND order_time IS NOT NULL AND order_amount >= 0 AND _invalid_status = 0 "
        "AND _amount_mismatch = 0"
    ).cache()

    user_keys = users_ok.select("user_id")
    orders_orphan_user = orders_valid.join(user_keys, on="user_id", how="left_anti")
    orders_ok = (
        orders_valid.join(user_keys, on="user_id", how="left_semi")
        .withColumn("order_date", F.date_format("order_time", "yyyy-MM-dd"))
        .cache()
    )

    order_dates = orders_ok.select("order_id", "order_date")
    items_joined = items_valid.join(order_dates, on="order_id", how="left")
    items_orphan_order = items_joined.where("order_date IS NULL")
    items_joined = items_joined.where("order_date IS NOT NULL")
    product_keys = products_ok.select("product_id")
    items_orphan_product = items_joined.join(product_keys, on="product_id", how="left_anti")
    items_ok = (
        items_joined.join(product_keys, on="product_id", how="left_semi").cache()
    )

    payments_d = payments_d.withColumn(
        "_invalid_status",
        F.when(~F.col("payment_status").isin(*VALID_PAYMENT_STATUS), F.lit(1)).otherwise(F.lit(0)),
    )
    payments_valid = payments_d.where(
        "_rn = 1 AND _conflict = 0 AND payment_id IS NOT NULL AND order_id IS NOT NULL "
        "AND payment_time IS NOT NULL AND payment_amount >= 0 AND _invalid_status = 0"
    )
    order_keys = orders_ok.select("order_id", F.col("order_amount").alias("_order_amount"))
    payments_orphan = payments_valid.join(order_keys, on="order_id", how="left_anti")
    payments_joined = payments_valid.join(order_keys, on="order_id", how="left").withColumn(
        "_pay_amount_mismatch",
        F.when(
            (F.col("payment_status") == "SUCCESS") &
            (F.abs(F.col("payment_amount") - F.col("_order_amount")) > 0.01),
            F.lit(1),
        ).otherwise(F.lit(0)),
    )
    payments_mismatch = payments_joined.where("_pay_amount_mismatch = 1")
    payments_ok = payments_joined.where("_pay_amount_mismatch = 0").drop("_order_amount").cache()

    refunds_d = refunds_d.withColumn(
        "_invalid_status",
        F.when(~F.col("refund_status").isin(*VALID_REFUND_STATUS), F.lit(1)).otherwise(F.lit(0)),
    )
    refunds_valid = refunds_d.where(
        "_rn = 1 AND _conflict = 0 AND refund_id IS NOT NULL AND order_id IS NOT NULL "
        "AND item_id IS NOT NULL AND refund_time IS NOT NULL AND refund_amount >= 0 "
        "AND _invalid_status = 0"
    )
    refunds_orphan_order = refunds_valid.join(order_keys.select("order_id"), on="order_id", how="left_anti")
    refunds_with_order = refunds_valid.join(order_keys.select("order_id"), on="order_id", how="left_semi")
    item_keys = items_ok.select("item_id", "order_id")
    refunds_orphan_item = refunds_with_order.join(item_keys, on=["item_id", "order_id"], how="left_anti")
    refunds_ok = (
        refunds_with_order.join(item_keys, on=["item_id", "order_id"], how="left_semi")
        .withColumn("refund_date", F.date_format("refund_time", "yyyy-MM-dd"))
        .cache()
    )

    # ---------------- 写入 DWD ----------------
    for name, df in {
        "v_users_ok": users_ok,
        "v_products_ok": products_ok,
        "v_orders_ok": orders_ok,
        "v_items_ok": items_ok,
        "v_payments_ok": payments_ok,
        "v_refunds_ok": refunds_ok,
    }.items():
        df.createOrReplaceTempView(name)

    spark.sql("""
        INSERT OVERWRITE TABLE {db}.dwd_dim_user PARTITION (dt = '{dt}')
        SELECT user_id, user_name, province, register_time, update_time, current_timestamp()
        FROM v_users_ok
    """.format(db=db, dt=dt))
    spark.sql("""
        INSERT OVERWRITE TABLE {db}.dwd_dim_product PARTITION (dt = '{dt}')
        SELECT product_id, product_name, category, sale_price, update_time, current_timestamp()
        FROM v_products_ok
    """.format(db=db, dt=dt))
    spark.sql("""
        INSERT OVERWRITE TABLE {db}.dwd_fact_order PARTITION (order_date)
        SELECT order_id, user_id, order_time, order_status, order_amount, province,
               update_time, current_timestamp(), order_date
        FROM v_orders_ok
    """.format(db=db))
    spark.sql("""
        INSERT OVERWRITE TABLE {db}.dwd_fact_order_item PARTITION (order_date)
        SELECT item_id, order_id, product_id, quantity, unit_price, discount_amount,
               line_amount, update_time, current_timestamp(), order_date
        FROM v_items_ok
    """.format(db=db))
    spark.sql("""
        INSERT OVERWRITE TABLE {db}.dwd_fact_payment PARTITION (payment_date)
        SELECT payment_id, order_id, payment_time, payment_status, payment_amount,
               channel, update_time, current_timestamp(),
               date_format(payment_time, 'yyyy-MM-dd')
        FROM v_payments_ok
    """.format(db=db))
    spark.sql("""
        INSERT OVERWRITE TABLE {db}.dwd_fact_refund PARTITION (refund_date)
        SELECT refund_id, order_id, item_id, refund_time, refund_status, refund_amount,
               update_time, current_timestamp(), refund_date
        FROM v_refunds_ok
    """.format(db=db))

    # ---------------- 异常隔离 ----------------
    quarantine_frames = []

    for name, df, pk in [
        ("ods_users", users_d, "user_id"),
        ("ods_products", products_d, "product_id"),
        ("ods_orders", orders_d, "order_id"),
        ("ods_order_items", items_d, "item_id"),
        ("ods_payments", payments_d, "payment_id"),
        ("ods_refunds", refunds_d, "refund_id"),
    ]:
        conflict = df.where("_conflict = 1")
        quarantine_frames.append(_quarantine(
            conflict, name, pk, "DUPLICATE_PK_CONFLICT",
            F.concat(F.lit("同一 update_time 内容冲突, dup_cnt="), F.col("_dup_cnt").cast("string")),
        ))
        deduped = df.where("_dup_cnt > 1 AND _conflict = 0 AND _rn = 1")
        quarantine_frames.append(_quarantine(
            deduped, name, pk, "DUPLICATE_PK_DEDUPED",
            F.concat(F.lit("按 update_time 保留最新, dup_cnt="), F.col("_dup_cnt").cast("string")),
        ))

    orders_keep = orders_d.where("_rn = 1 AND _conflict = 0")
    quarantine_frames.append(_quarantine(
        orders_keep.where("_invalid_status = 1"), "ods_orders", "order_id",
        "INVALID_STATUS", F.concat(F.lit("order_status="), F.col("order_status")),
    ))
    quarantine_frames.append(_quarantine(
        orders_keep.where("order_amount IS NULL OR order_amount < 0"), "ods_orders", "order_id",
        "INVALID_AMOUNT", F.concat(F.lit("order_amount="), F.col("order_amount").cast("string")),
    ))
    quarantine_frames.append(_quarantine(
        orders_checked.where("_rn = 1 AND _conflict = 0 AND _amount_mismatch = 1"),
        "ods_orders", "order_id", "ORDER_ITEM_AMOUNT_MISMATCH",
        F.concat(F.lit("order_amount="), F.col("order_amount").cast("string"),
                 F.lit(", item_amount="), F.col("_item_amount").cast("string")),
    ))
    quarantine_frames.append(_quarantine(
        orders_orphan_user, "ods_orders", "order_id", "ORPHAN_USER",
        F.lit("user_id 在用户维表中不存在"),
    ))

    items_keep = items_d.where("_rn = 1 AND _conflict = 0")
    quarantine_frames.append(_quarantine(
        items_keep.where("_invalid_amount = 1"), "ods_order_items", "item_id",
        "INVALID_ITEM_AMOUNT",
        F.concat(F.lit("line_amount="), F.col("line_amount").cast("string"),
                 F.lit(", quantity="), F.col("quantity").cast("string")),
    ))
    quarantine_frames.append(_quarantine(
        items_orphan_order, "ods_order_items", "item_id", "ORPHAN_ORDER",
        F.lit("order_id 在订单事实表中不存在"),
    ))
    quarantine_frames.append(_quarantine(
        items_orphan_product, "ods_order_items", "item_id", "ORPHAN_PRODUCT",
        F.lit("product_id 在商品维表中不存在"),
    ))

    payments_keep = payments_d.where("_rn = 1 AND _conflict = 0")
    quarantine_frames.append(_quarantine(
        payments_keep.where("_invalid_status = 1"), "ods_payments", "payment_id",
        "INVALID_STATUS", F.concat(F.lit("payment_status="), F.col("payment_status")),
    ))
    quarantine_frames.append(_quarantine(
        payments_keep.where("payment_amount IS NULL OR payment_amount < 0"),
        "ods_payments", "payment_id", "INVALID_AMOUNT",
        F.concat(F.lit("payment_amount="), F.col("payment_amount").cast("string")),
    ))
    quarantine_frames.append(_quarantine(
        payments_orphan, "ods_payments", "payment_id", "ORPHAN_ORDER",
        F.lit("order_id 在订单事实表中不存在"),
    ))
    quarantine_frames.append(_quarantine(
        payments_mismatch, "ods_payments", "payment_id", "PAYMENT_ORDER_AMOUNT_MISMATCH",
        F.concat(F.lit("payment_amount="), F.col("payment_amount").cast("string"),
                 F.lit(", order_amount="), F.col("_order_amount").cast("string")),
    ))

    refunds_keep = refunds_d.where("_rn = 1 AND _conflict = 0")
    quarantine_frames.append(_quarantine(
        refunds_keep.where("_invalid_status = 1"), "ods_refunds", "refund_id",
        "INVALID_STATUS", F.concat(F.lit("refund_status="), F.col("refund_status")),
    ))
    quarantine_frames.append(_quarantine(
        refunds_keep.where("refund_amount IS NULL OR refund_amount < 0"),
        "ods_refunds", "refund_id", "INVALID_AMOUNT",
        F.concat(F.lit("refund_amount="), F.col("refund_amount").cast("string")),
    ))
    quarantine_frames.append(_quarantine(
        refunds_orphan_order, "ods_refunds", "refund_id", "ORPHAN_ORDER",
        F.lit("order_id 在订单事实表中不存在"),
    ))
    quarantine_frames.append(_quarantine(
        refunds_orphan_item, "ods_refunds", "refund_id", "ORPHAN_ITEM",
        F.lit("item_id 与 order_id 不匹配"),
    ))

    quarantine = reduce(lambda a, b: a.unionByName(b), quarantine_frames)
    quarantine.createOrReplaceTempView("v_quarantine")
    spark.sql("""
        INSERT OVERWRITE TABLE {db}.dwd_quarantine PARTITION (dt = '{dt}')
        SELECT source_table, pk_name, pk_value, reason, detail, etl_time
        FROM v_quarantine
    """.format(db=db, dt=dt))

    for df in (users_d, products_d, orders_d, items_d, payments_d, refunds_d,
               items_valid, orders_valid, orders_ok, items_ok, payments_ok, refunds_ok):
        df.unpersist()

    counts = {
        "dwd_dim_user": spark.table("%s.dwd_dim_user" % db).count(),
        "dwd_dim_product": spark.table("%s.dwd_dim_product" % db).count(),
        "dwd_fact_order": spark.table("%s.dwd_fact_order" % db).count(),
        "dwd_fact_order_item": spark.table("%s.dwd_fact_order_item" % db).count(),
        "dwd_fact_payment": spark.table("%s.dwd_fact_payment" % db).count(),
        "dwd_fact_refund": spark.table("%s.dwd_fact_refund" % db).count(),
        "dwd_quarantine": spark.table("%s.dwd_quarantine" % db).where("dt = '%s'" % dt).count(),
    }
    for table, cnt in counts.items():
        print("[DWD] %-24s %d" % (table, cnt))
    return counts


def main():
    args = parse_args("Build DWD layer")
    spark = build_spark("dwd_%s" % args.dt, local=args.local, workdir=args.workdir)
    run(spark, args.db, args.dt)
    spark.stop()


if __name__ == "__main__":
    main()