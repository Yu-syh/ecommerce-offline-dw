# DWS 与 ADS 设计

## 1. DWS 轻度汇总层

DWS 按分析主题沉淀公共粒度，避免 ADS 和 BI 重复计算。建表 SQL 见 [sql/hive/03_dws_ddl.sql](../sql/hive/03_dws_ddl.sql)。

### 1.1 日期 × 用户支付汇总

表：`dws_user_pay_daily`

| 字段 | 说明 |
|---|---|
| stat_date | 支付日期 |
| user_id | 用户 ID |
| pay_amount | 当日支付金额 |
| pay_order_cnt | 当日支付订单数 |
| pay_item_qty | 当日支付件数 |
| first_pay_date | 用户历史首次成功支付日期 |

粒度：一行 = 一个用户在一个支付日。用于计算每日支付用户数、新老客、人均消费，并作为 FineBI 的 UV 去重数据源。

```sql
SELECT p.stat_date,
       p.user_id,
       SUM(p.payment_amount) AS pay_amount,
       COUNT(DISTINCT p.order_id) AS pay_order_cnt,
       SUM(COALESCE(q.qty, 0)) AS pay_item_qty
FROM v_pay p
LEFT JOIN v_pay_item_qty q ON p.order_id = q.order_id
GROUP BY p.stat_date, p.user_id
```

首次支付日期：

```sql
SELECT user_id, MIN(stat_date) AS first_pay_date
FROM v_pay
GROUP BY user_id
```

### 1.2 日期 × 收货省份 × 品类支付汇总

表：`dws_region_category_pay_daily`

| 字段 | 说明 |
|---|---|
| stat_date | 支付日期 |
| province | 订单收货省份 |
| category | 商品一级品类 |
| pay_amount | 明细 `line_amount` 汇总 |
| pay_item_qty | 明细件数汇总 |

关键约束：

- 省份取 `orders.province`，不取用户注册省份。
- 品类取 `dwd_dim_product.category`。
- 品类金额使用 `order_items.line_amount`，**不得把订单金额按品类分摊**。
- 订单数、用户数不放入该表，因为一个订单可跨品类，跨品类相加会重复计数。

### 1.3 每日退款汇总

表：`dws_refund_daily`

```sql
SELECT date_format(refund_time, 'yyyy-MM-dd') AS stat_date,
       SUM(refund_amount) AS refund_amount,
       COUNT(1) AS refund_cnt,
       COUNT(DISTINCT order_id) AS refund_order_cnt
FROM dwd_fact_refund
WHERE refund_status = 'SUCCESS'
GROUP BY date_format(refund_time, 'yyyy-MM-dd')
```

只保留有退款的日期；ADS 再用 92 天日期骨架左连接并补 0。

## 2. ADS 应用层

建表 SQL 见 [sql/hive/04_ads_ddl.sql](../sql/hive/04_ads_ddl.sql)。

| 表 | 粒度 | 用途 |
|---|---|---|
| ads_daily_operation_metrics | 日期 | 10 项经营指标，每天一行 |
| ads_region_daily | 日期 × 省份 | 省份支付金额、订单数、用户数、件数 |
| ads_category_daily | 日期 × 品类 | 品类支付金额、件数 |
| ads_region_category_daily | 日期 × 省份 × 品类 | 地区品类分布 |
| ads_user_pay_daily | 日期 × 用户 | BI 日期范围 UV 去重 |

### 2.1 92 天日期骨架

```sql
SELECT date_format(d, 'yyyy-MM-dd') AS stat_date
FROM (
  SELECT explode(sequence(to_date('2026-07-01'), to_date('2026-09-30'), interval 1 day)) AS d
) t
```

用 `LEFT JOIN` 连接支付、退款日汇总：

- 无支付：金额、订单数、用户数、件数补 0；
- 无退款：退款金额补 0；
- 客单价、人均消费、老客占比在分母为 0 时为 `NULL`。

### 2.2 10 项指标计算

每日支付汇总：

```sql
SELECT stat_date,
       SUM(pay_amount) AS pay_amount,
       SUM(pay_order_cnt) AS pay_order_cnt,
       COUNT(DISTINCT user_id) AS pay_user_cnt,
       SUM(pay_item_qty) AS pay_item_qty,
       SUM(CASE WHEN first_pay_date = stat_date THEN 1 ELSE 0 END) AS new_pay_user_cnt
FROM dws_user_pay_daily
GROUP BY stat_date
```

派生指标：

```sql
-- 客单价
CASE WHEN pay_order_cnt = 0 THEN NULL
     ELSE CAST(pay_amount / pay_order_cnt AS DECIMAL(18,4)) END

-- 人均消费
CASE WHEN pay_user_cnt = 0 THEN NULL
     ELSE CAST(pay_amount / pay_user_cnt AS DECIMAL(18,4)) END

-- 净收款
pay_amount - refund_amount

-- 老客占比
CASE WHEN pay_user_cnt = 0 THEN NULL
     ELSE CAST(old_pay_user_cnt / pay_user_cnt AS DECIMAL(18,4)) END
```

### 2.3 省份与品类分析

`ads_region_daily` 在“日期 × 省份”粒度直接去重：

```sql
SELECT stat_date,
       province,
       SUM(payment_amount) AS pay_amount,
       COUNT(DISTINCT order_id) AS pay_order_cnt,
       COUNT(DISTINCT user_id) AS pay_user_cnt,
       SUM(qty) AS pay_item_qty
FROM v_pay_order
GROUP BY stat_date, province
```

`ads_category_daily` 只输出金额与件数：

```sql
SELECT p.payment_date AS stat_date,
       pr.category,
       SUM(i.line_amount) AS pay_amount,
       SUM(i.quantity) AS pay_item_qty
FROM dwd_fact_payment p
JOIN dwd_fact_order_item i ON p.order_id = i.order_id
LEFT JOIN dwd_dim_product pr ON i.product_id = pr.product_id
WHERE p.payment_status = 'SUCCESS'
GROUP BY p.payment_date, pr.category
```

### 2.4 为什么不会出现金额膨胀

| 风险 | 本项目处理 |
|---|---|
| 订单金额按品类分摊导致重复 | 品类金额只取明细 `line_amount` |
| 多张不同粒度事实表在 BI 直接关联 | BI 只连接 ADS 宽表，不在 BI 内做事实表关联 |
| 每日 UV 在日期范围内直接相加 | 提供 `ads_user_pay_daily`，用 `COUNTD(user_id)` 去重 |
| 省份订单数/用户数跨品类相加 | 省份表独立按“日期×省份”去重，品类表不输出人数/订单数 |
| 区间客单价对每日值求平均 | 用区间总支付金额 ÷ 区间总支付订单数 |

## 3. Spark 运行参数

| 参数 | 值 | 作用 |
|---|---|---|
| `spark.sql.sources.partitionOverwriteMode` | `dynamic` | 事实表按事件日期动态覆盖，重跑只影响相关分区 |
| `spark.sql.shuffle.partitions` | 本地 8，集群按数据量调整 | 避免小文件过多或单分区过大 |
| `spark.sql.session.timeZone` | `Asia/Shanghai` | 统一时间解释 |
| `spark.sql.parquet.writeLegacyFormat` | `false` | 使用标准 Parquet 时间/十进制类型 |

维表仅 3,000 / 120 行，Spark 会自动使用广播 join；事实表按事件日期分区，查询时利用分区裁剪减少扫描。

## 4. 幂等与重跑

- DWS / ADS 全部使用 `INSERT OVERWRITE TABLE ... PARTITION (dt='...')`。
- 同一批次重复运行会覆盖同一分区，不产生重复记录。
- 本地连续运行两次，DWD / DWS / ADS 行数与金额完全一致，结果：

```text
[IDEMPOTENCY] PASS
```

## 5. 运行结果

| 表 | 行数 |
|---|---:|
| dws_user_pay_daily | 9,993 |
| dws_region_category_pay_daily | 4,910 |
| dws_refund_daily | 90 |
| ads_daily_operation_metrics | 92 |
| ads_region_daily | 917 |
| ads_category_daily | 552 |
| ads_region_category_daily | 4,910 |
| ads_user_pay_daily | 9,993 |

> 地区表 917 行而非 920 行，是因为少数省份在某些日期没有支付；BI 展示时可按需补全维度。

关键结果：

```text
支付金额合计       4,115,084.00
退款金额合计         118,411.00
净收款金额合计     3,996,673.00
支付订单数（全期）      10,582
支付用户数（全期）       2,295
支付商品件数            22,946
支付峰值日        2026-07-18，128,136.00
```