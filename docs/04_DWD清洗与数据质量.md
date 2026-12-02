# DWD 明细层与数据质量

## 1. DWD 表结构

DWD 采用星型模型：2 张维度表 + 4 张事实表 + 1 张异常隔离表。建表 SQL 见 [sql/hive/02_dwd_ddl.sql](../sql/hive/02_dwd_ddl.sql)。

| 表 | 类型 | 粒度 | 分区 |
|---|---|---|---|
| dwd_dim_user | 维度 | 用户 | dt |
| dwd_dim_product | 维度 | 商品 | dt |
| dwd_fact_order | 事实 | 订单 | order_date |
| dwd_fact_order_item | 事实 | 订单明细行 | order_date |
| dwd_fact_payment | 事实 | 支付尝试 | payment_date |
| dwd_fact_refund | 事实 | 退款流水 | refund_date |
| dwd_quarantine | 隔离 | 异常记录 | dt |

## 2. 清洗规则

### 2.1 类型规范化

```python
F.col("order_id").cast("bigint")
F.col("order_amount").cast("decimal(18,2)")
F.to_timestamp("order_time", "yyyy-MM-dd HH:mm:ss")
F.trim("order_status")
```

- ID 统一 `BIGINT`，金额统一 `DECIMAL(18,2)`，时间统一 `TIMESTAMP`。
- 字符串字段 `TRIM`，避免前后空格导致维表关联失败。
- 时间统一按 `Asia/Shanghai` 解释。

### 2.2 主键去重

按业务主键分组，按 `update_time` 倒序取最新：

```sql
ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY update_time DESC) = 1
```

实现见 [spark/common/dedup.py](../spark/common/dedup.py)。

### 2.3 同时间冲突隔离

同一主键、同一 `update_time` 但内容不同，无法判断哪条是最新，整组写入 `dwd_quarantine`，原因 `DUPLICATE_PK_CONFLICT`。

判定逻辑：

1. 按主键 + `update_time` 分组；
2. 组内记录数 > 1；
3. 组内内容 MD5 去重后 > 1。

重复但内容完全一致的记录，保留一条，原因记为 `DUPLICATE_PK_DEDUPED`。

### 2.4 状态域校验

| 表 | 合法状态 | 处理 |
|---|---|---|
| orders | UNPAID、CANCELLED、PAID、REFUNDED | 非法状态隔离 |
| payments | SUCCESS、FAILED | 非法状态隔离 |
| refunds | SUCCESS、PENDING | 非法状态隔离 |

### 2.5 金额与关联校验

| 校验 | 规则 | 处理 |
|---|---|---|
| 订单金额 | `order_amount = Σ line_amount` | 不一致隔离 |
| 明细行金额 | `line_amount = quantity × unit_price − discount_amount` | 不一致隔离 |
| 成功支付 | `payment_amount = order_amount` | 不一致隔离 |
| 支付/退款外键 | 订单必须存在 | 孤儿记录隔离 |
| 明细外键 | 订单、商品必须存在 | 孤儿记录隔离 |
| 退款明细 | `item_id` 必须属于同一 `order_id` | 孤儿记录隔离 |

### 2.6 异常隔离

所有隔离记录写入 `dwd_quarantine`，字段：

```text
source_table | pk_name | pk_value | reason | detail | etl_time | dt
```

本次数据源无脏数据，隔离表为 0 行。DWD 作业仍保留完整隔离逻辑，便于生产环境定位问题。

## 3. 去重逻辑测试

为验证“取最新 + 冲突隔离 + 相同内容去重”，构造了独立测试用例（不修改源数据）：

```text
order_id=1：两条相同旧记录 + 一条更新记录（status=B）→ 保留 B
order_id=2：同一 update_time，内容 C/D 冲突 → 两条全部隔离
order_id=3：同一 update_time，内容完全相同 → 保留一条，不隔离
```

运行：

```bash
python spark/tests/test_dedup.py
```

结果：

```text
[TEST] 去重后保留记录:
+--------+------+------+-------------------+--------+---------+
|order_id|status|amount|update_time        |_dup_cnt|_conflict|
+--------+------+------+-------------------+--------+---------+
|1       |B     |200.00|2026-07-02 10:00:00|3       |0        |
|3       |E     |500.00|2026-07-01 10:00:00|2       |0        |
+--------+------+------+-------------------+--------+---------+
[TEST] PASS: 最新记录保留 / 同时间冲突隔离 / 相同内容去重
```

## 4. 存储与分区

- 使用 **PARQUET**：列式存储、压缩率高、Spark 读取快，适合明细层大宽表。
- 维度表按快照 `dt` 分区，保留每日维表状态。
- 事实表按事件日期分区：
  - 订单 / 明细：`order_date`
  - 支付：`payment_date`
  - 退款：`refund_date`
- 查询按日期范围过滤时可分区裁剪；重跑时开启 `spark.sql.sources.partitionOverwriteMode=dynamic`，只覆盖受影响的事件日期分区。

### 迟到更新处理

1. 增量抽取按 `update_time` 左闭右开窗口；
2. DWD 按主键取最新 `update_time` 记录；
3. 若订单状态从 PAID 变为 REFUNDED，新的订单记录会覆盖原 `order_date` 分区；
4. 支付/退款事件日期不变，历史支付不会被订单状态回撤；
5. 重跑同一批次时覆盖对应分区，避免重复。

## 5. 数据质量结果

本地全链路共执行 **40 项检查，全部通过**。完整结果：[results/dq_check_result.csv](results/dq_check_result.csv)。

| 类别 | 检查项 | 结果 |
|---|---|---|
| 行数 | ODS 6 表行数 = 源表 | 3,000 / 120 / 12,000 / 21,172 / 11,345 / 1,157 |
| 行数 | DWD 6 表行数 = 源表 | 全部一致 |
| 主键 | 6 张 DWD 表主键无重复 | 0 重复 |
| 金额 | 订单金额 = 明细汇总 | 0 不一致 |
| 金额 | 成功支付金额 = 订单金额 | 0 不一致 |
| 退款 | 累计退款 ≤ 订单金额 | 0 超限 |
| 退款 | 累计退款 ≤ 成功支付金额 | 0 超限 |
| 关联 | 退款明细归属正确 | 0 孤儿 |
| 指标 | ADS 92 天连续 | 2026-07-01 ~ 2026-09-30 |
| 指标 | 支付/退款/地区/品类金额勾稽 | 全部相等 |
| 指标 | 新客数、首次支付日期、客单价、老客占比复算 | 全部通过 |
| 幂等 | 连续运行两次行数与金额一致 | PASS |

关键金额：

```text
支付金额合计     4,115,084.00
退款金额合计       118,411.00
净收款金额合计   3,996,673.00
```