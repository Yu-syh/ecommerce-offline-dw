# 数据同步与 ODS 层

## 1. 同步范围

| 源表 | 行数 | HDFS 目录 | Hive 表 |
|---|---:|---|---|
| users | 3,000 | `/warehouse/retail_dw/ods/users/dt=2026-09-30` | `ods_users` |
| products | 120 | `/warehouse/retail_dw/ods/products/dt=2026-09-30` | `ods_products` |
| orders | 12,000 | `/warehouse/retail_dw/ods/orders/dt=2026-09-30` | `ods_orders` |
| order_items | 21,172 | `/warehouse/retail_dw/ods/order_items/dt=2026-09-30` | `ods_order_items` |
| payments | 11,345 | `/warehouse/retail_dw/ods/payments/dt=2026-09-30` | `ods_payments` |
| refunds | 1,157 | `/warehouse/retail_dw/ods/refunds/dt=2026-09-30` | `ods_refunds` |

`dt` 是抽取批次日期，不是订单日、支付日或退款日。本基线一次性全量快照，包含所有历史记录，不按业务日期过滤。

## 2. 落地格式

- 编码：UTF-8
- 分隔符：英文逗号 `,`
- 表头：无
- 压缩：无
- 空值：源表无 NULL；如出现，使用 Hive 默认 `\N`
- 字段值不含逗号、换行和双引号，因此可直接使用逗号分隔文本

ODS 建表语句见 [sql/hive/01_ods_ddl.sql](../sql/hive/01_ods_ddl.sql)，使用 `EXTERNAL TABLE` 指向 HDFS 目录，按 `dt` 分区。

## 3. DataX 配置

6 个全量配置位于 [datax/full](../datax/full)：

```text
datax/full/users.json
datax/full/products.json
datax/full/orders.json
datax/full/order_items.json
datax/full/payments.json
datax/full/refunds.json
```

核心结构：

```json
{
  "reader": { "name": "mysqlreader" },
  "writer": {
    "name": "hdfswriter",
    "parameter": {
      "defaultFS": "hdfs://namenode:8020",
      "fileType": "text",
      "path": "/warehouse/retail_dw/ods/orders/dt=${dt}",
      "fileName": "orders",
      "fieldDelimiter": ",",
      "compress": "none",
      "writeMode": "append"
    }
  }
}
```

- 用户名、密码为占位符，执行前替换；不要把真实密码提交到 Git。
- `${dt}` 由 DataX `-p` 参数注入。
- 金额、时间字段以字符串写入，DWD 层再统一转换为 `DECIMAL` / `TIMESTAMP`。

## 4. 全量执行

```bash
export DATAX_HOME=/opt/datax

for table in users products orders order_items payments refunds; do
  hdfs dfs -rm -r -f /warehouse/retail_dw/ods/$table/dt=2026-09-30 || true
  python $DATAX_HOME/bin/datax.py datax/full/$table.json -p "-Ddt=2026-09-30"
done
```

执行后注册分区：

```sql
ALTER TABLE ods_orders ADD IF NOT EXISTS
PARTITION (dt='2026-09-30')
LOCATION '/warehouse/retail_dw/ods/orders/dt=2026-09-30';
```

或使用 `MSCK REPAIR TABLE ods_orders;` 自动发现分区。

## 5. 全量与增量策略

| 表类型 | 策略 | 说明 |
|---|---|---|
| 维表 users / products | 每日全量快照 | 数据量小，直接覆盖当天 `dt` |
| 事实 orders / order_items / payments / refunds | 基线全量，日常按 `update_time` 增量 | 增量窗口左闭右开，避免边界重复 |

增量窗口示例（订单）：

```sql
WHERE update_time >= '2026-09-30 00:00:00'
  AND update_time <  '2026-10-01 00:00:00'
```

对应配置：[datax/incr/orders_incr_example.json](../datax/incr/orders_incr_example.json)。

```bash
python $DATAX_HOME/bin/datax.py datax/incr/orders_incr_example.json \
  -p "-Dbiz_start=2026-09-30 00:00:00 -Dbiz_end=2026-10-01 00:00:00 -Ddt=2026-10-01"
```

水位线：

```sql
SELECT MAX(update_time) FROM orders;
```

下一次增量从该水位线开始，窗口仍保持左闭右开。订单状态会变化，重跑时按主键取 `update_time` 最新记录；支付、退款按事件时间分区，迟到更新只覆盖对应事件日期分区。

## 6. 失败重跑

DataX 的 `hdfswriter` 使用 `append`，重复执行会追加文件。重跑步骤：

1. 删除目标批次目录：

```bash
hdfs dfs -rm -r -f /warehouse/retail_dw/ods/orders/dt=2026-09-30
```

2. 重新执行 DataX；
3. 重新注册/修复分区；
4. 校验行数、金额、主键；
5. 再运行 DWD / DWS / ADS。

```sql
SELECT COUNT(1) FROM ods_orders WHERE dt='2026-09-30';       -- 12000
SELECT COUNT(DISTINCT order_id) FROM ods_orders WHERE dt='2026-09-30'; -- 12000
```

## 7. 常见问题

| 问题 | 处理 |
|---|---|
| Hive 查询行数为 0 | 检查分区是否注册、HDFS 目录是否存在 |
| 中文乱码 | 确认 DataX 与 Hive 均为 UTF-8 |
| 金额出现科学计数 | ODS 金额以字符串落地，DWD 统一 `CAST AS DECIMAL(18,2)` |
| 重跑后行数翻倍 | 删除旧 `dt` 目录后再同步 |
| 时间差 8 小时 | 建表/查询统一 `Asia/Shanghai`，避免 UTC 与本地时区混用 |