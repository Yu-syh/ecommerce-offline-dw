# DataX 同步配置

## 目录

- `full/`：6 张业务表全量快照配置，写入 `dt=2026-09-30`。
- `incr/orders_incr_example.json`：基于 `update_time` 左闭右开的增量示例。

## 配置说明

| 配置项 | 值 |
|---|---|
| 源库 | MySQL `retail_exam_large` |
| 目标 | HDFS `/warehouse/retail_dw/ods/<table>/dt=${dt}` |
| 文件格式 | text，UTF-8，逗号分隔，无表头，不压缩 |
| Hive 表 | `ods_users` / `ods_products` / `ods_orders` / `ods_order_items` / `ods_payments` / `ods_refunds` |
| 密码 | 配置中为 `******` 占位符，执行前替换或使用 DataX `-p` 参数注入 |

> 字段值本身不含逗号、换行和双引号，因此可以直接使用逗号分隔的文本格式。

## 全量执行

```bash
# 先清理旧批次目录，避免 append 产生重复文件
hdfs dfs -rm -r -f /warehouse/retail_dw/ods/orders/dt=2026-09-30

python $DATAX_HOME/bin/datax.py datax/full/orders.json -p "-Ddt=2026-09-30"
```

6 张表依次执行，或直接运行 `bash scripts/run_all.sh 2026-09-30`。

## 增量执行

以订单为例，按 `update_time >= 起始时间 AND update_time < 结束时间` 抽取，窗口左闭右开，避免边界重复：

```bash
python $DATAX_HOME/bin/datax.py datax/incr/orders_incr_example.json \
  -p "-Dbiz_start=2026-09-30 00:00:00 -Dbiz_end=2026-10-01 00:00:00 -Ddt=2026-10-01"
```

水位线建议取 `SELECT MAX(update_time) FROM orders`，下一次从该值开始。维度表 `users` / `products` 变化较少，按天全量快照即可；事实表按 `update_time` 增量抽取后，在 DWD 层按主键取最新并覆盖对应事件日期分区。

## 失败重跑

1. 删除本次 `dt` 目录：`hdfs dfs -rm -r -f <path>/dt=2026-09-30`
2. 重新执行 DataX；
3. 执行 `ALTER TABLE ... ADD PARTITION` 或 `MSCK REPAIR TABLE`；
4. 校验行数与金额后，再运行 Spark 作业。

DataX 的 `hdfswriter` 使用 `append` 模式，不清理目标目录会追加重复文件，因此删除目标批次目录是重跑的必要步骤。