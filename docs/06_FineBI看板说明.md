# FineBI 经营看板说明

## 1. 数据连接

推荐方式：FineBI 连接 MySQL `retail_bi` 库。ADS 结果由 `spark/jobs/export_ads_mysql.py` 写入，表结构与 [sql/mysql/10_finebi_ads_tables.sql](../sql/mysql/10_finebi_ads_tables.sql) 一致。

也可直接导入 `docs/results/` 下的 CSV 进行离线演示：

| 文件 | 用途 |
|---|---|
| `ads_daily_operation_metrics.csv` | 指标卡、支付/退款/净收款趋势、新老客趋势 |
| `ads_region_daily.csv` | 省份支付金额柱状图 |
| `ads_category_daily.csv` | 品类支付金额占比 |
| `ads_region_category_daily.csv` | 省份 × 品类下钻 |
| `ads_user_pay_daily.csv` | 日期范围 UV 去重 |

## 2. 看板布局

```text
┌────────────────────────────────────────────────────────────────────┐
│ 日期筛选：[2026-07-01 ~ 2026-09-30]                                 │
├──────────────┬──────────────┬──────────────┬──────────────────────┤
│ 支付金额      │ 支付订单数    │ 支付用户数    │ 支付客单价            │
│ ¥4,115,084   │ 10,582       │ 2,295        │ ¥388.88              │
├──────────────┴──────────────┴──────────────┴──────────────────────┤
│ 支付金额 / 退款金额 / 净收款金额 趋势（折线图，按日）                 │
├─────────────────────────────┬──────────────────────────────────────┤
│ 省份支付金额（柱状图）        │ 品类支付金额占比（饼图）               │
├─────────────────────────────┴──────────────────────────────────────┤
│ 新支付用户数 / 老客支付用户占比 趋势（双轴折线图，按日）              │
└────────────────────────────────────────────────────────────────────┘
```

## 3. 图表配置

| 组件 | 数据表 | 维度 | 指标 | 说明 |
|---|---|---|---|---|
| 指标卡 1 | ads_daily_operation_metrics | — | `SUM(pay_amount)` | 日期筛选后汇总 |
| 指标卡 2 | ads_daily_operation_metrics | — | `SUM(pay_order_cnt)` | 每单只有一个支付日，可按日相加 |
| 指标卡 3 | ads_user_pay_daily | — | `COUNTD(user_id)` | 范围 UV 必须重新去重 |
| 指标卡 4 | ads_daily_operation_metrics | — | `SUM(pay_amount) / SUM(pay_order_cnt)` | 区间总金额 ÷ 区间总订单数 |
| 趋势图 | ads_daily_operation_metrics | `stat_date` | 支付、退款、净收款 | 按日折线 |
| 省份柱状图 | ads_region_daily | `province` | `SUM(pay_amount)` | 省份已按日去重 |
| 品类饼图 | ads_category_daily | `category` | `SUM(pay_amount)` | 金额来自明细 `line_amount` |
| 新老客趋势 | ads_daily_operation_metrics | `stat_date` | `new_pay_user_cnt`、`old_pay_user_ratio` | 双轴：人数用左轴，比率用右轴 |

## 4. 日期筛选口径

### 4.1 单日

直接读取 ADS 当日行：

- 支付金额、订单数、用户数、客单价、退款、净收款、新客数、老客占比；
- 与 `ads_daily_operation_metrics` 对应日期完全一致。

### 4.2 日期范围

| 指标 | 公式 | 数据表 |
|---|---|---|
| 支付金额 | `SUM(pay_amount)` | ads_daily_operation_metrics |
| 支付订单数 | `SUM(pay_order_cnt)` | ads_daily_operation_metrics |
| 支付商品件数 | `SUM(pay_item_qty)` | ads_daily_operation_metrics |
| 退款金额 | `SUM(refund_amount)` | ads_daily_operation_metrics |
| 净收款金额 | `SUM(net_receipt_amount)` | ads_daily_operation_metrics |
| 支付用户数 | `COUNTD(user_id)` | ads_user_pay_daily |
| 客单价 | `SUM(pay_amount) / SUM(pay_order_cnt)` | ads_daily_operation_metrics |
| 人均消费 | `SUM(pay_amount) / COUNTD(user_id)` | ads_user_pay_daily |
| 新支付用户数 | `COUNTD(IF(first_pay_date >= 起始日 AND first_pay_date <= 结束日, user_id, NULL))` | ads_user_pay_daily |
| 老客支付用户占比 | `(支付用户数 − 新支付用户数) / 支付用户数` | 由上述两个指标计算 |

> 支付用户数不能把每日 UV 直接相加；必须使用日期×用户明细重新 `COUNTD`。这是本项目额外提供 `ads_user_pay_daily` 的原因。

## 5. 避免金额膨胀

1. FineBI **只连接 ADS 宽表**，不要在同一数据模型里直接关联订单、支付、退款三种粒度的事实表。
2. 省份订单数、用户数由 `ads_region_daily` 在“日期×省份”粒度直接去重，不从品类表汇总。
3. 品类表只提供金额与件数；如需要品类人数，必须从 `ads_user_pay_daily` 或订单明细重新去重，不能把各品类人数相加。
4. 省份×品类表用于金额下钻，不与省份表做多对多关联后再求和。
5. 区间客单价使用总金额 ÷ 总订单数，不对每日客单价求平均。

## 6. 展示值与 ADS 一致性检查

在 FineBI 中选择单日 `2026-07-01`，应显示：

| 指标 | ADS 值 |
|---|---:|
| 支付金额 | 37,728.00 |
| 支付订单数 | 105 |
| 支付用户数 | 89 |
| 支付商品件数 | 227 |
| 支付客单价 | 359.3143 |
| 支付人均消费 | 423.9101 |
| 退款金额 | 0.00 |
| 净收款金额 | 37,728.00 |
| 新支付用户数 | 89 |
| 老客支付用户占比 | 0.0000 |

选择全周期 `2026-07-01 ~ 2026-09-30`：

| 指标 | 值 |
|---|---:|
| 支付金额 | 4,115,084.00 |
| 支付订单数 | 10,582 |
| 支付用户数（去重） | 2,295 |
| 退款金额 | 118,411.00 |
| 净收款金额 | 3,996,673.00 |
| 新支付用户数 | 2,295 |

## 7. 字段口径说明（看板提示文案）

- **支付金额**：成功支付流水金额之和，按支付日归属，不扣除退款。
- **支付订单数**：成功支付订单 ID 去重数，按支付日归属。
- **支付用户数**：成功支付订单的用户 ID 去重数；范围筛选后需重新去重。
- **支付客单价**：支付金额 ÷ 支付订单数，分母为 0 显示空值。
- **退款金额**：成功退款金额之和，按退款日归属。
- **净收款金额**：当日支付金额 − 当日成功退款金额，允许为负。
- **新支付用户数**：用户历史首次成功支付日期为当日的人数。
- **老客支付用户占比**：首次支付日期早于当日的支付用户数 ÷ 当日支付用户数。

## 8. 看板截图

当前智慧大屏总览页：

![电商订单分析智慧大屏](finebi/dashboard.jpg)

截图包含：支付趋势、退款趋势、省份支付金额、品类支付金额占比。指标卡与新老客趋势页可在此基础上继续配置，方法见第 3、4 节；补充截图时建议命名为 `dashboard_kpi.jpg`，并在 README 中一并引用。