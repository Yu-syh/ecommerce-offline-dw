# 电商订单经营分析离线数仓

基于某电商平台 12,000 笔订单的 MySQL 业务数据，使用 **Hive + Spark SQL + DataX + MySQL + FineBI** 构建 `ODS → DWD → DWS → ADS` 四层离线数仓，输出 2026-07-01 至 2026-09-30 连续 92 天的 10 项经营指标，并面向 FineBI 提供可去重的数据源。


## 1. 项目概览

| 项目 | 内容 |
|---|---|
| 数据规模 | 3,000 用户 / 120 商品 / 12,000 订单 / 21,172 订单明细 / 11,345 支付流水 / 1,157 退款流水 |
| 统计周期 | 2026-07-01 ~ 2026-09-30，共 92 天 |
| 技术栈 | Hive、Spark SQL（PySpark）、DataX、MySQL、FineBI、Linux |
| 数仓分层 | ODS（贴源）→ DWD（明细）→ DWS（轻度汇总）→ ADS（应用指标） |
| 核心结果 | 支付金额 ¥4,115,084.00；退款金额 ¥118,411.00；净收款 ¥3,996,673.00；支付订单 10,582 笔；支付用户 2,295 人 |

### 数仓分层

```mermaid
flowchart LR
    A[(MySQL 业务库<br/>6 张表)] -->|DataX<br/>全量 / 增量| B[Hive ODS<br/>贴源表 + dt 快照分区]
    B -->|Spark<br/>类型规范 / 去重 / 校验 / 隔离| C[Hive DWD<br/>2 维表 + 4 事实表<br/>Parquet + 事件日期分区]
    C -->|Spark SQL<br/>轻度聚合| D[Hive DWS<br/>日期×用户 / 日期×省×品类 / 日退款]
    D -->|Spark SQL<br/>指标计算| E[Hive ADS<br/>92 天经营指标 + 地区 / 品类分析]
    E -->|Spark JDBC| F[(MySQL ADS 服务表)]
    F -->|数据连接| G[FineBI 经营看板]
```

### 业务模型

```mermaid
erDiagram
    users ||--o{ orders : "user_id"
    orders ||--|{ order_items : "order_id"
    products ||--o{ order_items : "product_id"
    orders ||--o{ payments : "order_id"
    orders ||--o{ refunds : "order_id"
    order_items ||--o{ refunds : "item_id"
```

详细建模、粒度与时间字段说明见 [docs/01_业务建模与分层设计.md](docs/01_业务建模与分层设计.md)。

## 2. 10 项经营指标

| # | 指标 | 口径摘要 |
|---|---|---|
| 1 | 支付金额 | 成功支付流水金额之和，按支付日 |
| 2 | 支付订单数 | 成功支付订单 ID 去重数，按支付日 |
| 3 | 支付用户数 | 成功支付订单的用户 ID 去重数，按支付日 |
| 4 | 支付商品件数 | 成功支付订单的明细 quantity 之和，退款不冲减 |
| 5 | 支付客单价 | 支付金额 ÷ 支付订单数，分母为 0 返回 NULL |
| 6 | 支付人均消费 | 支付金额 ÷ 支付用户数，分母为 0 返回 NULL |
| 7 | 退款金额 | 成功退款金额之和，按退款日 |
| 8 | 净收款金额 | 当日支付金额 − 当日成功退款金额 |
| 9 | 新支付用户数 | 首次成功支付日期为当日的人数 |
| 10 | 老客支付用户占比 | 首次支付日期早于当日的支付用户数 ÷ 当日支付用户数 |

完整口径（来源表、过滤条件、分子分母、时间口径）见 [docs/02_指标口径.md](docs/02_指标口径.md)。

## 3. 仓库结构

```text
.
├── datax/
│   ├── full/                     # 6 张业务表的 DataX 全量同步配置
│   └── incr/                     # 基于 update_time 左闭右开的增量示例
├── docs/
│   ├── 01_业务建模与分层设计.md
│   ├── 02_指标口径.md
│   ├── 03_数据同步与ODS.md
│   ├── 04_DWD清洗与数据质量.md
│   ├── 05_DWS与ADS设计.md
│   ├── 06_FineBI看板说明.md
│   ├── 07_运行手册.md
│   ├── finebi/                   # 看板截图
│   └── results/                  # 本地全链路运行结果（CSV + 质量报告）
├── scripts/
│   ├── run_all.sh                # 生产环境：DataX → Hive → Spark → MySQL
│   ├── run_local.ps1             # Windows 本地一键复现
│   └── run_local.sh              # Linux/macOS 本地一键复现
├── spark/
│   ├── common/                   # SparkSession、SQL 执行、主键去重工具
│   ├── jobs/
│   │   ├── build_dwd.py
│   │   ├── build_dws.py
│   │   ├── build_ads.py
│   │   ├── run_dq_checks.py
│   │   └── export_ads_mysql.py
│   └── tests/
│       └── test_dedup.py         # 去重与冲突隔离测试
├── sql/
│   ├── hive/                     # ODS / DWD / DWS / ADS / DQ 建表 SQL
│   └── mysql/                    # 业务库数据 + FineBI 服务表 DDL
└── tools/
    └── local_pipeline.py         # 本地 Spark/Hive 全链路复现脚本
```

## 4. 快速开始

### 4.1 本地一键复现（无需 Hadoop / DataX）

环境要求：Python 3.8+、PySpark 3.x、Java 8。脚本使用 Spark 内置 Hive（Derby Metastore）在本地模拟数仓分层，直接解析 MySQL dump 生成 ODS 文本数据，随后运行与生产环境相同的 DWD / DWS / ADS 作业。

```powershell
powershell -ExecutionPolicy Bypass -File scripts/run_local.ps1
```

运行完成后会生成：

- `_local/warehouse/`：本地 Hive 表数据
- `docs/results/ads_daily_operation_metrics.csv`：92 天 10 项指标
- `docs/results/ads_region_daily.csv`、`ads_category_daily.csv`、`ads_region_category_daily.csv`、`ads_user_pay_daily.csv`
- `docs/results/dq_check_result.csv`：数据质量核对结果

### 4.2 生产/集群运行

按以下顺序执行，详见 [docs/07_运行手册.md](docs/07_运行手册.md)：

```bash
# 0. 准备业务库
mysql -uroot -p < sql/mysql/00_create_database.sql
mysql -uroot -p retail_exam_large < sql/mysql/01_business_data.sql

# 1. 建库建表
hive --hiveconf DB=retail_dw --hiveconf ODS_BASE=/warehouse/retail_dw/ods \
     -f sql/hive/00_create_database.sql
hive --hiveconf DB=retail_dw --hiveconf ODS_BASE=/warehouse/retail_dw/ods \
     -f sql/hive/01_ods_ddl.sql
hive --hiveconf DB=retail_dw -f sql/hive/02_dwd_ddl.sql
hive --hiveconf DB=retail_dw -f sql/hive/03_dws_ddl.sql
hive --hiveconf DB=retail_dw -f sql/hive/04_ads_ddl.sql
hive --hiveconf DB=retail_dw -f sql/hive/05_dq_ddl.sql

# 2. DataX 全量同步 6 张表到 ODS（dt=2026-09-30）
bash scripts/run_all.sh 2026-09-30

# 3. 或分步执行 Spark 作业
spark-submit spark/jobs/build_dwd.py --db retail_dw --dt 2026-09-30
spark-submit spark/jobs/build_dws.py --db retail_dw --dt 2026-09-30
spark-submit spark/jobs/build_ads.py --db retail_dw --dt 2026-09-30
spark-submit spark/jobs/run_dq_checks.py --db retail_dw --dt 2026-09-30

# 4. ADS 导出 MySQL，供 FineBI 连接
spark-submit --jars mysql-connector-java-8.0.30.jar \
  spark/jobs/export_ads_mysql.py --db retail_dw --dt 2026-09-30 \
  --url jdbc:mysql://127.0.0.1:3306/retail_bi --user bi --password '******'
```

## 5. 关键设计

### 5.1 幂等与重跑

- ODS 以 `dt` 表示抽取批次，一个批次目录对应一份业务快照；重跑前删除目标 `dt` 目录，避免 `append` 产生重复文件。
- DWD 事实表按事件日期（`order_date` / `payment_date` / `refund_date`）动态分区，开启 `partitionOverwriteMode=dynamic`，重跑只覆盖受影响分区。
- DWS / ADS 使用 `INSERT OVERWRITE ... PARTITION(dt=...)`，同一批次重复运行不会产生重复记录；已在本地连续运行两次验证行数一致。

### 5.2 去重与异常隔离

- 按业务主键分组，按 `update_time` 倒序取 `row_number=1`。
- 同一主键、同一 `update_time` 但内容冲突时，整组写入 `dwd_quarantine`，不进入明细层。
- 非法状态、金额为负、外键孤儿、订单/明细金额不一致等记录同样进入隔离表，并记录原因。
- 本次数据未发现脏数据，隔离表为 0 行；去重逻辑另附构造用例说明，见 [docs/04_DWD清洗与数据质量.md](docs/04_DWD清洗与数据质量.md)。

### 5.3 避免 BI 金额膨胀

- 订单金额只存在于订单/支付粒度；品类金额统一取明细 `line_amount`，不做订单金额按品类分摊。
- 省份维度的支付订单数、支付用户数在“日期×省份”粒度直接去重，不由品类表跨品类相加。
- 额外提供 `ads_user_pay_daily`（日期×用户）给 FineBI，用于日期范围筛选后的 UV 去重；客单价按“区间总支付金额 ÷ 区间总支付订单数”计算。

## 6. 运行结果

| 校验项 | 结果 |
|---|---|
| 完整日期序列 | 92 天（2026-07-01 ~ 2026-09-30） |
| 支付金额合计 | ¥4,115,084.00 |
| 成功退款合计 | ¥118,411.00 |
| 净收款合计 | ¥3,996,673.00 |
| 支付订单数（全期去重） | 10,582 |
| 支付用户数（全期去重） | 2,295 |
| 新支付用户数合计 | 2,295 |
| 支付商品件数 | 22,946 |
| 支付峰值日 | 2026-07-18，¥128,136.00 |
| 数据质量检查 | 40 / 40 通过，详见 [dq_check_result.csv](docs/results/dq_check_result.csv) |

指标数据：[ads_daily_operation_metrics.csv](docs/results/ads_daily_operation_metrics.csv)

运行日志：[pipeline_run.log](docs/results/pipeline_run.log)

## 7. FineBI 看板

看板包含支付金额、支付订单数、支付用户数、支付客单价 4 个指标卡，以及支付/退款/净收款趋势、省份支付金额、品类支付金额占比、新老支付用户趋势，并配置日期筛选。FineBI 连接 MySQL 服务表，字段与口径说明见 [docs/06_FineBI看板说明.md](docs/06_FineBI看板说明.md)。

当前智慧大屏总览页截图：

![电商订单分析智慧大屏](docs/finebi/dashboard.jpg)

> 截图展示支付趋势、退款趋势、省份支付金额与品类支付金额占比；指标卡及新老客趋势页的配置方法见文档。

## 8. 说明

- 所有金额使用 `DECIMAL(18,2)`，比率保留 4 位小数，展示时保留 2 位百分比。
- 时区统一为 `Asia/Shanghai`。
- 退款不撤销历史支付、支付人数或首次支付日期；支付金额不扣除退款。
- 7 月初新客占比高属于数据起点效应，不代表真实拉新高峰。