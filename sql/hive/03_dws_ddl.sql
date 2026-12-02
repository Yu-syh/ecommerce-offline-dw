-- DWS 轻度汇总层：按 dt 批次快照分区，重复运行覆盖同一批次
USE ${hiveconf:DB};

CREATE TABLE IF NOT EXISTS dws_user_pay_daily (
  stat_date        STRING,
  user_id          BIGINT,
  pay_amount       DECIMAL(18,2),
  pay_order_cnt    BIGINT,
  pay_item_qty     BIGINT,
  first_pay_date   STRING,
  etl_time         TIMESTAMP
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS dws_region_category_pay_daily (
  stat_date        STRING,
  province         STRING,
  category         STRING,
  pay_amount       DECIMAL(18,2),
  pay_item_qty     BIGINT,
  etl_time         TIMESTAMP
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS dws_refund_daily (
  stat_date        STRING,
  refund_amount    DECIMAL(18,2),
  refund_cnt       BIGINT,
  refund_order_cnt BIGINT,
  etl_time         TIMESTAMP
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET;