-- ADS 应用层：面向 FineBI 的宽表与明细去重数据源
USE ${hiveconf:DB};

CREATE TABLE IF NOT EXISTS ads_daily_operation_metrics (
  stat_date            STRING,
  pay_amount           DECIMAL(18,2),
  pay_order_cnt        BIGINT,
  pay_user_cnt         BIGINT,
  pay_item_qty         BIGINT,
  avg_order_value      DECIMAL(18,4),
  avg_user_value       DECIMAL(18,4),
  refund_amount        DECIMAL(18,2),
  net_receipt_amount   DECIMAL(18,2),
  new_pay_user_cnt     BIGINT,
  old_pay_user_cnt     BIGINT,
  old_pay_user_ratio   DECIMAL(18,4),
  etl_time             TIMESTAMP
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS ads_region_daily (
  stat_date        STRING,
  province         STRING,
  pay_amount       DECIMAL(18,2),
  pay_order_cnt    BIGINT,
  pay_user_cnt     BIGINT,
  pay_item_qty     BIGINT,
  etl_time         TIMESTAMP
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS ads_category_daily (
  stat_date        STRING,
  category         STRING,
  pay_amount       DECIMAL(18,2),
  pay_item_qty     BIGINT,
  etl_time         TIMESTAMP
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS ads_region_category_daily (
  stat_date        STRING,
  province         STRING,
  category         STRING,
  pay_amount       DECIMAL(18,2),
  pay_item_qty     BIGINT,
  etl_time         TIMESTAMP
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET;

-- 日期×用户粒度，供 FineBI 在日期范围筛选后重新计算 UV
CREATE TABLE IF NOT EXISTS ads_user_pay_daily (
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