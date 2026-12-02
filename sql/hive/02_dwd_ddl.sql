-- DWD 明细层：2 张维度表 + 4 张事实表，Parquet 列式存储
-- 维度表按快照 dt 分区；事实表按事件日期分区，便于按日裁剪与迟到数据重跑
USE ${hiveconf:DB};

CREATE TABLE IF NOT EXISTS dwd_dim_user (
  user_id        BIGINT,
  user_name      STRING,
  province       STRING,
  register_time  TIMESTAMP,
  update_time    TIMESTAMP,
  etl_time       TIMESTAMP
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS dwd_dim_product (
  product_id     BIGINT,
  product_name   STRING,
  category       STRING,
  sale_price     DECIMAL(18,2),
  update_time    TIMESTAMP,
  etl_time       TIMESTAMP
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS dwd_fact_order (
  order_id       BIGINT,
  user_id        BIGINT,
  order_time     TIMESTAMP,
  order_status   STRING,
  order_amount   DECIMAL(18,2),
  province       STRING,
  update_time    TIMESTAMP,
  etl_time       TIMESTAMP
)
PARTITIONED BY (order_date STRING)
STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS dwd_fact_order_item (
  item_id          BIGINT,
  order_id         BIGINT,
  product_id       BIGINT,
  quantity         INT,
  unit_price       DECIMAL(18,2),
  discount_amount  DECIMAL(18,2),
  line_amount      DECIMAL(18,2),
  update_time      TIMESTAMP,
  etl_time         TIMESTAMP
)
PARTITIONED BY (order_date STRING)
STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS dwd_fact_payment (
  payment_id       BIGINT,
  order_id         BIGINT,
  payment_time     TIMESTAMP,
  payment_status   STRING,
  payment_amount   DECIMAL(18,2),
  channel          STRING,
  update_time      TIMESTAMP,
  etl_time         TIMESTAMP
)
PARTITIONED BY (payment_date STRING)
STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS dwd_fact_refund (
  refund_id        BIGINT,
  order_id         BIGINT,
  item_id          BIGINT,
  refund_time      TIMESTAMP,
  refund_status    STRING,
  refund_amount    DECIMAL(18,2),
  update_time      TIMESTAMP,
  etl_time         TIMESTAMP
)
PARTITIONED BY (refund_date STRING)
STORED AS PARQUET;

-- 异常隔离表：不进入明细层的记录在此留痕
CREATE TABLE IF NOT EXISTS dwd_quarantine (
  source_table     STRING,
  pk_name          STRING,
  pk_value         STRING,
  reason           STRING,
  detail           STRING,
  etl_time         TIMESTAMP
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET;