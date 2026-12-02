-- ODS 贴源层：与 MySQL 源表字段一一对应，增加 dt 快照分区
-- 落地格式：UTF-8 文本，逗号分隔，无表头，DataX hdfswriter 直接写入 dt 目录
-- LOCATION 通过 --hiveconf ODS_BASE=/warehouse/retail_dw/ods 指定

USE ${hiveconf:DB};

CREATE EXTERNAL TABLE IF NOT EXISTS ods_users (
  user_id        BIGINT,
  user_name      STRING,
  province       STRING,
  register_time  STRING,
  update_time    STRING
)
PARTITIONED BY (dt STRING COMMENT '抽取批次日期，非业务日期')
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hiveconf:ODS_BASE}/users';

CREATE EXTERNAL TABLE IF NOT EXISTS ods_products (
  product_id     BIGINT,
  product_name   STRING,
  category       STRING,
  sale_price     DECIMAL(18,2),
  update_time    STRING
)
PARTITIONED BY (dt STRING COMMENT '抽取批次日期，非业务日期')
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hiveconf:ODS_BASE}/products';

CREATE EXTERNAL TABLE IF NOT EXISTS ods_orders (
  order_id       BIGINT,
  user_id        BIGINT,
  order_time     STRING,
  order_status   STRING,
  order_amount   DECIMAL(18,2),
  province       STRING,
  update_time    STRING
)
PARTITIONED BY (dt STRING COMMENT '抽取批次日期，非业务日期')
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hiveconf:ODS_BASE}/orders';

CREATE EXTERNAL TABLE IF NOT EXISTS ods_order_items (
  item_id          BIGINT,
  order_id         BIGINT,
  product_id       BIGINT,
  quantity         INT,
  unit_price       DECIMAL(18,2),
  discount_amount  DECIMAL(18,2),
  line_amount      DECIMAL(18,2),
  update_time      STRING
)
PARTITIONED BY (dt STRING COMMENT '抽取批次日期，非业务日期')
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hiveconf:ODS_BASE}/order_items';

CREATE EXTERNAL TABLE IF NOT EXISTS ods_payments (
  payment_id       BIGINT,
  order_id         BIGINT,
  payment_time     STRING,
  payment_status   STRING,
  payment_amount   DECIMAL(18,2),
  channel          STRING,
  update_time      STRING
)
PARTITIONED BY (dt STRING COMMENT '抽取批次日期，非业务日期')
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hiveconf:ODS_BASE}/payments';

CREATE EXTERNAL TABLE IF NOT EXISTS ods_refunds (
  refund_id        BIGINT,
  order_id         BIGINT,
  item_id          BIGINT,
  refund_time      STRING,
  refund_status    STRING,
  refund_amount    DECIMAL(18,2),
  update_time      STRING
)
PARTITIONED BY (dt STRING COMMENT '抽取批次日期，非业务日期')
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hiveconf:ODS_BASE}/refunds';