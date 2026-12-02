-- 数据质量检查结果表
USE ${hiveconf:DB};

CREATE TABLE IF NOT EXISTS dq_check_result (
  check_id        INT,
  check_name      STRING,
  expected_value  STRING,
  actual_value    STRING,
  status          STRING,
  detail          STRING,
  etl_time        TIMESTAMP
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET;