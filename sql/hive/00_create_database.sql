-- 创建数仓库；通过 hive --hiveconf DB=retail_dw 传入库名
CREATE DATABASE IF NOT EXISTS ${hiveconf:DB}
  COMMENT '电商订单经营分析离线数仓';