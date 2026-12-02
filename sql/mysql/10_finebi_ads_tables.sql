-- FineBI 通过 MySQL 连接 ADS 服务表；表结构与 Hive ADS 层保持一致
USE retail_bi;

DROP TABLE IF EXISTS ads_daily_operation_metrics;
CREATE TABLE ads_daily_operation_metrics (
  stat_date            DATE          NOT NULL COMMENT '统计日期',
  pay_amount           DECIMAL(18,2) NOT NULL COMMENT '支付金额',
  pay_order_cnt        BIGINT        NOT NULL COMMENT '支付订单数',
  pay_user_cnt         BIGINT        NOT NULL COMMENT '支付用户数',
  pay_item_qty         BIGINT        NOT NULL COMMENT '支付商品件数',
  avg_order_value      DECIMAL(18,4) NULL COMMENT '支付客单价',
  avg_user_value       DECIMAL(18,4) NULL COMMENT '支付人均消费',
  refund_amount        DECIMAL(18,2) NOT NULL COMMENT '退款金额',
  net_receipt_amount   DECIMAL(18,2) NOT NULL COMMENT '净收款金额',
  new_pay_user_cnt     BIGINT        NOT NULL COMMENT '新支付用户数',
  old_pay_user_cnt     BIGINT        NOT NULL COMMENT '老支付用户数（辅助字段）',
  old_pay_user_ratio   DECIMAL(18,4) NULL COMMENT '老客支付用户占比',
  PRIMARY KEY (stat_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='每日经营指标';

DROP TABLE IF EXISTS ads_region_daily;
CREATE TABLE ads_region_daily (
  stat_date       DATE          NOT NULL,
  province        VARCHAR(32)   NOT NULL,
  pay_amount      DECIMAL(18,2) NOT NULL,
  pay_order_cnt   BIGINT        NOT NULL,
  pay_user_cnt    BIGINT        NOT NULL,
  pay_item_qty    BIGINT        NOT NULL,
  PRIMARY KEY (stat_date, province)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='日期×省份支付分析';

DROP TABLE IF EXISTS ads_category_daily;
CREATE TABLE ads_category_daily (
  stat_date       DATE          NOT NULL,
  category        VARCHAR(32)   NOT NULL,
  pay_amount      DECIMAL(18,2) NOT NULL COMMENT '明细 line_amount 汇总',
  pay_item_qty    BIGINT        NOT NULL,
  PRIMARY KEY (stat_date, category)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='日期×品类支付分析';

DROP TABLE IF EXISTS ads_region_category_daily;
CREATE TABLE ads_region_category_daily (
  stat_date       DATE          NOT NULL,
  province        VARCHAR(32)   NOT NULL,
  category        VARCHAR(32)   NOT NULL,
  pay_amount      DECIMAL(18,2) NOT NULL,
  pay_item_qty    BIGINT        NOT NULL,
  PRIMARY KEY (stat_date, province, category)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='日期×省份×品类支付分析';

DROP TABLE IF EXISTS ads_user_pay_daily;
CREATE TABLE ads_user_pay_daily (
  stat_date       DATE          NOT NULL,
  user_id         BIGINT        NOT NULL,
  pay_amount      DECIMAL(18,2) NOT NULL,
  pay_order_cnt   BIGINT        NOT NULL,
  pay_item_qty    BIGINT        NOT NULL,
  first_pay_date  DATE          NULL COMMENT '用户首次成功支付日期',
  PRIMARY KEY (stat_date, user_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='日期×用户支付汇总，供 BI 做 UV 去重';