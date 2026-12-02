-- 业务库与 BI 服务库初始化
CREATE DATABASE IF NOT EXISTS retail_exam_large
  DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;

CREATE DATABASE IF NOT EXISTS retail_bi
  DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;

-- 业务表由 01_business_data.sql 在 retail_exam_large 中创建