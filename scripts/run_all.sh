#!/usr/bin/env bash
# 生产/集群环境：DataX 全量同步 -> ODS -> DWD -> DWS -> ADS -> DQ -> (可选) MySQL 导出
#
# 依赖：hdfs、hive、spark-submit、DataX、python
# 用法：
#   export DATAX_HOME=/opt/datax
#   export HDFS_NAMENODE=hdfs://namenode:8020
#   bash scripts/run_all.sh 2026-09-30
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

DT="${1:-2026-09-30}"
DB="${DB:-retail_dw}"
ODS_BASE="${ODS_BASE:-/warehouse/retail_dw/ods}"
WAREHOUSE_URI="${WAREHOUSE_URI:-hdfs:///warehouse/retail_dw}"
DATAX_HOME="${DATAX_HOME:-/opt/datax}"
HIVE_BIN="${HIVE_BIN:-hive}"
SPARK_SUBMIT="${SPARK_SUBMIT:-spark-submit}"
TABLES=(users products orders order_items payments refunds)

echo "==> 1. 建库建表"
"$HIVE_BIN" --hiveconf DB="$DB" --hiveconf ODS_BASE="$ODS_BASE" -f sql/hive/00_create_database.sql
"$HIVE_BIN" --hiveconf DB="$DB" --hiveconf ODS_BASE="$ODS_BASE" -f sql/hive/01_ods_ddl.sql
for ddl in 02_dwd_ddl.sql 03_dws_ddl.sql 04_ads_ddl.sql 05_dq_ddl.sql; do
    "$HIVE_BIN" --hiveconf DB="$DB" -f "sql/hive/$ddl"
done

echo "==> 2. DataX 全量同步，批次 dt=$DT"
for table in "${TABLES[@]}"; do
    hdfs dfs -rm -r -f "$ODS_BASE/$table/dt=$DT" >/dev/null 2>&1 || true
    python "$DATAX_HOME/bin/datax.py" "datax/full/$table.json" -p "-Ddt=$DT"
    "$HIVE_BIN" --hiveconf DB="$DB" --hiveconf ODS_BASE="$ODS_BASE" -e \
        "ALTER TABLE $DB.ods_$table ADD IF NOT EXISTS PARTITION (dt='$DT') LOCATION '$ODS_BASE/$table/dt=$DT';"
done

echo "==> 3. ODS 行数校验"
for table in "${TABLES[@]}"; do
    "$HIVE_BIN" --hiveconf DB="$DB" -e "SELECT '$table' AS table_name, COUNT(1) AS cnt FROM $DB.ods_$table WHERE dt='$DT';"
done

echo "==> 4. Spark 分层计算"
"$SPARK_SUBMIT" spark/jobs/build_dwd.py --db "$DB" --dt "$DT"
"$SPARK_SUBMIT" spark/jobs/build_dws.py --db "$DB" --dt "$DT"
"$SPARK_SUBMIT" spark/jobs/build_ads.py --db "$DB" --dt "$DT"
"$SPARK_SUBMIT" spark/jobs/run_dq_checks.py --db "$DB" --dt "$DT"

if [[ -n "${BI_MYSQL_URL:-}" ]]; then
    echo "==> 5. 导出 ADS 到 MySQL"
    "$SPARK_SUBMIT" --jars "${MYSQL_JDBC_JAR:?请设置 MYSQL_JDBC_JAR}" \
        spark/jobs/export_ads_mysql.py \
        --db "$DB" --dt "$DT" \
        --url "$BI_MYSQL_URL" \
        --user "${BI_MYSQL_USER:?请设置 BI_MYSQL_USER}" \
        --password "${BI_MYSQL_PASSWORD:?请设置 BI_MYSQL_PASSWORD}"
else
    echo "==> 5. 未设置 BI_MYSQL_URL，跳过 MySQL 导出"
fi

echo "==> 完成：dt=$DT"