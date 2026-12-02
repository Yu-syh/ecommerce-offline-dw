#!/usr/bin/env bash
# 本地/Linux 全链路复现（使用 Spark 内置 Hive，无需 Hadoop/DataX）
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DT="${1:-2026-09-30}"
cd "$ROOT"
python tools/local_pipeline.py --reset --dt "$DT"