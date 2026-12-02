# -*- coding: utf-8 -*-
"""作业命令行参数。"""
import argparse


def parse_args(description: str):
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--db", default="retail_dw", help="Hive 数据库")
    parser.add_argument("--dt", default="2026-09-30", help="ODS 抽取批次日期")
    parser.add_argument("--local", action="store_true", help="本地 Spark + 内置 Hive")
    parser.add_argument("--workdir", default=None, help="本地模式工作目录")
    return parser.parse_args()