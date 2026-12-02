# -*- coding: utf-8 -*-
"""SQL 文件渲染与执行。"""
import re
from pathlib import Path

_PLACEHOLDER = re.compile(r"\$\{hiveconf:([A-Za-z0-9_]+)\}")


def render_sql(sql: str, params: dict) -> str:
    def repl(match):
        key = match.group(1)
        if key not in params:
            raise KeyError("缺少 SQL 变量: %s" % key)
        return str(params[key])
    return _PLACEHOLDER.sub(repl, sql)


def split_statements(sql: str):
    """按分号拆分语句，忽略字符串内的分号。"""
    statements, buf = [], []
    in_single = in_double = in_backtick = False
    i = 0
    while i < len(sql):
        ch = sql[i]
        if in_single:
            buf.append(ch)
            if ch == "'":
                if i + 1 < len(sql) and sql[i + 1] == "'":
                    buf.append(sql[i + 1])
                    i += 2
                    continue
                in_single = False
        elif in_double:
            buf.append(ch)
            if ch == '"':
                in_double = False
        elif in_backtick:
            buf.append(ch)
            if ch == "`":
                in_backtick = False
        else:
            if ch == "'":
                in_single = True
                buf.append(ch)
            elif ch == '"':
                in_double = True
                buf.append(ch)
            elif ch == "`":
                in_backtick = True
                buf.append(ch)
            elif ch == ";":
                stmt = "".join(buf).strip()
                if stmt:
                    statements.append(stmt)
                buf = []
            else:
                buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        statements.append(tail)
    return statements


def run_sql_file(spark, path, params=None):
    """执行 SQL 文件中的全部语句。"""
    sql = Path(path).read_text(encoding="utf-8")
    sql = render_sql(sql, params or {})
    for stmt in split_statements(sql):
        if stmt.strip():
            spark.sql(stmt)


def scalar(spark, sql: str):
    """返回单值查询的第一行第一列。"""
    return spark.sql(sql).collect()[0][0]