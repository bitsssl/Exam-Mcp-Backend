# -*- coding: utf-8 -*-
"""MySQL 专用 SQL 表达式扩展，供 ORM 查询配合使用。

SQLAlchemy 的通用 ``func.group_concat`` 不支持 SEPARATOR 子句；这里通过
@compiles 注册自定义函数，渲染为 ``GROUP_CONCAT(... SEPARATOR '<分隔符>')``。
"""
from sqlalchemy import Text
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.sql.functions import GenericFunction


class mysql_group_concat(GenericFunction):
    """MySQL GROUP_CONCAT 聚合，支持自定义 SEPARATOR。"""

    name = "mysql_group_concat"
    type = Text()
    inherit_cache = True

    def __init__(self, *clauses, separator=",", **kw):
        super().__init__(*clauses, **kw)
        self.separator = separator


@compiles(mysql_group_concat)
def _compile_mysql_group_concat(element, compiler, **kw):
    rendered = compiler.process(element.clauses, **kw)
    separator = str(element.separator or ",")
    return f"GROUP_CONCAT({rendered} SEPARATOR '{separator}')"
