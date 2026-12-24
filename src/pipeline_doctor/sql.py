
import re

import duckdb

BLOCKED = re.compile(
    r"\b(insert|update|delete|merge|drop|alter|create|truncate|attach|detach|copy|export|import|"
    r"install|load|pragma|set|call|checkpoint|vacuum|grant|revoke)\b",
    re.IGNORECASE,
)
MAX_ROWS = 200


class UnsafeQuery(ValueError):
    pass


def _strip_comments(sql: str) -> str:
    sql = re.sub(r"--[^\n]*", " ", sql)
    return re.sub(r"/\*.*?\*/", " ", sql, flags=re.DOTALL)


def check_query(sql: str) -> str:
    cleaned = _strip_comments(sql).strip().rstrip(";").strip()
    if not cleaned:
        raise UnsafeQuery("empty query")
    if ";" in cleaned:
        raise UnsafeQuery("only one statement is allowed")
    if not re.match(r"^(select|with|describe|show|summarize)\b", cleaned, re.IGNORECASE):
        raise UnsafeQuery("only SELECT / WITH / DESCRIBE / SHOW / SUMMARIZE queries are allowed")
    # string literals can't hide a keyword from us, but they also shouldn't trigger a false block
    without_strings = re.sub(r"'(?:[^']|'')*'", "''", cleaned)
    hit = BLOCKED.search(without_strings)
    if hit:
        raise UnsafeQuery(f"'{hit.group(0)}' is not allowed in a read-only query")
    return cleaned


class Warehouse:
    def __init__(self, path):
        self.path = str(path)

    def _connect(self):
        return duckdb.connect(self.path, read_only=True)

    def query(self, sql: str, params: list | None = None, limit: int = MAX_ROWS) -> list[dict]:
        sql = check_query(sql)
        with self._connect() as con:
            cur = con.execute(sql, params or [])
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, row, strict=True)) for row in cur.fetchmany(limit)]

    def scalar(self, sql: str, params: list | None = None):
        rows = self.query(sql, params, limit=1)
        return next(iter(rows[0].values())) if rows else None

    def tables(self) -> list[str]:
        return [r["name"] for r in self.query("show tables")]

    def columns(self, table: str) -> list[str]:
        if table not in self.tables():
            raise KeyError(f"unknown table {table!r}")
        return [r["column_name"] for r in self.query(f'describe "{table}"')]
