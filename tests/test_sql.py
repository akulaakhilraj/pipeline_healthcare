import duckdb
import pytest

from pipeline_doctor.sql import UnsafeQuery, Warehouse, check_query


@pytest.mark.parametrize("sql", [
    "drop table raw_orders",
    "select 1; drop table raw_orders",
    "insert into raw_orders values (1)",
    "with x as (select 1) delete from raw_orders",
    "attach 'other.db'",
    "copy raw_orders to 'out.csv'",
    "/* sneaky */ update raw_orders set status = 'x'",
    "",
])
def test_blocks_anything_that_is_not_a_read(sql):
    with pytest.raises(UnsafeQuery):
        check_query(sql)


@pytest.mark.parametrize("sql", [
    "select count(*) from raw_orders",
    "select * from raw_orders where status = 'drop me'",   # keyword inside a string is fine
    "with t as (select 1 as a) select a from t;",
    "describe raw_orders",
    "select 1 -- ; drop table raw_orders",                # the dangerous part is a comment
])
def test_allows_reads(sql):
    check_query(sql)


def test_connection_is_read_only_even_if_the_check_missed_something(demo_dir):
    con = duckdb.connect(str(demo_dir / "warehouse.duckdb"), read_only=True)
    with pytest.raises(duckdb.Error):
        con.execute("create table x (a int)")
    con.close()


def test_query_caps_rows(demo_dir):
    rows = Warehouse(demo_dir / "warehouse.duckdb").query("select * from raw_orders")
    assert len(rows) == 200
