import pytest

from sqllineage.utils.entities import ColumnQualifierTuple

from ...helpers import assert_column_lineage_equal

DIALECTS = ["bigquery", "mysql", "postgres", "sparksql"]


def _assert_sources(sql: str, sources: list[str], dialect: str):
    assert_column_lineage_equal(
        sql,
        [
            (ColumnQualifierTuple(col, "tab2"), ColumnQualifierTuple("rnum", "tab1"))
            for col in sources
        ],
        dialect=dialect,
        test_sqlparse=False,
    )


@pytest.mark.parametrize("dialect", DIALECTS)
def test_select_column_using_named_window(dialect: str):
    sql = """INSERT INTO tab1
SELECT max(col3) OVER w AS rnum
FROM tab2
WINDOW v AS (PARTITION BY col4), w AS (PARTITION BY col1 ORDER BY col2 DESC)"""
    _assert_sources(sql, ["col1", "col2", "col3"], dialect)


@pytest.mark.parametrize("dialect", DIALECTS)
def test_select_column_using_named_window_inside_expression(dialect: str):
    sql = """INSERT INTO tab1
SELECT coalesce(max(col3) OVER W, 0) + 1 AS rnum
FROM tab2
WINDOW w AS (PARTITION BY col1)"""
    _assert_sources(sql, ["col1", "col3"], dialect)


@pytest.mark.parametrize("dialect", ["bigquery", "mysql", "postgres"])
def test_select_column_using_window_based_on_named_window(dialect: str):
    sql = """INSERT INTO tab1
SELECT max(col3) OVER (w ORDER BY col2) AS rnum
FROM tab2
WINDOW w AS (PARTITION BY col1)"""
    _assert_sources(sql, ["col1", "col2", "col3"], dialect)


@pytest.mark.parametrize("dialect", ["bigquery", "mysql", "postgres"])
def test_select_column_using_named_window_based_on_another(dialect: str):
    sql = """INSERT INTO tab1
SELECT max(col3) OVER w AS rnum
FROM tab2
WINDOW v AS (PARTITION BY col1), w AS (v ORDER BY col2)"""
    _assert_sources(sql, ["col1", "col2", "col3"], dialect)


@pytest.mark.parametrize("dialect", DIALECTS)
def test_select_column_using_named_window_in_subquery(dialect: str):
    sql = """INSERT INTO tab1
SELECT rnum
FROM (SELECT max(col3) OVER w AS rnum FROM tab2 WINDOW w AS (PARTITION BY col1)) dt
WINDOW w AS (PARTITION BY col4)"""
    _assert_sources(sql, ["col1", "col3"], dialect)
