import pytest

from sqllineage.utils.entities import ColumnQualifierTuple

from ...helpers import assert_column_lineage_equal

# a column created by PIVOT holds the aggregate of the rows matching an IN list value,
# so it is read from the aggregated column and the pivot column
_pivot_dialects = [
    "bigquery",
    "databricks",
    "duckdb",
    "oracle",
    "redshift",
    "snowflake",
    "sparksql",
]


def _pivot_lineage(*columns: str) -> list:
    return [
        (ColumnQualifierTuple("id", "tab2"), ColumnQualifierTuple("id", "tab1"))
    ] + [
        (ColumnQualifierTuple(src, "tab2"), ColumnQualifierTuple(column, "tab1"))
        for column in columns
        for src in ["amount", "month"]
    ]


# duckdb doesn't support alias in PIVOT IN list
@pytest.mark.parametrize("dialect", [d for d in _pivot_dialects if d != "duckdb"])
def test_select_column_from_pivot_value_with_alias(dialect: str):
    sql = """INSERT INTO tab1
SELECT id, jan_total, feb_total
FROM tab2
PIVOT (sum(amount) FOR month IN ('JAN' AS jan_total, 'FEB' AS feb_total)) AS p"""
    assert_column_lineage_equal(
        sql,
        _pivot_lineage("jan_total", "feb_total"),
        dialect=dialect,
        test_sqlparse=False,
    )


@pytest.mark.parametrize("dialect", [d for d in _pivot_dialects if d != "duckdb"])
def test_select_column_from_pivot_value_with_alias_qualified(dialect: str):
    sql = """INSERT INTO tab1
SELECT p.id, p.jan_total, o.jan_total AS other_total
FROM tab2 PIVOT (sum(amount) FOR month IN ('JAN' AS jan_total, 'FEB' AS feb_total)) AS p
JOIN tab3 AS o ON p.id = o.id"""
    assert_column_lineage_equal(
        sql,
        _pivot_lineage("jan_total")
        + [
            (
                ColumnQualifierTuple("jan_total", "tab3"),
                ColumnQualifierTuple("other_total", "tab1"),
            )
        ],
        dialect=dialect,
        test_sqlparse=False,
    )


@pytest.mark.parametrize("dialect", ["bigquery", "databricks", "duckdb", "sparksql"])
def test_select_column_from_pivot_value(dialect: str):
    sql = """INSERT INTO tab1
SELECT id, jan, FEB
FROM tab2 PIVOT (sum(amount) FOR month IN ('JAN', 'FEB'))"""
    assert_column_lineage_equal(
        sql,
        _pivot_lineage("jan", "feb"),
        dialect=dialect,
        test_sqlparse=False,
    )


@pytest.mark.parametrize("dialect", ["oracle", "snowflake"])
def test_select_column_from_pivot_value_quoted(dialect: str):
    # the column created for 'JAN' is named 'JAN', quotes included
    sql = """INSERT INTO tab1
SELECT id, "'JAN'" AS jan
FROM tab2 PIVOT (sum(amount) FOR month IN ('JAN', 'FEB')) AS p"""
    assert_column_lineage_equal(
        sql,
        _pivot_lineage("jan"),
        dialect=dialect,
        test_sqlparse=False,
    )


def test_select_column_from_pivot_value_tsql():
    sql = """INSERT INTO tab1
SELECT id, jan, feb
FROM tab2 PIVOT (sum(amount) FOR month IN ([JAN], [FEB])) AS p"""
    assert_column_lineage_equal(
        sql,
        _pivot_lineage("jan", "feb"),
        dialect="tsql",
        test_sqlparse=False,
    )


@pytest.mark.parametrize("dialect", [d for d in _pivot_dialects if d != "duckdb"])
def test_select_column_from_subquery_pivot(dialect: str):
    sql = """INSERT INTO tab1
SELECT p.id, p.jan_total
FROM (SELECT id, amount, month FROM tab2) AS sq
PIVOT (sum(amount) FOR month IN ('JAN' AS jan_total, 'FEB' AS feb_total)) AS p"""
    assert_column_lineage_equal(
        sql,
        _pivot_lineage("jan_total"),
        dialect=dialect,
        test_sqlparse=False,
    )


def test_select_column_from_pivot_multiple_aggregates_bigquery():
    sql = """INSERT INTO tab1
SELECT id, total_jan, cnt_jan
FROM tab2 PIVOT (sum(amount) AS total, count(id) AS cnt FOR month IN ('JAN', 'FEB'))"""
    assert_column_lineage_equal(
        sql,
        _pivot_lineage("total_jan")
        + [
            (ColumnQualifierTuple(src, "tab2"), ColumnQualifierTuple("cnt_jan", "tab1"))
            for src in ["id", "month"]
        ],
        dialect="bigquery",
        test_sqlparse=False,
    )


@pytest.mark.parametrize("dialect", ["databricks", "duckdb", "oracle", "sparksql"])
def test_select_column_from_pivot_multiple_aggregates(dialect: str):
    sql = """INSERT INTO tab1
SELECT id, jan_total, jan_cnt
FROM tab2 PIVOT (sum(amount) AS total, count(id) AS cnt FOR month IN ('JAN', 'FEB'))"""
    assert_column_lineage_equal(
        sql,
        _pivot_lineage("jan_total")
        + [
            (ColumnQualifierTuple(src, "tab2"), ColumnQualifierTuple("jan_cnt", "tab1"))
            for src in ["id", "month"]
        ],
        dialect=dialect,
        test_sqlparse=False,
    )


def test_select_column_from_pivot_then_unpivot():
    sql = """INSERT INTO tab1
SELECT id, month_name, total
FROM tab2 PIVOT (sum(amount) FOR month IN ('JAN' AS jan, 'FEB' AS feb)) AS p
UNPIVOT (total FOR month_name IN (jan, feb)) AS u"""
    assert_column_lineage_equal(
        sql,
        _pivot_lineage("month_name", "total"),
        dialect="snowflake",
        test_sqlparse=False,
    )


@pytest.mark.parametrize("dialect", ["databricks", "oracle", "sparksql"])
def test_select_column_from_pivot_multiple_pivot_columns(dialect: str):
    sql = """INSERT INTO tab1
SELECT id, jan_2024
FROM tab2 PIVOT (
    sum(amount)
    FOR (month, year) IN (('JAN', 2024) AS jan_2024, ('FEB', 2024) AS feb_2024)
)"""
    assert_column_lineage_equal(
        sql,
        _pivot_lineage("jan_2024")
        + [
            (
                ColumnQualifierTuple("year", "tab2"),
                ColumnQualifierTuple("jan_2024", "tab1"),
            )
        ],
        dialect=dialect,
        test_sqlparse=False,
    )
