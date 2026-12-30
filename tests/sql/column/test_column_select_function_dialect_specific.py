import pytest

from sqllineage.utils.entities import ColumnQualifierTuple

from ...helpers import assert_column_lineage_equal


@pytest.mark.parametrize(
    "dialect, function",
    [
        ("bigquery", "array_agg(col1 ORDER BY col2 DESC LIMIT 1)"),
        ("mysql", "group_concat(col1 ORDER BY col2 SEPARATOR ',')"),
        ("postgres", "string_agg(col1, ',' ORDER BY col2)"),
        ("trino", "array_agg(col1 ORDER BY col2)"),
    ],
)
def test_select_column_using_aggregate_function_with_order_by(
    dialect: str, function: str
):
    sql = f"""INSERT INTO tab1
SELECT {function} AS agg
FROM tab2"""
    assert_column_lineage_equal(
        sql,
        [
            (
                ColumnQualifierTuple("col1", "tab2"),
                ColumnQualifierTuple("agg", "tab1"),
            ),
            (
                ColumnQualifierTuple("col2", "tab2"),
                ColumnQualifierTuple("agg", "tab1"),
            ),
        ],
        dialect=dialect,
        test_sqlparse=False,
    )
