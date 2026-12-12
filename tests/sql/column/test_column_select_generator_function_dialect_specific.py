import pytest

from sqllineage.utils.entities import ColumnQualifierTuple

from ...helpers import assert_column_lineage_equal

# A generator function in the select list names its output columns with a column alias
# list:
# https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select.html
# https://cwiki.apache.org/confluence/display/Hive/LanguageManual+UDF#LanguageManualUDF-Built-inTable-GeneratingFunctions(UDTF)
_generator_function_dialects = ["databricks", "hive", "sparksql"]


@pytest.mark.parametrize("dialect", _generator_function_dialects)
def test_select_generator_function_with_column_alias_list(dialect: str):
    sql = """INSERT INTO tab1
SELECT stack(2, 'a', t.col1, 'b', t.col2) AS (name, value)
FROM tab2 t"""
    assert_column_lineage_equal(
        sql,
        [
            (
                ColumnQualifierTuple("col1", "tab2"),
                ColumnQualifierTuple("name", "tab1"),
            ),
            (
                ColumnQualifierTuple("col2", "tab2"),
                ColumnQualifierTuple("name", "tab1"),
            ),
            (
                ColumnQualifierTuple("col1", "tab2"),
                ColumnQualifierTuple("value", "tab1"),
            ),
            (
                ColumnQualifierTuple("col2", "tab2"),
                ColumnQualifierTuple("value", "tab1"),
            ),
        ],
        dialect=dialect,
        test_sqlparse=False,
    )


@pytest.mark.parametrize("dialect", _generator_function_dialects)
def test_select_generator_function_with_column_alias_list_and_other_columns(
    dialect: str,
):
    sql = """INSERT INTO tab1
SELECT t.id, posexplode(t.items) AS (pos, item), t.col1 AS col2
FROM tab2 t"""
    assert_column_lineage_equal(
        sql,
        [
            (
                ColumnQualifierTuple("id", "tab2"),
                ColumnQualifierTuple("id", "tab1"),
            ),
            (
                ColumnQualifierTuple("items", "tab2"),
                ColumnQualifierTuple("pos", "tab1"),
            ),
            (
                ColumnQualifierTuple("items", "tab2"),
                ColumnQualifierTuple("item", "tab1"),
            ),
            (
                ColumnQualifierTuple("col1", "tab2"),
                ColumnQualifierTuple("col2", "tab1"),
            ),
        ],
        dialect=dialect,
        test_sqlparse=False,
    )


@pytest.mark.parametrize("dialect", _generator_function_dialects)
def test_select_generator_function_with_single_column_alias_list(dialect: str):
    sql = """INSERT INTO tab1
SELECT explode(t.items) AS (item)
FROM tab2 t"""
    assert_column_lineage_equal(
        sql,
        [
            (
                ColumnQualifierTuple("items", "tab2"),
                ColumnQualifierTuple("item", "tab1"),
            ),
        ],
        dialect=dialect,
        test_sqlparse=False,
    )


@pytest.mark.parametrize("dialect", _generator_function_dialects)
def test_select_generator_function_with_column_alias_list_in_subquery(dialect: str):
    sql = """INSERT INTO tab1
SELECT sq.id, sq.item
FROM (
    SELECT t.id, posexplode(t.items) AS (pos, item)
    FROM tab2 t
) sq"""
    assert_column_lineage_equal(
        sql,
        [
            (
                ColumnQualifierTuple("id", "tab2"),
                ColumnQualifierTuple("id", "tab1"),
            ),
            (
                ColumnQualifierTuple("items", "tab2"),
                ColumnQualifierTuple("item", "tab1"),
            ),
        ],
        dialect=dialect,
        test_sqlparse=False,
    )


# sparksql and databricks also accept the column alias list without AS
@pytest.mark.parametrize("dialect", ["databricks", "sparksql"])
def test_select_generator_function_with_column_alias_list_without_as(dialect: str):
    sql = """INSERT INTO tab1
SELECT inline(t.items) (col1, col2)
FROM tab2 t"""
    assert_column_lineage_equal(
        sql,
        [
            (
                ColumnQualifierTuple("items", "tab2"),
                ColumnQualifierTuple("col1", "tab1"),
            ),
            (
                ColumnQualifierTuple("items", "tab2"),
                ColumnQualifierTuple("col2", "tab1"),
            ),
        ],
        dialect=dialect,
        test_sqlparse=False,
    )


@pytest.mark.parametrize("dialect", _generator_function_dialects)
def test_select_generator_function_with_column_alias_list_to_specified_columns(
    dialect: str,
):
    sql = """INSERT INTO tab1 (col3, col4)
SELECT posexplode(t.items) AS (pos, item)
FROM tab2 t"""
    assert_column_lineage_equal(
        sql,
        [
            (
                ColumnQualifierTuple("items", "tab2"),
                ColumnQualifierTuple("col3", "tab1"),
            ),
            (
                ColumnQualifierTuple("items", "tab2"),
                ColumnQualifierTuple("col4", "tab1"),
            ),
        ],
        dialect=dialect,
        test_sqlparse=False,
    )
