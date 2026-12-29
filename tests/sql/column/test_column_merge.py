import pytest

from sqllineage.utils.entities import ColumnQualifierTuple

from ...helpers import assert_column_lineage_equal


def test_merge_into_update():
    sql = """MERGE INTO target
USING src ON target.k = src.k
WHEN MATCHED THEN UPDATE SET target.v = src.v"""
    assert_column_lineage_equal(
        sql,
        [(ColumnQualifierTuple("v", "src"), ColumnQualifierTuple("v", "target"))],
    )


def test_merge_into_update_multiple_columns():
    sql = """MERGE INTO target
USING src ON target.k = src.k
WHEN MATCHED THEN UPDATE SET target.v = src.v, target.v1 = src.v1"""
    assert_column_lineage_equal(
        sql,
        [
            (ColumnQualifierTuple("v", "src"), ColumnQualifierTuple("v", "target")),
            (ColumnQualifierTuple("v1", "src"), ColumnQualifierTuple("v1", "target")),
        ],
    )


def test_merge_into_update_multiple_columns_with_constant():
    sql = """MERGE INTO target
USING src ON target.k = src.k
WHEN MATCHED THEN UPDATE SET target.v = src.v, target.v1 = 1"""
    assert_column_lineage_equal(
        sql, [(ColumnQualifierTuple("v", "src"), ColumnQualifierTuple("v", "target"))]
    )
    sql = """MERGE INTO target
USING src ON target.k = src.k
WHEN MATCHED THEN UPDATE SET target.v1 = 1, target.v = src.v"""
    assert_column_lineage_equal(
        sql, [(ColumnQualifierTuple("v", "src"), ColumnQualifierTuple("v", "target"))]
    )


def test_merge_into_update_multiple_match():
    sql = """MERGE INTO target
USING src ON target.k = src.k
WHEN MATCHED AND src.v0=1 THEN UPDATE SET target.v = src.v
WHEN MATCHED AND src.v0=2 THEN UPDATE SET target.v1 = src.v1"""
    assert_column_lineage_equal(
        sql,
        [
            (ColumnQualifierTuple("v", "src"), ColumnQualifierTuple("v", "target")),
            (ColumnQualifierTuple("v1", "src"), ColumnQualifierTuple("v1", "target")),
        ],
    )


def test_merge_into_insert():
    sql = """MERGE INTO target
USING src ON target.k = src.k
WHEN NOT MATCHED THEN INSERT (k, v) VALUES (src.k, src.v)"""
    assert_column_lineage_equal(
        sql,
        [
            (ColumnQualifierTuple("k", "src"), ColumnQualifierTuple("k", "target")),
            (ColumnQualifierTuple("v", "src"), ColumnQualifierTuple("v", "target")),
        ],
    )


def test_merge_into_insert_with_constant():
    sql = """MERGE INTO target
USING src ON target.k = src.k
WHEN NOT MATCHED THEN INSERT (k, v) VALUES (src.k, 1)"""
    assert_column_lineage_equal(
        sql, [(ColumnQualifierTuple("k", "src"), ColumnQualifierTuple("k", "target"))]
    )
    sql = """MERGE INTO target
USING src ON target.k = src.k
WHEN NOT MATCHED THEN INSERT (v, k) VALUES (1, src.k)"""
    assert_column_lineage_equal(
        sql, [(ColumnQualifierTuple("k", "src"), ColumnQualifierTuple("k", "target"))]
    )


def test_merge_into_insert_one_column():
    sql = """MERGE INTO target
USING src ON target.k = src.k
WHEN NOT MATCHED THEN INSERT (k) VALUES (src.k)"""
    assert_column_lineage_equal(
        sql,
        [(ColumnQualifierTuple("k", "src"), ColumnQualifierTuple("k", "target"))],
    )


def test_merge_into_using_subquery():
    sql = """MERGE INTO target
USING (select k, max(v) as v_max from src group by k) AS b
ON target.k = b.k
WHEN MATCHED THEN UPDATE SET target.v = b.v_max
WHEN NOT MATCHED THEN INSERT (k, v) VALUES (b.k, b.v_max)"""
    assert_column_lineage_equal(
        sql,
        [
            (ColumnQualifierTuple("v", "src"), ColumnQualifierTuple("v", "target")),
            (ColumnQualifierTuple("k", "src"), ColumnQualifierTuple("k", "target")),
        ],
    )


def test_merge_into_using_subquery_tsql():
    """
    sqlfluff is generating a different AST for T-SQL dialect compared to ANSI SQL
    dialect. Not sure if this is expected behavior, but we implemented a workaround to
    handle this specific case.
    """
    sql = """MERGE INTO target
USING (select k, max(v) as v_max from src group by k) AS b
ON target.k = b.k
WHEN MATCHED THEN UPDATE SET target.v = b.v_max
WHEN NOT MATCHED THEN INSERT (k, v) VALUES (b.k, b.v_max)"""
    assert_column_lineage_equal(
        sql,
        [
            (ColumnQualifierTuple("v", "src"), ColumnQualifierTuple("v", "target")),
            (ColumnQualifierTuple("k", "src"), ColumnQualifierTuple("k", "target")),
        ],
        dialect="tsql",
        test_sqlparse=False,
    )


def test_merge_into_update_tsql():
    # tsql wraps the assignment RHS in an `expression` segment, so the
    # UPDATE SET source column of a MERGE used to be dropped
    sql = """MERGE INTO target USING src ON target.id = src.id
WHEN MATCHED THEN UPDATE SET target.v = src.v"""
    assert_column_lineage_equal(
        sql,
        [(ColumnQualifierTuple("v", "src"), ColumnQualifierTuple("v", "target"))],
        dialect="tsql",
        test_sqlparse=False,
    )


def test_merge_into_update_with_expression():
    sql = """MERGE INTO target
USING src ON target.k = src.k
WHEN MATCHED THEN UPDATE SET target.v = src.v + 1,
    target.v1 = COALESCE(src.v1, src.v2)"""
    assert_column_lineage_equal(
        sql,
        [
            (ColumnQualifierTuple("v", "src"), ColumnQualifierTuple("v", "target")),
            (ColumnQualifierTuple("v1", "src"), ColumnQualifierTuple("v1", "target")),
            (ColumnQualifierTuple("v2", "src"), ColumnQualifierTuple("v1", "target")),
        ],
        test_sqlparse=False,
    )


def test_merge_into_insert_with_expression():
    sql = """MERGE INTO target
USING src ON target.k = src.k
WHEN NOT MATCHED THEN INSERT (k, v) VALUES (src.k, COALESCE(src.v, src.v1))"""
    assert_column_lineage_equal(
        sql,
        [
            (ColumnQualifierTuple("k", "src"), ColumnQualifierTuple("k", "target")),
            (ColumnQualifierTuple("v", "src"), ColumnQualifierTuple("v", "target")),
            (ColumnQualifierTuple("v1", "src"), ColumnQualifierTuple("v", "target")),
        ],
        test_sqlparse=False,
    )


@pytest.mark.parametrize(
    "sql",
    [
        """MERGE INTO target
USING src ON target.k = src.k
WHEN MATCHED THEN UPDATE SET v = target.v + src.v1""",
        """MERGE INTO target AS T
USING src AS s ON t.k = s.k
WHEN MATCHED THEN UPDATE SET v = t.v + s.v1""",
        """MERGE INTO target AS t
USING (SELECT k, v1 AS v2 FROM src) AS s ON t.k = s.k
WHEN MATCHED THEN UPDATE SET v = t.v + s.v2""",
    ],
)
def test_merge_into_update_from_target_column(sql):
    assert_column_lineage_equal(
        sql,
        [
            (ColumnQualifierTuple("v", "target"), ColumnQualifierTuple("v", "target")),
            (ColumnQualifierTuple("v1", "src"), ColumnQualifierTuple("v", "target")),
        ],
        test_sqlparse=False,
    )


def test_merge_into_update_source_table_name_same_as_aliased_target():
    sql = """MERGE INTO db1.tab AS t
USING db2.tab ON t.k = tab.k
WHEN MATCHED THEN UPDATE SET v = t.v + tab.v1"""
    assert_column_lineage_equal(
        sql,
        [
            (
                ColumnQualifierTuple("v", "db1.tab"),
                ColumnQualifierTuple("v", "db1.tab"),
            ),
            (
                ColumnQualifierTuple("v1", "db2.tab"),
                ColumnQualifierTuple("v", "db1.tab"),
            ),
        ],
        test_sqlparse=False,
    )


@pytest.mark.parametrize("dialect", ["ansi", "snowflake", "sparksql", "tsql"])
@pytest.mark.parametrize("value", ["DEFAULT", "NULL"])
def test_merge_into_insert_with_default_or_null(value, dialect):
    sql = f"""MERGE INTO target
USING src ON target.k = src.k
WHEN NOT MATCHED THEN INSERT (k, v, v1) VALUES (src.k, {value}, src.v1)"""
    assert_column_lineage_equal(
        sql,
        [
            (ColumnQualifierTuple("k", "src"), ColumnQualifierTuple("k", "target")),
            (ColumnQualifierTuple("v1", "src"), ColumnQualifierTuple("v1", "target")),
        ],
        dialect=dialect,
        test_sqlparse=False,
    )


def test_merge_into_insert_without_column_list_tsql():
    sql = """MERGE INTO target
USING src ON target.k = src.k
WHEN NOT MATCHED THEN INSERT VALUES (src.k, src.v);"""
    assert_column_lineage_equal(sql, dialect="tsql", test_sqlparse=False)
