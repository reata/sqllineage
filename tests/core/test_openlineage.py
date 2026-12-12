import json
import uuid
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path as FilePath
from unittest.mock import patch

import pytest
from jsonschema import Draft202012Validator, FormatChecker
from referencing import Registry, Resource

from sqllineage.cli import main
from sqllineage.config import SQLLineageConfig
from sqllineage.core.models import Column, Path, Table
from sqllineage.io import _openlineage_dataset_id, to_openlineage
from sqllineage.runner import LineageRunner

# JSON schemas copied from https://github.com/OpenLineage/OpenLineage/tree/main/spec
# so that validation runs offline
SCHEMA_DIR = FilePath(__file__).parent.parent / "data" / "openlineage"
FACET_SCHEMAS = {
    "sql": "SQLJobFacet.json",
    "columnLineage": "ColumnLineageDatasetFacet.json",
}


def _load_schemas() -> tuple[dict, Registry]:
    schemas = {
        p.name: json.loads(p.read_text()) for p in sorted(SCHEMA_DIR.glob("*.json"))
    }
    registry = Registry().with_resources(
        (schema["$id"], Resource.from_contents(schema)) for schema in schemas.values()
    )
    return schemas, registry


SCHEMAS, REGISTRY = _load_schemas()


def _validate(schema_file: str, pointer: str, instance: dict) -> None:
    schema = {"$ref": SCHEMAS[schema_file]["$id"] + pointer}
    Draft202012Validator(
        schema, registry=REGISTRY, format_checker=FormatChecker()
    ).validate(instance)


def assert_valid_run_event(event: dict) -> None:
    """
    validate the event against the RunEvent schema, and every facet against its own
    schema, since the RunEvent schema only checks facets for the base facet fields
    """
    _validate("OpenLineage.json", "#/$defs/RunEvent", event)
    for facet_name, facet in event["job"]["facets"].items():
        _validate(FACET_SCHEMAS[facet_name], "", {facet_name: facet})
        assert facet["_schemaURL"].startswith(SCHEMAS[FACET_SCHEMAS[facet_name]]["$id"])
    for dataset in event["inputs"] + event["outputs"]:
        for facet_name, facet in dataset["facets"].items():
            _validate(FACET_SCHEMAS[facet_name], "", {facet_name: facet})
            assert facet["_schemaURL"].startswith(
                SCHEMAS[FACET_SCHEMAS[facet_name]]["$id"]
            )
    assert event["schemaURL"].startswith(SCHEMAS["OpenLineage.json"]["$id"])
    # jsonschema checks date-time format only with an optional extra installed
    assert datetime.fromisoformat(event["eventTime"]).tzinfo is not None


def _datasets(event: dict, key: str) -> list[tuple[str, str]]:
    return [(ds["namespace"], ds["name"]) for ds in event[key]]


def _column_lineage(event: dict, name: str) -> dict[str, list[tuple[str, str]]]:
    output = next(ds for ds in event["outputs"] if ds["name"] == name)
    return {
        field: [(f["name"], f["field"]) for f in lineage["inputFields"]]
        for field, lineage in output["facets"]["columnLineage"]["fields"].items()
    }


def test_openlineage_single_statement():
    sql = """INSERT INTO analytics.tgt
SELECT a.id, a.x + b.y AS total
FROM raw.a AS a
JOIN raw.b AS b ON a.id = b.id"""
    event = LineageRunner(sql).to_openlineage("postgres://db:5432", "my_job")
    assert_valid_run_event(event)
    assert event["eventType"] == "COMPLETE"
    assert event["job"] == {
        "namespace": "postgres://db:5432",
        "name": "my_job",
        "facets": {
            "sql": {
                "_producer": event["producer"],
                "_schemaURL": event["job"]["facets"]["sql"]["_schemaURL"],
                "query": sql,
                "dialect": "ansi",
            }
        },
    }
    assert _datasets(event, "inputs") == [
        ("postgres://db:5432", "raw.a"),
        ("postgres://db:5432", "raw.b"),
    ]
    assert _datasets(event, "outputs") == [("postgres://db:5432", "analytics.tgt")]
    assert _column_lineage(event, "analytics.tgt") == {
        "id": [("raw.a", "id")],
        "total": [("raw.a", "x"), ("raw.b", "y")],
    }
    # input datasets carry no column lineage facet
    assert all(ds["facets"] == {} for ds in event["inputs"])


def test_openlineage_multi_statement_skips_intermediate_tables():
    sql = """INSERT INTO stg SELECT id, name FROM src;
INSERT INTO tgt SELECT id, upper(name) AS name FROM stg"""
    event = LineageRunner(sql).to_openlineage("ns", "job")
    assert_valid_run_event(event)
    assert _datasets(event, "inputs") == [("ns", "src")]
    assert _datasets(event, "outputs") == [("ns", "tgt")]
    # column lineage goes through the intermediate table end to end
    assert _column_lineage(event, "tgt") == {
        "id": [("src", "id")],
        "name": [("src", "name")],
    }


def test_openlineage_multiple_targets():
    sql = """INSERT INTO t1 SELECT a FROM s1;
INSERT INTO t2 SELECT b FROM s2"""
    event = LineageRunner(sql).to_openlineage("ns", "job")
    assert_valid_run_event(event)
    assert _datasets(event, "outputs") == [("ns", "t1"), ("ns", "t2")]
    assert _column_lineage(event, "t1") == {"a": [("s1", "a")]}
    assert _column_lineage(event, "t2") == {"b": [("s2", "b")]}


def test_openlineage_query_without_target():
    event = LineageRunner("SELECT id FROM s.tab1").to_openlineage("ns", "job")
    assert_valid_run_event(event)
    assert _datasets(event, "inputs") == [("ns", "s.tab1")]
    assert event["outputs"] == []


def test_openlineage_no_column_lineage():
    # table level lineage only, no column lineage facet
    event = LineageRunner("CREATE TABLE tab2 LIKE tab1").to_openlineage("ns", "job")
    assert_valid_run_event(event)
    assert _datasets(event, "outputs") == [("ns", "tab2")]
    assert event["outputs"][0]["facets"] == {}


def test_openlineage_wildcard_without_metadata():
    event = LineageRunner("INSERT INTO tab2 SELECT * FROM tab1").to_openlineage(
        "ns", "job"
    )
    assert_valid_run_event(event)
    assert _column_lineage(event, "tab2") == {"*": [("tab1", "*")]}


def test_openlineage_default_schema():
    sql = "INSERT INTO tab2 SELECT col1 FROM tab1"
    with SQLLineageConfig(DEFAULT_SCHEMA="dwh"):
        event = LineageRunner(sql).to_openlineage("ns", "job")
    assert_valid_run_event(event)
    assert _datasets(event, "inputs") == [("ns", "dwh.tab1")]
    assert _datasets(event, "outputs") == [("ns", "dwh.tab2")]
    assert _column_lineage(event, "dwh.tab2") == {"col1": [("dwh.tab1", "col1")]}


def test_openlineage_path_datasets():
    sql = "INSERT OVERWRITE DIRECTORY 's3://bucket/out/' SELECT id FROM tab1"
    event = LineageRunner(sql, dialect="sparksql").to_openlineage("hive", "job")
    assert_valid_run_event(event)
    assert _datasets(event, "inputs") == [("hive", "tab1")]
    assert _datasets(event, "outputs") == [("s3://bucket", "out/")]


@pytest.mark.parametrize(
    "dataset, expected",
    [
        (Table("tab1"), ("ns", "tab1")),
        (Table("s.tab1"), ("ns", "s.tab1")),
        (Table("db.s.tab1"), ("ns", "db.s.tab1")),
        (Path("s3://bucket/path/to/file"), ("s3://bucket", "path/to/file")),
        (Path("s3a://bucket/path/"), ("s3a://bucket", "path/")),
        (Path("gs://bucket/key"), ("gs://bucket", "key")),
        (Path("s3://bucket"), ("s3://bucket", "/")),
        (Path("hdfs://namenode:8020/path/to"), ("hdfs://namenode:8020", "/path/to")),
        (Path("file:///tmp/data.csv"), ("file", "/tmp/data.csv")),
        (Path("@mystage/path/"), ("ns", "@mystage/path/")),
        (Path("examples/src/main/resources/"), ("ns", "examples/src/main/resources/")),
    ],
)
def test_openlineage_dataset_id(dataset, expected):
    assert _openlineage_dataset_id(dataset, "ns") == expected


def test_openlineage_skip_column_without_single_parent():
    src, tgt = Column("a"), Column("a")
    tgt.parent = Table("tgt")
    # src is ambiguous between two tables, so its parent is unresolved
    src.parent = Table("s1")
    src.parent = Table("s2")
    event = to_openlineage(
        [Table("s1"), Table("s2")], [Table("tgt")], [(src, tgt)], "", "ns", "job"
    )
    assert_valid_run_event(event)
    assert event["outputs"][0]["facets"] == {}


def test_openlineage_deduplicate_input_fields():
    src, mid1, mid2, tgt = Column("a"), Column("b"), Column("c"), Column("d")
    src.parent = Table("src")
    tgt.parent = Table("tgt")
    paths = [(src, mid1, tgt), (src, mid2, tgt)]
    event = to_openlineage([Table("src")], [Table("tgt")], paths, "", "ns", "job")
    assert _column_lineage(event, "tgt") == {"d": [("src", "a")]}


def test_openlineage_run_options():
    run_id = str(uuid.uuid4())
    job_namespace = "airflow"
    event_time = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone(timedelta(hours=8)))
    event = LineageRunner("INSERT INTO t SELECT a FROM s").to_openlineage(
        "ns",
        "job",
        run_id=run_id,
        event_type="START",
        job_namespace=job_namespace,
        event_time=event_time,
    )
    assert_valid_run_event(event)
    assert event["run"]["runId"] == run_id
    assert event["eventType"] == "START"
    assert event["eventTime"] == "2026-01-02T03:04:05+08:00"
    assert event["job"]["namespace"] == job_namespace
    assert _datasets(event, "inputs") == [("ns", "s")]


def test_openlineage_default_run_options():
    runner = LineageRunner("INSERT INTO t SELECT a FROM s")
    before = datetime.now(UTC)
    event1, event2 = runner.to_openlineage("ns", "j"), runner.to_openlineage("ns", "j")
    assert uuid.UUID(event1["run"]["runId"]).version == 4
    assert event1["run"]["runId"] != event2["run"]["runId"]
    assert datetime.fromisoformat(event1["eventTime"]) >= before
    # naive datetime is treated as UTC
    event = runner.to_openlineage("ns", "j", event_time=datetime(2026, 1, 1))
    assert event["eventTime"] == "2026-01-01T00:00:00+00:00"


@pytest.mark.parametrize(
    "kwargs, match",
    [
        ({"event_type": "DONE"}, "event_type must be one of"),
        ({"run_id": "not-a-uuid"}, "badly formed"),
    ],
)
def test_openlineage_invalid_options(kwargs, match):
    with pytest.raises(ValueError, match=match):
        LineageRunner("SELECT 1").to_openlineage("ns", "job", **kwargs)


def test_openlineage_sqlparse_dialect_has_no_dialect_in_sql_facet():
    with pytest.warns(DeprecationWarning):
        runner = LineageRunner(
            "INSERT INTO t SELECT a FROM s", dialect="non-validating"
        )
    event = runner.to_openlineage("ns", "job")
    assert_valid_run_event(event)
    assert "dialect" not in event["job"]["facets"]["sql"]


def test_cli_openlineage(capsys, tmp_path):
    main(["-e", "INSERT INTO t SELECT a FROM s", "--openlineage"])
    event = json.loads(capsys.readouterr().out)
    assert_valid_run_event(event)
    assert event["job"]["namespace"] == "default"
    assert event["job"]["name"] == "sqllineage"
    assert _datasets(event, "outputs") == [("default", "t")]

    sql_file = tmp_path / "daily_load.sql"
    sql_file.write_text("INSERT INTO t SELECT a FROM s")
    main(["-f", str(sql_file), "--openlineage", "--ol-namespace", "bigquery"])
    event = json.loads(capsys.readouterr().out)
    assert event["job"] == {
        "namespace": "bigquery",
        "name": "daily_load",
        "facets": event["job"]["facets"],
    }
    assert _datasets(event, "inputs") == [("bigquery", "s")]

    main(["-f", str(sql_file), "--openlineage", "--ol-job", "custom_job"])
    event = json.loads(capsys.readouterr().out)
    assert event["job"]["name"] == "custom_job"


@patch("socketserver.BaseServer.serve_forever")
def test_cli_graph_visualization_takes_precedence_over_openlineage(_, capsys):
    main(["-e", "INSERT INTO t SELECT a FROM s", "--openlineage", "-g"])
    assert "eventType" not in capsys.readouterr().out
