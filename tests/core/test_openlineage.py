import json
import uuid
from datetime import UTC, datetime

from sqllineage.runner import LineageRunner

RUN_ID = "0190e5c4-6a8d-7c3e-9f7a-1b2c3d4e5f60"
EVENT_TIME = datetime(2024, 1, 1, tzinfo=UTC)
DATASET_NS = "postgres://db.example.com:5432"


def _events(sql: str, **kwargs):
    params = dict(
        job_namespace="etl",
        job_name="daily_job",
        dataset_namespace=DATASET_NS,
        run_id=RUN_ID,
        event_time=EVENT_TIME,
    )
    params.update(kwargs)
    return LineageRunner(sql).to_openlineage(**params)


def _complete(sql: str, **kwargs):
    return _events(sql, **kwargs)[1]


def _names(datasets):
    return [d["name"] for d in datasets]


def test_start_and_complete_events():
    sql = "INSERT INTO db1.tgt SELECT id, name FROM db2.src"
    start, complete = _events(sql)
    assert start["eventType"] == "START"
    assert complete["eventType"] == "COMPLETE"
    assert start["run"]["runId"] == complete["run"]["runId"] == RUN_ID
    assert {k: v for k, v in start.items() if k != "eventType"} == {
        k: v for k, v in complete.items() if k != "eventType"
    }
    # events don't share mutable state
    start["outputs"][0]["facets"]["foo"] = {}
    assert "foo" not in complete["outputs"][0]["facets"]


def test_simple_insert():
    sql = "INSERT INTO db1.tgt SELECT id, name FROM db2.src"
    event = _complete(sql)
    assert event["eventTime"] == "2024-01-01T00:00:00+00:00"
    assert event["job"]["namespace"] == "etl"
    assert event["job"]["name"] == "daily_job"
    assert event["job"]["facets"]["sql"]["query"] == sql
    assert _names(event["inputs"]) == ["db2.src"]
    assert _names(event["outputs"]) == ["db1.tgt"]
    for dataset in event["inputs"] + event["outputs"]:
        assert dataset["namespace"] == DATASET_NS


def test_column_lineage():
    event = _complete(
        "INSERT INTO db1.tgt SELECT s.id, s.name AS full_name, t.amount + 1 AS amt "
        "FROM db2.src s JOIN db2.txn t ON s.id = t.id"
    )
    facet = event["outputs"][0]["facets"]["columnLineage"]
    assert facet["_producer"] == event["producer"]
    assert "ColumnLineageDatasetFacet" in facet["_schemaURL"]
    assert facet["fields"] == {
        "amt": {
            "inputFields": [
                {"namespace": DATASET_NS, "name": "db2.txn", "field": "amount"}
            ]
        },
        "full_name": {
            "inputFields": [
                {"namespace": DATASET_NS, "name": "db2.src", "field": "name"}
            ]
        },
        "id": {
            "inputFields": [{"namespace": DATASET_NS, "name": "db2.src", "field": "id"}]
        },
    }


def test_column_lineage_multiple_input_fields_sorted():
    event = _complete(
        "INSERT INTO db1.tgt SELECT concat(b.y, a.x) AS c "
        "FROM db2.b b JOIN db2.a a ON a.id = b.id"
    )
    fields = event["outputs"][0]["facets"]["columnLineage"]["fields"]
    assert fields["c"]["inputFields"] == [
        {"namespace": DATASET_NS, "name": "db2.a", "field": "x"},
        {"namespace": DATASET_NS, "name": "db2.b", "field": "y"},
    ]


def test_unrepresentable_columns_excluded():
    # `col` is ambiguous between two tables, `*` can't be expanded without metadata
    event = _complete(
        "INSERT INTO db1.tgt SELECT a.x, col, b.* "
        "FROM db2.a a JOIN db2.b b ON a.id = b.id"
    )
    fields = event["outputs"][0]["facets"]["columnLineage"]["fields"]
    assert list(fields) == ["x"]
    # no representable column lineage at all: no facet
    event = _complete("INSERT INTO db1.tgt SELECT * FROM db2.src")
    assert "columnLineage" not in event["outputs"][0]["facets"]


def test_multiple_statements_intermediate_table_excluded():
    event = _complete(
        "INSERT INTO db1.mid SELECT x FROM db2.src;"
        "INSERT INTO db1.tgt SELECT x AS y FROM db1.mid;"
    )
    assert _names(event["inputs"]) == ["db2.src"]
    assert _names(event["outputs"]) == ["db1.tgt"]
    assert event["outputs"][0]["facets"]["columnLineage"]["fields"] == {
        "y": {
            "inputFields": [{"namespace": DATASET_NS, "name": "db2.src", "field": "x"}]
        }
    }


def test_path_dataset():
    events = LineageRunner(
        "INSERT OVERWRITE DIRECTORY 's3://bucket/out' SELECT id FROM db2.src",
        dialect="hive",
    ).to_openlineage("etl", "daily_job", DATASET_NS)
    assert _names(events[1]["outputs"]) == ["s3://bucket/out"]
    assert events[1]["outputs"][0]["namespace"] == DATASET_NS


def test_default_run_id_and_event_time():
    start, complete = _events(
        "INSERT INTO db1.tgt SELECT id FROM db2.src", run_id=None, event_time=None
    )
    uuid.UUID(complete["run"]["runId"])
    assert start["run"]["runId"] == complete["run"]["runId"]
    assert datetime.fromisoformat(complete["eventTime"]).tzinfo is not None


def test_json_serialization_and_deterministic():
    sql = (
        "INSERT INTO db1.tgt SELECT c.z, a.y, b.x, concat(c.k, a.k, b.k) AS k "
        "FROM db2.c c JOIN db2.a a ON c.id = a.id JOIN db2.b b ON a.id = b.id"
    )
    events = _events(sql)
    assert json.loads(json.dumps(events)) == events
    assert _names(events[1]["inputs"]) == ["db2.a", "db2.b", "db2.c"]
    fields = events[1]["outputs"][0]["facets"]["columnLineage"]["fields"]
    assert list(fields) == ["k", "x", "y", "z"]
    assert len({json.dumps(_events(sql)) for _ in range(3)}) == 1
