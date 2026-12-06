import uuid
from collections.abc import Iterable, Sequence
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urlparse

from sqllineage import VERSION
from sqllineage.core.graph_operator import GraphOperator
from sqllineage.core.models import Column, Path, Table

OPENLINEAGE_PRODUCER = f"https://github.com/reata/sqllineage/tree/v{VERSION}"
OPENLINEAGE_RUN_EVENT_SCHEMA_URL = (
    "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"
)
OPENLINEAGE_SQL_JOB_FACET_SCHEMA_URL = (
    "https://openlineage.io/spec/facets/1-1-0/SQLJobFacet.json#/$defs/SQLJobFacet"
)
OPENLINEAGE_COLUMN_LINEAGE_FACET_SCHEMA_URL = (
    "https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json"
    "#/$defs/ColumnLineageDatasetFacet"
)
OPENLINEAGE_EVENT_TYPES = ("START", "RUNNING", "COMPLETE", "ABORT", "FAIL", "OTHER")
# object stores whose OpenLineage dataset name is the object key, without a leading
# slash, e.g. namespace "s3://bucket" and name "path/to/file"
_OBJECT_STORE_SCHEMES = ("s3", "s3a", "s3n", "gs", "gcs")


def to_cytoscape(go: GraphOperator, compound=False) -> list[dict[str, dict[str, Any]]]:
    return go.to_cytoscape(compound=compound)


def _openlineage_dataset_id(dataset: Table | Path, namespace: str) -> tuple[str, str]:
    """
    the (namespace, name) pair identifying a dataset in OpenLineage.

    A table is named ``schema.table`` within the given namespace, or just ``table``
    when its schema is unknown. A path with a URI scheme, like ``s3://bucket/key``,
    carries its own namespace following OpenLineage naming conventions, while a path
    without a scheme, like a Snowflake stage, falls back to the given namespace.
    """
    if isinstance(dataset, Table):
        if dataset.schema:
            return namespace, f"{dataset.schema}.{dataset.raw_name}"
        return namespace, dataset.raw_name
    parsed = urlparse(dataset.uri)
    if parsed.scheme == "file":
        return "file", parsed.path
    if parsed.scheme and parsed.netloc:
        name = parsed.path
        if parsed.scheme in _OBJECT_STORE_SCHEMES:
            name = name.lstrip("/")
        return f"{parsed.scheme}://{parsed.netloc}", name or "/"
    return namespace, dataset.uri


def _openlineage_dataset(dataset: Table | Path, namespace: str) -> dict[str, Any]:
    ds_namespace, ds_name = _openlineage_dataset_id(dataset, namespace)
    return {"namespace": ds_namespace, "name": ds_name, "facets": {}}


def _openlineage_column_lineage(
    column_lineage: Iterable[Sequence[Column]], namespace: str
) -> dict[tuple[str, str], dict[str, list[dict[str, str]]]]:
    """
    group column lineage paths by output dataset, then by output field, into the
    inputFields of OpenLineage ColumnLineageDatasetFacet. Paths whose either end
    doesn't resolve to a single table or path (like an ambiguous column reference)
    are skipped.
    """
    grouped: dict[tuple[str, str], dict[str, dict[tuple[str, str, str], None]]] = {}
    for path in column_lineage:
        src, tgt = path[0], path[-1]
        if not isinstance(src.parent, Table | Path) or not isinstance(
            tgt.parent, Table | Path
        ):
            continue
        src_namespace, src_name = _openlineage_dataset_id(src.parent, namespace)
        fields = grouped.setdefault(_openlineage_dataset_id(tgt.parent, namespace), {})
        # dict as an insertion-ordered set to de-duplicate input fields
        fields.setdefault(tgt.raw_name, {})[
            (src_namespace, src_name, src.raw_name)
        ] = None
    return {
        dataset_id: {
            field: [
                {"namespace": ns, "name": name, "field": col}
                for ns, name, col in sorted(input_fields)
            ]
            for field, input_fields in sorted(fields.items())
        }
        for dataset_id, fields in grouped.items()
    }


def to_openlineage(
    source_tables: Iterable[Table | Path],
    target_tables: Iterable[Table | Path],
    column_lineage: Iterable[Sequence[Column]],
    sql: str,
    namespace: str,
    job_name: str,
    run_id: str | None = None,
    event_type: str = "COMPLETE",
    *,
    job_namespace: str | None = None,
    dialect: str | None = None,
    event_time: datetime | None = None,
) -> dict[str, Any]:
    """
    build an OpenLineage RunEvent as a plain dict. See
    ``LineageRunner.to_openlineage`` for the meaning of each parameter.
    """
    if event_type not in OPENLINEAGE_EVENT_TYPES:
        raise ValueError(
            f"event_type must be one of {', '.join(OPENLINEAGE_EVENT_TYPES)}, "
            f"got {event_type!r}"
        )
    run_id = str(uuid.UUID(run_id)) if run_id is not None else str(uuid.uuid4())
    event_time = event_time or datetime.now(UTC)
    if event_time.tzinfo is None:
        event_time = event_time.replace(tzinfo=UTC)

    inputs = [_openlineage_dataset(t, namespace) for t in source_tables]
    outputs = [_openlineage_dataset(t, namespace) for t in target_tables]
    fields_by_dataset = _openlineage_column_lineage(column_lineage, namespace)
    for output in outputs:
        if fields := fields_by_dataset.get((output["namespace"], output["name"])):
            output["facets"]["columnLineage"] = {
                "_producer": OPENLINEAGE_PRODUCER,
                "_schemaURL": OPENLINEAGE_COLUMN_LINEAGE_FACET_SCHEMA_URL,
                "fields": {
                    field: {"inputFields": input_fields}
                    for field, input_fields in fields.items()
                },
            }

    sql_facet: dict[str, Any] = {
        "_producer": OPENLINEAGE_PRODUCER,
        "_schemaURL": OPENLINEAGE_SQL_JOB_FACET_SCHEMA_URL,
        "query": sql,
    }
    if dialect:
        sql_facet["dialect"] = dialect
    return {
        "eventType": event_type,
        "eventTime": event_time.isoformat(),
        "producer": OPENLINEAGE_PRODUCER,
        "schemaURL": OPENLINEAGE_RUN_EVENT_SCHEMA_URL,
        "run": {"runId": run_id, "facets": {}},
        "job": {
            "namespace": job_namespace or namespace,
            "name": job_name,
            "facets": {"sql": sql_facet},
        },
        "inputs": inputs,
        "outputs": outputs,
    }
