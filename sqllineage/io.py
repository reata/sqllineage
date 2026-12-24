import copy
import uuid
from datetime import UTC, datetime
from typing import Any

from sqllineage import VERSION
from sqllineage.core.graph_operator import GraphOperator
from sqllineage.core.holders import SQLLineageHolder
from sqllineage.core.models import Column, Path, Table

OPENLINEAGE_PRODUCER = f"https://github.com/reata/sqllineage/tree/v{VERSION}"
OPENLINEAGE_SCHEMA_URL = (
    "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"
)
OPENLINEAGE_SQL_FACET_SCHEMA_URL = (
    "https://openlineage.io/spec/facets/1-1-0/SQLJobFacet.json#/$defs/SQLJobFacet"
)
OPENLINEAGE_COLUMN_LINEAGE_FACET_SCHEMA_URL = (
    "https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json"
    "#/$defs/ColumnLineageDatasetFacet"
)


def to_cytoscape(go: GraphOperator, compound=False) -> list[dict[str, dict[str, Any]]]:
    return go.to_cytoscape(compound=compound)


def to_openlineage(
    holder: SQLLineageHolder,
    sql: str,
    job_namespace: str,
    job_name: str,
    dataset_namespace: str,
    run_id: str | None = None,
    event_time: datetime | None = None,
) -> list[dict[str, Any]]:
    """
    Convert lineage result into OpenLineage RunEvents: a START event followed by a
    COMPLETE event sharing the same runId, which is the minimal full run cycle in
    OpenLineage. Both events carry the same inputs, outputs, SQL job facet and
    columnLineage dataset facet, since static analysis knows them all up front.

    Dataset naming tradeoffs:

    - OpenLineage identifies a dataset by (namespace, name), where namespace is the
      datasource (e.g. ``postgres://host:5432``) and name is the fully qualified
      object name in it (e.g. ``database.schema.table``). sqllineage only knows
      ``schema.table`` from SQL text, so name is sqllineage's own ``str(table)``.
      Unqualified tables get ``<default>`` as schema unless ``DEFAULT_SCHEMA`` is
      configured, and the database part is never known.
    - A single ``dataset_namespace`` is used for every dataset. Queries reading from
      multiple datasources (e.g. federated query engines) can't be told apart.
    - :class:`sqllineage.core.models.Path` (e.g. ``s3://bucket/key``) uses its full URI
      as name under the same ``dataset_namespace``, rather than OpenLineage's
      ``scheme://bucket`` namespace plus key name convention.
    - Unexpanded wildcard ``*`` and columns that can't be resolved to a single table
      are left out of the columnLineage facet.

    :param holder: the lineage holder to convert
    :param sql: SQL text, used for the SQL job facet
    :param job_namespace: OpenLineage namespace of the job
    :param job_name: OpenLineage name of the job
    :param dataset_namespace: OpenLineage namespace used for every dataset
    :param run_id: run id (UUID string), a random UUID is generated if not supplied
    :param event_time: event time for both events, current UTC time if not supplied
    :return: a list of JSON-serializable dict: [START event, COMPLETE event]
    """
    targets = {str(t) for t in holder.target_tables}
    column_lineage: dict[str, dict[str, set[tuple[str, str]]]] = {}
    for path in holder.get_column_lineage():
        src_col, tgt_col = path[0], path[-1]
        if not (_is_valid_field(src_col) and _is_valid_field(tgt_col)):
            continue
        tgt_name = str(tgt_col.parent)
        if tgt_name in targets:
            column_lineage.setdefault(tgt_name, {}).setdefault(
                tgt_col.raw_name, set()
            ).add((str(src_col.parent), src_col.raw_name))

    def _dataset(table: Table | Path) -> dict[str, Any]:
        name = str(table)
        facets: dict[str, Any] = {}
        if fields := column_lineage.get(name):
            facets["columnLineage"] = {
                "_producer": OPENLINEAGE_PRODUCER,
                "_schemaURL": OPENLINEAGE_COLUMN_LINEAGE_FACET_SCHEMA_URL,
                "fields": {
                    field: {
                        "inputFields": [
                            {"namespace": dataset_namespace, "name": n, "field": c}
                            for n, c in sorted(input_fields)
                        ]
                    }
                    for field, input_fields in sorted(fields.items())
                },
            }
        return {"namespace": dataset_namespace, "name": name, "facets": facets}

    event = {
        "eventTime": (event_time or datetime.now(UTC)).isoformat(),
        "producer": OPENLINEAGE_PRODUCER,
        "schemaURL": OPENLINEAGE_SCHEMA_URL,
        "run": {"runId": run_id or str(uuid.uuid4()), "facets": {}},
        "job": {
            "namespace": job_namespace,
            "name": job_name,
            "facets": {
                "sql": {
                    "_producer": OPENLINEAGE_PRODUCER,
                    "_schemaURL": OPENLINEAGE_SQL_FACET_SCHEMA_URL,
                    "query": sql,
                }
            },
        },
        "inputs": [_dataset(t) for t in sorted(holder.source_tables, key=str)],
        "outputs": [_dataset(t) for t in sorted(holder.target_tables, key=str)],
    }
    return [
        {"eventType": event_type, **copy.deepcopy(event)}
        for event_type in ("START", "COMPLETE")
    ]


def _is_valid_field(column: Column) -> bool:
    return column.raw_name != "*" and isinstance(column.parent, (Table, Path))
