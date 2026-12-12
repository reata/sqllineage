# OpenLineage JSON schemas

Unmodified copies of the OpenLineage spec schemas, used only by `tests/core/test_openlineage.py` to validate exported events offline.

| File | Schema `$id` |
|---|---|
| `OpenLineage.json` | `https://openlineage.io/spec/2-0-2/OpenLineage.json` |
| `ColumnLineageDatasetFacet.json` | `https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json` |
| `SQLJobFacet.json` | `https://openlineage.io/spec/facets/1-1-0/SQLJobFacet.json` |

- Source: https://github.com/OpenLineage/OpenLineage/tree/main/spec, at commit `23990248313d7a89bc7f56680fa830b506e54122`
- Copyright: contributors to the OpenLineage project
- License: Apache License 2.0, see `LICENSE` in this directory. The upstream `NOTICE.txt` is included as required by section 4(d) of the license.

To update, copy the new schema versions from upstream and bump the `*_SCHEMA_URL` constants in `sqllineage/io.py` to match.
