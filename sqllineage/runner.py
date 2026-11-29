import logging
import warnings
from collections import OrderedDict
from collections.abc import Callable
from datetime import datetime
from functools import wraps
from typing import Any, assert_never

from sqllineage import DEFAULT_DIALECT, SQLPARSE_DIALECT
from sqllineage.core.holders import SQLLineageHolder
from sqllineage.core.metadata.dummy import DummyMetaDataProvider
from sqllineage.core.metadata_provider import MetaDataProvider
from sqllineage.core.models import Column, Path, Table
from sqllineage.core.parser.sqlfluff.analyzer import SqlFluffLineageAnalyzer
from sqllineage.core.parser.sqlparse.analyzer import SqlParseLineageAnalyzer
from sqllineage.drawing import draw_lineage_graph
from sqllineage.io import to_cytoscape, to_openlineage
from sqllineage.utils.constant import LineageLevel

logger = logging.getLogger(__name__)


def lazy_method(func):
    @wraps(func)
    def wrapper(*args, **kwargs):
        self = args[0]
        if not self._evaluated:
            self._eval()
        return func(*args, **kwargs)

    return wrapper


def lazy_property(func):
    return property(lazy_method(func))


class LineageRunner:
    def __init__(
        self,
        sql: str,
        dialect: str = DEFAULT_DIALECT,
        metadata_provider: MetaDataProvider = DummyMetaDataProvider(),
        verbose: bool = False,
        silent_mode: bool = False,
        draw_options: dict[str, Any] | None = None,
        file_path: str = ".",
    ):
        """
        The entry point of SQLLineage after command line options are parsed.

        :param sql: a string representation of SQL statements.
        :param dialect: sql dialect
        :param metadata_provider: metadata service object providing table schema
        :param verbose: verbose flag indicating whether statement-wise lineage result
            will be shown
        :param silent_mode: boolean flag indicating whether to skip lineage analysis for
            unknown statement types
        :param file_path: path of the SQL file.
        """
        if dialect == SQLPARSE_DIALECT:
            warnings.warn(
                f"dialect `{SQLPARSE_DIALECT}` is deprecated, "
                "use `ansi` or dialect of your SQL instead. "
                f"`{SQLPARSE_DIALECT}` will be completely removed in v1.6.x",
                DeprecationWarning,
                stacklevel=2,
            )
        self._sql = sql
        self._file_path = file_path
        self._verbose = verbose
        self._draw_options = draw_options if draw_options else {}
        self._evaluated = False
        self._stmt: list[str] = []
        self._dialect = dialect
        self._metadata_provider = metadata_provider
        self._silent_mode = silent_mode

    @lazy_method
    def __str__(self):
        """
        print out the Lineage Summary.
        """
        statements = self.statements()
        source_tables = "\n    ".join(str(t) for t in self.source_tables)
        target_tables = "\n    ".join(str(t) for t in self.target_tables)
        combined = f"""Statements(#): {len(statements)}
Source Tables:
    {source_tables}
Target Tables:
    {target_tables}
"""
        if self.intermediate_tables:
            intermediate_tables = "\n    ".join(
                str(t) for t in self.intermediate_tables
            )
            combined += f"""Intermediate Tables:
    {intermediate_tables}"""
        if self._verbose:
            result = ""
            for i, holder in enumerate(self._stmt_holders):
                stmt_short = statements[i].replace("\n", "")
                if len(stmt_short) > 50:
                    stmt_short = stmt_short[:50] + "..."
                content = str(holder).replace("\n", "\n    ")
                result += f"""Statement #{i + 1}: {stmt_short}
    {content}
"""
            combined = result + "==========\nSummary:\n" + combined
        return combined

    @lazy_method
    def to_cytoscape(
        self, level: LineageLevel = LineageLevel.TABLE
    ) -> list[dict[str, dict[str, str]]]:
        """
        to turn the DAG into cytoscape format.
        """
        match level:
            case LineageLevel.COLUMN:
                return to_cytoscape(
                    self._sql_holder.column_lineage_graph, compound=True
                )
            case LineageLevel.TABLE:
                return to_cytoscape(self._sql_holder.table_lineage_graph)
            case _:  # pragma: no cover
                assert_never(level)

    @lazy_method
    def to_openlineage(
        self,
        namespace: str,
        job_name: str,
        run_id: str | None = None,
        event_type: str = "COMPLETE",
        *,
        job_namespace: str | None = None,
        event_time: datetime | None = None,
    ) -> dict[str, Any]:
        """
        to export the lineage as an `OpenLineage <https://openlineage.io>`_ RunEvent,
        a plain dict that can be serialized with :func:`json.dumps`. The event conforms
        to the OpenLineage spec 2-0-2 JSON schema. Compatibility with specific backends
        has not been validated.

        Source tables become the event's inputs and target tables its outputs.
        Column-level lineage, where available, is attached to each output dataset as
        a ``columnLineage`` facet, and the SQL is attached to the job as a ``sql``
        facet.

        :param namespace: namespace of the datasets, usually identifying the data
            source, like ``postgres://host:5432`` or ``bigquery``. Paths with a URI
            scheme, like ``s3://bucket/key``, use their own namespace instead.
        :param job_name: name of the job
        :param run_id: UUID of the run, a random one is generated if not given
        :param event_type: one of START, RUNNING, COMPLETE, ABORT, FAIL, OTHER
        :param job_namespace: namespace of the job, defaults to ``namespace``
        :param event_time: time of the event, defaults to now. A naive datetime is
            treated as UTC.
        """
        return to_openlineage(
            self.source_tables,
            self.target_tables,
            self.get_column_lineage(),
            self._sql,
            namespace,
            job_name,
            run_id,
            event_type,
            job_namespace=job_namespace,
            dialect=None if self._dialect == SQLPARSE_DIALECT else self._dialect,
            event_time=event_time,
        )

    def draw(self) -> None:
        """
        to draw the lineage directed graph
        """
        draw_options = self._draw_options
        if draw_options.get("f") is None:
            draw_options.pop("f", None)
            draw_options["e"] = self._sql
            draw_options["dialect"] = self._dialect
            draw_options["metadata_provider"] = self._metadata_provider
        return draw_lineage_graph(**draw_options)

    @lazy_method
    def statements(self) -> list[str]:
        """
        a list of SQL statements.
        """
        return self._stmt

    @lazy_property
    def source_tables(self) -> list[Table | Path]:
        """
        a list of source :class:`sqllineage.core.models.Table`
        """
        return sorted(self._sql_holder.source_tables, key=lambda x: str(x))

    @lazy_property
    def target_tables(self) -> list[Table | Path]:
        """
        a list of target :class:`sqllineage.core.models.Table`
        """
        return sorted(self._sql_holder.target_tables, key=lambda x: str(x))

    @lazy_property
    def intermediate_tables(self) -> list[Table | Path]:
        """
        a list of intermediate :class:`sqllineage.core.models.Table`
        """
        return sorted(self._sql_holder.intermediate_tables, key=lambda x: str(x))

    @lazy_method
    def find_nodes(
        self, predicate: Callable[[Column | Table | Path], bool]
    ) -> list[Column | Table | Path]:
        """
        a list of :class:`sqllineage.core.models.Column`/
        :class:`sqllineage.core.models.Table`/:class:`sqllineage.core.models.Path`
        for which ``predicate`` is true. To discover a ``node`` to pass into
        :meth:`get_column_lineage`, filter the result to
        :class:`sqllineage.core.models.Column` instances first.
        """
        return self._sql_holder.find_nodes(predicate)

    @lazy_method
    def get_column_lineage(
        self,
        exclude_path_ending_in_subquery=True,
        exclude_subquery_columns=False,
        node: Column | None = None,
    ) -> list[tuple[Column, ...]]:
        """
        a list of column tuple :class:`sqllineage.core.models.Column`

        :param exclude_path_ending_in_subquery: exclude_subquery rename to
            exclude_path_ending_in_subquery exclude column from SubQuery in the ending
            path
        :param exclude_subquery_columns: exclude column from SubQuery in the path.
        :param node: restrict the result to paths that touch this column. Use
            :meth:`find_nodes` to discover a candidate, filtering its result to
            :class:`sqllineage.core.models.Column` instances first, since
            ``find_nodes`` can also return :class:`sqllineage.core.models.Table`
            and :class:`sqllineage.core.models.Path` vertices that this method
            rejects.
        """
        # sort by target column, then source column, then the full path as a
        # tiebreaker so paths sharing both endpoints get a deterministic order
        # regardless of Column's hash-randomization-dependent set iteration order
        return sorted(
            self._sql_holder.get_column_lineage(
                exclude_path_ending_in_subquery, exclude_subquery_columns, node
            ),
            key=lambda x: (str(x[-1]), str(x[0]), tuple(str(c) for c in x)),
        )

    def print_column_lineage(self, node: Column | None = None) -> None:
        """
        print column level lineage to stdout

        :param node: see :meth:`get_column_lineage`
        """
        for path in self.get_column_lineage(node=node):
            print(" <- ".join(str(col) for col in reversed(path)))

    def print_table_lineage(self) -> None:
        """
        print table level lineage to stdout
        """
        print(str(self))

    def _eval(self) -> None:
        analyzer = (
            SqlParseLineageAnalyzer(self._sql)
            if self._dialect == SQLPARSE_DIALECT
            else SqlFluffLineageAnalyzer(
                self._sql, self._file_path, self._dialect, self._silent_mode
            )
        )
        self._stmt = analyzer.statements
        with self._metadata_provider.session() as session:
            stmt_holders = []
            for idx, stmt in enumerate(self._stmt, start=1):
                try:
                    stmt_holder = analyzer.analyze(stmt, session.metadata_provider)
                except Exception as exc:
                    # a note shows up in tracebacks and in CLI logging, but keeps
                    # str(exc) unchanged
                    stmt_short = " ".join(stmt.split())[:50]
                    exc.add_note(
                        f"while analyzing statement #{idx} ({self._dialect} "
                        f"dialect): {stmt_short}"
                    )
                    raise
                if write := stmt_holder.write:
                    tgt_table = next(iter(write))
                    if isinstance(tgt_table, Table) and (
                        tgt_columns := stmt_holder.get_table_columns(tgt_table)
                    ):
                        session.register_session_metadata(tgt_table, tgt_columns)
                stmt_holders.append(stmt_holder)
            self._stmt_holders = stmt_holders
            self._sql_holder = SQLLineageHolder.of(
                session.metadata_provider, *self._stmt_holders
            )
        self._evaluated = True

    @staticmethod
    def supported_dialects() -> dict[str, list[str]]:
        """
        an ordered dict (so we can make sure the default parser implementation comes
        first) with key, value as parser_name, dialect list respectively
        """
        dialects = OrderedDict(
            [
                (
                    SqlFluffLineageAnalyzer.PARSER_NAME,
                    SqlFluffLineageAnalyzer.SUPPORTED_DIALECTS,
                ),
                (
                    SqlParseLineageAnalyzer.PARSER_NAME,
                    SqlParseLineageAnalyzer.SUPPORTED_DIALECTS,
                ),
            ]
        )
        return dialects
