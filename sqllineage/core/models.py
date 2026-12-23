import warnings
from typing import Any, NamedTuple

from sqllineage.config import SQLLineageConfig
from sqllineage.exceptions import SQLLineageException
from sqllineage.utils.helpers import escape_identifier_name


class SourcePosition(NamedTuple):
    """
    Position of a parse tree node in the analyzed SQL text. Both line and column are
    1-based.
    """

    line: int
    column: int

    def __str__(self):
        return f"{self.line}:{self.column}"


class Schema:
    """
    Data Class for Schema
    """

    unknown = "<default>"

    def __init__(self, name: str | None = None):
        """
        :param name: schema name
        """
        if name:
            self.raw_name = escape_identifier_name(name)
        elif SQLLineageConfig.DEFAULT_SCHEMA:
            self.raw_name = escape_identifier_name(SQLLineageConfig.DEFAULT_SCHEMA)
        else:
            self.raw_name = escape_identifier_name(Schema.unknown)

    def __str__(self):
        return self.raw_name

    def __repr__(self):
        return "Schema: " + str(self)

    def __eq__(self, other):
        return isinstance(other, Schema) and str(self) == str(other)

    def __hash__(self):
        return hash(str(self))

    def __bool__(self):
        return str(self) != self.unknown


class Table:
    """
    Data Class for Table
    """

    def __init__(self, name: str, schema: Schema | None = None, **kwargs):
        """
        :param name: table name
        :param schema: schema as defined by :class:`Schema`. When omitted, the default
            schema configured by ``SQLLineageConfig`` is resolved at construction time.
        """
        escaped = kwargs.pop("escaped", False)
        if not escaped and "." in name:
            schema_name, table_name = name.rsplit(".", 1)
            if len(schema_name.split(".")) > 2:
                raise SQLLineageException("Invalid format for table name: %s.", name)
            self.schema = Schema(schema_name)
            self.raw_name = escape_identifier_name(table_name)
            if schema is not None and schema:
                warnings.warn("Name is in schema.table format, schema param is ignored")
        else:
            self.schema = schema if schema is not None else Schema()
            self.raw_name = name if escaped else escape_identifier_name(name)
        self.alias = escape_identifier_name(kwargs.pop("alias", self.raw_name))
        self._str_cache = f"{self.schema}.{self.raw_name}"
        self._hash_cache = hash(self._str_cache)

    def __str__(self):
        return self._str_cache

    def __repr__(self):
        return "Table: " + str(self)

    def __eq__(self, other):
        return isinstance(other, Table) and str(self) == str(other)

    def __hash__(self):
        return self._hash_cache

    @staticmethod
    def of(table: Any) -> "Table":
        raise NotImplementedError


class Path:
    """
    Data Class for Path
    """

    def __init__(self, uri: str):
        """
        :param uri: uri of the path
        """
        self.uri = escape_identifier_name(uri)

    def __str__(self):
        return self.uri

    def __repr__(self):
        return "Path: " + str(self)

    def __eq__(self, other):
        return isinstance(other, Path) and self.uri == other.uri

    def __hash__(self):
        return hash(self.uri)


class SubQuery:
    """
    Data Class for SubQuery
    """

    def __init__(
        self,
        subquery: Any,
        subquery_raw: str,
        alias: str | None,
        position: SourcePosition,
    ):
        """
        :param subquery: subquery as a node in AST, parser specific
        :param subquery_raw: subquery raw SQL string
        :param alias: subquery alias name, None when the SQL does not alias it
        :param position: where the subquery sits in the analyzed SQL text
        """
        self.query = subquery
        self.query_raw = subquery_raw
        self.position = position
        # alias doubles as the key of the subquery vertex, so it must be unique
        # per subquery: an anonymous subquery cannot use "" here, otherwise every
        # anonymous subquery would collapse into a single node
        self.alias = (
            escape_identifier_name(alias)
            if alias is not None
            else f"subquery@{position}"
        )
        # the alias has to stay exactly as written in the SQL for qualified column
        # lookup, hence the position is appended to the display name only
        self._display = f"{self.alias}@{position}" if alias is not None else self.alias

    def __str__(self):
        return self._display

    def __repr__(self):
        return "SubQuery: " + str(self)

    def __eq__(self, other):
        return (
            isinstance(other, SubQuery)
            and self.query_raw == other.query_raw
            and self.position == other.position
        )

    def __hash__(self):
        return hash((self.query_raw, self.position))

    @staticmethod
    def of(subquery: Any, alias: str | None) -> "SubQuery":
        raise NotImplementedError


class Column:
    """
    Data Class for Column
    """

    def __init__(self, name: str, **kwargs):
        """
        :param name: column name
        :param parent: :class:`Table` or :class:`SubQuery`
        :param kwargs:
        """
        self._parent: set[Path | Table | SubQuery] = set()
        self.raw_name = (
            name if kwargs.pop("escaped", False) else escape_identifier_name(name)
        )
        self.source_columns = [
            (
                escape_identifier_name(raw_name),
                escape_identifier_name(qualifier) if qualifier is not None else None,
            )
            for raw_name, qualifier in kwargs.pop(
                "source_columns", ((self.raw_name, None),)
            )
        ]
        self.from_alias = kwargs.pop("from_alias", False)
        # column names excluded by a wildcard's EXCEPT/EXCLUDE clause, like
        # `SELECT * EXCEPT (col1, col2)`, applied when this column is a wildcard
        # and gets expanded against the source table/subquery's actual columns
        self.except_columns = [
            escape_identifier_name(c) for c in kwargs.pop("except_columns", [])
        ]

    def __str__(self):
        try:
            return self._str_cache
        except AttributeError:
            p = self.parent
            result = (
                f"{p}.{self.raw_name}"
                if p is not None and not isinstance(p, Path)
                else self.raw_name
            )
            self._str_cache = result
            return result

    def __repr__(self):
        return "Column: " + str(self)

    def __eq__(self, other):
        return (
            isinstance(other, Column)
            and str(self) == str(other)
            and self.parent == other.parent
        )

    def __hash__(self):
        try:
            return self._hash_cache
        except AttributeError:
            result = self._hash_cache = hash(str(self))
            return result

    @property
    def parent(self) -> Path | Table | SubQuery | None:
        if len(self._parent) == 1:
            for p in self._parent:
                return p
        return None

    @parent.setter
    def parent(self, value: Path | Table | SubQuery):
        self._parent.add(value)
        self.__dict__.pop("_str_cache", None)
        self.__dict__.pop("_hash_cache", None)

    @property
    def parent_candidates(self) -> list[Path | Table | SubQuery]:
        return sorted(self._parent, key=lambda p: str(p))

    @staticmethod
    def of(column: Any, **kwargs) -> "Column":
        """
        Build a 'Column' object
        :param column: column segment or token
        :return:
        """
        raise NotImplementedError

    def to_source_columns(self, alias_mapping: dict[str, Path | Table | SubQuery]):
        """
        Best guess for source table given all the possible table/subquery and their
        alias.
        """

        def _to_src_col(
            name: str, parent: Path | Table | SubQuery | None = None
        ) -> Column:
            # names in self.source_columns are already normalized by
            # escape_identifier_name in __init__, avoid double-processing which would
            # lowercase case-sensitive quoted identifiers (e.g. "Abc" -> "abc")
            col = Column(name, escaped=True)
            if parent:
                col.parent = parent
            return col

        source_columns = set()
        for src_col, qualifier in self.source_columns:
            if qualifier is None:
                if src_col == "*":
                    # select *
                    for table in set(alias_mapping.values()):
                        source_columns.add(_to_src_col(src_col, table))
                else:
                    # select unqualified column
                    source = _to_src_col(src_col, None)
                    for table in set(alias_mapping.values()):
                        # in case of only one table, we get the right answer
                        # in case of multiple tables, a bunch of possible tables are set
                        source.parent = table
                    source_columns.add(source)
            else:
                if alias_mapping.get(qualifier):
                    source_columns.add(
                        _to_src_col(src_col, alias_mapping.get(qualifier))
                    )
                else:
                    source_columns.add(_to_src_col(src_col, Table(qualifier)))
        return source_columns


class LateralView(SubQuery):
    """
    Data Class for LATERAL VIEW supported by hive and sparksql, or a table function in
    FROM clause like UNNEST:

    .. code-block:: sql

        FROM tab LATERAL VIEW explode(tab.col1) alias AS col2
        FROM tab CROSS JOIN UNNEST(tab.col1) AS alias (col2)
        FROM tab CROSS APPLY (VALUES (tab.col1), (tab.col2)) AS alias (col3)

    A lateral view is read like a subquery named alias, whose columns are generated by a
    table generating function, or by the expressions at the same position in each row of
    a VALUES list.
    """

    def __init__(
        self,
        subquery: Any,
        subquery_raw: str,
        alias: str | None,
        position: SourcePosition,
        function_generator: Column | None,
        values_generators: list[list[Column]] | None,
        column_names: list[str],
        alias_as_column: bool = False,
    ):
        """
        :param function_generator: the table generating function, like
            explode(tab.col1), as a column, generating every column of the lateral view.
            None if not parsed or for a VALUES list. Mutually exclusive with
            values_generators
        :param values_generators: for a VALUES list, the expressions generating each
            column, one list per column alias in the same order. None for a table
            generating function. Mutually exclusive with function_generator
        :param column_names: column aliases of the lateral view, empty when the SQL does
            not specify them
        :param alias_as_column: whether the alias also names the single generated column
            when neither column aliases are specified nor any column is referred to
            through the alias, like bigquery UNNEST(tab.col1) AS col2
        """
        super().__init__(subquery, subquery_raw, alias, position)
        self.function_generator = function_generator
        self.values_generators = values_generators
        self.alias_as_column = alias_as_column
        self.columns = [
            self._generated_column(column_name) for column_name in column_names
        ]

    def _generated_column(self, name: str) -> Column:
        column = Column(name)
        column.parent = self
        return column

    def implicit_alias_columns(self) -> list[Column]:
        """
        The columns implied by the alias when the SQL neither specifies column aliases
        nor refers to any column through the alias, so the alias names the single
        generated column, like bigquery UNNEST(tab.col1) AS col2. Empty for a lateral
        view whose alias only names the view.
        """
        if self.alias_as_column and self.alias is not None:
            return [self._generated_column(self.alias)]
        return []

    def generators_for_columns(
        self, columns: list[Column]
    ) -> list[tuple[Column, list[Column]]]:
        """
        Pair each generated column with the expressions generating it: the table
        generating function for every column, or for a VALUES list, the expressions at
        the column's position in each row.

        :param columns: the generated columns of the lateral view, in the order of its
            column aliases
        """
        if self.values_generators is not None:
            return list(zip(columns, self.values_generators))
        function_generators = (
            [] if self.function_generator is None else [self.function_generator]
        )
        return [(column, function_generators) for column in columns]
