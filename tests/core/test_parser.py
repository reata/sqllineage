from sqlfluff.core import Linter

from sqllineage.core.parser.sqlfluff.extractors.base import BaseExtractor
from sqllineage.core.parser.sqlfluff.utils import find_from_expression_element


def test_extractor_statement_types_are_unique():
    statement_types = [
        statement_type
        for extractor in BaseExtractor.__subclasses__()
        for statement_type in extractor.SUPPORTED_STMT_TYPES
    ]

    assert statement_types
    assert len(statement_types) == len(set(statement_types))


def test_return_none_find_from_expression_element():
    file_segment = Linter(dialect="ansi").parse_string("TRUNCATE TABLE tab").tree
    assert find_from_expression_element(file_segment) is None
