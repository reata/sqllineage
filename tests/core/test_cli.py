import os
from pathlib import Path
from unittest.mock import patch

import pytest

from sqllineage.cli import main
from sqllineage.config import SQLLineageConfig
from sqllineage.exceptions import MetaDataProviderException

# SQLite cannot open an existing directory as a database. Constructing
# SQLAlchemyMetaDataProvider connects once to validate its URL, so this URL makes any
# code path that builds the provider fail deterministically.
_UNOPENABLE_SQLITE_URL = f"sqlite:///{os.path.dirname(os.path.abspath(__file__))}"


@patch("socketserver.BaseServer.serve_forever")
def test_cli_dummy(_):
    main([])
    main(["-e", "select * from dual"])
    main(["-e", "insert into foo select * from dual", "-l", "column"])
    for dirname, _, files in os.walk(SQLLineageConfig.DIRECTORY):
        if len(files) > 0:
            sql_file = str(Path(dirname).joinpath(Path(files[0])))
            main(["-f", sql_file])
            main(["-f", sql_file, "-g"])
            main(["-f", sql_file, "--silent_mode"])
            main(["-f", sql_file, "--sqlalchemy_url=sqlite:///:memory:"])
            main(["--sqlalchemy_url=sqlite:///:memory:", "-g"])
            with pytest.warns(
                UserWarning, match="Both -e and -f options are specified"
            ):
                main(["-e", "select * from dual", "-f", sql_file])
            break
    main(["-g"])
    main(["-ds"])
    main(
        [
            "-e",
            "insert overwrite table tab1 select * from tab1 union select * from tab2",
            "-g",
        ]
    )


def test_file_exception():
    for args in (["-f", str(Path().absolute())], ["-f", "nonexist_file"]):
        with pytest.raises(SystemExit) as e:
            main(args)
        assert e.value.code == 1


@patch("builtins.open", side_effect=PermissionError())
def test_file_permission_error(_):
    with pytest.raises(SystemExit) as e:
        main(["-f", __file__])
    assert e.value.code == 1


def test_dialects_do_not_connect_to_metadata_database(capsys):
    # --dialects never reads metadata. If the command still built the provider, this
    # URL would make it fail, so printing the dialect list proves it did not connect.
    main(["-ds", f"--sqlalchemy_url={_UNOPENABLE_SQLITE_URL}"])
    assert capsys.readouterr().out


def test_graph_visualization_checks_metadata_connection():
    # Graph visualization does use metadata, so building the provider must still fail
    # for this URL -- and do so before draw_lineage_graph starts a blocking webserver
    # that would hang the test.
    with pytest.raises(MetaDataProviderException):
        main(["-g", f"--sqlalchemy_url={_UNOPENABLE_SQLITE_URL}"])


def test_cli_invalid_port():
    for bad_port in ("-1", "65536", "99999", "not-an-integer"):
        with pytest.raises(SystemExit) as excinfo:
            main(["-g", "--port", bad_port])
        assert excinfo.value.code == 2
