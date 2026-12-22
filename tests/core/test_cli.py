import os
from pathlib import Path
from unittest.mock import patch

import pytest

from sqllineage.cli import main
from sqllineage.config import SQLLineageConfig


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


def _write_utf8_sql(tmp_path: Path, bom: bool = False) -> str:
    sql = "insert into tab_target select * from tab_src -- 中文備註 \U0001f680\n"
    sql_file = tmp_path / "query.sql"
    sql_file.write_bytes((b"\xef\xbb\xbf" if bom else b"") + sql.encode("utf-8"))
    return str(sql_file)


def test_file_encoding_option(tmp_path, capsys):
    sql_file = _write_utf8_sql(tmp_path)
    main(["-f", sql_file, "--encoding", "utf-8"])
    out = capsys.readouterr().out
    assert "<default>.tab_src" in out
    assert "<default>.tab_target" in out


def test_file_encoding_option_utf8_sig_strips_bom(tmp_path, capsys):
    sql_file = _write_utf8_sql(tmp_path, bom=True)
    main(["-f", sql_file, "--encoding", "utf-8-sig"])
    out = capsys.readouterr().out
    assert "<default>.tab_src" in out
    assert "\ufeff" not in out


_real_open = open


def _open_with_cp950_default(file, *args, encoding=None, **kwargs):
    # simulate a Traditional Chinese Windows, where open() without an explicit
    # encoding falls back to the ANSI code page cp950
    return _real_open(file, *args, encoding=encoding or "cp950", **kwargs)


@patch("sqllineage.utils.helpers.open", new=_open_with_cp950_default, create=True)
def test_file_encoding_option_overrides_platform_default(tmp_path, capsys):
    sql_file = _write_utf8_sql(tmp_path)
    with pytest.raises(SystemExit) as e:
        main(["-f", sql_file])
    assert e.value.code == 1
    main(["-f", sql_file, "--encoding", "utf-8"])
    assert "<default>.tab_target" in capsys.readouterr().out


def test_file_unknown_encoding(tmp_path):
    sql_file = _write_utf8_sql(tmp_path)
    with pytest.raises(SystemExit) as e:
        main(["-f", sql_file, "--encoding", "no-such-encoding"])
    assert e.value.code == 1
