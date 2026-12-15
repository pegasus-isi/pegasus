import errno
import os
import re
import sys
import unittest
import uuid
from unittest.mock import patch

import pymysql
import pytest
from sqlalchemy import create_engine

from Pegasus.db import connection
from Pegasus.db.admin.admin_loader import *
from Pegasus.db.schema import *


class TestConnection(unittest.TestCase):
    def test_mysql_uses_pymysql(self):
        with patch.dict(sys.modules):
            sys.modules.pop("MySQLdb", None)
            sys.modules.pop("_mysql", None)

            connection._validate("mysql://user@localhost/database")
            engine = create_engine("mysql://user@localhost/database")

            self.assertIs(engine.dialect.dbapi, pymysql)

    def test_non_existent_url(self):
        dburi = "jdbc:mysql://localhost/unknown-db"
        self.assertRaises(connection.ConnectionError, connection.connect, dburi)

        dburi = "jdbc:mysql://root@localhost/unknown-db"
        self.assertRaises(connection.ConnectionError, connection.connect, dburi)

        dburi = "jdbc:mysql://localhost:1111/unknown-db"
        self.assertRaises(connection.ConnectionError, connection.connect, dburi)

        dburi = "sqlite:test-url.db"
        self.assertRaises(connection.ConnectionError, connection.connect, dburi)

        dburi = "test.db"
        self.assertRaises(connection.ConnectionError, connection.connect, dburi)

        dburi = "jdbc:invalid://localhost/testdb"
        self.assertRaises(connection.ConnectionError, connection.connect, dburi)

    def test_jdbc_sqlite(self):
        filename = str(uuid.uuid4())
        _silentremove(filename)
        dburi = f"jdbc:sqlite:{filename}"
        db = connection.connect(dburi, create=True, verbose=False)
        self.assertEqual(get_version(db), CURRENT_DB_VERSION)
        db.close()
        _remove(filename)

        filename = "/tmp/" + str(uuid.uuid4())
        _silentremove(filename)
        dburi = f"jdbc:sqlite:{filename}"
        db = connection.connect(dburi, create=True, verbose=False)
        self.assertEqual(get_version(db), CURRENT_DB_VERSION)
        db.close()
        _remove(filename)

        dburi = f"jdbc:sqlite:/{filename}"
        db = connection.connect(dburi, create=True, verbose=False)
        self.assertEqual(get_version(db), CURRENT_DB_VERSION)
        db.close()
        _remove(filename)

    def test_connection_by_uri(self):
        filename = str(uuid.uuid4())
        _silentremove(filename)
        dburi = f"sqlite:///{filename}"
        db = connection.connect(
            dburi, echo=False, schema_check=True, create=True, verbose=False
        )
        db.close()
        _remove(filename)


class TestMissingSQLiteFile:
    """connect() without create=True must not leave an empty SQLite file."""

    @pytest.mark.parametrize("schema_check", [True, False])
    def test_missing_file_not_created(self, tmp_path, schema_check):
        path = tmp_path / "workflow.db"
        with pytest.raises(connection.ConnectionError, match="does not exist") as e:
            connection.connect(f"sqlite:///{path}", schema_check=schema_check)
        assert "pegasus-db-admin create" in str(e.value)
        assert not path.exists()

    def test_missing_jdbc_file(self, tmp_path):
        path = tmp_path / "workflow.db"
        with pytest.raises(connection.ConnectionError, match="does not exist"):
            connection.connect(f"jdbc:sqlite:{path}")
        assert not path.exists()

    def test_empty_file(self, tmp_path):
        path = tmp_path / "workflow.db"
        path.touch()
        with pytest.raises(connection.ConnectionError, match="is empty"):
            connection.connect(f"sqlite:///{path}", db_type=connection.DBType.MASTER)

    @pytest.mark.parametrize("touch", [False, True])
    def test_create_initializes(self, tmp_path, touch):
        path = tmp_path / "workflow.db"
        if touch:
            path.touch()
        db = connection.connect(f"sqlite:///{path}", create=True, verbose=False)
        db.close()
        db = connection.connect(f"sqlite:///{path}", print_version=False)
        assert get_version(db) == CURRENT_DB_VERSION
        db.close()

    def test_create_prints_nothing_when_asked(self, tmp_path, capsys):
        connection.connect(
            f"sqlite:///{tmp_path / 'w.db'}",
            create=True,
            verbose=False,
            print_version=False,
        ).close()
        assert capsys.readouterr().out == ""

    @pytest.mark.parametrize(
        "dburi,expected",
        [
            ("sqlite://", None),
            ("sqlite:///:memory:", None),
            ("sqlite:///file:x?mode=memory&uri=true", None),
            ("mysql://u@localhost/db", None),
            ("sqlite:////abs/w.db", "/abs/w.db"),
            ("sqlite:///rel/w.db", "rel/w.db"),
        ],
    )
    def test_sqlite_file_path(self, dburi, expected):
        assert connection._sqlite_file_path(dburi) == expected

    def test_in_memory_unaffected(self):
        db = connection.connect("sqlite://", create=True, verbose=False)
        assert get_version(db) == CURRENT_DB_VERSION
        db.close()

    @pytest.mark.parametrize(
        "db_type,mode",
        [(connection.DBType.MASTER, 0o600), (connection.DBType.WORKFLOW, 0o744)],
    )
    def test_new_file_permissions(self, tmp_path, db_type, mode):
        path = tmp_path / "w.db"
        connection.connect(
            f"sqlite:///{path}", create=True, db_type=db_type, verbose=False
        ).close()
        assert path.stat().st_mode & 0o777 == mode


class TestMasterURI:
    def test_does_not_touch_missing_master_db(self, tmp_path, monkeypatch):
        monkeypatch.setenv("HOME", str(tmp_path))
        uri = connection._get_master_uri()
        assert uri == f"sqlite:///{tmp_path}/.pegasus/workflow.db"
        assert (tmp_path / ".pegasus").is_dir()
        assert not (tmp_path / ".pegasus" / "workflow.db").exists()


def _silentremove(filename):
    try:
        os.remove(filename)
    except OSError as e:
        if e.errno != errno.ENOENT:  # errno.ENOENT = no such file or directory
            raise  # re-raise exception if a different error occurred


def _remove(filename):
    for f in os.listdir("."):
        if re.search(filename + ".*", f):
            os.remove(f)
    _silentremove(filename)


if __name__ == "__main__":
    unittest.main()
