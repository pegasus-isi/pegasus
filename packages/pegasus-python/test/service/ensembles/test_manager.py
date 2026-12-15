import os
from unittest.mock import MagicMock

import pytest

from Pegasus import user
from Pegasus.db import connection
from Pegasus.db.admin.admin_loader import CURRENT_DB_VERSION, get_version
from Pegasus.db.ensembles import EMError, EnsembleStates
from Pegasus.service.ensembles import manager
from Pegasus.service.ensembles.manager import EnsembleProcessor, WorkflowProcessor


@pytest.fixture
def workflow():
    w = MagicMock(submitdir="/sub dir", state="RUNNING")
    w.name = "wf"
    w.get_logfile.return_value = "/log"
    return w


class TestRemove:
    def test_runs_pegasus_remove(self, mocker, workflow):
        runscript = mocker.patch.object(manager, "runscript")
        mocker.patch.object(manager, "get_script_env", return_value={})

        WorkflowProcessor(None, workflow).remove()

        runscript.assert_called_once_with(
            "pegasus-remove '/sub dir' >>/log 2>&1", env={}
        )

    def test_failure(self, mocker, workflow):
        mocker.patch.object(manager, "runscript", side_effect=EMError("rc 1"))
        mocker.patch.object(manager, "get_script_env", return_value={})

        with pytest.raises(EMError, match="pegasus-remove failed, see /log"):
            WorkflowProcessor(None, workflow).remove()


class TestHandleRunning:
    def _processor(self, dao):
        ensemble = MagicMock(state=EnsembleStates.ACTIVE, workflows=[])
        ep = EnsembleProcessor(dao, ensemble)
        ep.Processor = MagicMock()
        ep.Processor.return_value.pending.return_value = False
        ep.Processor.return_value.running.return_value = False
        return ep

    def test_aborted_meanwhile_is_left_alone(self, workflow):
        dao = MagicMock()

        def abort(w):
            w.state = "ABORTED"

        dao.session.refresh.side_effect = abort

        self._processor(dao).handle_running(workflow)

        workflow.set_state.assert_not_called()

    def test_finished(self, workflow):
        dao = MagicMock()
        ep = self._processor(dao)
        ep.Processor.return_value.running_successful.return_value = True

        ep.handle_running(workflow)

        workflow.set_state.assert_called_once_with("SUCCESSFUL")


class TestInitMasterDB:
    @pytest.fixture
    def home(self, tmp_path, mocker):
        u = user.User(os.getuid(), os.getgid(), "u", str(tmp_path))
        mocker.patch.object(manager.user, "get_user_by_uid", return_value=u)
        return u

    def _assert_usable(self, u):
        # a plain reader (schema check, no create) must succeed
        db = connection.connect(u.get_master_db_url(), print_version=False)
        assert get_version(db) == CURRENT_DB_VERSION
        db.close()

    def test_creates_missing_dir_and_db(self, home, capsys):
        assert manager.init_master_db() == home.get_master_db()
        assert os.stat(home.get_master_db()).st_mode & 0o777 == 0o600
        self._assert_usable(home)
        # silent: nothing printed to the server's stdout
        assert capsys.readouterr().out == ""

    def test_initializes_empty_file(self, home):
        os.makedirs(home.get_pegasus_dir())
        open(home.get_master_db(), "w").close()

        manager.init_master_db()
        self._assert_usable(home)

    def test_idempotent(self, home):
        manager.init_master_db()
        mtime = os.stat(home.get_master_db()).st_mtime_ns
        manager.init_master_db()
        self._assert_usable(home)
        assert os.stat(home.get_master_db()).st_mtime_ns == mtime

    def test_failure_raises_emerror(self, home, mocker):
        mocker.patch.object(
            manager.connection,
            "connect",
            side_effect=connection.ConnectionError("boom"),
        )
        with pytest.raises(EMError, match="Unable to initialize master database"):
            manager.init_master_db()
