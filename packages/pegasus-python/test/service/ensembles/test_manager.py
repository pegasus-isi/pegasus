import os
import time
from unittest.mock import MagicMock

import pytest

from Pegasus import user
from Pegasus.client._client import EM_RUN_FILE_ENV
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


class TestRun:
    def test_submits(self, mocker, tmp_path, workflow):
        # with PEGASUS_EM_RUN_FILE in the environment pegasus-run would not submit
        mocker.patch.dict(os.environ, {EM_RUN_FILE_ENV: "/run"})
        mocker.patch.object(manager, "get_pegasus_bin", return_value="/pegasus")
        mocker.patch.object(manager, "get_condor_bin", return_value="/condor")
        runscript = mocker.patch.object(manager, "runscript")
        workflow.submitdir = str(tmp_path / "sub dir")
        os.mkdir(workflow.submitdir)

        WorkflowProcessor(None, workflow).run()

        (script,), kwargs = runscript.call_args
        assert script == f"pegasus-run '{workflow.submitdir}' >>/log 2>&1"
        assert EM_RUN_FILE_ENV not in kwargs["env"]


class TestPlan:
    """Run plan commands through the real shell pipeline."""

    UUID = "3c45f6a2-9d1b-4f0e-8a57-0c1d2e3f4a5b"

    @pytest.fixture
    def submitdir(self, tmp_path):
        def _submitdir(name, braindump=f"wf_uuid: {self.UUID}\n"):
            d = tmp_path / name
            d.mkdir()
            (d / "braindump.yml").write_text(braindump)
            return str(d)

        return _submitdir

    @pytest.fixture
    def plan(self, mocker, tmp_path):
        mocker.patch.object(
            manager, "get_script_env", side_effect=lambda: dict(os.environ)
        )
        w = MagicMock()
        w.name = "wf"
        w.get_basedir.return_value = str(tmp_path)
        em_dir = tmp_path / "em dir"
        em_dir.mkdir()
        for name in ("pid", "log", "run", "result"):
            getattr(w, f"get_{name}file").return_value = str(em_dir / f"wf.{name}")

        def _plan(command):
            w.get_plan_command.return_value = command
            p = WorkflowProcessor(None, w)
            p.plan()
            deadline = time.time() + 30
            while p.planning():
                assert time.time() < deadline, "plan command did not finish"
                time.sleep(0.05)
            return p

        return _plan

    @staticmethod
    def report(submitdir):
        "What pegasus-plan and pegasus-run do"
        return f"echo 'pegasus-run {submitdir}' >> \"$PEGASUS_EM_RUN_FILE\""

    @pytest.mark.parametrize("name", ["sd", "s d"])
    def test_reported(self, plan, submitdir, name):
        # nothing about the submit dir in the output
        sd = submitdir(name)
        p = plan(f"echo planning; {self.report(sd)}")
        assert p.planning_successful()
        assert p.find_submitdir() == sd
        assert p.get_wf_uuid() == self.UUID

    @pytest.mark.parametrize("options", ["", " ", " --grid ", "--json  --grid "])
    def test_printed(self, plan, submitdir, options):
        sd = submitdir("sd")
        p = plan(f"echo 'pegasus-run {options}{sd}'")
        assert p.planning_successful()
        assert p.find_submitdir() == sd

    def test_relative_to_basedir(self, plan, submitdir):
        sd = submitdir("sd")
        p = plan("echo 'pegasus-run sd'")
        assert p.planning_successful()
        assert p.find_submitdir() == sd

    def test_reported_and_printed(self, mocker, plan, submitdir):
        log = mocker.patch.object(manager, "log")
        sd = submitdir("sd")
        p = plan(f"{self.report(sd)}; echo 'pegasus-run  {sd}'")
        assert p.find_submitdir() == sd
        log.warning.assert_not_called()

    def test_printed_then_reported(self, plan, submitdir):
        # lines must be in order, the last workflow is the one to run
        first, last = submitdir("first"), submitdir("last")
        p = plan(f"echo 'pegasus-run {first}'; sleep 1; {self.report(last)}")
        assert p.find_submitdir() == last

    def test_last_of_several_workflows(self, mocker, plan, submitdir):
        log = mocker.patch.object(manager, "log")
        first, last = submitdir("first"), submitdir("last")
        p = plan(f"{self.report(first)}; {self.report(last)}")
        assert p.find_submitdir() == last
        assert "several workflows" in log.warning.call_args.args[0]

    @pytest.mark.parametrize(
        "command",
        [
            "echo boom; exit 1",
            # the planner's warnings mention "pegasus-runtime-prediction"
            "echo 'Skipping pegasus-runtime-prediction for it'",
            "echo pegasus-runtime-prediction /x",
            "echo 'pegasus-run '",
            "echo 'pegasus-run /not/a/submit/dir'",
        ],
    )
    def test_nothing_planned(self, plan, command):
        assert not plan(command).planning_successful()

    @pytest.mark.parametrize("braindump", ["user: ryan\n", "{", ""])
    def test_bad_braindump(self, plan, submitdir, braindump):
        # must fail here, the workflow would stay in PLANNING state otherwise
        sd = submitdir("sd", braindump)
        assert not plan(self.report(sd)).planning_successful()

    def test_replan_ignores_previous_submit_dir(self, plan, submitdir):
        assert plan(self.report(submitdir("sd"))).planning_successful()
        assert not plan("exit 1").planning_successful()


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
