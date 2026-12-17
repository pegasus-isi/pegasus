import json
import os
import runpy
from pathlib import Path

import pytest

import Pegasus.cli.main
from Pegasus.client._client import EM_RUN_FILE_ENV

SCRIPT = Path(Pegasus.cli.main.__file__).parent / "pegasus-run.py"


@pytest.fixture
def submit_dir(tmp_path):
    d = tmp_path / "submit dir"
    d.mkdir()
    (d / "braindump.yml").write_text("type: dag\ndag: wf-0.dag\ncondor_log: wf-0.log\n")
    (d / "wf-0.dag").touch()
    (d / "wf-0.dag.condor.sub").touch()
    return d.resolve()


@pytest.fixture
def submitted(tmp_path, monkeypatch):
    """Put a fake condor_submit on PATH; return the file it creates."""
    marker = tmp_path.resolve() / "submitted"
    exe = tmp_path.resolve() / "bin" / "condor_submit"
    exe.parent.mkdir()
    exe.write_text(f"#!/bin/sh\ntouch '{marker}'\necho '1.0 - 1.0'\n")
    exe.chmod(0o755)
    monkeypatch.setenv("PATH", str(exe.parent), prepend=os.pathsep)
    return marker


@pytest.fixture
def run(runner):
    cmd = runpy.run_path(str(SCRIPT))["pegasus_run"]
    return lambda *args: runner.invoke(cmd, [str(a) for a in args])


class TestPegasusRun:
    def test_submits(self, run, submit_dir, submitted, monkeypatch):
        monkeypatch.delenv(EM_RUN_FILE_ENV, raising=False)
        result = run(submit_dir)
        assert result.exit_code == 0, result.output
        assert submitted.exists()


class TestUnderEnsembleManager:
    @pytest.fixture
    def run_file(self, tmp_path, monkeypatch):
        f = tmp_path.resolve() / "wf.plan.run"
        monkeypatch.setenv(EM_RUN_FILE_ENV, str(f))
        return f

    def test_reports_instead_of_submitting(self, run, submit_dir, submitted, run_file):
        run_file.write_text("pegasus-run /planned\n")
        result = run(submit_dir)
        assert result.exit_code == 0, result.output
        assert not submitted.exists()
        assert run_file.read_text() == (
            f"pegasus-run /planned\npegasus-run {submit_dir}\n"
        )

    def test_json(self, run, submit_dir, submitted, run_file):
        # pegasus-plan --json --submit and Client.run() parse stdout
        result = run("--json", submit_dir)
        assert json.loads(result.stdout)["dag"] == "wf-0.dag"
        assert not submitted.exists()

    def test_unwritable_run_file(
        self, run, submit_dir, submitted, tmp_path, monkeypatch
    ):
        monkeypatch.setenv(EM_RUN_FILE_ENV, str(tmp_path / "missing" / "f"))
        assert run(submit_dir).exit_code == 1
        assert not submitted.exists()

    def test_invalid_submit_dir(self, run, tmp_path, run_file):
        assert run(tmp_path).exit_code == 1
        assert not run_file.exists()
