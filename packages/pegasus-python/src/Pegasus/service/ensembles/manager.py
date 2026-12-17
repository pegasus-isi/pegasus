import datetime
import logging
import os
import shlex
import subprocess
import threading
import time

from sqlalchemy import select
from sqlalchemy.orm.exc import NoResultFound
from sqlalchemy.sql import text

from Pegasus import braindump, user
from Pegasus.client._client import EM_RUN_FILE_ENV
from Pegasus.db import connection
from Pegasus.db.ensembles import (
    EMError,
    Ensembles,
    EnsembleStates,
    EnsembleWorkflowStates,
)
from Pegasus.db.schema import MasterWorkflow, MasterWorkflowstate
from Pegasus.service.ensembles import emapp

log = logging.getLogger(__name__)


def pathfind(exe):
    PATH = os.getenv("PATH", "/bin:/usr/bin:/usr/local/bin")
    PATH = PATH.split(":")
    for prefix in PATH:
        exepath = os.path.join(prefix, exe)
        if os.path.isfile(exepath):
            return exepath
    raise EMError(f"{exe} not found on PATH")


def get_bin(name, exe):
    # Try to find NAME/bin using 1) NAME env var, 2) NAME config
    # variable, 3) PATH env var
    exepath = None

    HOME = os.getenv(name, emapp.config.get(name, None))

    if HOME is not None:
        if not os.path.isdir(HOME):
            raise EMError(f"{name} is not a directory: {HOME}")
        BIN = os.path.join(HOME, "bin")
        if not os.path.isdir(BIN):
            raise EMError(f"{name}/bin is not a directory: {BIN}")
        exepath = os.path.join(BIN, exe)

    exepath = exepath or pathfind(exe)

    if not os.path.isfile(exepath):
        raise EMError(f"{exe} not found: {exepath}")

    return os.path.dirname(exepath)


def get_pegasus_bin():
    return get_bin("PEGASUS_HOME", "pegasus-plan")


def get_condor_bin():
    return get_bin("CONDOR_HOME", "condor_submit_dag")


def check_environment():
    # Make sure Pegasus and Condor are on the PATH, or PEGASUS_HOME
    # and CONDOR_HOME are set in the environment or configuration
    get_pegasus_bin()
    get_condor_bin()


def init_master_db():
    """Create the user's master database, or upgrade it to the current schema.

    Same as ``pegasus-db-admin create``; safe to call on an existing, an empty
    or a missing ``~/.pegasus/workflow.db``.

    :return: path to the master database
    :raises EMError: if the database cannot be created or upgraded
    """
    from Pegasus.db.admin.admin_loader import DBAdminError

    u = user.get_user_by_uid(os.getuid())
    path = u.get_master_db()
    try:
        os.makedirs(u.get_pegasus_dir(), mode=0o755, exist_ok=True)
        session = connection.connect(
            u.get_master_db_url(),
            create=True,
            db_type=connection.DBType.MASTER,
            verbose=False,
            print_version=False,
        )
    except (OSError, connection.ConnectionError, DBAdminError) as e:
        raise EMError(f"Unable to initialize master database {path}: {e}") from e

    engine = session.get_bind()
    session.close()
    engine.dispose()
    return path


def get_script_env():
    PEGASUS_BIN = get_pegasus_bin()
    CONDOR_BIN = get_condor_bin()

    # Add pegasus bin dirs to PATH
    env = dict(os.environ)
    PATH = env.get("PATH", "/bin:/usr/bin:/usr/local/bin")
    PATH = PEGASUS_BIN + ":" + CONDOR_BIN + ":" + PATH
    env["PATH"] = PATH

    # Only plan commands may see this, otherwise pegasus-run does not submit
    env.pop(EM_RUN_FILE_ENV, None)

    return env


def runscript(script, cwd=None, env=None):
    # Make sure the cwd is OK
    if cwd is not None and not os.path.isdir(cwd):
        raise EMError(f"Working directory does not exist: {cwd}")

    if env is None:
        env = dict(os.environ)

    p = subprocess.Popen(script, shell=True, env=env, cwd=cwd)

    rc = p.wait()

    if rc != 0:
        raise EMError(f"Script failed with exitcode {rc:d}")


def forkscript(script, pidfile=None, cwd=None, env=None):
    # This does a double fork to detach the process from the python
    # interpreter so that we don't have to call wait() on it

    # Make sure the cwd is OK
    if cwd is not None and not os.path.isdir(cwd):
        raise EMError(f"Working directory does not exist: {cwd}")

    if env is None:
        env = dict(os.environ)

    # This is just to ensure we get an exception if there is
    # something wrong with the pidfile
    if pidfile is not None:
        try:
            open(pidfile, "w").close()
        except Exception:
            raise EMError(f"Unable to write pidfile: {pidfile}")

    pid1 = os.fork()
    if pid1 == 0:
        if cwd is not None:
            os.chdir(cwd)

        pid2 = os.fork()
        if pid2 == 0:
            os.execve("/bin/sh", ["/bin/sh", "-c", script], env)
            os._exit(255)

        if pidfile is not None:
            f = open(pidfile, "w")
            f.write(f"{pid2:d}\n")
            f.close()

        os._exit(0)

    pid, exitcode = os.waitpid(pid1, 0)
    if exitcode != 0:
        raise EMError(f"Non-zero exitcode launching script: {exitcode:d}")


class WorkflowProcessor:
    def __init__(self, dao, workflow):
        self.dao = dao
        self.workflow = workflow

    def plan(self):
        "Launch the pegasus planner"
        w = self.workflow
        basedir = w.get_basedir()
        pidfile = w.get_pidfile()
        logfile = w.get_logfile()
        runfile = w.get_runfile()
        resultfile = w.get_resultfile()
        plan_command = w.get_plan_command()

        if os.path.isfile(pidfile) and self.planning():
            raise EMError("Planner already running")

        # When we re-plan, we need to remove all the old
        # files so that the ensemble manager doesn't get
        # confused.
        files = [runfile, resultfile, pidfile]
        for f in files:
            if os.path.isfile(f):
                os.remove(f)

        # pegasus-plan and pegasus-run append "pegasus-run <submit dir>" to
        # runfile, and pegasus-run does not submit: run() does that when the
        # workflow is due. The grep is for plan commands that only print the
        # line, e.g. because they use an older Pegasus. It is line-buffered to
        # keep the lines of both in order.
        env = get_script_env()
        env[EM_RUN_FILE_ENV] = runfile

        logfile, runfile, resultfile = map(shlex.quote, (logfile, runfile, resultfile))
        script = (
            f"({plan_command}) 2>&1 | tee -a {logfile} "
            f"| grep --line-buffered '^pegasus-run[[:space:]]' >>{runfile} ; "
            f"[ -s {runfile} ] ; /bin/echo $? >{resultfile}"
        )
        forkscript(script, cwd=basedir, pidfile=pidfile, env=env)

    def planning(self):
        "Check pidfile to see if the planner is still running"
        pidfile = self.workflow.get_pidfile()

        if not os.path.exists(pidfile):
            raise EMError("pidfile missing")

        pid = int(open(pidfile).read())

        try:
            os.kill(pid, 0)
            # If that succeeds, the process is still running
            return True
        except OSError as e:
            # errno 3 is No Such Process
            if e.errno != 3:
                raise

        return False

    def planning_successful(self):
        "Check to see if planning was successful"
        resultfile = self.workflow.get_resultfile()

        if not os.path.exists(resultfile):
            raise EMError(f"Result file not found: {resultfile}")

        exitcode = int(open(resultfile).read())

        if exitcode != 0:
            return False

        try:
            # also checks the submit directory
            self.get_wf_uuid()
        except Exception as e:
            log.exception(e)
            return False

        return True

    def find_submitdir(self):
        "Get the submitdir reported by the plan command, see plan()"
        runfile = self.workflow.get_runfile()

        if not os.path.isfile(runfile):
            raise EMError(f"Workflow run file not found: {runfile}")

        with open(runfile) as f:
            lines = [line.strip() for line in f if line.startswith("pegasus-run")]

        found = []
        for line in lines:
            submitdir = self._parse_submitdir(line)
            if submitdir is not None:
                found.append(submitdir)

        if not found:
            raise EMError(f"No submit directory found in workflow run file: {runfile}")

        if len({os.path.realpath(d) for d in found}) > 1:
            log.warning(
                f"Workflow {self.workflow.name} planned several workflows, "
                f"only the last one will run: {found[-1]}"
            )

        return found[-1]

    def _parse_submitdir(self, line):
        "Get the submitdir from 'pegasus-run [options] submitdir', None if invalid"
        args = line.split(None, 1)[1:]
        if not args:
            return None

        # The submitdir may contain spaces, or follow options
        for d in (args[0], args[0].split()[-1]):
            d = os.path.join(self.workflow.get_basedir(), d)
            if os.path.isfile(os.path.join(d, "braindump.yml")):
                return d

        return None

    def get_wf_uuid(self):
        "Get the workflow UUID from the braindump file"
        submitdir = self.find_submitdir()

        braindump_file_path = os.path.join(submitdir, "braindump.yml")

        if not os.path.isfile(braindump_file_path):
            raise EMError("braindump.yml not found")

        with open(braindump_file_path) as f:
            bd = braindump.load(f)

        if bd.wf_uuid is None:
            raise EMError("wf_uuid not found in braindump.yml")

        return bd.wf_uuid

    def run(self):
        "Run the workflow using pegasus-run"
        submitdir = self.workflow.submitdir

        if submitdir is None:
            raise EMError("Workflow submitdir not set")

        if not os.path.isdir(submitdir):
            raise EMError(f"Workflow submit dir does not exist: {submitdir}")

        logfile = self.workflow.get_logfile()

        runscript(
            f"pegasus-run {shlex.quote(submitdir)} >>{shlex.quote(logfile)} 2>&1",
            env=get_script_env(),
        )

    def remove(self):
        "Remove the running workflow using pegasus-remove"
        logfile = self.workflow.get_logfile()
        try:
            runscript(
                f"pegasus-remove {shlex.quote(self.workflow.submitdir)} "
                f">>{shlex.quote(logfile)} 2>&1",
                env=get_script_env(),
            )
        except EMError:
            raise EMError(f"pegasus-remove failed, see {logfile}") from None

    def get_dashboard(self):
        "Get the dashboard record for the workflow"
        wf_uuid = self.workflow.wf_uuid
        if wf_uuid is None:
            raise EMError("wf_uuid is none")

        try:
            return (
                self.dao.session.execute(
                    select(MasterWorkflow).where(MasterWorkflow.wf_uuid == str(wf_uuid))
                )
                .scalars()
                .one()
            )
        except NoResultFound:
            name = self.workflow.name
            log.debug(f"No dashboard record for workflow {name}")
            return None

    def get_dashboard_state_for_running_workflow(self):
        """Get the latest state of the workflow from the dashboard
        tables where timestamp is > last updated of the ensemble workflow"""
        # We can only use this for running workflows because we are assuming
        # that the last state of the workflow should be after the updated
        # timestamp of the ensemble workflow. That might not be true for
        # workflows in states other than RUNNING.
        if self.workflow.state != EnsembleWorkflowStates.RUNNING:
            raise EMError("This method should only be called for running workflows")

        w = self.get_dashboard()
        if w is None:
            raise EMError("Dashboard workflow not found")

        # Need to compute the unix ts for updated in this ugly way
        updated = (
            self.workflow.updated - datetime.datetime(1970, 1, 1)
        ).total_seconds()

        # Get the last event for the workflow where the event timestamp is
        # greater than the last updated ts for the ensemble workflow
        ws = (
            self.dao.session.execute(
                select(MasterWorkflowstate)
                .where(MasterWorkflowstate.wf_id == w.wf_id)
                .where(MasterWorkflowstate.timestamp >= updated)
                .order_by(text("timestamp desc"))
            )
            .scalars()
            .first()
        )

        if ws is None:
            name = self.workflow.name
            log.info(f"No recent workflow state records for workflow {name}")

        return ws

    def pending(self):
        "The workflow is pending if there is no dashboard record"
        w = self.get_dashboard()
        return w is None

    def running(self):
        "Is the workflow running"
        ws = self.get_dashboard_state_for_running_workflow()
        if ws is None:
            return True
        return ws.state == "WORKFLOW_STARTED"

    def running_successful(self):
        "Assuming the workflow is done running, did it finish successfully?"
        ws = self.get_dashboard_state_for_running_workflow()
        if ws is None or ws.state == "WORKFLOW_STARTED":
            raise EMError("Workflow is running")
        return ws.status == 0


def abort_workflow(dao, workflow):
    """Abort a workflow; a running DAG is removed with pegasus-remove.

    A planning workflow is only marked ABORTED: its planner runs to completion
    and the result is ignored.
    """
    if workflow.state == EnsembleWorkflowStates.RUNNING:
        WorkflowProcessor(dao, workflow).remove()
    workflow.change_state(EnsembleWorkflowStates.ABORTED)
    workflow.set_updated()


class EnsembleProcessor:
    Processor = WorkflowProcessor

    def __init__(self, dao, ensemble):
        self.dao = dao
        self.ensemble = ensemble
        self.active = ensemble.state == EnsembleStates.ACTIVE
        self.max_running = ensemble.max_running
        self.max_planning = ensemble.max_planning
        self.running = 0
        self.planning = 0

        # We are only interested in workflows that are in one
        # of the following states. The EM doesn't handle other
        # states.
        active_states = {
            EnsembleWorkflowStates.READY,
            EnsembleWorkflowStates.PLANNING,
            EnsembleWorkflowStates.QUEUED,
            EnsembleWorkflowStates.RUNNING,
        }

        # We need a copy of the list so we can sort it
        self.workflows = [w for w in ensemble.workflows if w.state in active_states]

        # Sort workflows by priority
        def get_priority(w):
            return w.priority

        self.workflows.sort(key=get_priority, reverse=True)

        # Count the number of planning and running workflows
        for w in self.workflows:
            if w.state == EnsembleWorkflowStates.PLANNING:
                self.planning += 1
            elif w.state == EnsembleWorkflowStates.RUNNING:
                self.running += 1

    def can_plan(self):
        return self.active and self.planning < self.max_planning

    def plan_workflow(self, workflow):
        log.info(f"Planning {workflow.name}")
        self.planning += 1
        workflow.set_state(EnsembleWorkflowStates.PLANNING)
        workflow.set_updated()

        self.dao.session.flush()

        # Fork planning task
        p = self.Processor(self.dao, workflow)
        try:
            p.plan()
        except Exception as e:
            log.error(f"Planning failed for workflow {workflow.name}")
            log.exception(e)
            workflow.set_state(EnsembleWorkflowStates.PLAN_FAILED)
            workflow.set_updated()

        self.dao.session.commit()

    def handle_ready(self, workflow):
        if self.can_plan():
            self.plan_workflow(workflow)
        else:
            log.debug(f"Delaying planning of workflow {workflow.name} due to policy")

    def handle_planning(self, workflow):
        p = self.Processor(self.dao, workflow)

        if p.planning():
            log.info(f"Workflow {workflow.name} is still planning")
            return

        log.info(f"Workflow {workflow.name} is no longer planning")
        self.planning -= 1

        # Planning failed
        if not p.planning_successful():
            log.error(f"Planning failed for workflow {workflow.name}")
            workflow.set_state(EnsembleWorkflowStates.PLAN_FAILED)
            workflow.set_updated()
            self.dao.session.commit()
            return

        log.info(f"Queueing workflow {workflow.name}")

        # Planning succeeded, get uuid and queue workflow
        workflow.set_wf_uuid(p.get_wf_uuid())
        workflow.set_submitdir(p.find_submitdir())
        workflow.set_state(EnsembleWorkflowStates.QUEUED)
        workflow.set_updated()
        self.dao.session.commit()

        # Go ahead and handle the queued state now
        self.handle_queued(workflow)

    def can_run(self):
        return self.active and self.running < self.max_running

    def run_workflow(self, workflow):
        log.info(f"Running workflow {workflow.name}")

        self.running += 1
        workflow.set_state(EnsembleWorkflowStates.RUNNING)
        workflow.set_updated()
        self.dao.session.flush()

        p = self.Processor(self.dao, workflow)
        try:
            p.run()
        except Exception as e:
            log.debug(f"Running of workflow {workflow.name} failed")
            log.exception(e)
            workflow.set_state(EnsembleWorkflowStates.RUN_FAILED)
            workflow.set_updated()

        self.dao.session.commit()

    def handle_queued(self, workflow):
        if self.can_run():
            self.run_workflow(workflow)
        else:
            log.debug(f"Delaying run of workflow {workflow.name} due to policy")

    def handle_running(self, workflow):
        p = self.Processor(self.dao, workflow)

        if p.pending():
            log.info(f"Workflow {workflow.name} is pending")
            return

        if p.running():
            log.info(f"Workflow {workflow.name} is running")
            return

        log.info(f"Workflow {workflow.name} is no longer running")
        self.running -= 1

        # may have been aborted since this loop started
        self.dao.session.refresh(workflow)
        if workflow.state != EnsembleWorkflowStates.RUNNING:
            return

        if p.running_successful():
            log.info(f"Workflow {workflow.name} was successful")
            workflow.set_state(EnsembleWorkflowStates.SUCCESSFUL)
        else:
            log.info(f"Workflow {workflow.name} failed")
            workflow.set_state(EnsembleWorkflowStates.FAILED)

        workflow.set_updated()

        self.dao.session.commit()

    def handle_workflow(self, w):
        if w.state == EnsembleWorkflowStates.READY:
            self.handle_ready(w)
        elif w.state == EnsembleWorkflowStates.PLANNING:
            self.handle_planning(w)
        elif w.state == EnsembleWorkflowStates.QUEUED:
            self.handle_queued(w)
        elif w.state == EnsembleWorkflowStates.RUNNING:
            self.handle_running(w)

    def run(self):
        edir = self.ensemble.get_localdir()
        if not os.path.isdir(edir):
            log.info(f"Creating ensemble directory: {edir}")
            os.makedirs(edir, 0o700)

        log.info(f"Processing {len(self.workflows):d} ensemble workflows...")
        for w in self.workflows:
            try:
                self.handle_workflow(w)
            except Exception as e:
                log.error(
                    f"Processing workflow {w.name} of ensemble {self.ensemble.name}"
                )
                log.exception(e)
                self.dao.session.rollback()


class EnsembleManager(threading.Thread):
    Processor = EnsembleProcessor

    def __init__(self, interval=None):
        threading.Thread.__init__(self)
        self.daemon = True
        if interval is None:
            interval = float(emapp.config["EM_INTERVAL"])
        self.interval = interval

    def run(self):
        log.info("Ensemble Manager starting")
        self.loop_forever()

    def loop_forever(self):
        while True:
            u = user.get_user_by_uid(os.getuid())
            session = connection.connect(
                u.get_master_db_url(), connect_args={"check_same_thread": False}
            )
            try:
                dao = Ensembles(session)
                self.loop_once(dao)
            except Exception:
                # e.g. an ensemble deleted mid-loop; keep the manager alive
                log.exception("Error processing ensembles")
            finally:
                session.close()
            time.sleep(self.interval)

    def loop_once(self, dao):
        actionable = dao.list_actionable_ensembles()
        if len(actionable) == 0:
            return

        log.info("Processing ensembles")
        for e in actionable:
            log.info("Processing ensemble %s", e.name)
            p = self.Processor(dao, e)
            p.run()
