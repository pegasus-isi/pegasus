import argparse
import getpass
import json
import logging
import os
import signal
import socket
import sys
import time
from urllib import parse as urlparse

import requests

from Pegasus.command import Command, CompoundCommand, LoggingCommand
from Pegasus.db.ensembles import EnsembleStates, EnsembleWorkflowStates, TriggerType
from Pegasus.service._config import (
    em_runtime_path,
    generate_token,
    is_process_alive,
    read_em_runtime,
    remove_em_runtime,
    validate_port,
    write_em_runtime,
)
from Pegasus.service.ensembles import emapp, manager
from Pegasus.service.ensembles.trigger import TriggerManager

log = logging.getLogger(__name__)

EM_PORT_MIN = 7919
EM_PORT_MAX = 65535

EM_HOST = "127.0.0.1"
CONFIG_FILE_HINT = "~/.pegasus/service.json"


class EMClientError(Exception):
    pass


def _compute_em_port(uid: int) -> int:
    return EM_PORT_MIN + (uid % (EM_PORT_MAX - EM_PORT_MIN))


def _configured_port():
    value = emapp.config.get("EM_PORT")
    if value is None:
        return None
    return validate_port(value, source=f"EM_PORT in {CONFIG_FILE_HINT}")


def resolve_server_port(cli_port=None) -> int:
    """--port > EM_PORT > UID-derived."""
    if cli_port is not None:
        return validate_port(cli_port, source="--port")
    port = _configured_port()
    if port is not None:
        return port
    return _compute_em_port(os.getuid())


def resolve_client_port(runtime=None) -> int:
    """Runtime file > EM_PORT > UID-derived."""
    if runtime and runtime.get("port") is not None:
        try:
            return validate_port(runtime["port"], source=str(em_runtime_path()))
        except ValueError as e:
            log.warning("%s", e)
    port = _configured_port()
    if port is not None:
        return port
    return _compute_em_port(os.getuid())


def _port_available(host: str, port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            s.bind((host, port))
        except OSError:
            return False
    return True


class EnsembleClientCommand(Command):
    def __init__(self):
        Command.__init__(self)
        self.port = None
        self.endpoint = None
        self.auth = None

    def connect(self):
        """Find the server and credentials; lazy so --help works without a server."""
        if self.endpoint is None:
            runtime = read_em_runtime()
            auth = self._credentials(runtime)
            self.port = resolve_client_port(runtime)
            self.endpoint = f"http://{EM_HOST}:{self.port:d}/"
            self.auth = auth

    def _credentials(self, runtime):
        authclass = emapp.config.get("AUTHENTICATION")

        if authclass == "LocalTokenAuthentication":
            token = (runtime or {}).get("token")
            if not token:
                raise EMClientError(
                    f"Ensemble manager is not running (no access token in "
                    f"{em_runtime_path()}). Start it with `pegasus em server`."
                )
            return (getpass.getuser(), token)

        if authclass == "NoAuthentication":
            return None

        username = emapp.config.get("USERNAME")
        if not username:
            raise EMClientError(
                f"Specify USERNAME in {CONFIG_FILE_HINT} "
                f"(required by AUTHENTICATION={authclass})"
            )
        password = emapp.config.get("PASSWORD")
        if not password:
            raise EMClientError(
                f"Specify PASSWORD in {CONFIG_FILE_HINT} "
                f"(required by AUTHENTICATION={authclass})"
            )
        return (username, password)

    def _request(self, method, path, **kwargs):
        try:
            self.connect()
        except (EMClientError, ValueError) as e:
            print("ERROR:", e)
            sys.exit(1)

        headers = {"accept": "application/json"}
        defaults = {"auth": self.auth, "headers": headers}
        defaults.update(kwargs)
        url = urlparse.urljoin(self.endpoint, path)
        try:
            response = requests.request(method, url, **defaults)
        except requests.exceptions.ConnectionError:
            print(
                f"ERROR: Unable to connect to the ensemble manager at {self.endpoint}. "
                "Is `pegasus em server` running on port "
                f"{self.port}?"
            )
            sys.exit(1)

        if 200 <= response.status_code < 300:
            return response

        if response.status_code == 401:
            if emapp.config.get("AUTHENTICATION") == "LocalTokenAuthentication":
                print(
                    "ERROR: The ensemble manager rejected the access token in "
                    f"{em_runtime_path()}. Restart `pegasus em server` and retry."
                )
            else:
                print(
                    "ERROR: The ensemble manager rejected the credentials. Check "
                    f"USERNAME and PASSWORD in {CONFIG_FILE_HINT}."
                )
            sys.exit(1)

        try:
            result = response.json()
            print("ERROR:", result["message"])
        except Exception:
            print("ERROR:", response.text)

        sys.exit(1)

    def get(self, path, **kwargs):
        return self._request("get", path, **kwargs)

    def post(self, path, **kwargs):
        return self._request("post", path, **kwargs)

    def delete(self, path, **kwargs):
        return self._request("delete", path, **kwargs)

    def put(self, path, **kwargs):
        return self._request("put", path, **kwargs)

    def splitew(self, ew):
        r = ew.split(".")
        if len(r) != 2:
            self.parser.error(f"Invalid ENSEMBLE.WORKFLOW: {ew}")
        return r


class ServerCommand(LoggingCommand):
    description = "Start ensemble manager"
    usage = "%prog [options]"

    def __init__(self):
        LoggingCommand.__init__(self)
        self.parser.add_option(
            "-d",
            "--debug",
            action="store_true",
            dest="debug",
            default=None,
            help="Enable debugging",
        )
        self.parser.add_option(
            "-p",
            "--port",
            action="store",
            type="int",
            dest="port",
            default=None,
            help=(
                "Port to listen on (127.0.0.1 only). Overrides EM_PORT in "
                f"{CONFIG_FILE_HINT}; default is derived from your UID "
                f"({_compute_em_port(os.getuid())})"
            ),
        )

    def run(self):
        if os.getuid() == 0:
            log.fatal("The ensemble manager should not be run as root")
            sys.exit(1)

        if self.options.debug:
            emapp.config.update(DEBUG=True)
            logging.getLogger().setLevel(logging.DEBUG)

        try:
            port = resolve_server_port(self.options.port)
        except ValueError as e:
            log.fatal("%s", e)
            sys.exit(1)

        # With the debug reloader, the parent writes the runtime file and the
        # child (WERKZEUG_RUN_MAIN) reuses its token.
        WERKZEUG_RUN_MAIN = os.environ.get("WERKZEUG_RUN_MAIN") == "true"
        use_token = emapp.config.get("AUTHENTICATION") == "LocalTokenAuthentication"
        owner = not WERKZEUG_RUN_MAIN

        if owner:
            existing = read_em_runtime()
            if (
                existing
                and existing.get("pid") != os.getpid()
                and is_process_alive(existing.get("pid"))
            ):
                log.fatal(
                    "An ensemble manager is already running (pid %s, port %s). "
                    "Stop it first.",
                    existing.get("pid"),
                    existing.get("port"),
                )
                sys.exit(1)

            if not _port_available(EM_HOST, port):
                log.fatal(
                    "Port %d is in use; choose another with --port or EM_PORT in %s",
                    port,
                    CONFIG_FILE_HINT,
                )
                sys.exit(1)

            # The reloader child skips this: the parent already did it.
            try:
                db = manager.init_master_db()
            except manager.EMError as e:
                log.fatal("%s", e)
                sys.exit(1)
            log.info("Using master database %s", db)

            token = generate_token() if use_token else None
            path = write_em_runtime(port, token)
            log.info("Wrote ensemble manager runtime file %s", path)
        else:
            runtime = read_em_runtime() or {}
            token = runtime.get("token")
            if use_token and not token:
                log.fatal("Missing access token in %s", em_runtime_path())
                sys.exit(1)

        emapp.config["EM_TOKEN"] = token

        try:
            # We only start the ensemble manager if we are not debugging
            # or if we are debugging and Werkzeug is restarting. This
            # prevents us from having two ensemble managers running in
            # the debug case.
            DEBUG = emapp.config.get("DEBUG", False)
            if (not DEBUG) or WERKZEUG_RUN_MAIN:
                # Make sure the environment is OK for the ensemble manager
                try:
                    manager.check_environment()
                except manager.EMError as e:
                    log.warning(f"{e}: Ensemble manager disabled")
                else:
                    em_mgr = manager.EnsembleManager()
                    em_mgr.start()

                    trigger_mgr = TriggerManager()
                    trigger_mgr.start()

            log.info("Ensemble manager listening on http://%s:%d/", EM_HOST, port)
            emapp.run(port=port, host=EM_HOST)
        finally:
            if owner:
                remove_em_runtime()

        log.info("Exiting")


class StopCommand(Command):
    description = "Stop ensemble manager"
    usage = "Usage: %prog stop"

    def run(self):
        if self.args:
            self.parser.error("Invalid argument")

        runtime = read_em_runtime() or {}
        pid, port = runtime.get("pid"), runtime.get("port")

        # a dead pid or a free port means the runtime file is stale
        if not is_process_alive(pid) or not port or _port_available(EM_HOST, port):
            if runtime:
                remove_em_runtime(pid=pid)
            print("Ensemble manager is not running")
            return

        os.kill(pid, signal.SIGTERM)
        for _ in range(50):
            if not is_process_alive(pid):
                break
            time.sleep(0.2)
        else:
            print(f"ERROR: Ensemble manager (pid {pid}) did not stop")
            sys.exit(1)

        remove_em_runtime(pid=pid)
        print(f"Stopped ensemble manager (pid {pid}, port {port})")


def formatts(ts):
    t = time.localtime(ts)
    return time.strftime("%Y-%m-%d %H:%M:%S %Z", t)


class EnsemblesCommand(EnsembleClientCommand):
    description = "List ensembles"
    usage = "Usage: %prog ensembles"

    def run(self):
        response = self.get("/ensembles")
        result = response.json()
        fmt = "%-20s %-8s %-24s %-24s %12s %12s"
        if len(result) > 0:
            print(
                fmt
                % ("NAME", "STATE", "CREATED", "UPDATED", "MAX PLANNING", "MAX RUNNING")
            )
        for r in result:
            print(
                fmt
                % (
                    r["name"],
                    r["state"],
                    formatts(r["created"]),
                    formatts(r["updated"]),
                    r["max_planning"],
                    r["max_running"],
                )
            )


class CreateCommand(EnsembleClientCommand):
    description = "Create ensemble"
    usage = "Usage: %prog create [options] ENSEMBLE"

    def __init__(self):
        EnsembleClientCommand.__init__(self)
        self.parser.add_option(
            "-P",
            "--max-planning",
            action="store",
            dest="max_planning",
            default=1,
            type="int",
            help="Maximum number of workflows being planned at once",
        )
        self.parser.add_option(
            "-R",
            "--max-running",
            action="store",
            dest="max_running",
            default=1,
            type="int",
            help="Maximum number of workflows running at once",
        )

    def run(self):
        if len(self.args) != 1:
            self.parser.error("Specify ENSEMBLE")

        name = self.args[0]

        request = {
            "name": name,
            "max_planning": self.options.max_planning,
            "max_running": self.options.max_running,
        }

        self.post("/ensembles", data=request)


def pathfind(command):
    def isexe(fn):
        return os.path.isfile(fn) and os.access(fn, os.X_OK)

    path, exe = os.path.split(command)

    if path:
        if isexe(command):
            return os.path.abspath(command)
        return None

    # Search PATH
    for path in os.environ["PATH"].split(os.pathsep):
        fn = os.path.join(path, command)
        if isexe(fn):
            return fn

    return None


class SubmitCommand(EnsembleClientCommand):
    description = "Submit workflow"
    usage = "Usage: %prog submit [options] ENSEMBLE.WORKFLOW plan_command [arg...]"

    def __init__(self):
        EnsembleClientCommand.__init__(self)
        self.parser.disable_interspersed_args()
        self.parser.add_option(
            "-p",
            "--priority",
            action="store",
            dest="priority",
            default=0,
            help="Workflow priority",
            metavar="NUMBER",
        )

    def run(self):
        o = self.options
        p = self.parser

        if len(self.args) < 2:
            p.error("Specify ENSEMBLE.WORKFLOW and planning command")

        ew = self.args[0]
        command = self.args[1]
        args = self.args[2:]

        ensemble, workflow = self.splitew(ew)

        exe = pathfind(command)
        if exe is None:
            p.error(f"invalid planning command: {command}")

        args.insert(0, exe)

        command = '"{}"'.format('" "'.join(args))

        data = {
            "name": workflow,
            "priority": o.priority,
            "basedir": os.getcwd(),
            "plan_command": command,
        }

        self.post(f"/ensembles/{ensemble}/workflows", data=data)


class WorkflowsCommand(EnsembleClientCommand):
    description = "List workflows in ensemble"
    usage = "Usage: %prog workflows [options] ENSEMBLE."

    def __init__(self):
        EnsembleClientCommand.__init__(self)
        self.parser.add_option(
            "-l",
            "--long",
            action="store_true",
            dest="long",
            default=False,
            help="Show detailed output",
        )

    def run(self):
        if len(self.args) == 0:
            self.parser.error("Specify ENSEMBLE")
        if len(self.args) > 1:
            self.parser.error("Invalid argument")

        response = self.get(f"/ensembles/{self.args[0]}/workflows")

        result = response.json()

        if len(result) == 0:
            return

        if self.options.long:
            for w in result:
                print("ID:      ", w["id"])
                print("Name:    ", w["name"])
                print("Created: ", formatts(w["created"]))
                print("Updated: ", formatts(w["updated"]))
                print("State:   ", w["state"])
                print("Priority:", w["priority"])
                print("UUID:    ", w["wf_uuid"])
                print("URL:     ", w["href"])
                print()
        else:
            fmt = "%-20s %-15s %-8s %-24s %-24s"
            print(fmt % ("NAME", "STATE", "PRIORITY", "CREATED", "UPDATED"))
            for w in result:
                print(
                    fmt
                    % (
                        w["name"],
                        w["state"],
                        w["priority"],
                        formatts(w["created"]),
                        formatts(w["updated"]),
                    )
                )


class StatusCommand(EnsembleClientCommand):
    description = "Check workflow status"
    usage = "Usage: %prog status ENSEMBLE.WORKFLOW"

    def run(self):
        if len(self.args) == 0:
            self.parser.error("Specify ENSEMBLE.WORKFLOW")
        if len(self.args) > 1:
            self.parser.error("Invalid argument")

        ensemble, workflow = self.splitew(self.args[0])

        response = self.get(f"/ensembles/{ensemble}/workflows/{workflow}")

        result = response.json()

        print(f"ID:           {result['id']}")
        print(f"Name:         {result['name']}")
        print(f"Plan Command: {result['plan_command']}")
        print(f"Created:      {formatts(result['created'])}")
        print(f"Updated:      {formatts(result['updated'])}")
        print(f"State:        {result['state']}")
        print("UUID:         %s" % (result["wf_uuid"] or ""))
        print(f"Priority:     {result['priority']}")
        print(f"Base Dir:     {result['basedir']}")
        print("Submit Dir:   %s" % (result["submitdir"] or ""))
        print(f"Log:          {result['log']}")


class AnalyzeCommand(EnsembleClientCommand):
    description = "Analyze workflow status"
    usage = "Usage: %prog analyze ENSEMBLE.WORKFLOW"

    def run(self):
        if len(self.args) == 0:
            self.parser.error("Specify ENSEMBLE.WORKFLOW")
        if len(self.args) > 1:
            self.parser.error("Invalid argument")

        ensemble, workflow = self.splitew(self.args[0])

        response = self.get(f"/ensembles/{ensemble}/workflows/{workflow}/analyze")

        sys.stdout.write(response.text)


class StateChangeCommand(EnsembleClientCommand):
    def run(self):
        if len(self.args) == 0:
            self.parser.error("Specify ENSEMBLE")
        if len(self.args) > 1:
            self.parser.error("Invalid argument")

        data = {"state": self.newstate}
        if getattr(self.options, "abort", False):
            data["abort"] = "true"

        result = self.post(f"/ensembles/{self.args[0]}", data=data).json()

        print("State:", result["state"])
        if "aborted" in result:
            print("Aborted:", ", ".join(result["aborted"]) or "none")


class PauseCommand(StateChangeCommand):
    description = "Pause active ensemble"
    usage = "Usage: %prog pause [-a] ENSEMBLE"
    newstate = EnsembleStates.PAUSED

    def __init__(self):
        StateChangeCommand.__init__(self)
        self.parser.add_option(
            "-a",
            "--abort",
            action="store_true",
            dest="abort",
            default=False,
            help="Also abort ready, planning, queued and running workflows",
        )


class ActivateCommand(StateChangeCommand):
    description = "Activate paused or held ensemble"
    usage = "Usage: %prog activate ENSEMBLE"
    newstate = EnsembleStates.ACTIVE


class HoldCommand(StateChangeCommand):
    description = "Hold active ensemble"
    usage = "Usage: %prog hold ENSEMBLE"
    newstate = EnsembleStates.HELD


class ConfigCommand(EnsembleClientCommand):
    description = "Change ensemble configuration"
    usage = "Usage: %prog config [options] ENSEMBLE"

    def __init__(self):
        EnsembleClientCommand.__init__(self)
        self.parser.add_option(
            "-P",
            "--max-planning",
            action="store",
            dest="max_planning",
            default=None,
            type="int",
            help="Maximum number of workflows being planned at once",
        )
        self.parser.add_option(
            "-R",
            "--max-running",
            action="store",
            dest="max_running",
            default=None,
            type="int",
            help="Maximum number of workflows running at once",
        )

    def run(self):
        if len(self.args) == 0:
            self.parser.error("Specify ENSEMBLE")
        if len(self.args) > 1:
            self.parser.error("Invalid argument")

        ensemble = self.args[0]

        request = {}

        if self.options.max_planning:
            request["max_planning"] = self.options.max_planning
        if self.options.max_running:
            request["max_running"] = self.options.max_running

        if len(request) == 0:
            self.parser.error("Specify --max-planning or --max-running")

        response = self.post(f"/ensembles/{ensemble}", data=request)

        result = response.json()

        print("Max Planning:", result["max_planning"])
        print("Max Running:", result["max_running"])


class WorkflowStateChangeCommand(EnsembleClientCommand):
    def run(self):
        if len(self.args) == 0:
            self.parser.error("Specify ENSEMBLE.WORKFLOW")
        if len(self.args) > 1:
            self.parser.error("Invalid argument")

        ensemble, workflow = self.splitew(self.args[0])

        request = {"state": self.newstate}

        response = self.post(
            f"/ensembles/{ensemble}/workflows/{workflow}", data=request
        )

        result = response.json()

        print("State:", result["state"])


class ReplanCommand(WorkflowStateChangeCommand):
    description = "Replan failed workflow"
    usage = "Usage: %prog replan ENSEMBLE.WORKFLOW"
    newstate = EnsembleWorkflowStates.READY


class RerunCommand(WorkflowStateChangeCommand):
    description = "Rerun failed workflow"
    usage = "Usage: %prog rerun ENSEMBLE.WORKFLOW"
    newstate = EnsembleWorkflowStates.QUEUED


class AbortCommand(WorkflowStateChangeCommand):
    description = "Abort workflow"
    usage = "Usage: %prog abort ENSEMBLE.WORKFLOW"
    newstate = EnsembleWorkflowStates.ABORTED


class PriorityCommand(EnsembleClientCommand):
    description = "Update workflow priority"
    usage = "Usage: %prog priority ENSEMBLE.WORKFLOW -p PRIORITY"

    def __init__(self):
        EnsembleClientCommand.__init__(self)
        self.parser.add_option(
            "-p",
            "--priority",
            action="store",
            dest="priority",
            default=None,
            type="int",
            help="New workflow priority",
        )

    def run(self):
        if self.options.priority is None:
            self.parser.error("Specify -p/--priority")
        if len(self.args) == 0:
            self.parser.error("Specify ENSEMBLE.WORKFLOW")
        if len(self.args) > 1:
            self.parser.error("Invalid argument")

        ensemble, workflow = self.splitew(self.args[0])

        request = {"priority": self.options.priority}

        response = self.post(
            f"/ensembles/{ensemble}/workflows/{workflow}", data=request
        )

        result = response.json()

        print("Priority:", result["priority"])


# --- Trigger Commands ---------------------------------------------------------
class CronTriggerCommand(EnsembleClientCommand):
    description = "Create a time based workflow trigger"
    usage = "Usage: pegasus-em cron-trigger ENSEMBLE TRIGGER INTERVAL WORKFLOW_SCRIPT [--timeout TIMEOUT] [--args ARG1 [ARG2 ...]]"

    def __init__(self):
        EnsembleClientCommand.__init__(self)
        self.parser = argparse.ArgumentParser(
            usage=self.usage, description=self.description
        )

        self.parser.add_argument(
            "ensemble", type=str, help="the ensemble to which this trigger belongs"
        )

        self.parser.add_argument(
            "trigger", type=str, help="the name of the trigger to be added"
        )

        self.parser.add_argument(
            "interval",
            type=str,
            help="Duration of each trigger interval. Must be given as '<int> <s|m|h|d>' "
            "and be greater than 0 seconds",
        )

        self.parser.add_argument(
            "workflow_script", type=str, help="path to workflow script"
        )

        self.parser.add_argument(
            "-t",
            "--timeout",
            type=str,
            help="Trigger timeout. Must be given as `<int> <s|m|h|d>` and be greater than 0 seconds.",
        )

        self.parser.add_argument(
            "-a",
            "--args",
            default=None,
            type=str,
            help="CLI args to be passed to WORKFLOW_SCRIPT",
        )

    def parse(self, args):
        self.args = self.parser.parse_args(args)

    def run(self):
        request = {
            "trigger": self.args.trigger,
            "workflow_script": self.args.workflow_script,
            "workflow_args": json.dumps(self.args.args.split(" "))
            if self.args.args
            else json.dumps([]),
            "interval": self.args.interval,
            "timeout": self.args.timeout,
            "type": TriggerType.CRON.value,
        }

        response = self.post(
            f"/ensembles/{self.args.ensemble}/triggers/cron",
            data=request,
        )

        print(response.json()["message"])


class FilePatternTriggerCommand(EnsembleClientCommand):
    description = "Create a file pattern based and time based workflow trigger"
    usage = "Usage: pegasus-em file-pattern-trigger ENSEMBLE TRIGGER INTERVAL WORKFLOW_SCRIPT FILE_PATTERN [FILE_PATTERN ...] [--timeout TIMEOUT] [--args ARG1 [ARG2 ...]]"

    def __init__(self):
        EnsembleClientCommand.__init__(self)
        self.parser = argparse.ArgumentParser(
            usage=self.usage, description=self.description
        )

        self.parser.add_argument(
            "ensemble", type=str, help="the ensemble to which this trigger belongs"
        )

        self.parser.add_argument(
            "trigger", type=str, help="the name of the trigger to be added"
        )

        self.parser.add_argument(
            "interval",
            type=str,
            help="Duration of each trigger interval. Must be given as '<int> <s|m|h|d>' "
            "and be greater than 0 seconds",
        )

        self.parser.add_argument(
            "workflow_script", type=str, help="path to workflow script"
        )

        self.parser.add_argument(
            "file_patterns",
            nargs="+",
            help="File pattern(s) that will be passed to glob.Glob to collect files",
        )

        self.parser.add_argument(
            "-t",
            "--timeout",
            type=str,
            help="Trigger timeout. Must be given as `<int> <s|m|h|d>` and be greater than 0 seconds.",
        )

        self.parser.add_argument(
            "-a",
            "--args",
            type=str,
            default=None,
            help="CLI args to be passed to WORKFLOW_SCRIPT",
        )

    def parse(self, args):
        self.args = self.parser.parse_args(args)

    def run(self):
        request = {
            "trigger": self.args.trigger,
            "workflow_script": self.args.workflow_script,
            "workflow_args": json.dumps(self.args.args.split(" "))
            if self.args.args
            else json.dumps([]),
            "interval": self.args.interval,
            "timeout": self.args.timeout,
            "file_patterns": json.dumps(self.args.file_patterns),
            "type": TriggerType.FILE_PATTERN.value,
        }

        response = self.post(
            f"/ensembles/{self.args.ensemble}/triggers/file_pattern",
            data=request,
        )

        print(response.json()["message"])


class DeleteCommand(EnsembleClientCommand):
    description = "Delete an ensemble, or one of its triggers"
    usage = "Usage: %prog delete ENSEMBLE [-t TRIGGER | -f]"

    def __init__(self):
        EnsembleClientCommand.__init__(self)
        self.parser.add_option(
            "-t",
            "--trigger",
            action="store",
            dest="trigger",
            default=None,
            help="Delete only this trigger",
        )
        self.parser.add_option(
            "-f",
            "--force",
            action="store_true",
            dest="force",
            default=False,
            help="Abort planning/running workflows first",
        )

    def run(self):
        if len(self.args) != 1:
            self.parser.error("Specify ENSEMBLE")
        if self.options.force and self.options.trigger:
            self.parser.error("--force cannot be used with --trigger")

        path = f"/ensembles/{self.args[0]}"
        if self.options.trigger:
            path += f"/triggers/{self.options.trigger}"
        elif self.options.force:
            path += "?force=true"

        print(self.delete(path).json()["message"])


class ListTriggersCommand(EnsembleClientCommand):
    description = "List triggers in an ensemble"
    usage = "Usage: %prog triggers [options] ENSEMBLE"

    def __init__(self):
        EnsembleClientCommand.__init__(self)
        self.parser.add_option(
            "-l",
            "--long",
            action="store_true",
            dest="long",
            default=False,
            help="Show detailed output",
        )

    def run(self):
        if len(self.args) == 0:
            self.parser.error("Specify ENSEMBLE")
        if len(self.args) > 1:
            self.parser.error("Invalid argument")

        response = self.get(f"/ensembles/{self.args[0]}/triggers")

        result = response.json()

        if len(result) == 0:
            return

        if self.options.long:
            for t in result:
                print("Name:".ljust(15), t["name"])
                print("Type:".ljust(15), t["type"])
                print("State:".ljust(15), t["state"])
                print("Workflow:".ljust(15), t["workflow"]["script"])
                print(
                    "Workflow Args:".ljust(15),
                    " ".join(str(a) for a in (t["workflow"]["args"] or [])),
                )
                for key, value in (t["args"] or {}).items():
                    print(f"{key.replace('_', ' ').title()}:".ljust(15), value)
                print()
        else:
            print(f"{'NAME':<20} {'TYPE':<14} {'STATE':<10} {'WORKFLOW SCRIPT':<30}")
            for t in result:
                print(
                    f"{t['name']:<20} {t['type']:<14} {t['state']:<10} "
                    f"{t['workflow']['script']:<30}"
                )


# ------------------------------------------------------------------------------


class EnsembleCommand(CompoundCommand):
    description = "Client for ensemble management"
    commands = [
        ("server", ServerCommand),
        ("stop", StopCommand),
        ("ensembles", EnsemblesCommand),
        ("create", CreateCommand),
        ("pause", PauseCommand),
        ("activate", ActivateCommand),
        ("config", ConfigCommand),
        ("submit", SubmitCommand),
        ("workflows", WorkflowsCommand),
        ("status", StatusCommand),
        ("analyze", AnalyzeCommand),
        ("replan", ReplanCommand),
        ("rerun", RerunCommand),
        ("abort", AbortCommand),
        ("priority", PriorityCommand),
        ("cron-trigger", CronTriggerCommand),
        ("file-pattern-trigger", FilePatternTriggerCommand),
        ("triggers", ListTriggersCommand),
        ("delete", DeleteCommand),
    ]
    aliases = {
        "c": "create",
        "e": "ensembles",
        "w": "workflows",
        "sub": "submit",
        "an": "analyze",
        "st": "status",
        "t": "triggers",
    }


def main():
    "The entry point for pegasus-em"
    EnsembleCommand().main()
