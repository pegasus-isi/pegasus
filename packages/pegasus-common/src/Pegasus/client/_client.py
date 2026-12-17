import json
import logging
import os
import re
import shutil
import subprocess
import threading
import time
from functools import partial
from os import path
from pathlib import Path
from typing import BinaryIO

from Pegasus import braindump, yaml
from Pegasus.client import status

# Set log formatting s.t. only messages are shown. Output from pegasus
# commands will already contain log level categories so it isn't necessary
# in these logs.
console_handler = logging.StreamHandler()
console_handler.setFormatter(logging.Formatter("%(message)s"))

# Set by the ensemble manager when it runs a plan command. pegasus-plan and
# pegasus-run report the submit directory in this file, and pegasus-run leaves
# the submission to the ensemble manager.
EM_RUN_FILE_ENV = "PEGASUS_EM_RUN_FILE"


class PegasusClientError(Exception):
    """Exception raised when an invoked pegasus command line tool returns non 0."""

    def __init__(self, message, result) -> None:
        super().__init__(message)

        self.output = result.stdout + "\n" + result.stderr
        self.result = result


def from_env(pegasus_home: str = None):
    """Create a :class:`Client` by locating ``pegasus-version`` on PATH.

    :param pegasus_home: explicit Pegasus installation directory; if omitted,
        the parent of the directory containing ``pegasus-version`` is used
    :type pegasus_home: str, optional
    :return: configured Pegasus client
    :rtype: Client
    :raises ValueError: if ``pegasus_home`` is not given and ``pegasus-version``
        cannot be found on PATH
    """
    if not pegasus_home:
        pegasus_version_path = shutil.which("pegasus-version")

        if not pegasus_version_path:
            raise ValueError("PEGASUS_HOME not found")

        pegasus_home = path.dirname(path.dirname(pegasus_version_path))

    return Client(pegasus_home)


def get_planner_args(
    basename: str | None = None,
    job_prefix: str | None = None,
    conf: str | Path | None = None,
    cluster: list[str] | None = None,
    sites: list[str] | None = None,
    output_sites: list[str] | None = None,
    staging_sites: dict[str, str] | None = None,
    cache: list[str | Path] | None = None,
    input_dirs: list[str | Path] | None = None,
    output_dir: str | Path | None = None,
    transformations_dir: str | Path | None = None,
    dir: str | Path | None = None,
    relative_dir: str | Path | None = None,
    relative_submit_dir: str | Path | None = None,
    random_dir: bool | str | Path = False,
    inherited_rc_files: list[str | Path] | None = None,
    cleanup: str | None = None,
    reuse: list[str | Path] | None = None,
    verbose: int = 0,
    quiet: int = 0,
    force: bool = False,
    force_replan: bool = False,
    forward: list[str] | None = None,
    submit: bool = False,
    java_options: list[str] | None = None,
    **properties: dict[str, str],
):
    """Build the argument list for ``pegasus-plan`` from keyword parameters.

    Each positional/keyword argument maps to the corresponding ``pegasus-plan``
    command-line flag.  Extra ``**properties`` key-value pairs are passed as
    ``-Dkey=value`` Java system properties.

    :param basename: workflow basename (``--basename``)
    :param job_prefix: prefix for generated job names (``--job-prefix``)
    :param conf: path to properties file (``--conf``)
    :param cluster: clustering techniques to apply (``--cluster``)
    :param sites: execution sites (``--sites``)
    :param output_sites: sites where output files should be transferred (``--output-sites``)
    :param staging_sites: mapping of execution site to staging site (``--staging-site``)
    :param cache: replica catalog cache files (``--cache``)
    :param input_dirs: directories to search for input files (``--input-dir``)
    :param output_dir: directory for output files (``--output-dir``)
    :param transformations_dir: directory containing transformation executables (``--transformations-dir``)
    :param dir: base directory for the submit directory hierarchy (``--dir``)
    :param relative_dir: path relative to ``dir`` for the submit directory (``--relative-dir``)
    :param relative_submit_dir: path relative to ``dir`` for the submit directory, overrides ``relative_dir`` (``--relative-submit-dir``)
    :param random_dir: if True adds ``--randomdir``; if a string/Path adds ``--randomdir=<value>``
    :param inherited_rc_files: replica catalogs to inherit (``--inherited-rc-files``)
    :param cleanup: cleanup strategy (``--cleanup``)
    :param reuse: submit directories to reuse (``--reuse``)
    :param verbose: verbosity level; each increment adds a ``-v`` flag
    :param quiet: quietness level; each increment adds a ``-q`` flag
    :param force: if True, adds ``--force``
    :param force_replan: if True, adds ``--force-replan``
    :param forward: options to forward to the job manager (``--forward``)
    :param submit: if True, adds ``--submit`` to start the workflow immediately
    :param java_options: JVM options passed as ``-X<opt>`` flags
    :param properties: additional ``-Dkey=value`` Pegasus/Java properties
    :return: list of command-line arguments suitable for passing to ``pegasus-plan``
    :rtype: list
    """
    cmd = []

    for k, v in properties.items():
        cmd.append(f"-D{k}={v}")

    if basename:
        cmd.extend(("--basename", basename))

    if job_prefix:
        cmd.extend(("--job-prefix", job_prefix))

    if conf:
        cmd.extend(("--conf", str(conf)))

    if cluster:
        if not isinstance(cluster, list):
            raise TypeError(f"invalid cluster: {cluster}; list of str must be given")

        cmd.extend(("--cluster", ",".join(cluster)))

    if sites:
        if not isinstance(sites, list):
            raise TypeError(f"invalid sites: {sites}; list of str must be given")
        cmd.extend(("--sites", ",".join(sites)))

    if output_sites:
        if not isinstance(output_sites, list):
            raise TypeError(
                f"invalid output_sites: {output_sites}; list of str must be given"
            )

        cmd.extend(("--output-sites", ",".join(output_sites)))

    if staging_sites:
        if not isinstance(staging_sites, dict):
            raise TypeError(
                f"invalid staging_sites: {staging_sites}; dict<str, str> must be given"
            )

        cmd.extend(
            (
                "--staging-site",
                ",".join(f"{s}={ss}" for s, ss in staging_sites.items()),
            )
        )

    if cache:
        if not isinstance(cache, list):
            raise TypeError(f"invalid cache: {cache}; list of str must be given")

        cmd.extend(("--cache", ",".join(str(c) for c in cache)))

    if input_dirs:
        if not isinstance(input_dirs, list):
            raise TypeError(
                f"invalid input_dirs: {input_dirs}; list of str must be given"
            )

        cmd.extend(("--input-dir", ",".join(str(_id) for _id in input_dirs)))

    if output_dir:
        cmd.extend(("--output-dir", str(output_dir)))

    if transformations_dir:
        cmd.extend(("--transformations-dir", str(transformations_dir)))

    if dir:
        cmd.extend(("--dir", str(dir)))

    if relative_dir:
        cmd.extend(("--relative-dir", str(relative_dir)))

    if relative_submit_dir:
        cmd.extend(("--relative-submit-dir", str(relative_submit_dir)))

    if random_dir:
        if random_dir is True:
            cmd.append("--randomdir")
        else:
            cmd.append(f"--randomdir={random_dir}")

    if inherited_rc_files:
        if not isinstance(inherited_rc_files, list):
            raise TypeError(
                f"invalid inherited_rc_files: {inherited_rc_files}; list of str must be given"
            )

        cmd.extend(
            ("--inherited-rc-files", ",".join(str(f) for f in inherited_rc_files))
        )

    if cleanup:
        cmd.extend(("--cleanup", cleanup))

    if reuse:
        cmd.extend(("--reuse", ",".join(str(p) for p in reuse)))

    if verbose > 0:
        cmd.append("-" + ("v" * verbose))

    if quiet > 0:
        cmd.append("-" + ("q" * quiet))

    if force:
        cmd.append("--force")

    if force_replan:
        cmd.append("--force-replan")

    if forward:
        if not isinstance(forward, list):
            raise TypeError(f"invalid forward: {forward}; list of str must be given")

        for opt in forward:
            cmd.extend(("--forward", opt))

    if submit:
        cmd.append("--submit")

    if java_options:
        if not isinstance(java_options, list):
            raise TypeError(
                f"invalid java_options: {java_options}; list of str must be given"
            )

        for opt in java_options:
            cmd.append(f"-X{opt}")

    return cmd


class Client:
    """Pegasus workflow management client.

    Wraps the Pegasus CLI tools (``pegasus-plan``, ``pegasus-run``,
    ``pegasus-status``, etc.) with threaded streaming I/O so that tool
    output can be logged in real time while also being captured for
    programmatic use.
    """

    def __init__(self, pegasus_home: str) -> None:
        """Constructor.

        :param pegasus_home: root directory of the Pegasus installation
        :type pegasus_home: str
        """
        self._log = logging.getLogger("pegasus.client")
        self._log.addHandler(console_handler)
        self._log.propagate = False

        self._pegasus_home = pegasus_home

        base = path.normpath(path.join(pegasus_home, "bin"))

        self._plan = path.join(base, "pegasus-plan")
        self._run = path.join(base, "pegasus-run")
        self._status = path.join(base, "pegasus-status")
        self._remove = path.join(base, "pegasus-remove")
        self._analyzer = path.join(base, "pegasus-analyzer")
        self._statistics = path.join(base, "pegasus-statistics")
        self._graph = path.join(base, "pegasus-graphviz")
        self._retrieve_status = status.Status()

    def plan(
        self,
        abstract_workflow: str = None,
        basename: str = None,
        job_prefix: str = None,
        conf: str = None,
        cluster: list[str] = None,
        sites: list[str] = None,
        output_sites: list[str] = ["local"],  # noqa: B006
        staging_sites: dict[str, str] = None,
        cache: list[str] = None,
        input_dirs: list[str] = None,
        output_dir: str = None,
        transformations_dir: str = None,
        dir: str = None,
        relative_dir: str = None,
        relative_submit_dir: str = None,
        random_dir: bool | str = False,
        inherited_rc_files: list[str] = None,
        cleanup: str = "none",
        reuse: list[str] = None,
        verbose: int = 0,
        quiet: int = 0,
        force: bool = False,
        force_replan: bool = False,
        forward: list[str] = None,
        submit: bool = False,
        java_options: list[str] = None,
        **kwargs,
    ):
        """Invoke ``pegasus-plan`` to generate an executable workflow.

        Arguments mirror :func:`get_planner_args`.  See that function for
        parameter descriptions.  Extra ``**kwargs`` are forwarded as
        ``-Dkey=value`` Pegasus properties.

        :param abstract_workflow: path to the abstract workflow YAML file;
            if omitted, ``pegasus-plan`` defaults to ``workflow.yml`` in the
            current directory
        :type abstract_workflow: str, optional
        :return: :class:`Workflow` instance pointing at the generated submit directory
        :rtype: Workflow
        :raises PegasusClientError: if ``pegasus-plan`` exits with a non-zero status
        """
        cmd = [self._plan]
        cmd.extend(
            get_planner_args(
                basename=basename,
                job_prefix=job_prefix,
                conf=conf,
                cluster=cluster,
                sites=sites,
                output_sites=output_sites,
                staging_sites=staging_sites,
                cache=cache,
                input_dirs=input_dirs,
                output_dir=output_dir,
                transformations_dir=transformations_dir,
                dir=dir,
                relative_dir=relative_dir,
                relative_submit_dir=relative_submit_dir,
                random_dir=random_dir,
                inherited_rc_files=inherited_rc_files,
                cleanup=cleanup,
                reuse=reuse,
                verbose=verbose,
                quiet=quiet,
                force=force,
                force_replan=force_replan,
                forward=forward,
                submit=submit,
                java_options=java_options,
                **kwargs,
            )
        )

        # pegasus-plan will look for "workflow.yml" in cwd by default if
        # it is not given as last positional argument
        if abstract_workflow:
            cmd.append(abstract_workflow)

        # always use --json option
        cmd.append("--json")

        self._log.info("\n################\n# pegasus-plan #\n################")

        # PM-1938 (#2051): don't stream stdout from the planner. Under --json it
        # is the braindump JSON blob, meant for programmatic use; echoing it is
        # confusing. It is captured and parsed below, and the user-facing summary
        # is logged from it.
        # PM-1908 (#2021): on failure the success path below never runs, so
        # surface the planner's captured stdout (stderr is already streamed) to
        # avoid masking submit errors.
        try:
            rv = self._exec(cmd, stream_stdout=False, stream_stderr=True)
        except PegasusClientError as e:
            planner_stdout = e.result.stdout.strip()
            if planner_stdout:
                self._log.error(planner_stdout)
            raise

        json_output = rv.json
        submit_dir = json_output["submit_dir"]

        if submit:
            self._log.info(
                "\nYour workflow has been started and is running in the base directory:\n"
            )
            self._log.info(submit_dir)

            self._log.info("\n*** To monitor the workflow you can run ***\n")
            self._log.info(f"pegasus-status -l {submit_dir}\n")

            self._log.info("\n*** To remove your workflow run ***\n")
            self._log.info(f"pegasus-remove {submit_dir}\n")
        else:
            self._log.info("\n\n" + json_output["message"].strip() + "\n\n")
            self._log.info(f"pegasus-run {submit_dir}")

        return Workflow(submit_dir, self)

    def run(self, submit_dir: str, verbose: int = 0, grid: bool = False):
        """Submit a planned workflow by invoking ``pegasus-run``.

        :param submit_dir: path to the workflow submit directory
        :type submit_dir: str
        :param verbose: verbosity level; each increment adds a ``-v`` flag, defaults to 0
        :type verbose: int, optional
        :param grid: if True, passes ``--grid`` to enable grid execution, defaults to False
        :type grid: bool, optional
        :return: parsed JSON output from ``pegasus-run``
        :rtype: dict
        :raises PegasusClientError: if ``pegasus-run`` exits with a non-zero status
        """
        cmd = [self._run]

        if verbose:
            cmd.append("-" + "v" * verbose)

        if grid:
            cmd.append("--grid")

        # always use --json option
        cmd.append("--json")

        cmd.append(submit_dir)

        self._log.info("\n###############\n# pegasus-run #\n###############")
        rv = self._exec(cmd, stream_stdout=False, stream_stderr=True)

        # As json output is printed to stdout and captured. Print out the
        # output that is normally emitted to stdout from pegasus-run when the
        # --json option is not given.
        self._log.info(
            "Your workflow has been started and is running in the base directory:\n"
        )
        self._log.info(submit_dir + "\n")
        self._log.info("*** To monitor the workflow you can run ***\n")
        self._log.info(f"pegasus-status -l {submit_dir}\n")
        self._log.info("*** To remove your workflow run ***\n")
        self._log.info(f"pegasus-remove {submit_dir}")

        return rv.json

    def status(self, submit_dir: str, long: bool = False, verbose: int = 0) -> None:
        """Print the current workflow status by invoking ``pegasus-status``.

        :param submit_dir: path to the workflow submit directory
        :type submit_dir: str
        :param long: if True, passes ``--long`` for detailed output, defaults to False
        :type long: bool, optional
        :param verbose: verbosity level; each increment adds a ``-v`` flag, defaults to 0
        :type verbose: int, optional
        :raises PegasusClientError: if ``pegasus-status`` exits with a non-zero status
        """
        cmd = [self._status]

        if long:
            cmd.append("--long")

        if verbose:
            cmd.append("-" + "v" * verbose)

        cmd.append(submit_dir)

        self._log.info("\n##################\n# pegasus-status #\n##################")
        self._exec(cmd)

    @staticmethod
    def _parse_status_output(status_output: str, root_wf_name: str) -> dict | None:
        """Internal method for parsing ``pegasus-status`` output.

        :param status_output: text output from ``pegasus-status -l``
        :type status_output: str
        :param root_wf_name: basename of the root DAG (used to match the status line)
        :type root_wf_name: str
        :return: parsed status dict, or None if the output format is not recognized
        :rtype: dict or None
        """
        # TODO: account for hierarchical workflows
        # match output from pegasus-status -l
        # for example, given the following output:
        #
        # UNRDY READY   PRE  IN_Q  POST  DONE  FAIL %DONE STATE   DAGNAME
        #     0     0     0     0     0     8     0 100.0 Success *appends-0.dag
        #
        # the pattern would match the second line
        pattern = re.compile(
            rf"\s*(([\d,]+\s+){{7}})(\d+\.\d+\s+)(\w+\s+)(\*{root_wf_name}.*)"
        )
        # matched groups are as follows:
        # group 1: first 7 digit values
        # group 2: 7th digit value
        # group 3: 8th digit value (%DONE)
        # group 4: state
        # group 5: dagname

        # indexes for info provided from status
        UNRDY = 0
        READY = 1
        PRE = 2
        IN_Q = 3
        POST = 4
        DONE = 5
        FAIL = 6
        PCNT_DONE = 7
        STATE = 8
        DAGNAME = 9

        # key names to be used in returned dict
        K_UNREADY = "unready"
        K_READY = "ready"
        K_PRE = "pre"
        K_QUEUED = "queued"
        K_POST = "post"
        K_SUCCEEDED = "succeeded"
        K_FAILED = "failed"
        K_PERCENT_DONE = "percent_done"
        K_STATE = "state"
        K_DAGNAME = "dagname"
        K_TOTALS = "totals"
        K_TOTAL = "total"

        # keys for which corresponding values are of type int
        AGGREGATE_METRICS = [
            K_UNREADY,
            K_READY,
            K_PRE,
            K_QUEUED,
            K_POST,
            K_SUCCEEDED,
            K_FAILED,
        ]

        parsed_status_output = None
        for line in status_output.split("\n"):
            matched = pattern.match(line)
            if matched:
                parsed_status_output = {}

                values = matched.group(1).split()
                # remove all "," from each value and convert to int
                for i in range(len(values)):
                    values[i] = int(values[i].replace(",", ""))
                values.append(float(matched.group(3).strip()))
                values.append(matched.group(4).strip())
                values.append(matched.group(5).strip().replace("*", "", 1))

                parsed_status_output = {
                    K_TOTALS: {
                        K_UNREADY: 0,
                        K_READY: 0,
                        K_PRE: 0,
                        K_QUEUED: 0,
                        K_POST: 0,
                        K_SUCCEEDED: 0,
                        K_FAILED: 0,
                        K_PERCENT_DONE: 0.0,
                        K_TOTAL: 0,
                    },
                    "dags": {
                        "root": {
                            K_UNREADY: values[UNRDY],
                            K_READY: values[READY],
                            K_PRE: values[PRE],
                            K_QUEUED: values[IN_Q],
                            K_POST: values[POST],
                            K_SUCCEEDED: values[DONE],
                            K_FAILED: values[FAIL],
                            K_PERCENT_DONE: values[PCNT_DONE],
                            K_STATE: values[STATE],
                            K_DAGNAME: values[DAGNAME],
                        }
                    },
                }

                # TODO: build up parsed_status_output["dags"]["subwfname"]...

                # compute totals
                # TODO: totals percent done will needed to be updated once we account for hierarchical workflows
                parsed_status_output[K_TOTALS][K_PERCENT_DONE] = values[PCNT_DONE]
                for _, stats in parsed_status_output["dags"].items():
                    for key in AGGREGATE_METRICS:
                        parsed_status_output[K_TOTALS][key] += stats[key]

                # calculate overall totals
                for key in AGGREGATE_METRICS:
                    parsed_status_output[K_TOTALS][K_TOTAL] += parsed_status_output[
                        K_TOTALS
                    ][key]

                break

        return parsed_status_output

    def get_status(self, root_wf_name: str, submit_dir: str) -> dict | None:
        """Return a dict containing the current workflow status.

        :param root_wf_name: basename of the root DAG
        :type root_wf_name: str
        :param submit_dir: path to the workflow submit directory
        :type submit_dir: str
        :return: status dictionary or None if status cannot be determined
        :rtype: dict or None
        """
        return self._retrieve_status.fetch_status(submit_dir, json=True)

    def wait(self, root_wf_name: str, submit_dir: str, delay: int = 5) -> None:
        """Block until the workflow completes or fails, printing a live progress bar.

        Polls :meth:`get_status` every ``delay`` seconds and renders a colored
        ASCII progress bar.  Can be interrupted with Ctrl-C without affecting
        the running workflow.

        :param root_wf_name: basename of the root DAG
        :type root_wf_name: str
        :param submit_dir: path to the workflow submit directory
        :type submit_dir: str
        :param delay: polling interval in seconds, defaults to 5
        :type delay: int, optional
        """
        if os.environ.get(EM_RUN_FILE_ENV):
            # it is only submitted after the calling script ends
            self._log.warning(
                "Not waiting: the ensemble manager will run the workflow later"
            )
            return

        # color strings for terminal output
        blue = lambda s: "\x1b[1;34m" + s + "\x1b[0m"  # noqa: E731
        green = lambda s: "\x1b[1;32m" + s + "\x1b[0m"  # noqa: E731
        yellow = lambda s: "\x1b[1;33m" + s + "\x1b[0m"  # noqa: E731
        cyan = lambda s: "\x1b[1;36m" + s + "\x1b[0m"  # noqa: E731
        red = lambda s: "\x1b[1;31m" + s + "\x1b[0m"  # noqa: E731

        # progress bar length
        bar_len = 25

        try:
            can_continue = True
            while can_continue:
                stats = self.get_status(
                    root_wf_name=root_wf_name, submit_dir=submit_dir
                )

                if stats:
                    unready = blue(f"Unready: {stats['dags']['root']['unready']}")
                    completed = green(
                        f"Completed: {stats['dags']['root']['succeeded']}"
                    )
                    queued = yellow(f"Queued: {stats['dags']['root']['ready']}")
                    running = cyan(f"Running: {stats['dags']['root']['queued']}")
                    fail = red(f"Failed: {stats['dags']['root']['failed']}")

                    stats_tuple = (
                        "("
                        + unready
                        + ", "
                        + completed
                        + ", "
                        + queued
                        + ", "
                        + running
                        + ", "
                        + fail
                        + ")"
                    )

                    percent_done = stats["dags"]["root"]["percent_done"]
                    state = stats["dags"]["root"]["state"]
                    filled_len = int(round(bar_len * (percent_done * 0.01)))

                    bar = (
                        "\r["
                        + green("#" * filled_len)
                        + ("-" * (bar_len - filled_len))
                        + f"] {percent_done:>5}% ..{state} {stats_tuple}"
                    )

                    if state == "Running":
                        print(bar, end="")
                    elif state in ["Failure", "Success"]:
                        can_continue = False
                        print(bar, end="\n")
                    else:
                        # unknown
                        print(bar, end="")
                else:
                    bar = "\r[" + ("-" * bar_len) + f"] {0.0:>5}% .."

                    print(bar, end="")

                time.sleep(delay)

        except KeyboardInterrupt:
            print(
                "\nCancelling Client.wait(). Your workflow is still running and can be monitored with pegasus-status"
            )

    def remove(self, submit_dir: str, verbose: int = 0) -> None:
        """Remove a running or held workflow by invoking ``pegasus-remove``.

        :param submit_dir: path to the workflow submit directory
        :type submit_dir: str
        :param verbose: verbosity level; each increment adds a ``-v`` flag, defaults to 0
        :type verbose: int, optional
        :raises PegasusClientError: if ``pegasus-remove`` exits with a non-zero status
        """
        cmd = [self._remove]

        if verbose:
            cmd.append("-" + "v" * verbose)

        cmd.append(submit_dir)

        self._log.info("\n##################\n# pegasus-remove #\n##################")
        self._exec(cmd)

    def analyzer(
        self,
        submit_dir: str,
        verbose: int = 0,
        json_mode: bool = False,
        traverse_all: bool = False,
    ) -> None:
        """Analyze a workflow by invoking ``pegasus-analyzer``.

        :param submit_dir: path to the workflow submit directory
        :type submit_dir: str
        :param verbose: verbosity level; each increment adds a ``-v`` flag, defaults to 0
        :type verbose: int, optional
        :param json_mode: if True, passes ``--json`` for machine-readable output, defaults to False
        :type json_mode: bool, optional
        :param traverse_all: if True, passes ``-T`` to traverse all sub-workflows, defaults to False
        :type traverse_all: bool, optional
        :raises PegasusClientError: if ``pegasus-analyzer`` exits with a non-zero status
        """
        cmd = [self._analyzer]
        if verbose:
            cmd.append("-" + "v" * verbose)
        if json_mode:
            cmd.append("--json")
        if traverse_all:
            cmd.append("-T")
        cmd.append(submit_dir)
        self._log.info(
            "\n####################\n# pegasus-analyzer #\n####################"
        )
        self._exec(cmd)

    def statistics(self, submit_dir: str, verbose: int = 0) -> None:
        """Print workflow statistics by invoking ``pegasus-statistics``.

        :param submit_dir: path to the workflow submit directory
        :type submit_dir: str
        :param verbose: verbosity level; each increment adds a ``-v`` flag, defaults to 0
        :type verbose: int, optional
        :raises PegasusClientError: if ``pegasus-statistics`` exits with a non-zero status
        """
        cmd = [self._statistics]

        if verbose:
            cmd.append("-" + "v" * verbose)

        cmd.append(submit_dir)

        self._log.info(
            "\n######################\n# pegasus-statistics #\n######################"
        )

        self._exec(cmd)

    def graph(
        self,
        workflow_file: str,
        include_files: bool = True,
        no_simplify: bool = True,
        label: str = "label",
        output: str = None,
        remove: list[str] = None,
        width: int = None,
        height: int = None,
    ) -> None:
        """Generate a GraphViz dot representation of a workflow by invoking ``pegasus-graphviz``.

        :param workflow_file: path to the workflow YAML file
        :type workflow_file: str
        :param include_files: if True, passes ``--files`` to include data nodes, defaults to True
        :type include_files: bool, optional
        :param no_simplify: if False, passes ``--nosimplify`` to disable edge simplification, defaults to True
        :type no_simplify: bool, optional
        :param label: node label attribute (``--label``), defaults to ``"label"``
        :type label: str, optional
        :param output: output file path (``--output``), defaults to None (stdout)
        :type output: str, optional
        :param remove: transformation names to exclude from the graph (``--remove``), defaults to None
        :type remove: List[str], optional
        :param width: output graph width in inches (``--width``), defaults to None
        :type width: int, optional
        :param height: output graph height in inches (``--height``), defaults to None
        :type height: int, optional
        :raises PegasusClientError: if ``pegasus-graphviz`` exits with a non-zero status
        """
        cmd = [self._graph]

        cmd.append(workflow_file)

        if include_files:
            cmd.append("--files")

        if not no_simplify:
            cmd.append("--nosimplify")

        cmd.append(f"--label={label}")

        if output:
            cmd.append(f"--output={output}")

        if remove:
            for item in remove:
                cmd.append(f"--remove={item}")

        if width:
            cmd.append(f"--width={width}")

        if height:
            cmd.append(f"--height={height}")

        self._log.info(
            "\n####################\n# pegasus-graphviz #\n####################"
        )

        self._exec(cmd)

    @staticmethod
    def _handle_stream(
        proc: subprocess.Popen,
        stream: BinaryIO,
        dst: list,
        logger: logging.Logger = None,
        log_lvl: int = None,
    ) -> None:
        """Handler for processing and logging byte streams from subprocess.Popen.

        :param proc: subprocess.Popen object used to run a pegasus CLI tool
        :type proc: subprocess.Popen
        :param stream: either :code:`stdout` or :code:`stderr` of the given proc
        :type stream: BinaryIO
        :param dst: list where proc output from the given stream will be stored, line by line
        :type dst: list
        :param logger: the logger to use, defaults to None
        :type logger: logging.Logger, optional
        :param log_lvl: the log level to use (e.g. :code:`logging.INFO`, :code:`logging.ERROR`), defaults to None
        :type log_lvl: int, optional
        """

        def _log(logger: logging.Logger, log_lvl: int, msg: bytes) -> None:
            if logger:
                log_func = {
                    10: logger.debug,
                    20: logger.info,
                    30: logger.warning,
                    40: logger.error,
                    50: logger.critical,
                }
                try:
                    log_func[log_lvl](msg.decode().strip())
                except KeyError:
                    raise ValueError(f"invalid log_lvl: {log_lvl}")

        log = partial(_log, logger, log_lvl)

        while True:
            line = stream.readline()

            if line:
                dst.append(line)
                log(line)

            # Has proc terminated? If so, collect remaining output and exit.
            if proc.poll() is not None:
                for line in stream.readlines():
                    dst.append(line)
                    log(line)

                break

    def _exec(self, cmd, stream_stdout=True, stream_stderr=False):
        """Execute a command with threaded stdout/stderr stream handlers.

        :param cmd: command and arguments to execute
        :type cmd: list
        :param stream_stdout: if True, log stdout at INFO level, defaults to True
        :type stream_stdout: bool, optional
        :param stream_stderr: if True, log stderr at ERROR level, defaults to False
        :type stream_stderr: bool, optional
        :return: execution result containing exit code and captured output
        :rtype: Result
        :raises ValueError: if ``cmd`` is empty
        :raises PegasusClientError: if the command exits with a non-zero status
        """
        if not cmd:
            raise ValueError("cmd is required")

        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)

        stream_handlers = []

        # out is not synchronized, don't access until after stdout_handler completes
        out = []
        stdout_handler = threading.Thread(
            target=Client._handle_stream,
            args=(
                proc,
                proc.stdout,
                out,
                self._log if stream_stdout else None,
                logging.INFO,
            ),
        )
        stream_handlers.append(stdout_handler)
        stdout_handler.start()

        # err is not synchronized, don't access until after stderr_handler completes
        err = []
        stderr_handler = threading.Thread(
            target=Client._handle_stream,
            args=(
                proc,
                proc.stderr,
                err,
                self._log if stream_stderr else None,
                logging.ERROR,
            ),
        )
        stream_handlers.append(stderr_handler)
        stderr_handler.start()

        for sh in stream_handlers:
            sh.join()

        exit_code = proc.returncode

        result = Result(cmd, exit_code, b"".join(out), b"".join(err))

        if exit_code != 0:
            raise PegasusClientError(f"Pegasus command: {cmd} FAILED", result)

        return result


class WorkflowInstanceError(Exception):
    """Raised when a :class:`Workflow` instance cannot be initialised (e.g. missing braindump file)."""


class Workflow:
    """Represents a planned or running Pegasus workflow rooted at a submit directory.

    Binds convenience methods (``run``, ``status``, ``remove``, ``analyze``,
    ``statistics``) to the submit directory so callers do not need to pass it
    explicitly on each call.
    """

    def __init__(self, submit_dir: str, client: Client = None) -> None:
        """:param submit_dir: path to the workflow submit directory
        :type submit_dir: str
        :param client: Pegasus client to use; if None, :func:`from_env` is called, defaults to None
        :type client: Client, optional
        :raises WorkflowInstanceError: if the braindump file cannot be loaded from ``submit_dir``
        """
        self._log = logging.getLogger("pegasus.client.workflow")
        self._log.addHandler(console_handler)
        self._log.propagate = False

        self._client = None
        self._submit_dir = submit_dir
        self.braindump = self._get_braindump(self._submit_dir)

        self.run = None
        self.status = None
        self.remove = None
        self.analyze = None
        self.statistics = None

        self.client = client or from_env()

    @property
    def client(self):
        return self._client

    @client.setter
    def client(self, client: Client) -> None:
        self._client = client

        if self._client:
            self.run = partial(self._client.run, self._submit_dir)
            self.status = partial(self._client.status, self._submit_dir)
            self.remove = partial(self._client.remove, self._submit_dir)
            self.analyze = partial(self._client.analyzer, self._submit_dir)
            self.statistics = partial(self._client.statistics, self._submit_dir)

    @staticmethod
    def _get_braindump(submit_dir: str):
        """Load and return the braindump from ``submit_dir/braindump.yml``.

        :param submit_dir: path to the workflow submit directory
        :type submit_dir: str
        :return: parsed braindump dataclass
        :rtype: Braindump
        :raises WorkflowInstanceError: if the braindump file is not found
        """
        try:
            with (Path(submit_dir) / "braindump.yml").open("r") as f:
                bd = braindump.load(f)
        except FileNotFoundError:
            raise WorkflowInstanceError(f"Unable to load braindump file: {path}")

        return bd


class Result:
    """An object to store outcome from the execution of a script."""

    def __init__(self, cmd, exit_code, stdout_bytes, stderr_bytes) -> None:
        """:param cmd: the command that was executed
        :type cmd: list
        :param exit_code: exit code returned by the process
        :type exit_code: int
        :param stdout_bytes: raw bytes captured from stdout
        :type stdout_bytes: bytes
        :param stderr_bytes: raw bytes captured from stderr
        :type stderr_bytes: bytes
        """
        self.cmd = cmd
        self.exit_code = exit_code
        self._stdout_bytes = stdout_bytes
        self._stderr_bytes = stderr_bytes
        self._json = None
        self._yaml = None

    def raise_exit_code(self) -> None:
        """Raise :exc:`ValueError` if the exit code is non-zero.

        :raises ValueError: if ``exit_code != 0``
        """
        if self.exit_code == 0:
            return
        raise ValueError("Command failed", self)

    @property
    def output(self):
        """Return standard output as str."""
        return self.stdout

    @property
    def stdout(self):
        """Return standard output as str."""
        if self._stdout_bytes is None:
            raise ValueError("stdout not captured")
        return self._stdout_bytes.decode().replace("\r\n", "\n")

    @property
    def stderr(self):
        """Return standard error as str."""
        if self._stderr_bytes is None:
            raise ValueError("stderr not captured")
        return self._stderr_bytes.decode().replace("\r\n", "\n")

    @property
    def json(self):
        """Return standard out as JSON."""
        if self._stdout_bytes:
            if not self._json:
                self._json = json.loads(self.output)
            return self._json
        return None

    # @property
    # def ndjson(self):
    #     """Return standard out as newline delimited JSON."""
    #     if self._stdout_bytes:
    #         if not self._json:
    #             self._json = json.load_all(self.output)
    #         return self._json
    #     else:
    #         return None

    @property
    def yaml(self):
        """Return standard out as YAML."""
        if self._stdout_bytes:
            if not self._yaml:
                self._yaml = yaml.load(self.output)
            return self._yaml
        return None

    @property
    def yaml_all(self):
        """Return standard out as an iterator over all YAML documents in the stream."""
        if self._stdout_bytes:
            if not self._yaml:
                self._yaml = yaml.load_all(self.output)
            return self._yaml
        return None
