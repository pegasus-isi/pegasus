from collections import defaultdict
from pathlib import Path

import pytest

from Pegasus.api.mixins import (
    EventType,
    HookMixin,
    MetadataMixin,
    Namespace,
    ProfileMixin,
    _Hook,
    _ShellHook,
    to_mb,
)


@pytest.fixture(scope="function")
def md_mixin_obj():
    def _metadata_mixin_obj():
        class MetadataMixinObj(MetadataMixin):
            def __init__(self):
                self.metadata = {}

        return MetadataMixinObj()

    return _metadata_mixin_obj()


class TestMetadataMixin:
    def test_add_metadata_method_1(self, md_mixin_obj):
        assert id(md_mixin_obj.add_metadata({"key": "value"})) == id(md_mixin_obj)
        assert md_mixin_obj.metadata["key"] == "value"

    def test_add_metadata_method_2(self, md_mixin_obj):
        assert id(md_mixin_obj.add_metadata(key1="value1", key2="value2")) == id(
            md_mixin_obj
        )
        assert md_mixin_obj.metadata["key1"] == "value1"
        assert md_mixin_obj.metadata["key2"] == "value2"

    def test_add_invalid_metadata(self, md_mixin_obj):
        with pytest.raises(TypeError) as e:
            md_mixin_obj.add_metadata([1, 2])

        assert "[1, 2]" in str(e)

    def test_chaining(self, md_mixin_obj):
        assert md_mixin_obj.add_metadata(key1="value").add_metadata(key2="value")

        assert len(md_mixin_obj.metadata) == 2
        assert id(md_mixin_obj) == id(md_mixin_obj.add_metadata(key3="value"))


class Test_Hook:
    def test_valid_hook(self):
        _Hook(EventType.START)

    def test_invalid_hook(self):
        with pytest.raises(ValueError):
            _Hook("123")


class Test_ShellHook:
    def test_valid_shell_hook(self):
        _ShellHook(EventType.START, "some command")

    def test_invalid_shell_hook(self):
        with pytest.raises(ValueError):
            _ShellHook("123", "some command")

    def test_tojson(self):
        hook = _ShellHook(EventType.START, "some command")
        assert hook.__json__() == {"_on": "start", "cmd": "some command"}


@pytest.fixture(scope="function")
def hook_mixin_obj():
    def _hook_mixin_obj():
        class HookMixinObj(HookMixin):
            def __init__(self):
                self.hooks = defaultdict(list)

        return HookMixinObj()

    return _hook_mixin_obj()


class TestHookMixin:
    def test_add_shell_hook(self, hook_mixin_obj):
        cmd = "some command"
        hook_mixin_obj.add_shell_hook(EventType.START, cmd)
        assert "shell" in hook_mixin_obj.hooks

        added_shell_hook = hook_mixin_obj.hooks["shell"][0]

        assert added_shell_hook.on == EventType.START.value
        assert added_shell_hook.cmd == cmd

    def test_add_invalid_shell_hook(self, hook_mixin_obj):
        with pytest.raises(ValueError):
            hook_mixin_obj.add_shell_hook("123", "some command")

    def test_chaining(self, hook_mixin_obj):
        (
            hook_mixin_obj.add_shell_hook(
                EventType.START, "some command"
            ).add_shell_hook(EventType.START, "another command")
        )

        assert "shell" in hook_mixin_obj.hooks

        added_shell_hook_1 = hook_mixin_obj.hooks["shell"][0]
        assert added_shell_hook_1.on == EventType.START.value
        assert added_shell_hook_1.cmd == "some command"

        added_shell_hook_2 = hook_mixin_obj.hooks["shell"][1]
        assert added_shell_hook_2.on == EventType.START.value
        assert added_shell_hook_2.cmd == "another command"

        assert id(hook_mixin_obj) == id(
            hook_mixin_obj.add_shell_hook(EventType.START, "some command")
        )


@pytest.fixture(scope="function")
def obj():
    def _profile_mixin_obj():
        class ProfileMixinObj(ProfileMixin):
            def __init__(self):
                self.profiles = defaultdict(dict)

        return ProfileMixinObj()

    return _profile_mixin_obj()


class TestProfileMixin:
    @pytest.mark.parametrize(
        "given_value,expected_value",
        [
            (1, 1),
            (1.0, 1.0),
            ("value", "value"),
            (True, "True"),
            (Path("/file/path.txt"), "/file/path.txt"),
        ],
    )
    def test_add_valid_profile(self, obj, given_value, expected_value):
        assert id(
            obj.add_profiles(Namespace.ENV, key="ABC-123.45/", value=given_value)
        ) == id(obj)
        assert dict(obj.profiles) == {"env": {"ABC-123.45/": expected_value}}

    @pytest.mark.parametrize(
        "given_value,expected_value",
        [
            (1, 1),
            (1.0, 1.0),
            ("value", "value"),
            (False, "False"),
            (Path("/file/path.txt"), "/file/path.txt"),
        ],
    )
    def test_add_valid_profiles(self, obj, given_value, expected_value):
        assert id(
            obj.add_profiles(
                Namespace.ENV,
                ENV1="env1",
                ENV2=given_value,
            )
        ) == id(obj)

        assert dict(obj.profiles) == {"env": {"ENV1": "env1", "ENV2": expected_value}}

    def test_add_invalid_profile(self, obj):
        with pytest.raises(TypeError) as e:
            obj.add_profiles("ns")

        assert "invalid ns: ns" in str(e)

    def test_add_env(self, obj):
        assert id(obj.add_env(ENV1="env1", ENV2="env2")) == id(obj)
        assert dict(obj.profiles) == {"env": {"ENV1": "env1", "ENV2": "env2"}}

    def test_add_globus_profile(self, obj):
        assert id(
            obj.add_globus_profile(
                count=1,
                job_type="single",
                max_cpu_time=2,
                max_memory="3",
                max_time=4,
                max_wall_time=5,
                min_memory="2 GB",
                project="abc",
                queue="queue",
            )
        ) == id(obj)

        assert dict(obj.profiles) == {
            "globus": {
                "count": 1,
                "jobtype": "single",
                "maxcputime": 2,
                "maxmemory": 3,
                "maxtime": 4,
                "maxwalltime": 5,
                "minmemory": 2048,
                "project": "abc",
                "queue": "queue",
            }
        }

    def test_add_globus_profiles(self, obj):
        assert id(obj.add_globus_profiles(count=1)) == id(obj)
        assert dict(obj.profiles) == {"globus": {"count": 1}}

    def test_add_globus_profile_invalid_profile(self, obj):
        with pytest.raises(TypeError) as e:
            obj.add_globus_profile(aa=1)

        assert "add_globus_profile() got an unexpected" in str(e)

    def test_add_dagman_profile(self, obj):
        assert id(
            obj.add_dagman_profile(
                pre="pre",
                pre_arguments="pre_args",
                post="post",
                post_arguments="post_args",
                retry=1,
                category="cat",
                priority="prio",
                abort_dag_on="abrt",
                max_pre="mp",
                max_post="mp",
                max_jobs="mj",
                max_idle="mi",
                post_scope="ps",
            )
        ) == id(obj)

        assert dict(obj.profiles) == {
            "dagman": {
                "PRE": "pre",
                "PRE.ARGUMENTS": "pre_args",
                "POST": "post",
                "POST.ARGUMENTS": "post_args",
                "RETRY": 1,
                "CATEGORY": "cat",
                "PRIORITY": "prio",
                "ABORT-DAG-ON": "abrt",
                "MAXPRE": "mp",
                "MAXPOST": "mp",
                "MAXJOBS": "mj",
                "MAXIDLE": "mi",
                "POST.SCOPE": "ps",
            }
        }

    def test_add_dagman_profiles(self, obj):
        assert id(obj.add_dagman_profiles(pre="pre")) == id(obj)
        assert dict(obj.profiles) == {"dagman": {"PRE": "pre"}}

    def test_add_dagman_profile_invalid_profile(self, obj):
        with pytest.raises(TypeError) as e:
            obj.add_dagman_profile(aa=1)

        assert "add_dagman_profile() got an unexpected" in str(e)

    def test_add_condor_profile(self, obj):
        assert id(
            obj.add_condor_profile(
                universe="un",
                periodic_release="pr",
                periodic_remove="pr",
                filesystem_domain="fsd",
                stream_error="se",
                stream_output="so",
                priority="prio",
                request_cpus="rc",
                request_gpus="rg",
                gpus_minimum_capability="8.0",
                gpus_maximum_capability="8.6",
                gpus_minimum_memory="12000",
                gpus_minimum_runtime="12.0",
                request_memory="100 MB",
                request_disk="200 MB",
                requirements="(CUDACapability >= 1.2) && $(requirements:True)",
                should_transfer_files="YES",
                when_to_transfer_output="ON_EXIT",
                condor_collector="ccg-testing999.isi.edu",
                grid_resource="batch pbs",
                cream_attributes="key1=value1",
            )
        ) == id(obj)

        assert dict(obj.profiles) == {
            "condor": {
                "universe": "un",
                "periodic_release": "pr",
                "periodic_remove": "pr",
                "filesystemdomain": "fsd",
                "stream_error": "se",
                "stream_output": "so",
                "priority": "prio",
                "request_cpus": "rc",
                "request_gpus": "rg",
                "gpus_minimum_capability": "8.0",
                "gpus_maximum_capability": "8.6",
                "gpus_minimum_memory": "12000",
                "gpus_minimum_runtime": "12.0",
                "request_memory": 100,
                "request_disk": 204800,
                "requirements": "(CUDACapability >= 1.2) && $(requirements:True)",
                "should_transfer_files": "YES",
                "when_to_transfer_output": "ON_EXIT",
                "condor_collector": "ccg-testing999.isi.edu",
                "grid_resource": "batch pbs",
                "cream_attributes": "key1=value1",
            }
        }

    def test_add_condor_profiles(self, obj):
        assert id(obj.add_condor_profiles(universe="vanilla")) == id(obj)
        assert dict(obj.profiles) == {"condor": {"universe": "vanilla"}}

    def test_add_condor_profile_invalid_profile(self, obj):
        with pytest.raises(TypeError) as e:
            obj.add_condor_profile(aa=1)

        assert "add_condor_profile() got an unexpected" in str(e)

    def test_add_pegasus_profile(self, obj):
        assert id(
            obj.add_pegasus_profile(
                clusters_num="clusters.num",
                clusters_size="clusters.size",
                job_aggregator="job.aggregator",
                job_aggregator_arguments="job.aggregator.arguments",
                grid_start="gridstart",
                grid_start_path="gridstart.path",
                grid_start_arguments="gridstart.arguments",
                stagein_clusters="stagein.clusters",
                stagein_local_clusters="stagein.local.clusters",
                stagein_remote_clusters="stagein.remote.clusters",
                stageout_clusters="stageout.clusters",
                stageout_local_clusters="stageout.local.clusters",
                stageout_remote_clusters="stageout.remote.clusters",
                group="group",
                change_dir="change.dir",
                create_dir="create.dir",
                transfer_proxy="transfer.proxy",
                style="style",
                pmc_request_memory="512",
                pmc_request_cpus="pmc_request_cpus",
                pmc_priority="pmc_priority",
                pmc_task_arguments="pmc_task_arguments",
                exitcode_failure_msg="exitcode.failuremsg",
                exitcode_success_msg="exitcode.successmsg",
                checkpoint_time=1,
                max_walltime="maxwalltime",
                glite_arguments="glite.arguments",
                glite_arguments_expr="glite.arguments.expr",
                auxillary_local="auxillary.local",
                condor_arguments_quote="condor.arguments.quote",
                runtime="runtime",
                runtime_expr="runtime.expr",
                clusters_max_runtime="clusters.maxruntime",
                cores=1,
                cores_expr="cores.expr",
                gpus=1,
                gpus_expr="gpus.expr",
                nodes="nodes",
                ppn="ppn",
                memory="2 GB",
                memory_expr="memory.expr",
                diskspace="1 GB",
                diskspace_expr="diskspace.expr",
                data_configuration="condorio",
                queue="normal",
                queue_expr="queue.expr",
                project="-A project_name",
                project_expr="project.expr",
                boto_config="/home/myuser/.boto",
                google_application_credentials="/home/myuser/.google.key",
                container_arguments="--shm-size",
                container_launcher="/usr/bin/srun",
                container_launcher_arguments="--kill-on-bad-exit",
                label="nodeLabel",
                pegasus_lite_env_source="/path",
                SSH_PRIVATE_KEY="/path",
                relative_submit_dir="some-dir",
                tag="gpu",
            )
        ) == id(obj)

        assert dict(obj.profiles) == {
            "pegasus": {
                "clusters.num": "clusters.num",
                "clusters.size": "clusters.size",
                "job.aggregator": "job.aggregator",
                "job.aggregator.arguments": "job.aggregator.arguments",
                "gridstart": "gridstart",
                "gridstart.path": "gridstart.path",
                "gridstart.arguments": "gridstart.arguments",
                "stagein.clusters": "stagein.clusters",
                "stagein.local.clusters": "stagein.local.clusters",
                "stagein.remote.clusters": "stagein.remote.clusters",
                "stageout.clusters": "stageout.clusters",
                "stageout.local.clusters": "stageout.local.clusters",
                "stageout.remote.clusters": "stageout.remote.clusters",
                "group": "group",
                "change.dir": "change.dir",
                "create.dir": "create.dir",
                "transfer.proxy": "transfer.proxy",
                "style": "style",
                "pmc_request_memory": 512,
                "pmc_request_cpus": "pmc_request_cpus",
                "pmc_priority": "pmc_priority",
                "pmc_task_arguments": "pmc_task_arguments",
                "exitcode.failuremsg": "exitcode.failuremsg",
                "exitcode.successmsg": "exitcode.successmsg",
                "checkpoint.time": 1,
                "maxwalltime": "maxwalltime",
                "glite.arguments": "glite.arguments",
                "glite.arguments.expr": "glite.arguments.expr",
                "auxillary.local": "auxillary.local",
                "condor.arguments.quote": "condor.arguments.quote",
                "runtime": "runtime",
                "runtime.expr": "runtime.expr",
                "clusters.maxruntime": "clusters.maxruntime",
                "cores": 1,
                "cores.expr": "cores.expr",
                "gpus": 1,
                "gpus.expr": "gpus.expr",
                "nodes": "nodes",
                "ppn": "ppn",
                "memory": 2048,
                "memory.expr": "memory.expr",
                "diskspace": 1024,
                "diskspace.expr": "diskspace.expr",
                "data.configuration": "condorio",
                "queue": "normal",
                "queue.expr": "queue.expr",
                "project": "-A project_name",
                "project.expr": "project.expr",
                "BOTO_CONFIG": "/home/myuser/.boto",
                "GOOGLE_APPLICATION_CREDENTIALS": "/home/myuser/.google.key",
                "container.arguments": "--shm-size",
                "container.launcher": "/usr/bin/srun",
                "container.launcher.arguments": "--kill-on-bad-exit",
                "label": "nodeLabel",
                "pegasus_lite_env_source": "/path",
                "SSH_PRIVATE_KEY": "/path",
                "relative.submit.dir": "some-dir",
                "tag": "gpu",
            }
        }

    def test_add_pegasus_profile_tag(self, obj):
        assert id(obj.add_pegasus_profile(tag="gpu")) == id(obj)
        assert dict(obj.profiles) == {"pegasus": {"tag": "gpu"}}

    def test_add_pegasus_profiles(self, obj):
        assert id(obj.add_pegasus_profiles(gpus=1)) == id(obj)
        assert dict(obj.profiles) == {"pegasus": {"gpus": 1}}

    def test_add_pegasus_profile_invalid_profile(self, obj):
        with pytest.raises(TypeError) as e:
            obj.add_pegasus_profile(aa=1)

        assert "add_pegasus_profile() got an unexpected" in str(e)

    def test_add_selector_profile(self, obj):
        assert id(
            obj.add_selector_profile(
                execution_site="condor-pool", pfn="/tmp", grid_job_type="compute"
            )
        ) == id(obj)

        assert dict(obj.profiles) == {
            "selector": {
                "execution.site": "condor-pool",
                "pfn": "/tmp",
                "grid.jobtype": "compute",
            }
        }

    def test_add_selector_profiles(self, obj):
        assert id(obj.add_selector_profiles(pfn="/tmp")) == id(obj)
        assert dict(obj.profiles) == {"selector": {"pfn": "/tmp"}}

    def test_add_selector_profile_invalid_profile(self, obj):
        with pytest.raises(TypeError) as e:
            obj.add_selector_profile(aa=1)

        assert "add_selector_profile() got an unexpected" in str(e)


@pytest.mark.parametrize(
    "value, expected",
    [
        ("0", 0),
        (1, 1),
        ("1", 1),
        ("2 MB", 2),
        ("2 GB", 2048),
        ("10 GB", 10240),
        ("1MB", 1),
        ("1mb", 1),
        ("1E2", 100),
        ("100E-2", 1),
        ("1e2   MB", 100),
        ("100e-2   Eb", 1099511627776),
        ("1   zB   ", 1125899906842624),
        ("  1   yb", 1.152921504606847e18),
    ],
)
def test_to_mb(value, expected):
    assert to_mb(value) == expected


@pytest.mark.parametrize(
    "value", [("abc MB"), ("MB"), ("1 KB"), "1M", "1m", "0.5E2", "1e-1000    Mm", "MB"]
)
def test_to_mb_invalid_input(value):
    with pytest.raises(ValueError) as e:
        to_mb(value)

    assert f"value: {value} should be a str" in str(e)
