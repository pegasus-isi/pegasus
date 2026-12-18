"""Tests for pegasus-init, in particular the GH-2280 --setup option."""

import io
import json
import os
import urllib.error
from enum import Enum, unique
from types import SimpleNamespace

import pytest
from click.testing import CliRunner

from Pegasus import init

HOSTED_CATALOG = """# a hosted catalog
x-pegasus:
  apiLang: python
  createdBy: vahi
  createdOn: 02-07-26T00:00:00Z
  displayName: USC Discovery Cluster
  description: Direct submission to the SLURM cluster on USC CARC Discovery
pegasus: 5.0.4
sites:
- name: compute
- name: staging
"""

HOSTED_CATALOG_NO_NAMES = """x-pegasus:
  apiLang: python
pegasus: 5.0.4
sites:
- name: compute
"""

WARN_HTCONDOR = init.warn_htcondor


@pytest.fixture(autouse=True)
def htcondor_warnings(monkeypatch):
    """Records the sites the local HTCondor is checked for, instead of checking the
    HTCondor, if any, on the machine the tests are run on"""
    sites = []
    monkeypatch.setattr(init, "warn_htcondor", lambda site=None: sites.append(site))
    return sites


@unique
class FakeSitesAvailable(Enum):
    CONDORPOOL = 1
    SLURM = 2
    REMOTE_SLURM = 3
    LSF = 4
    SGE = 5
    PBS = 6


@unique
class FakeSitesAvailableWithoutPBS(Enum):
    CONDORPOOL = 1
    SLURM = 2
    LSF = 4
    SGE = 5


class FakeMySite:
    def __init__(self, scratch_parent_dir, storage_parent_dir, target_site, **kwargs):
        self.scratch_parent_dir = scratch_parent_dir
        self.target_site = target_site
        # like Sites.MySite, the execution site is always named compute
        self.exec_site_name = "compute"
        self.gpu_kwargs = {k: v for k, v in kwargs.items() if k.startswith("gpu")}

    def write(self):
        # like Sites.MySite, write sites.yml in the current directory
        with open("sites.yml", "w") as f:
            f.write(f"target: {self.target_site.name}\n")
            f.write(f"scratch: {self.scratch_parent_dir}\n")
            for key, value in self.gpu_kwargs.items():
                f.write(f"{key}: {value}\n")


@pytest.fixture
def fake_sites(monkeypatch):
    sites = SimpleNamespace(
        SitesAvailable=FakeSitesAvailable,
        SitesAvailableDescription={
            FakeSitesAvailable.CONDORPOOL: "Local Machine Condor Pool",
            FakeSitesAvailable.SLURM: "Local SLURM Cluster",
            FakeSitesAvailable.REMOTE_SLURM: "Remote SLURM Cluster",
            FakeSitesAvailable.LSF: "Local LSF Cluster",
            FakeSitesAvailable.SGE: "Local SGE Cluster",
            FakeSitesAvailable.PBS: "Local PBS Cluster",
        },
        SitesRequireQueue=[FakeSitesAvailable.SLURM],
        SitesRequirePegasusHome=[],
        SitesMayRequireProject=[],
        SitesRequireProject=[],
        SitesRequireScratch=[],
        SitesAreRemote=[],
        MySite=FakeMySite,
    )
    monkeypatch.setattr(init, "Sites", sites)
    monkeypatch.setattr(init, "load_sites", lambda: sites)
    return sites


@pytest.fixture
def setup_dirs(tmp_path, monkeypatch):
    """Redirect everything setup writes to tmp_path, never the real home dir"""
    pegasus_dir = tmp_path / ".pegasus"
    pegasusrc = tmp_path / ".pegasusrc"
    monkeypatch.setattr(init, "default_pegasus_dir", str(pegasus_dir))
    monkeypatch.setattr(init, "default_pegasusrc", str(pegasusrc))
    monkeypatch.setattr(init, "pegasushub_data_path", str(pegasus_dir / "pegasushub"))
    monkeypatch.setattr(init, "get_pegasus_major_minor_version", lambda: "6.0")
    return pegasus_dir, pegasusrc


@pytest.mark.parametrize(
    "line, expected",
    [
        ("pegasus.catalog.site.file = /a/sites.yml\n", "pegasus.catalog.site.file"),
        ("pegasus.catalog.site.file=/a/sites.yml", "pegasus.catalog.site.file"),
        ("pegasus.catalog.site.file: /a/sites.yml", "pegasus.catalog.site.file"),
        ("  pegasus.mode   development", "pegasus.mode"),
        ("# pegasus.catalog.site.file = /a/sites.yml", None),
        ("! a comment", None),
        ("   \n", None),
    ],
)
def test_property_key(line, expected):
    assert init._property_key(line) == expected


def test_update_user_properties_creates_file(tmp_path):
    pegasusrc = tmp_path / ".pegasusrc"
    init.update_user_properties(str(pegasusrc), {"pegasus.catalog.site.file": "/a"})
    assert pegasusrc.read_text() == "pegasus.catalog.site.file = /a\n"


def test_update_user_properties_retains_other_lines(tmp_path):
    pegasusrc = tmp_path / ".pegasusrc"
    pegasusrc.write_text(
        "# my settings\n"
        "pegasus.mode = development\n"
        "pegasus.catalog.site.file = /old/sites.yml\n"
        "pegasus.catalog.site.repo.file=usc-discovery.yml"
    )

    init.update_user_properties(
        str(pegasusrc),
        {"pegasus.catalog.site.file": "/new/sites.yml"},
        remove_properties=["pegasus.catalog.site.repo.file"],
    )

    assert pegasusrc.read_text() == (
        "# my settings\n"
        "pegasus.mode = development\n"
        "pegasus.catalog.site.file = /new/sites.yml\n"
    )


def test_backup_file(tmp_path):
    f = tmp_path / "sites.yml"
    assert init.backup_file(str(f)) is None

    f.write_text("original")
    backup = init.backup_file(str(f))
    assert backup.startswith(str(f) + ".")
    assert backup.endswith(".bak")
    assert open(backup).read() == "original"


def test_read_hosted_site_catalog_info(tmp_path):
    path = tmp_path / "usc-discovery.yml"
    path.write_text(HOSTED_CATALOG)

    assert init.read_hosted_site_catalog_info(str(path)) == {
        "file": "usc-discovery.yml",
        "display_name": "USC Discovery Cluster",
        "description": "Direct submission to the SLURM cluster on USC CARC Discovery",
        "sites": ["compute", "staging"],
    }


def test_read_hosted_site_catalog_info_defaults_to_basename(tmp_path):
    path = tmp_path / "unity.yml"
    path.write_text(HOSTED_CATALOG_NO_NAMES)

    info = init.read_hosted_site_catalog_info(str(path))
    assert info["display_name"] == "unity.yml"
    assert info["description"] == ""
    assert info["sites"] == ["compute"]


def test_read_hosted_site_catalog_info_invalid_yaml(tmp_path):
    path = tmp_path / "bad.yml"
    path.write_text("sites: [unclosed")

    info = init.read_hosted_site_catalog_info(str(path))
    assert info["display_name"] == "bad.yml"
    assert info["sites"] == []


def test_update_hosted_site_catalogs(tmp_path, monkeypatch):
    monkeypatch.setattr(init, "get_pegasus_major_minor_version", lambda: "6.0")
    listing = [
        {"name": "usc-discovery.yml", "type": "file"},
        {"name": "unity.yml", "type": "file"},
        {"name": "README.md", "type": "file"},
        {"name": "old", "type": "dir"},
    ]
    urls = {}

    def urlopen(url, timeout=None):
        urls["api"] = url
        return io.BytesIO(json.dumps(listing).encode())

    def urlretrieve(url, path):
        urls.setdefault("raw", []).append(url)
        with open(path, "w") as f:
            f.write(HOSTED_CATALOG)

    monkeypatch.setattr(init.urllib.request, "urlopen", urlopen)
    monkeypatch.setattr(init.urllib.request, "urlretrieve", urlretrieve)

    conf_dir = tmp_path / "conf"
    assert init.update_hosted_site_catalogs(str(conf_dir)) == [
        "unity.yml",
        "usc-discovery.yml",
    ]
    assert urls["api"].endswith("/contents/conf?ref=6.0")
    assert sorted(urls["raw"]) == [
        "https://raw.githubusercontent.com/pegasushub/pegasus-site-catalogs/6.0/conf/unity.yml",
        "https://raw.githubusercontent.com/pegasushub/pegasus-site-catalogs/6.0/conf/usc-discovery.yml",
    ]

    # catalogs downloaded within update_config_timeout are not downloaded again
    urls["raw"] = []
    init.update_hosted_site_catalogs(str(conf_dir))
    assert urls["raw"] == []


def test_update_hosted_site_catalogs_falls_back_to_cache(tmp_path, monkeypatch):
    monkeypatch.setattr(init, "get_pegasus_major_minor_version", lambda: "6.0")

    def urlopen(url, timeout=None):
        raise urllib.error.URLError("rate limit exceeded")

    monkeypatch.setattr(init.urllib.request, "urlopen", urlopen)

    conf_dir = tmp_path / "conf"
    conf_dir.mkdir()
    (conf_dir / "usc-discovery.yml").write_text(HOSTED_CATALOG)

    assert init.update_hosted_site_catalogs(str(conf_dir)) == ["usc-discovery.yml"]


def test_main_lists_subcommands():
    result = CliRunner().invoke(init.main, ["--help"])
    assert result.exit_code == 0, result.output
    for subcommand in ("setup", "legacy", "run"):
        assert subcommand in result.output


def test_main_without_subcommand_runs_legacy(fake_sites, tmp_path):
    # the tmp_path fixture in conftest.py makes it the current working directory
    (tmp_path / "wf-dir").mkdir()

    result = CliRunner().invoke(init.main, ["wf-dir"])

    assert "pegasus-init without a subcommand is deprecated" in result.output
    assert "The given directory name already exists" in result.output


def test_main_without_subcommand_passes_options_to_legacy(fake_sites, tmp_path):
    (tmp_path / "wf-dir").mkdir()

    result = CliRunner().invoke(init.main, ["-w", "gallery.yml", "wf-dir"])

    assert "The given directory name already exists" in result.output


def test_legacy_without_directory_is_an_error(fake_sites):
    result = CliRunner().invoke(init.main, ["legacy"])
    assert result.exit_code == 2
    assert "Missing argument 'DIRECTORY'" in result.output


def test_setup_does_not_take_a_directory(fake_sites):
    result = CliRunner().invoke(init.main, ["setup", "wf-dir"])
    assert result.exit_code == 2
    assert "Got unexpected extra argument (wf-dir)" in result.output


def test_setup_hosted_site_catalog(
    fake_sites, setup_dirs, monkeypatch, htcondor_warnings
):
    pegasus_dir, pegasusrc = setup_dirs
    pegasusrc.write_text("pegasus.catalog.site.file = /old/sites.yml\n")

    def update_hosted_site_catalogs(conf_dir):
        os.makedirs(conf_dir, exist_ok=True)
        with open(os.path.join(conf_dir, "unity.yml"), "w") as f:
            f.write(HOSTED_CATALOG_NO_NAMES)
        with open(os.path.join(conf_dir, "usc-discovery.yml"), "w") as f:
            f.write(HOSTED_CATALOG)
        return ["unity.yml", "usc-discovery.yml"]

    monkeypatch.setattr(
        init, "update_hosted_site_catalogs", update_hosted_site_catalogs
    )

    # option 1 is hosted site catalogs, then the second catalog listed
    result = CliRunner().invoke(init.main, ["setup"], input="1\n2\n")

    assert result.exit_code == 0, result.output
    assert "1) Centrally hosted site catalog" in result.output
    assert "2) Local Machine Condor Pool" in result.output
    assert "1) unity.yml" in result.output
    assert (
        "2) USC Discovery Cluster - Direct submission to the SLURM cluster on USC"
        in result.output
    )
    assert "The sites in the catalog are: compute, staging" in result.output

    # the local site catalog property is replaced by the hosted one
    assert pegasusrc.read_text() == (
        "pegasus.catalog.site.repo.file = usc-discovery.yml\n"
    )
    backups = list(pegasusrc.parent.glob(".pegasusrc.*.bak"))
    assert len(backups) == 1
    assert "/old/sites.yml" in backups[0].read_text()
    # HTCondor is checked, but not for a particular site
    assert htcondor_warnings == [None]


def test_setup_local_site_catalog(fake_sites, setup_dirs, tmp_path, htcondor_warnings):
    pegasus_dir, pegasusrc = setup_dirs
    # the tmp_path fixture in conftest.py makes it the current working directory
    workdir = tmp_path
    pegasusrc.write_text("pegasus.catalog.site.repo.file = usc-discovery.yml\n")
    pegasus_dir.mkdir()
    (pegasus_dir / "sites.yml").write_text("old catalog")

    # option 2 is the condor pool, and the default parent dir, the current
    # working directory, is accepted
    result = CliRunner().invoke(init.main, ["setup"], input="2\n\n")

    assert result.exit_code == 0, result.output
    sites_file = pegasus_dir / "sites.yml"
    assert sites_file.read_text() == f"target: CONDORPOOL\nscratch: {workdir}\n"
    assert f"Warning: {sites_file} already exists" in result.output
    assert "The execution site in the catalog is: compute" in result.output

    backups = list(pegasus_dir.glob("sites.yml.*.bak"))
    assert len(backups) == 1
    assert backups[0].read_text() == "old catalog"

    # the hosted site catalog property is replaced by the local one
    assert pegasusrc.read_text() == f"pegasus.catalog.site.file = {sites_file}\n"
    # HTCondor is checked for the site selected
    assert htcondor_warnings == [FakeSitesAvailable.CONDORPOOL]


def test_get_site_options(fake_sites):
    assert init.get_site_options() == {
        1: {
            "label": "Local Machine Condor Pool",
            "member": FakeSitesAvailable.CONDORPOOL,
        },
        2: {"label": "Local HPC Cluster", "member": None},
        3: {"label": "Remote SLURM Cluster", "member": FakeSitesAvailable.REMOTE_SLURM},
    }
    assert list(init.get_site_options(start=2)) == [2, 3, 4]


def test_setup_lists_local_clusters_as_one_option(fake_sites, setup_dirs):
    result = CliRunner().invoke(init.main, ["setup"], input="2\n\n")

    assert result.exit_code == 0, result.output
    assert "3) Local HPC Cluster" in result.output
    assert "4) Remote SLURM Cluster" in result.output
    assert "Local SLURM Cluster" not in result.output
    assert "Local LSF Cluster" not in result.output
    assert "Local SGE Cluster" not in result.output
    assert "Local PBS Cluster" not in result.output


def test_setup_local_hpc_cluster_defaults_to_slurm(fake_sites, setup_dirs):
    pegasus_dir, pegasusrc = setup_dirs

    # option 3 is the local HPC cluster, the scheduler defaults to slurm,
    # which requires a queue
    result = CliRunner().invoke(
        init.main, ["setup"], input=f"3\n\n{pegasus_dir / 'wfs'}\nnormal\n"
    )

    assert result.exit_code == 0, result.output
    assert "What type of scheduler is the cluster running" in result.output
    assert "What's the execution environment's queue" in result.output
    assert (pegasus_dir / "sites.yml").read_text() == (
        f"target: SLURM\nscratch: {pegasus_dir / 'wfs'}\n"
    )
    assert "The execution site in the catalog is: compute" in result.output


@pytest.mark.parametrize(
    "scheduler, target", [("lsf", "LSF"), ("sge", "SGE"), ("pbs", "PBS")]
)
def test_setup_local_hpc_cluster_scheduler(fake_sites, setup_dirs, scheduler, target):
    pegasus_dir, pegasusrc = setup_dirs

    result = CliRunner().invoke(
        init.main, ["setup"], input=f"3\n{scheduler}\n{pegasus_dir / 'wfs'}\n"
    )

    assert result.exit_code == 0, result.output
    assert (pegasus_dir / "sites.yml").read_text().startswith(f"target: {target}\n")


def test_setup_local_hpc_cluster_rejects_unknown_scheduler(fake_sites, setup_dirs):
    pegasus_dir, pegasusrc = setup_dirs

    result = CliRunner().invoke(
        init.main, ["setup"], input=f"3\ntorque\nslurm\n{pegasus_dir}\nnormal\n"
    )

    assert result.exit_code == 0, result.output
    assert "'torque' is not one of 'slurm', 'lsf', 'sge', 'pbs'" in result.output
    assert (pegasus_dir / "sites.yml").read_text().startswith("target: SLURM\n")


def test_local_hpc_cluster_schedulers_limited_to_sites(fake_sites, monkeypatch):
    # a Sites.py downloaded from a branch that does not support PBS yet
    monkeypatch.setattr(fake_sites, "SitesAvailable", FakeSitesAvailableWithoutPBS)

    assert init.get_local_hpc_cluster_schedulers() == {
        "slurm": "SLURM",
        "lsf": "LSF",
        "sge": "SGE",
    }


@pytest.fixture
def gpu_sites(fake_sites, monkeypatch):
    monkeypatch.setattr(
        fake_sites,
        "SitesSupportGPU",
        [
            FakeSitesAvailable.SLURM,
            FakeSitesAvailable.LSF,
            FakeSitesAvailable.SGE,
            FakeSitesAvailable.PBS,
        ],
        raising=False,
    )
    return fake_sites


def test_setup_local_hpc_cluster_without_gpu(gpu_sites, setup_dirs):
    pegasus_dir, pegasusrc = setup_dirs

    result = CliRunner().invoke(
        init.main, ["setup"], input=f"3\nlsf\n{pegasus_dir / 'wfs'}\n\n"
    )

    assert result.exit_code == 0, result.output
    assert "Do you want to configure the cluster for GPU jobs [y/N]" in result.output
    assert "What's the queue for the GPU jobs" not in result.output
    assert (pegasus_dir / "sites.yml").read_text() == (
        f"target: LSF\nscratch: {pegasus_dir / 'wfs'}\n"
    )
    assert 'job.add_pegasus_profile(tag="gpu")' not in result.output


def test_setup_local_hpc_cluster_with_gpu_defaults(gpu_sites, setup_dirs):
    pegasus_dir, pegasusrc = setup_dirs

    result = CliRunner().invoke(
        init.main,
        ["setup"],
        input=f"3\nlsf\n{pegasus_dir / 'wfs'}\ny\n\n\n\n\n",
    )

    assert result.exit_code == 0, result.output
    assert "What's the queue for the GPU jobs [gpu]" in result.output
    assert "How many GPUs should each GPU job request [1]" in result.output
    assert (pegasus_dir / "sites.yml").read_text() == (
        f"target: LSF\nscratch: {pegasus_dir / 'wfs'}\n"
        "gpu: True\n"
        "gpu_queue_name: gpu\n"
        "gpus: 1\n"
        "gpu_glite_arguments: \n"
        "gpu_container_arguments: \n"
    )
    assert 'job.add_pegasus_profile(tag="gpu")' in result.output


def test_setup_local_hpc_cluster_with_gpu(gpu_sites, setup_dirs):
    pegasus_dir, pegasusrc = setup_dirs

    # slurm requires a queue for the cpu jobs
    result = CliRunner().invoke(
        init.main,
        ["setup"],
        input=f"3\n\n{pegasus_dir / 'wfs'}\nshared\ny\nregular\n0\n2\n-C gpu\n--nv\n",
    )

    assert result.exit_code == 0, result.output
    # 0 gpus is rejected, and the user is prompted again
    assert "0 is not in the range x>=1" in result.output
    assert (pegasus_dir / "sites.yml").read_text() == (
        f"target: SLURM\nscratch: {pegasus_dir / 'wfs'}\n"
        "gpu: True\n"
        "gpu_queue_name: regular\n"
        "gpus: 2\n"
        "gpu_glite_arguments: -C gpu\n"
        "gpu_container_arguments: --nv\n"
    )


def test_setup_gpu_not_asked_for_other_sites(gpu_sites, setup_dirs):
    pegasus_dir, pegasusrc = setup_dirs

    # option 2 is the condor pool
    result = CliRunner().invoke(init.main, ["setup"], input="2\n\n")

    assert result.exit_code == 0, result.output
    assert "GPU jobs" not in result.output


def test_console_gpu_details_without_sites_support(fake_sites):
    # a Sites.py downloaded from a branch that does not support gpu x-tags yet
    assert init.console_gpu_details(FakeSitesAvailable.SLURM) == {}


@pytest.mark.parametrize(
    "repo, expected",
    [
        (
            "https://github.com/pegasus-isi/pegasus-ptycho",
            ("pegasus-isi", "pegasus-ptycho", None),
        ),
        (
            "https://github.com/pegasus-isi/pegasus-ptycho/",
            ("pegasus-isi", "pegasus-ptycho", None),
        ),
        (
            "https://github.com/pegasus-isi/pegasus-ptycho.git",
            ("pegasus-isi", "pegasus-ptycho", None),
        ),
        (
            "git@github.com:pegasus-isi/pegasus-ptycho.git",
            ("pegasus-isi", "pegasus-ptycho", None),
        ),
        (
            "https://github.com/pegasus-isi/pegasus-ptycho/tree/v1.0",
            ("pegasus-isi", "pegasus-ptycho", "v1.0"),
        ),
        (
            "https://github.com/pegasus-isi/pegasus-ptycho/tree/feature/gpu",
            ("pegasus-isi", "pegasus-ptycho", "feature/gpu"),
        ),
        ("pegasus-isi/pegasus-ptycho", ("pegasus-isi", "pegasus-ptycho", None)),
    ],
)
def test_parse_github_repo(repo, expected):
    assert init.parse_github_repo(repo) == expected


@pytest.mark.parametrize(
    "repo",
    [
        "https://gitlab.com/pegasus-isi/pegasus-ptycho",
        "pegasus-ptycho",
        "https://github.com/pegasus-isi",
    ],
)
def test_parse_github_repo_invalid(repo):
    with pytest.raises(init.click.BadParameter):
        init.parse_github_repo(repo)


GENERATOR = """#!/bin/sh
# records the arguments it is invoked with, and the directory it runs in
printf '%s\\n' "$@" > args.txt
pwd > cwd.txt
exit ${GENERATOR_EXIT_CODE:-0}
"""


@pytest.fixture
def fake_download(monkeypatch, tmp_path):
    """Replaces the download from GitHub with a repository with a generator.

    Depends on the tmp_path fixture in conftest.py, which makes it the current
    working directory, so that the repository is never downloaded into the
    directory the tests are run from."""
    downloads = []
    files = {"workflow_generator.py": GENERATOR}

    def download_github_repo(organization, repo_name, dest, ref="HEAD"):
        downloads.append((organization, repo_name, dest, ref))
        os.makedirs(dest)
        for name, content in files.items():
            path = os.path.join(dest, name)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "w") as f:
                f.write(content)
            if content.startswith("#!"):
                os.chmod(path, 0o755)

    monkeypatch.setattr(init, "download_github_repo", download_github_repo)
    return SimpleNamespace(downloads=downloads, files=files)


def test_run(fake_download, tmp_path, htcondor_warnings):
    result = CliRunner().invoke(
        init.main,
        [
            "run",
            "https://github.com/pegasus-isi/pegasus-ptycho",
            "--data-dir",
            "/data/my experiment",
            "--site-catalog-file",
            "usc-discovery.yml",
            "-e",
            "compute",
        ],
    )

    assert result.exit_code == 0, result.output
    assert fake_download.downloads == [
        ("pegasus-isi", "pegasus-ptycho", "pegasus-ptycho", "HEAD")
    ]
    repo_dir = tmp_path / "pegasus-ptycho"
    # the options after the repository are passed through to the generator,
    # which runs in the downloaded repository
    assert (repo_dir / "args.txt").read_text().splitlines() == [
        "--data-dir",
        "/data/my experiment",
        "--site-catalog-file",
        "usc-discovery.yml",
        "-e",
        "compute",
    ]
    assert os.path.samefile((repo_dir / "cwd.txt").read_text().strip(), repo_dir)
    assert "Created the workflow in pegasus-ptycho" in result.output
    # the workflow generator may submit the workflow, so HTCondor is checked
    assert htcondor_warnings == [None]


def test_run_options_before_repo(fake_download, tmp_path):
    result = CliRunner().invoke(
        init.main,
        [
            "run",
            "-d",
            "my-wf",
            "--ref",
            "v1.0",
            "pegasus-isi/pegasus-ptycho",
            "--",
            "-d",
            "x",
        ],
    )

    assert result.exit_code == 0, result.output
    assert fake_download.downloads == [
        ("pegasus-isi", "pegasus-ptycho", "my-wf", "v1.0")
    ]
    # the -- separating the generator arguments is not passed to it, and the
    # -d after the repository is for the generator
    assert (tmp_path / "my-wf" / "args.txt").read_text().splitlines() == ["-d", "x"]


def test_run_ref_from_tree_url(fake_download):
    result = CliRunner().invoke(
        init.main,
        ["run", "https://github.com/pegasus-isi/pegasus-ptycho/tree/dev"],
    )

    assert result.exit_code == 0, result.output
    assert fake_download.downloads[0][3] == "dev"
    assert (
        "Fetching workflow from https://github.com/pegasus-isi/pegasus-ptycho at dev"
        in result.output
    )


def test_run_generator_from_pegasushub_config(fake_download, tmp_path):
    fake_download.files.clear()
    fake_download.files[".pegasushub.yml"] = "scripts:\n  generator: bin/generate.sh\n"
    fake_download.files["bin/generate.sh"] = GENERATOR

    result = CliRunner().invoke(init.main, ["run", "org/repo", "-a"])

    assert result.exit_code == 0, result.output
    assert (tmp_path / "repo" / "args.txt").read_text().splitlines() == ["-a"]


def test_run_python_generator_that_is_not_executable(
    fake_download, tmp_path, monkeypatch
):
    calls = []
    monkeypatch.setattr(
        init.subprocess,
        "run",
        lambda cmd, cwd: calls.append((cmd, cwd)) or SimpleNamespace(returncode=0),
    )
    fake_download.files["workflow_generator.py"] = "print('hello')\n"

    result = CliRunner().invoke(init.main, ["run", "org/repo", "-a"])

    assert result.exit_code == 0, result.output
    assert calls == [
        (
            [
                init.sys.executable,
                os.path.abspath(os.path.join("repo", "workflow_generator.py")),
                "-a",
            ],
            "repo",
        )
    ]


def test_run_without_generator(fake_download):
    fake_download.files.clear()
    fake_download.files["README.md"] = "no generator here\n"

    result = CliRunner().invoke(init.main, ["run", "org/repo"])

    assert result.exit_code == 1
    assert (
        "repo does not have the workflow generator workflow_generator.py"
        in result.output
    )


def test_run_generator_fails(fake_download, monkeypatch):
    monkeypatch.setenv("GENERATOR_EXIT_CODE", "3")

    result = CliRunner().invoke(init.main, ["run", "org/repo"])

    assert result.exit_code == 3
    assert "The workflow generator failed with exit code 3" in result.output
    assert "Created the workflow" not in result.output


def test_run_existing_directory(fake_download, tmp_path):
    # downloaded by an earlier run, and the generator then edited by the user
    repo_dir = tmp_path / "repo"
    repo_dir.mkdir()
    generator = repo_dir / "workflow_generator.py"
    generator.write_text(GENERATOR.replace("args.txt", "edited-args.txt"))
    generator.chmod(0o755)

    result = CliRunner().invoke(init.main, ["run", "org/repo", "-a"])

    assert result.exit_code == 0, result.output
    assert (
        "Warning: repo already exists. Using it, instead of downloading "
        "https://github.com/org/repo again" in result.output
    )
    assert "Fetching workflow" not in result.output
    assert fake_download.downloads == []
    assert (repo_dir / "edited-args.txt").read_text().splitlines() == ["-a"]


def test_run_existing_directory_without_generator(fake_download, tmp_path):
    (tmp_path / "my-wf").mkdir()

    result = CliRunner().invoke(init.main, ["run", "-d", "my-wf", "org/repo"])

    assert result.exit_code == 1
    assert fake_download.downloads == []
    assert (
        "my-wf does not have the workflow generator workflow_generator.py"
        in result.output
    )


def test_run_existing_file(fake_download, tmp_path):
    (tmp_path / "repo").write_text("")

    result = CliRunner().invoke(init.main, ["run", "org/repo"])

    assert result.exit_code == 2
    assert "repo already exists, and is not a directory" in result.output
    assert fake_download.downloads == []


def test_run_download_fails(monkeypatch, tmp_path):
    def download_github_repo(organization, repo_name, dest, ref="HEAD"):
        raise OSError("HTTP Error 404: Not Found")

    monkeypatch.setattr(init, "download_github_repo", download_github_repo)

    result = CliRunner().invoke(init.main, ["run", "org/repo"])

    assert result.exit_code == 1
    assert "Unable to download https://github.com/org/repo at HEAD" in result.output


def test_run_invalid_repo(tmp_path):
    result = CliRunner().invoke(init.main, ["run", "not-a-repo"])

    assert result.exit_code == 2
    assert "not-a-repo is not a GitHub repository" in result.output


MONTAGE_PEGASUSHUB_YML = """scripts:
  generator: montage-workflow.py
container:
  image: https://download.pegasus.isi.edu/containers/montage/montage.sif
  interpreter: python3.12
"""


@pytest.mark.parametrize(
    "pegasushub_yml, expected",
    [
        (None, None),
        ("scripts:\n  generator: generate.sh\n", None),
        ("container: montage.sif\n", {"image": "montage.sif", "interpreter": None}),
        (
            MONTAGE_PEGASUSHUB_YML,
            {
                "image": "https://download.pegasus.isi.edu/containers/montage/montage.sif",
                "interpreter": "python3.12",
            },
        ),
    ],
)
def test_read_generator_container(tmp_path, pegasushub_yml, expected):
    if pegasushub_yml is not None:
        (tmp_path / ".pegasushub.yml").write_text(pegasushub_yml)

    assert init.read_generator_container(str(tmp_path)) == expected


@pytest.mark.parametrize(
    "pegasushub_yml",
    ["container:\n  interpreter: python3\n", "container:\n  - montage.sif\n"],
)
def test_read_generator_container_invalid(tmp_path, pegasushub_yml):
    (tmp_path / ".pegasushub.yml").write_text(pegasushub_yml)

    with pytest.raises(init.click.ClickException, match="must be an image"):
        init.read_generator_container(str(tmp_path))


@pytest.mark.parametrize(
    "installed, expected",
    [
        ({"apptainer", "singularity"}, "/usr/bin/apptainer"),
        ({"singularity"}, "/usr/bin/singularity"),
    ],
)
def test_find_container_runtime(monkeypatch, installed, expected):
    monkeypatch.setattr(
        init.shutil,
        "which",
        lambda name: f"/usr/bin/{name}" if name in installed else None,
    )

    assert init.find_container_runtime() == expected


def test_find_container_runtime_not_installed(monkeypatch):
    monkeypatch.setattr(init.shutil, "which", lambda name: None)

    with pytest.raises(
        init.click.ClickException, match="neither apptainer nor singularity"
    ):
        init.find_container_runtime()


def _write_generator(path, content=GENERATOR, executable=True):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)
    if executable:
        path.chmod(0o755)
    return str(path)


def test_container_workflow_generator_command(tmp_path):
    # the tmp_path fixture in conftest.py makes it the current working directory
    cwd = os.getcwd()
    generator = _write_generator(tmp_path / "repo" / "montage-workflow.py")

    cmd = init.container_workflow_generator_command(
        "/usr/bin/apptainer",
        "montage.sif",
        "repo",
        generator,
        ["--degrees", "2.0"],
        interpreter="python3.12",
        binds=["/scratch", "/data:/mnt/data"],
    )

    # the repository is in the current directory, so it is not bound separately
    assert cmd == [
        "/usr/bin/apptainer",
        "exec",
        "--bind",
        cwd,
        "--bind",
        "/scratch",
        "--bind",
        "/data:/mnt/data",
        "montage.sif",
        "python3.12",
        generator,
        "--degrees",
        "2.0",
    ]


def test_container_workflow_generator_command_repo_outside_cwd(tmp_path):
    cwd = tmp_path / "cwd"
    cwd.mkdir()
    os.chdir(cwd)
    repo_dir = tmp_path / "repo"
    generator = _write_generator(repo_dir / "workflow_generator.py")

    cmd = init.container_workflow_generator_command(
        "apptainer", "img.sif", str(repo_dir), generator, []
    )

    # the executable generator is run directly, using its shebang in the container
    assert cmd == [
        "apptainer",
        "exec",
        "--bind",
        str(cwd),
        "--bind",
        str(repo_dir),
        "img.sif",
        generator,
    ]


def test_container_workflow_generator_command_python_not_executable(tmp_path):
    generator = _write_generator(
        tmp_path / "repo" / "workflow_generator.py", executable=False
    )

    cmd = init.container_workflow_generator_command(
        "apptainer", "img.sif", "repo", generator, ["-a"]
    )

    # run with the python3 in the container, not the Python running pegasus-init
    assert cmd[-3:] == ["python3", generator, "-a"]


@pytest.fixture
def capture_run(monkeypatch):
    """Records the commands run with subprocess.run, instead of running them"""
    calls = []
    monkeypatch.setattr(
        init.subprocess,
        "run",
        lambda cmd, cwd: calls.append((cmd, cwd)) or SimpleNamespace(returncode=0),
    )
    return calls


@pytest.fixture
def apptainer(monkeypatch):
    monkeypatch.setattr(
        init.shutil,
        "which",
        lambda name: "/usr/bin/apptainer" if name == "apptainer" else None,
    )


@pytest.fixture
def montage_download(fake_download):
    fake_download.files.clear()
    fake_download.files[".pegasushub.yml"] = MONTAGE_PEGASUSHUB_YML
    fake_download.files["montage-workflow.py"] = GENERATOR
    return fake_download


def test_run_in_container(montage_download, apptainer, capture_run, tmp_path):
    result = CliRunner().invoke(
        init.main,
        [
            "run",
            "-B",
            "/scratch",
            "https://github.com/pegasus-isi/montage-workflow-v3/tree/master",
            "--degrees",
            "2.0",
        ],
    )

    assert result.exit_code == 0, result.output
    assert "is downloaded the first time it is used" in result.output
    generator = os.path.abspath(
        os.path.join("montage-workflow-v3", "montage-workflow.py")
    )
    assert capture_run == [
        (
            [
                "/usr/bin/apptainer",
                "exec",
                "--bind",
                os.getcwd(),
                "--bind",
                "/scratch",
                "https://download.pegasus.isi.edu/containers/montage/montage.sif",
                "python3.12",
                generator,
                "--degrees",
                "2.0",
            ],
            "montage-workflow-v3",
        )
    ]


def test_run_container_override(montage_download, apptainer, capture_run):
    result = CliRunner().invoke(
        init.main, ["run", "--container", "/images/montage.sif", "org/repo"]
    )

    assert result.exit_code == 0, result.output
    assert "is downloaded the first time it is used" not in result.output
    cmd, cwd = capture_run[0]
    # the interpreter in .pegasushub.yml still applies to the image given
    assert cmd[4:6] == ["/images/montage.sif", "python3.12"]


def test_run_container_for_repo_without_one(fake_download, apptainer, capture_run):
    result = CliRunner().invoke(
        init.main, ["run", "--container", "img.sif", "org/repo"]
    )

    assert result.exit_code == 0, result.output
    cmd, cwd = capture_run[0]
    assert cmd[:5] == ["/usr/bin/apptainer", "exec", "--bind", os.getcwd(), "img.sif"]
    assert cmd[5] == os.path.abspath(os.path.join("repo", "workflow_generator.py"))


def test_run_no_container(montage_download, tmp_path):
    result = CliRunner().invoke(init.main, ["run", "--no-container", "org/repo", "-a"])

    assert result.exit_code == 0, result.output
    # the generator is run on the host, in the downloaded repository
    assert (tmp_path / "repo" / "args.txt").read_text().splitlines() == ["-a"]


def test_run_container_and_no_container(fake_download):
    result = CliRunner().invoke(
        init.main, ["run", "--container", "img.sif", "--no-container", "org/repo"]
    )

    assert result.exit_code == 2
    assert "--container and --no-container cannot be combined" in result.output
    assert fake_download.downloads == []


def test_run_bind_without_container(fake_download):
    result = CliRunner().invoke(init.main, ["run", "-B", "/scratch", "org/repo"])

    assert result.exit_code == 2
    assert "--bind is only for a workflow generator that is run in a container" in (
        result.output
    )


def test_run_container_runtime_not_installed(montage_download, monkeypatch):
    monkeypatch.setattr(init.shutil, "which", lambda name: None)

    result = CliRunner().invoke(init.main, ["run", "org/repo"])

    assert result.exit_code == 1
    assert "neither apptainer nor singularity is installed" in result.output


MONTAGE_PLAN = """plan:
  workflow: data/montage-workflow.yml
  arguments: --dir work --output-site local --cluster horizontal
"""


@pytest.mark.parametrize(
    "pegasushub_yml, expected",
    [
        (None, None),
        (MONTAGE_PEGASUSHUB_YML, None),
        ("plan: workflow.yml\n", {"workflow": "workflow.yml", "arguments": []}),
        (
            MONTAGE_PLAN,
            {
                "workflow": "data/montage-workflow.yml",
                "arguments": [
                    "--dir",
                    "work",
                    "--output-site",
                    "local",
                    "--cluster",
                    "horizontal",
                ],
            },
        ),
        (
            "plan:\n  workflow: wf.yml\n  arguments: [--dir, my work]\n",
            {"workflow": "wf.yml", "arguments": ["--dir", "my work"]},
        ),
    ],
)
def test_read_plan_config(tmp_path, pegasushub_yml, expected):
    if pegasushub_yml is not None:
        (tmp_path / ".pegasushub.yml").write_text(pegasushub_yml)

    assert init.read_plan_config(str(tmp_path)) == expected


@pytest.mark.parametrize(
    "pegasushub_yml",
    [
        "plan:\n  arguments: --dir work\n",
        "plan:\n  - workflow.yml\n",
        "plan:\n  workflow: wf.yml\n  arguments: {dir: work}\n",
    ],
)
def test_read_plan_config_invalid(tmp_path, pegasushub_yml):
    (tmp_path / ".pegasushub.yml").write_text(pegasushub_yml)

    with pytest.raises(init.click.ClickException, match="The plan in .* must be"):
        init.read_plan_config(str(tmp_path))


@pytest.fixture
def no_pegasus_home(monkeypatch):
    monkeypatch.setattr(init, "PEGASUS_HOME", None)


def test_run_plan_submit(
    montage_download, apptainer, capture_run, no_pegasus_home, tmp_path
):
    montage_download.files[".pegasushub.yml"] += MONTAGE_PLAN

    result = CliRunner().invoke(
        init.main, ["run", "--plan-submit", "pegasus-isi/montage-workflow-v3", "-a"]
    )

    assert result.exit_code == 0, result.output
    assert len(capture_run) == 2
    # the generator is run in the container, and then pegasus-plan on the host
    assert capture_run[0][0][0] == "/usr/bin/apptainer"
    assert capture_run[1] == (
        [
            "pegasus-plan",
            "--dir",
            "work",
            "--output-site",
            "local",
            "--cluster",
            "horizontal",
            "--submit",
            "data/montage-workflow.yml",
        ],
        "montage-workflow-v3",
    )
    assert "Planning and submitting the workflow" in result.output


def test_run_plan_submit_without_plan(montage_download, apptainer, capture_run):
    result = CliRunner().invoke(init.main, ["run", "--plan-submit", "org/repo"])

    assert result.exit_code == 1
    assert "--plan-submit requires the workflow to plan" in result.output
    # the workflow generator is not run
    assert capture_run == []


def test_run_plan_submit_fails(fake_download, no_pegasus_home, monkeypatch):
    # the workflow generator, workflow_generator.py, is run without a container
    fake_download.files[".pegasushub.yml"] = "plan: wf.yml\n"
    calls = []

    def run(cmd, cwd):
        calls.append(cmd)
        return SimpleNamespace(returncode=3 if "--submit" in cmd else 0)

    monkeypatch.setattr(init.subprocess, "run", run)

    result = CliRunner().invoke(init.main, ["run", "--plan-submit", "org/repo"])

    assert result.exit_code == 3
    assert len(calls) == 2
    assert "pegasus-plan failed with exit code 3" in result.output


def test_run_without_plan_submit(montage_download, apptainer, capture_run):
    montage_download.files[".pegasushub.yml"] += MONTAGE_PLAN

    result = CliRunner().invoke(init.main, ["run", "org/repo"])

    assert result.exit_code == 0, result.output
    # only the workflow generator is run
    assert len(capture_run) == 1


@pytest.fixture
def htcondor(monkeypatch):
    """A fake local HTCondor, with the output of the HTCondor commands, None for
    a command that fails"""
    fake = SimpleNamespace(installed=True, outputs={("condor_q", "-totals"): ""})
    monkeypatch.setattr(
        init.shutil,
        "which",
        lambda name: f"/usr/bin/{name}" if fake.installed else None,
    )
    monkeypatch.setattr(
        init, "_htcondor_output", lambda cmd: fake.outputs.get(tuple(cmd))
    )
    return fake


@pytest.mark.parametrize("site", [None, FakeSitesAvailable.REMOTE_SLURM])
def test_check_htcondor(htcondor, site):
    assert init.check_htcondor(site) == []


def test_check_htcondor_not_installed(htcondor):
    htcondor.installed = False

    problems = init.check_htcondor()

    assert len(problems) == 1
    assert problems[0].startswith("HTCondor is not installed")


def test_check_htcondor_not_running(htcondor):
    htcondor.outputs.clear()

    problems = init.check_htcondor(FakeSitesAvailable.CONDORPOOL)

    assert len(problems) == 1
    assert "condor_q failed" in problems[0]


@pytest.mark.parametrize("slots, ok", [("slot1@host\nslot2@host\n", True), ("", False)])
def test_check_htcondor_condorpool(htcondor, slots, ok):
    htcondor.outputs[("condor_status", "-af", "Name")] = slots

    problems = init.check_htcondor(FakeSitesAvailable.CONDORPOOL)

    assert (problems == []) is ok
    if not ok:
        assert "There are no slots" in problems[0]


@pytest.mark.parametrize(
    "config, ok",
    [
        ({"BLAHPD_LOCATION": "/usr\n"}, True),
        ({"GLITE_LOCATION": "/opt/glite\n"}, True),
        ({}, False),
    ],
)
@pytest.mark.parametrize(
    "site", [FakeSitesAvailable.SLURM, FakeSitesAvailable.PBS, FakeSitesAvailable.LSF]
)
def test_check_htcondor_local_hpc_cluster(htcondor, site, config, ok):
    for key, value in config.items():
        htcondor.outputs[("condor_config_val", key)] = value

    problems = init.check_htcondor(site)

    assert (problems == []) is ok
    if not ok:
        assert "pegasus configure-glite" in problems[0]


def test_htcondor_output(monkeypatch):
    def run(cmd, **kwargs):
        assert kwargs["timeout"] == init.HTCONDOR_TIMEOUT
        if cmd[0] == "hangs":
            raise init.subprocess.TimeoutExpired(cmd, kwargs["timeout"])
        return SimpleNamespace(returncode=0 if cmd[0] == "ok" else 1, stdout="out")

    monkeypatch.setattr(init.subprocess, "run", run)

    assert init._htcondor_output(["ok"]) == "out"
    assert init._htcondor_output(["fails"]) is None
    assert init._htcondor_output(["hangs"]) is None


def test_warn_htcondor(htcondor, capsys):
    htcondor.installed = False

    WARN_HTCONDOR()

    assert capsys.readouterr().err.startswith("Warning: HTCondor is not installed")
