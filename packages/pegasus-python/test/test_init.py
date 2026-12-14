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


def test_setup_hosted_site_catalog(fake_sites, setup_dirs, monkeypatch):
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


def test_setup_local_site_catalog(fake_sites, setup_dirs, tmp_path):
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


def test_run(fake_download, tmp_path):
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
