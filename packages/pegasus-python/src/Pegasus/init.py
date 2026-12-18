import functools
import importlib
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request
import zipfile

import click

from Pegasus import yaml
from Pegasus.api import *

#### Default time to update dynamic config files in seconds ####
update_config_timeout = 24 * 60 * 60

#### Get PEGASUS_HOME from env ####
PEGASUS_HOME = os.getenv("PEGASUS_HOME")

#### Default data path ####
pegasushub_data_path = os.path.expanduser("~/.pegasus/pegasushub")


def _find_pegasus_tool(tool):
    """Locate a Pegasus tool, e.g. pegasus-version.

    PEGASUS_HOME is only set for the tarball/RPM layout. For a wheel install
    the console scripts are on PATH instead.
    """
    if PEGASUS_HOME:
        candidate = os.path.join(PEGASUS_HOME, "bin", tool)
        if os.path.isfile(candidate):
            return candidate

    return shutil.which(tool) or tool


def _find_pegasus_version():
    """Locate pegasus-version."""
    return _find_pegasus_tool("pegasus-version")


@functools.cache
def get_pegasus_major_minor_version():
    """Returns the MAJOR.MINOR version of Pegasus, as reported by pegasus-version -m"""
    return (
        subprocess.check_output([_find_pegasus_version(), "-m"]).strip().decode("utf-8")
    )


#### Site catalogs repository on pegasushub, with a branch per MAJOR.MINOR version ####
pegasushub_site_catalogs_raw_url = (
    "https://raw.githubusercontent.com/pegasushub/pegasus-site-catalogs/{version}"
)
pegasushub_site_catalogs_api_url = "https://api.github.com/repos/pegasushub/pegasus-site-catalogs/contents/conf?ref={version}"

#### Sites module and the location of Sites.py, populated by load_sites() ####
Sites = None
wf_sites = None


def update_site_catalogs(wf_sites):
    url = (
        pegasushub_site_catalogs_raw_url.format(
            version=get_pegasus_major_minor_version()
        )
        + "/Sites.py"
    )
    if not os.path.isfile(wf_sites):
        os.makedirs(wf_sites[: wf_sites.rfind("/")], exist_ok=True)
        urllib.request.urlretrieve(url, wf_sites)
    elif int(os.path.getmtime(wf_sites)) < time.time() - update_config_timeout:
        urllib.request.urlretrieve(url, wf_sites)


def load_sites():
    """Download (if required) Sites.py from pegasushub, and import it as the Sites module"""
    global Sites, wf_sites
    if Sites is None:
        version_dir = os.path.join(
            pegasushub_data_path, get_pegasus_major_minor_version()
        )
        wf_sites = os.path.join(version_dir, "Sites.py")
        update_site_catalogs(wf_sites)
        sys.path.insert(0, version_dir)
        Sites = importlib.import_module("Sites")
    return Sites


#### Url to workflows on pegasushub ####
pegasushub_workflows_url = "https://raw.githubusercontent.com/pegasushub/pegasushub.github.io/master/_data/workflows.yml"


def update_workflow_list(wf_gallery):
    if not os.path.isfile(wf_gallery):
        os.makedirs(wf_gallery[: wf_gallery.rfind("/")], exist_ok=True)
        urllib.request.urlretrieve(pegasushub_workflows_url, wf_gallery)
    elif int(os.path.getmtime(wf_gallery)) < time.time() - update_config_timeout:
        urllib.request.urlretrieve(pegasushub_workflows_url, wf_gallery)


def console_select_workflow(workflows_available):
    print_workflows(workflows_available)

    workflow = click.prompt(
        "Select an example workflow",
        default=1,
        type=click.IntRange(1, len(workflows_available)),
        show_default=True,
    )
    return workflows_available[workflow]


def console_select_site(wf_dir):
    # default base directories for scratch and storage space
    # rooted in the wf dir where the example is created
    default_shared_scratch = os.path.join(os.getcwd(), wf_dir)
    default_shared_storage = default_shared_scratch

    #### Select Site ####
    sites_available = get_site_options()
    print_sites(sites_available)

    choice = click.prompt(
        "Select an execution environment",
        default=1,
        type=click.IntRange(1, len(sites_available)),
        show_default=True,
    )
    site = select_site_option(sites_available, choice)

    return console_site_details(site, default_shared_scratch, default_shared_storage)


#### The local clusters presented as a single Local HPC Cluster option, ####
#### keyed by scheduler, with the Sites.SitesAvailable member they map to ####
LOCAL_HPC_CLUSTER_OPTION = "Local HPC Cluster"
LOCAL_HPC_CLUSTER_SCHEDULERS = {
    "slurm": "SLURM",
    "lsf": "LSF",
    "sge": "SGE",
    "pbs": "PBS",
}


def get_local_hpc_cluster_schedulers():
    """Returns the schedulers for a local HPC cluster that the downloaded Sites.py supports"""
    return {
        scheduler: member
        for scheduler, member in LOCAL_HPC_CLUSTER_SCHEDULERS.items()
        if member in Sites.SitesAvailable.__members__
    }


def get_site_options(start=1):
    """Returns the execution environments to present to the user, numbered from start.

    The local SLURM, LSF, SGE and PBS clusters are presented as a single Local HPC
    Cluster option, in the position of the first of them. Its member is None,
    as it is determined by asking the user for the scheduler.
    """
    options = {}
    hpc_members = set(get_local_hpc_cluster_schedulers().values())
    hpc_added = False
    for site in Sites.SitesAvailable:
        if site.name in hpc_members:
            if hpc_added:
                continue
            hpc_added = True
            option = {"label": LOCAL_HPC_CLUSTER_OPTION, "member": None}
        else:
            option = {"label": Sites.SitesAvailableDescription[site], "member": site}
        options[start + len(options)] = option

    return options


def console_select_scheduler():
    schedulers = get_local_hpc_cluster_schedulers()
    scheduler = click.prompt(
        "What type of scheduler is the cluster running",
        default="slurm",
        type=click.Choice(list(schedulers)),
        show_default=True,
    )
    return Sites.SitesAvailable[schedulers[scheduler]]


def console_gpu_details(site):
    """Asks the user whether to configure the site for GPU jobs, and returns the
    keyword arguments for Sites.MySite to add a gpu x-tag to the site. Returns an
    empty dict if the site or the downloaded Sites.py does not support it."""
    if site not in getattr(Sites, "SitesSupportGPU", []):
        return {}

    if not click.confirm(
        "Do you want to configure the cluster for GPU jobs", default=False
    ):
        return {}

    gpu_queue_name = click.prompt(
        "What's the queue for the GPU jobs",
        default="gpu",
        show_default=True,
    )
    gpus = click.prompt(
        "How many GPUs should each GPU job request",
        default=1,
        type=click.IntRange(min=1),
        show_default=True,
    )
    gpu_glite_arguments = click.prompt(
        "Any additional scheduler arguments for the GPU jobs (e.g. -C gpu)",
        default="",
        show_default=False,
    )
    gpu_container_arguments = click.prompt(
        "Any additional container arguments for the GPU jobs"
        " (--nv is added for Singularity/Apptainer)",
        default="",
        show_default=False,
    )

    return {
        "gpu": True,
        "gpu_queue_name": gpu_queue_name,
        "gpus": gpus,
        "gpu_glite_arguments": gpu_glite_arguments,
        "gpu_container_arguments": gpu_container_arguments,
    }


def select_site_option(sites_available, choice):
    """Returns the Sites.SitesAvailable member for the option the user chose"""
    site = sites_available[choice]["member"]
    return site if site is not None else console_select_scheduler()


def console_site_details(
    site, default_shared_scratch, default_shared_storage, prompt_parent_dir=False
):
    project_name = ""
    queue_name = ""
    pegasus_home = ""
    login_host = ""
    transfer_endpoint = ""
    shared_scratch = ""
    storage_dir = ""
    remote_shared_scratch = ""
    share_filesystem_with_submit_node = False

    #### Insert parent dir for the scratch and output directories ####
    if prompt_parent_dir:
        default_shared_scratch = click.prompt(
            "What's the parent directory for the workflow scratch and output directories",
            default=default_shared_scratch,
            type=click.Path(),
            show_default=True,
        )
        default_shared_storage = default_shared_scratch

    #### Insert queue name ####
    if site in Sites.SitesRequireQueue:
        queue_name = click.prompt("What's the execution environment's queue")

    #### Insert project name ####
    if site in Sites.SitesRequireProject:
        project_name = click.prompt("What's your project's name")
    elif site in Sites.SitesMayRequireProject:
        project_name = click.prompt(
            "What's your project's name", default="", show_default=True
        )

    #### Insert pegasus home location ####
    if site in Sites.SitesRequirePegasusHome:
        pegasus_home = click.prompt(
            "What's the location of the PEGASUS_HOME dir on the compute nodes",
            default=PEGASUS_HOME,
            show_default=True,
        )

    if site in Sites.SitesAreRemote:
        login_host = click.prompt(
            "What is the login host of the remote cluster that you want to submit jobs to"
        )

        share_filesystem_with_submit_node = click.prompt(
            "Does the remote cluster share a filesystem with from your submit node?",
            type=bool,
            default="no",
            show_default=True,
        )

        if share_filesystem_with_submit_node:
            transfer_endpoint = "file://"
        else:
            transfer_endpoint = click.prompt(
                "What is the file transfer endpoint to use for transferring data to the scratch space on the cluster you want to use"
            )
    # end of sites are remote

    #### Insert scratch dir and storage dir ####
    if site in Sites.SitesRequireScratch:
        kwargs = {
            "text": "What's the shared scratch space on the cluster that you want to use",
            "type": click.Path(),
        }

        if share_filesystem_with_submit_node:
            kwargs["default"] = default_shared_scratch
            kwargs["show_default"] = True

        remote_shared_scratch = click.prompt(**kwargs)

    shared_scratch = default_shared_scratch
    storage_dir = default_shared_storage

    return (
        site,
        project_name,
        queue_name,
        pegasus_home,
        shared_scratch,
        storage_dir,
        login_host,
        transfer_endpoint,
        remote_shared_scratch,
    )


def print_sites(sites_available, first_option=None):
    click.echo(
        """###########################################################
###########   Available Execution Environments   ##########
###########################################################"""
    )

    if first_option:
        click.echo(f"1) {first_option}")

    for k in sites_available:
        click.echo(f"{k}) {sites_available[k]['label']}")

    click.echo()
    return


def print_workflows(workflows_available):
    click.echo(
        """###########################################################
###########     Available Workflow Examples      ##########
###########################################################"""
    )

    for k in workflows_available:
        workflow = workflows_available[k]
        click.echo(f"{k}) {workflow['organization']}/{workflow['repo_name']}")

    click.echo()
    return


def download_github_repo(organization, repo_name, dest, ref="HEAD"):
    """Downloads the repository at the given ref (branch, tag or commit) from GitHub
    into dest, retaining the permissions of the files, e.g. executable scripts"""
    zip_url = f"https://github.com/{organization}/{repo_name}/archive/{ref}.zip"

    with tempfile.TemporaryDirectory() as tmp:
        zip_path = os.path.join(tmp, "repo.zip")
        urllib.request.urlretrieve(zip_url, zip_path)
        with zipfile.ZipFile(zip_path) as zf:
            for info in zf.infolist():
                path = zf.extract(info, tmp)
                # store st_mode (0 if not from Unix)
                mode = info.external_attr >> 16
                if mode:
                    os.chmod(path, mode & 0o777)
        extracted = next(
            os.path.join(tmp, d)
            for d in os.listdir(tmp)
            if os.path.isdir(os.path.join(tmp, d))
        )
        shutil.move(extracted, dest)


def clone_workflow(wf_dir, workflow):
    dest = os.path.join(os.getcwd(), wf_dir, workflow["repo_name"])

    click.echo(
        f"Fetching workflow from https://github.com/{workflow['organization']}/{workflow['repo_name']}.git"
    )

    try:
        download_github_repo(workflow["organization"], workflow["repo_name"], dest)
    except Exception:
        click.echo("This repository doesn't exist in this location or it's private.")
        click.echo("Exiting...")
        exit()


def read_pegasushub_config(wf_dir, workflow):
    config = None

    config = yaml.load(
        open(
            os.path.join(os.getcwd(), wf_dir, workflow["repo_name"], ".pegasushub.yml")
        )
    )

    if config:
        if "scripts" in config:
            if ("generator" not in config["scripts"]) or (
                config["scripts"]["generator"] == ""
            ):
                config["scripts"]["generator"] = "workflow_generator.py"
        else:
            config["scripts"] = {"generator": "workflow_generator.py"}
    else:
        config = {"scripts": {"generator": "workflow_generator.py"}}

    return config


def create_pegasus_properties(commands):
    commands.append("#### Generating Pegasus Properties ####")

    props = Properties()
    props["pegasus.transfer.arguments"] = "-m 1"
    commands.append('echo "pegasus.transfer.arguments = -m 1" > pegasus.properties')

    props.write()

    return commands


def create_plan_script(exec_site_name, workflow_file):
    plan_script = f"""#!/bin/sh

pegasus-plan --conf pegasus.properties \\
    --dir submit \\
    --sites {exec_site_name} \\
    --output-sites local \\
    --cleanup leaf \\
    --force \\
    {workflow_file}"""

    with open("plan.sh", "w+") as g:
        g.write(plan_script)
        g.write("\n")

    os.chmod("plan.sh", 0o775)

    return


def create_generate_script(commands):
    generate_script = "#!/bin/sh\n\nexport PYTHONPATH={}\n\n{}".format(
        os.getenv("PYTHONPATH"), "\n".join(commands)
    )

    with open("generate.sh", "w+") as g:
        g.write(generate_script)
        g.write("\n")

    os.chmod("generate.sh", 0o775)

    return


def create_workflow(
    wf_dir,
    workflow,
    site,
    project_name,
    queue_name,
    pegasus_home,
    shared_scratch,
    storage_dir,
    login_host,
    transfer_endpoint,
    remote_shared_scratch,
):
    commands = []
    pegasushub_config = read_pegasushub_config(wf_dir, workflow)

    click.echo(
        f"Generating workflow based on {workflow['organization']}/{workflow['repo_name']}"
    )
    if queue_name:
        click.echo(f'This workflow will target queue "{queue_name}"')

    if project_name:
        click.echo(f'The project allocation used is "{project_name}"')

    if pegasus_home:
        click.echo(f'The PEGASUS_HOME location is "{pegasus_home}"')

    if transfer_endpoint:
        click.echo(
            f'The workflow will use "{transfer_endpoint}" to stage data to the cluster'
        )
        if not transfer_endpoint.startswith("file://"):
            click.echo(
                """You may need to associate credentials for this transfer endpoint in the generated site catalog.
Please refer to Pegasus Documentation https://pegasus.isi.edu/documentation/reference-guide/data-management.html#credentials-management"""
            )

    old_dir = os.getcwd()
    os.chdir(wf_dir)

    exec_site = Sites.MySite(
        shared_scratch,
        storage_dir,
        site,
        project_name=project_name,
        queue_name=queue_name,
        pegasus_home=pegasus_home,
        login_host=login_host,
        transfer_endpoint=transfer_endpoint,
        remote_shared_scratch_parent_dir=remote_shared_scratch,
    )

    pre_scripts = [x for x in pegasushub_config["scripts"] if x.startswith("pre-")]

    scripts = [
        x
        for x in pegasushub_config["scripts"]
        if not (x.startswith(("pre-", "post-")) or x == "generator")
    ]

    post_scripts = [x for x in pegasushub_config["scripts"] if x.startswith("post-")]

    if pre_scripts:
        commands.append("#### Executing Workflow Pre Scripts ####")

    for pre_script in pre_scripts:
        exec_script = pegasushub_config["scripts"][pre_script]
        if not exec_script.startswith("/"):
            exec_script = os.path.join("./", workflow["repo_name"], exec_script)
        subprocess.run(exec_script, shell=True)
        commands.append(exec_script)

    if scripts:
        commands.append("#### Executing Workflow Scripts ####")
    for script in scripts:
        exec_script = pegasushub_config["scripts"][script]
        if not exec_script.startswith("/"):
            exec_script = os.path.join("./", workflow["repo_name"], exec_script)
        subprocess.run(exec_script, shell=True)
        commands.append(exec_script)

    commands.append("#### Executing Workflow Generator ####")
    exec_script = pegasushub_config["scripts"]["generator"]
    if not exec_script.startswith("/"):
        exec_script = os.path.join("./", workflow["repo_name"], exec_script)
    generate_workflow_cmd = " ".join(
        [exec_script, "-s", "-e", exec_site.exec_site_name, "-o", "workflow.yml"]
    )
    subprocess.run(generate_workflow_cmd, shell=True)
    commands.append(generate_workflow_cmd)

    if post_scripts:
        commands.append("#### Executing Workflow Post Scripts ####")
    for post_script in post_scripts:
        exec_script = pegasushub_config["scripts"][post_script]
        if not exec_script.startswith("/"):
            exec_script = os.path.join("./", workflow["repo_name"], exec_script)
        subprocess.run(exec_script, shell=True)
        commands.append(exec_script)

    click.echo("Creating properties file...")
    commands = create_pegasus_properties(commands)

    click.echo(f"Creating site catalog for {site}...")
    exec_site.write()

    commands.append("#### Generating Sites Catalog ####")
    generate_sites_cmd = f"""python3 {wf_sites} \\
    --execution-site {site.name} \\
    --project-name \"{str(project_name)}\" \\
    --queue-name \"{queue_name}\" \\
    --pegasus-home \"{pegasus_home}\" \\
    --login-host \"{login_host}\" \\
    --transfer-endpoint \"{transfer_endpoint}\" \\
    --scratch-parent-dir {shared_scratch} \\
    --storage-parent-dir {storage_dir} \\
    """
    if remote_shared_scratch:
        generate_sites_cmd += f"--remote-scratch-parent-dir {remote_shared_scratch} "
    commands.append(generate_sites_cmd)

    create_plan_script(exec_site.exec_site_name, "workflow.yml")
    create_generate_script(commands)

    os.chdir(old_dir)

    return


def read_workflows(wf_gallery, site):
    data = yaml.load(open(wf_gallery))
    workflows_available = [
        x
        for x in data
        if "training" in x
        and x["training"] is True
        and site.name in x["execution_sites"]
    ]

    workflows_available_tmp = sorted(
        workflows_available, key=lambda x: (x["organization"], x["repo_name"])
    )
    workflows_available = {}
    for i in range(len(workflows_available_tmp)):
        workflows_available[i + 1] = workflows_available_tmp[i]

    return workflows_available


#### GH-2280 setup of a site catalog for the user ####

#### Default locations of the user properties file and the pegasus dir ####
default_pegasus_dir = os.path.expanduser("~/.pegasus")
default_pegasusrc = os.path.expanduser("~/.pegasusrc")

#### Site catalog properties that setup manages in the user properties file ####
SITE_CATALOG_FILE_PROPERTY = "pegasus.catalog.site.file"
SITE_CATALOG_REPO_FILE_PROPERTY = "pegasus.catalog.site.repo.file"

HOSTED_SITE_CATALOG_OPTION = "Centrally hosted site catalog"


def backup_file(path):
    """Copies path to a timestamped backup next to it, if path exists.

    :return: the path to the backup, else None if there was nothing to backup
    """
    if not os.path.isfile(path):
        return None

    backup = f"{path}.{time.strftime('%Y%m%d%H%M%S')}.bak"
    shutil.copy2(path, backup)
    return backup


def _property_key(line):
    """Returns the key in a java properties file line, else None for comments and blank lines"""
    line = line.strip()
    if not line or line[0] in "#!":
        return None

    return re.split(r"\s*[=:\s]\s*", line, maxsplit=1)[0]


def update_user_properties(pegasusrc, set_properties, remove_properties=()):
    """Updates the properties in the user properties file, retaining all other lines.

    Existing entries for the keys in set_properties and remove_properties are
    removed, and the entries in set_properties are appended to the file.
    """
    lines = []
    if os.path.isfile(pegasusrc):
        with open(pegasusrc) as f:
            lines = f.readlines()

    managed = set(set_properties) | set(remove_properties)
    lines = [line for line in lines if _property_key(line) not in managed]
    if lines and not lines[-1].endswith("\n"):
        lines[-1] += "\n"

    for key, value in set_properties.items():
        lines.append(f"{key} = {value}\n")

    with open(pegasusrc, "w") as f:
        f.writelines(lines)


def update_hosted_site_catalogs(conf_dir):
    """Downloads the site catalogs hosted on pegasushub for this version of Pegasus to conf_dir.

    A previously downloaded catalog is downloaded again only if it is older than
    update_config_timeout. If the catalogs cannot be listed from GitHub, the
    catalogs downloaded previously are used.

    :return: sorted basenames of the site catalogs available in conf_dir
    """
    version = get_pegasus_major_minor_version()
    os.makedirs(conf_dir, exist_ok=True)

    try:
        with urllib.request.urlopen(
            pegasushub_site_catalogs_api_url.format(version=version), timeout=30
        ) as response:
            entries = json.load(response)
        catalogs = sorted(
            entry["name"]
            for entry in entries
            if entry.get("type") == "file" and entry["name"].endswith((".yml", ".yaml"))
        )
    except (OSError, ValueError) as e:
        click.echo(f"Unable to list the hosted site catalogs on GitHub: {e}")
        click.echo("Using the hosted site catalogs downloaded previously, if any")
        return sorted(f for f in os.listdir(conf_dir) if f.endswith((".yml", ".yaml")))

    base_url = pegasushub_site_catalogs_raw_url.format(version=version)
    available = []
    for catalog in catalogs:
        path = os.path.join(conf_dir, catalog)
        if (
            not os.path.isfile(path)
            or int(os.path.getmtime(path)) < time.time() - update_config_timeout
        ):
            try:
                urllib.request.urlretrieve(f"{base_url}/conf/{catalog}", path)
            except OSError as e:
                click.echo(f"Unable to download hosted site catalog {catalog}: {e}")

        if os.path.isfile(path):
            available.append(catalog)

    return available


def read_hosted_site_catalog_info(path):
    """Reads the display name, description and site names of a hosted site catalog.

    The display name and description are read from the displayName and
    description keys in the x-pegasus section of the catalog. The basename
    of the catalog is used as the display name if one is not specified.
    """
    basename = os.path.basename(path)
    info = {"file": basename, "display_name": basename, "description": "", "sites": []}

    try:
        with open(path) as f:
            catalog = yaml.load(f)
    except Exception:
        return info

    if not isinstance(catalog, dict):
        return info

    metadata = catalog.get("x-pegasus")
    if isinstance(metadata, dict):
        info["display_name"] = metadata.get("displayName") or basename
        info["description"] = metadata.get("description") or ""

    sites = catalog.get("sites")
    if isinstance(sites, list):
        info["sites"] = [
            site["name"] for site in sites if isinstance(site, dict) and "name" in site
        ]

    return info


def print_hosted_site_catalogs(catalogs_available):
    click.echo(
        """###########################################################
###########   Centrally Hosted Site Catalogs     ##########
###########################################################"""
    )

    for k in catalogs_available:
        catalog = catalogs_available[k]
        description = f" - {catalog['description']}" if catalog["description"] else ""
        click.echo(f"{k}) {catalog['display_name']}{description}")

    click.echo()
    return


def setup_hosted_site_catalog(pegasusrc):
    conf_dir = os.path.join(
        pegasushub_data_path, get_pegasus_major_minor_version(), "conf"
    )
    catalogs = update_hosted_site_catalogs(conf_dir)
    if not catalogs:
        click.echo("There are no centrally hosted site catalogs available.")
        click.echo("Exiting...")
        exit()

    catalogs_available = {
        i + 1: read_hosted_site_catalog_info(os.path.join(conf_dir, catalog))
        for i, catalog in enumerate(catalogs)
    }
    print_hosted_site_catalogs(catalogs_available)

    catalog = click.prompt(
        "Select a site catalog",
        default=1,
        type=click.IntRange(1, len(catalogs_available)),
        show_default=True,
    )
    catalog = catalogs_available[catalog]

    backup = backup_file(pegasusrc)
    if backup:
        click.echo(f"Backed up {pegasusrc} to {backup}")

    # a local site catalog overrides the entries in the hosted one,
    # hence the property pointing to it is removed
    update_user_properties(
        pegasusrc,
        {SITE_CATALOG_REPO_FILE_PROPERTY: catalog["file"]},
        remove_properties=[SITE_CATALOG_FILE_PROPERTY],
    )

    click.echo(
        f"Updated {pegasusrc} to use the centrally hosted site catalog {catalog['file']}"
    )
    if catalog["sites"]:
        click.echo(f"The sites in the catalog are: {', '.join(catalog['sites'])}")

    return


def setup_local_site_catalog(site, pegasus_dir, pegasusrc):
    (
        site,
        project_name,
        queue_name,
        pegasus_home,
        shared_scratch,
        storage_dir,
        login_host,
        transfer_endpoint,
        remote_shared_scratch,
    ) = console_site_details(site, os.getcwd(), os.getcwd(), prompt_parent_dir=True)
    gpu_details = console_gpu_details(site)

    exec_site = Sites.MySite(
        shared_scratch,
        storage_dir,
        site,
        project_name=project_name,
        queue_name=queue_name,
        pegasus_home=pegasus_home,
        login_host=login_host,
        transfer_endpoint=transfer_endpoint,
        remote_shared_scratch_parent_dir=remote_shared_scratch,
        **gpu_details,
    )

    os.makedirs(pegasus_dir, exist_ok=True)
    sites_file = os.path.join(pegasus_dir, "sites.yml")
    if os.path.isfile(sites_file):
        backup = backup_file(sites_file)
        click.echo(f"Warning: {sites_file} already exists. Backed it up to {backup}")

    # Sites.MySite writes out sites.yml in the current directory
    old_dir = os.getcwd()
    os.chdir(pegasus_dir)
    try:
        exec_site.write()
    finally:
        os.chdir(old_dir)

    click.echo(f"Created site catalog {sites_file} for {site}")

    backup = backup_file(pegasusrc)
    if backup:
        click.echo(f"Backed up {pegasusrc} to {backup}")

    update_user_properties(
        pegasusrc,
        {SITE_CATALOG_FILE_PROPERTY: sites_file},
        remove_properties=[SITE_CATALOG_REPO_FILE_PROPERTY],
    )

    click.echo(f"Updated {pegasusrc} to use the site catalog {sites_file}")
    click.echo(f"The execution site in the catalog is: {exec_site.exec_site_name}")
    if gpu_details:
        click.echo(
            "To run a job on the GPUs, tag it as a gpu job e.g."
            ' job.add_pegasus_profile(tag="gpu")'
        )

    return site


#### Seconds to wait for an HTCondor command, e.g. if the collector is down ####
HTCONDOR_TIMEOUT = 15


def _htcondor_output(cmd):
    """Returns the output of an HTCondor command, or None if it fails"""
    try:
        result = subprocess.run(
            cmd, capture_output=True, text=True, timeout=HTCONDOR_TIMEOUT
        )
    except (OSError, subprocess.TimeoutExpired):
        return None

    return result.stdout if result.returncode == 0 else None


def check_htcondor(site=None):
    """Returns the problems with the local HTCondor that workflows are submitted
    to, or an empty list if there are none. If site, the execution environment
    the site catalog was set up for, is given, it is also checked that HTCondor
    is configured for it."""
    if not shutil.which("condor_q"):
        return [
            "HTCondor is not installed, or is not in your PATH. Workflows are "
            "submitted to the local HTCondor, so install it before running a "
            "workflow"
        ]

    if _htcondor_output(["condor_q", "-totals"]) is None:
        return [
            "HTCondor is installed, but condor_q failed, i.e. HTCondor is not "
            "running, or the schedd cannot be reached. Start HTCondor, e.g. with "
            "systemctl start condor, before running a workflow"
        ]

    site_name = getattr(site, "name", None)
    if site_name == "CONDORPOOL":
        if not (_htcondor_output(["condor_status", "-af", "Name"]) or "").strip():
            return [
                "There are no slots in the local HTCondor pool to run jobs on "
                "(condor_status found none). Check that the startd is running"
            ]
    elif site_name in LOCAL_HPC_CLUSTER_SCHEDULERS.values():
        if not any(
            (_htcondor_output(["condor_config_val", key]) or "").strip()
            for key in ["BLAHPD_LOCATION", "GLITE_LOCATION"]
        ):
            return [
                "Jobs are submitted to the local HPC cluster with the HTCondor "
                "BLAHP, but neither BLAHPD_LOCATION nor GLITE_LOCATION is set in "
                "the HTCondor configuration. Check that HTCondor has the BLAHP, "
                "and run pegasus configure-glite"
            ]

    return []


def warn_htcondor(site=None):
    """Warns about the problems check_htcondor finds"""
    for problem in check_htcondor(site):
        click.echo(f"Warning: {problem}", err=True)


def console_setup(pegasus_dir, pegasusrc):
    """Lets the user select a site catalog to use, and records it in the user properties file"""

    # the hosted site catalog is the first option, followed by the
    # execution environments for which a site catalog can be generated
    sites_available = get_site_options(start=2)
    print_sites(sites_available, first_option=HOSTED_SITE_CATALOG_OPTION)

    choice = click.prompt(
        "Select an execution environment",
        default=1,
        type=click.IntRange(1, len(sites_available) + 1),
        show_default=True,
    )

    site = None
    if choice == 1:
        setup_hosted_site_catalog(pegasusrc)
    else:
        site = setup_local_site_catalog(
            select_site_option(sites_available, choice), pegasus_dir, pegasusrc
        )

    warn_htcondor(site)

    return


#### GitHub repository forms accepted by pegasus-init run ####
GITHUB_REPO_URL_RE = re.compile(
    r"^(?:https?://github\.com/|git@github\.com:)"
    r"(?P<organization>[\w.-]+)/(?P<repo_name>[\w.-]+?)(?:\.git)?"
    r"(?:/tree/(?P<ref>.+?))?/?$"
)
GITHUB_REPO_SHORTHAND_RE = re.compile(
    r"^(?P<organization>[\w.-]+)/(?P<repo_name>[\w.-]+?)(?:\.git)?$"
)

#### Generator used when a repository does not specify one in .pegasushub.yml ####
DEFAULT_WORKFLOW_GENERATOR = "workflow_generator.py"


def parse_github_repo(repo):
    """Returns the (organization, repo_name, ref) for a GitHub repository given as
    https://github.com/ORG/REPO[.git][/tree/REF], git@github.com:ORG/REPO.git or
    ORG/REPO. The ref is None if the repository is not given as a /tree/ URL."""
    match = GITHUB_REPO_URL_RE.match(repo) or GITHUB_REPO_SHORTHAND_RE.match(repo)
    if not match:
        raise click.BadParameter(
            f"{repo} is not a GitHub repository. Expected "
            "https://github.com/ORG/REPO, https://github.com/ORG/REPO/tree/REF "
            "or ORG/REPO",
            param_hint="'REPO'",
        )

    return (
        match.group("organization"),
        match.group("repo_name"),
        match.groupdict().get("ref"),
    )


#### Container runtimes to run a workflow generator in, in order of preference ####
CONTAINER_RUNTIMES = ["apptainer", "singularity"]


def read_pegasushub_yml(repo_dir):
    """Returns the contents of the .pegasushub.yml of a downloaded repository,
    or an empty dict if the repository does not have one"""
    pegasushub_config = os.path.join(repo_dir, ".pegasushub.yml")
    if not os.path.isfile(pegasushub_config):
        return {}

    with open(pegasushub_config) as f:
        return yaml.load(f) or {}


def find_workflow_generator(repo_dir):
    """Returns the path of the workflow generator in a downloaded repository. It is
    the scripts.generator in the repository's .pegasushub.yml, if specified, else
    workflow_generator.py at the top of the repository"""
    scripts = read_pegasushub_yml(repo_dir).get("scripts") or {}
    generator = scripts.get("generator") or DEFAULT_WORKFLOW_GENERATOR

    return os.path.join(repo_dir, generator)


def read_generator_container(repo_dir):
    """Returns the container the workflow generator of a downloaded repository is to
    be run in, as a dict with the image, and optionally the interpreter to run the
    generator with, or None if the repository does not specify one. It is specified
    by the top level container in the repository's .pegasushub.yml, as either

        container: IMAGE

    or

        container:
          image: IMAGE
          interpreter: python3.12

    It is not under scripts, as pegasus-init legacy runs every entry in scripts.
    """
    container = read_pegasushub_yml(repo_dir).get("container")
    if not container:
        return None

    if isinstance(container, str):
        container = {"image": container}

    if not isinstance(container, dict) or not isinstance(container.get("image"), str):
        raise click.ClickException(
            f"The container in {os.path.join(repo_dir, '.pegasushub.yml')} must be "
            "an image, or have an image, and optionally an interpreter"
        )

    return {"image": container["image"], "interpreter": container.get("interpreter")}


def read_plan_config(repo_dir):
    """Returns how to plan the workflow a downloaded repository's workflow generator
    creates, as a dict with the workflow file, relative to the repository, and the
    list of arguments to pass to pegasus-plan, or None if the repository does not
    specify it. It is specified by the top level plan in the repository's
    .pegasushub.yml, as either

        plan: WORKFLOW

    or

        plan:
          workflow: data/montage-workflow.yml
          arguments: --dir work --output-site local --cluster horizontal

    The arguments can also be given as a list.
    """
    plan = read_pegasushub_yml(repo_dir).get("plan")
    if not plan:
        return None

    if isinstance(plan, str):
        plan = {"workflow": plan}

    arguments = plan.get("arguments") if isinstance(plan, dict) else None
    if isinstance(arguments, str):
        arguments = shlex.split(arguments)
    elif arguments is None:
        arguments = []

    if (
        not isinstance(plan, dict)
        or not isinstance(plan.get("workflow"), str)
        or not isinstance(arguments, list)
        or not all(isinstance(a, str) for a in arguments)
    ):
        raise click.ClickException(
            f"The plan in {os.path.join(repo_dir, '.pegasushub.yml')} must be "
            "a workflow file, or have a workflow file, and optionally the arguments "
            "for pegasus-plan"
        )

    return {"workflow": plan["workflow"], "arguments": arguments}


def plan_submit_command(plan):
    """Returns the command to plan and submit the workflow, as specified by plan"""
    return [
        _find_pegasus_tool("pegasus-plan"),
        *plan["arguments"],
        "--submit",
        plan["workflow"],
    ]


def find_container_runtime():
    """Returns the path of the container runtime to run a workflow generator in"""
    for runtime in CONTAINER_RUNTIMES:
        path = shutil.which(runtime)
        if path:
            return path

    raise click.ClickException(
        f"The workflow generator has to be run in a container, but neither "
        f"{' nor '.join(CONTAINER_RUNTIMES)} is installed. Install one of them, or "
        "use --no-container to run the workflow generator without a container"
    )


def workflow_generator_command(generator, generator_args, interpreter=None):
    """Returns the command to run the workflow generator with. A generator that is
    not executable, but is a Python script, is run with the Python running pegasus-init.
    If an interpreter is given, the generator is run with it."""
    if interpreter:
        return [interpreter, generator, *generator_args]

    if os.access(generator, os.X_OK):
        return [generator, *generator_args]

    if generator.endswith(".py"):
        return [sys.executable, generator, *generator_args]

    raise click.ClickException(f"The workflow generator {generator} is not executable")


def container_workflow_generator_command(
    runtime, image, repo_dir, generator, generator_args, interpreter=None, binds=()
):
    """Returns the command to run the workflow generator in a container. The current
    directory and the repository directory are bind mounted at the same paths in
    the container, along with binds, so that the generator, and the files it reads
    and writes there, are at the same paths as on the host."""
    cwd = os.getcwd()
    repo_dir = os.path.abspath(repo_dir)
    bind_paths = [cwd]
    if os.path.commonpath([cwd, repo_dir]) != cwd:
        bind_paths.append(repo_dir)
    bind_paths.extend(binds)

    if not interpreter and not os.access(generator, os.X_OK):
        if not generator.endswith(".py"):
            raise click.ClickException(
                f"The workflow generator {generator} is not executable"
            )
        # the Python running pegasus-init is not in the container
        interpreter = "python3"

    cmd = [runtime, "exec"]
    for bind in bind_paths:
        cmd.extend(["--bind", bind])
    cmd.append(image)
    if interpreter:
        cmd.append(interpreter)
    cmd.extend([generator, *generator_args])

    return cmd


CONTEXT_SETTINGS = {"help_option_names": ["-h", "--help"]}


class InitGroup(click.Group):
    """Runs pegasus-init invoked the old way, without a subcommand, i.e.
    pegasus-init [-w WORKFLOW_GALLERY] DIRECTORY, as the legacy subcommand"""

    def parse_args(self, ctx, args):
        if (
            args
            and args[0] not in self.commands
            and args[0] not in ctx.help_option_names
        ):
            click.echo(
                "Warning: pegasus-init without a subcommand is deprecated. "
                "Use pegasus-init legacy instead.",
                err=True,
            )
            args = ["legacy", *args]

        return super().parse_args(ctx, args)


@click.group(cls=InitGroup, context_settings=CONTEXT_SETTINGS)
def main():
    """Welcome to Pegasus Init.

    Set up the site catalog to use for your workflows, and create workflows
    from GitHub repositories, or from the example workflows at PegasusHub
    ( https://pegasushub.github.io ).
    """


@main.command(context_settings=CONTEXT_SETTINGS)
def setup():
    """Select a site catalog to use for your workflows.

    Select either a centrally hosted site catalog, or an execution environment
    to generate a site catalog for in ~/.pegasus/sites.yml. The selection is
    recorded in ~/.pegasusrc.
    """
    load_sites()
    console_setup(default_pegasus_dir, default_pegasusrc)


@main.command(context_settings=CONTEXT_SETTINGS)
@click.option(
    "-w",
    "--workflow-gallery",
    default=os.path.expanduser("~/.pegasus/pegasushub/workflows.yml"),
    type=click.Path(),
    show_default=True,
    help="Workflow Gallery File.",
)
@click.argument("directory", type=click.Path(exists=False))
def legacy(directory, workflow_gallery):
    """Interactively generate an example workflow in DIRECTORY.

    The example workflows provided are a subset of the workflows available at
    PegasusHub ( https://pegasushub.github.io ), which are marked as examples.
    You are asked for the execution environment, and a site catalog for it is
    generated along with the workflow.

    Some of the example workflows might overwrite the configuration
    Pegasus Init generates. Be cautious when executing commands that
    may alter the workflow and catalogs generated by Pegasus Init.
    """
    load_sites()

    if os.path.isfile(directory) or os.path.isdir(directory):
        click.echo("The given directory name already exists")
        click.echo("Exiting...")
        exit()

    if workflow_gallery == os.path.expanduser("~/.pegasus/pegasushub/workflows.yml"):
        update_workflow_list(workflow_gallery)

    (
        site,
        project_name,
        queue_name,
        pegasus_home,
        shared_scratch,
        storage_dir,
        login_host,
        transfer_endpoint,
        remote_shared_scratch,
    ) = console_select_site(directory)
    workflows_available = read_workflows(workflow_gallery, site)

    if not workflows_available:
        click.echo("There are no example workflows supported for this site.")
        click.echo("Exiting...")
        exit()

    workflow = console_select_workflow(workflows_available)

    clone_workflow(directory, workflow)

    create_workflow(
        directory,
        workflow,
        site,
        project_name,
        queue_name,
        pegasus_home,
        shared_scratch,
        storage_dir,
        login_host,
        transfer_endpoint,
        remote_shared_scratch,
    )

    return


@main.command(
    context_settings={
        **CONTEXT_SETTINGS,
        # everything after REPO is passed to the workflow generator
        "ignore_unknown_options": True,
        "allow_interspersed_args": False,
    }
)
@click.option(
    "-d",
    "--directory",
    type=click.Path(),
    default=None,
    help="Directory to download the repository into. If it exists, it is used "
    "instead of downloading the repository again.  [default: the repository name]",
)
@click.option(
    "-r",
    "--ref",
    default=None,
    help="Branch, tag or commit of the repository to download.  "
    "[default: the default branch, or REF in a /tree/REF URL]",
)
@click.option(
    "--container",
    "container_image",
    metavar="IMAGE",
    default=None,
    help="Run the workflow generator in the container IMAGE, instead of the "
    "container in the repository's .pegasushub.yml, e.g. a local .sif file.",
)
@click.option(
    "--no-container",
    is_flag=True,
    default=False,
    help="Run the workflow generator without a container, even if the repository "
    "specifies one.",
)
@click.option(
    "-B",
    "--bind",
    "binds",
    metavar="SPEC",
    multiple=True,
    help="Additional bind mount for the container, e.g. /scratch or "
    "/data:/mnt/data. Can be given multiple times.",
)
@click.option(
    "--plan-submit",
    is_flag=True,
    default=False,
    help="Plan and submit the workflow with pegasus-plan, as specified by the plan "
    "in the repository's .pegasushub.yml, after the workflow generator succeeds.",
)
@click.argument("repo")
@click.argument("generator_args", nargs=-1, type=click.UNPROCESSED)
def run(
    repo,
    directory,
    ref,
    container_image,
    no_container,
    binds,
    plan_submit,
    generator_args,
):
    """Download a GitHub repository and run its workflow generator.

    Downloads the repository REPO, and runs its workflow generator in it with
    GENERATOR_ARGS, the arguments given after REPO. The workflow generator is
    the scripts.generator in the repository's .pegasushub.yml, else
    workflow_generator.py. REPO is https://github.com/ORG/REPO,
    https://github.com/ORG/REPO/tree/REF, or ORG/REPO.

    \b
    For example:
      pegasus-init run https://github.com/pegasus-isi/pegasus-ptycho \\
          --data-dir /data/experiment --site-catalog-file usc-discovery.yml \\
          --fold-slice-dir /home/user/fold_slice

    If the repository's .pegasushub.yml specifies a container, the workflow
    generator is run in it with apptainer, or singularity. The current
    directory and the repository directory are bind mounted in the container.

    With --plan-submit, the workflow is then planned and submitted with
    pegasus-plan, run on the host in the repository directory, with the
    workflow and the arguments in the plan in the repository's .pegasushub.yml.

    The site catalog to plan the workflow with can be set up with
    pegasus-init setup. A warning is printed if HTCondor, which workflows are
    submitted to, is not installed or not running.
    """
    if container_image and no_container:
        raise click.UsageError("--container and --no-container cannot be combined")

    # the workflow generator may plan and submit the workflow itself
    warn_htcondor()

    organization, repo_name, url_ref = parse_github_repo(repo)
    ref = ref or url_ref or "HEAD"
    directory = directory or repo_name

    # an explicit -- separating the generator arguments is optional
    if generator_args and generator_args[0] == "--":
        generator_args = generator_args[1:]

    repo_url = f"https://github.com/{organization}/{repo_name}"
    if os.path.isdir(directory):
        # e.g. the repository was downloaded by an earlier run
        click.echo(
            f"Warning: {directory} already exists. Using it, instead of "
            f"downloading {repo_url} again",
            err=True,
        )
    elif os.path.exists(directory):
        raise click.UsageError(f"{directory} already exists, and is not a directory")
    else:
        click.echo(
            f"Fetching workflow from {repo_url}"
            + (f" at {ref}" if ref != "HEAD" else "")
        )
        try:
            download_github_repo(organization, repo_name, directory, ref)
        except Exception as e:
            raise click.ClickException(
                f"Unable to download {repo_url} at {ref}. The repository or the ref "
                f"doesn't exist, or the repository is private: {e}"
            )

    generator = find_workflow_generator(directory)
    if not os.path.isfile(generator):
        raise click.ClickException(
            f"{directory} does not have the workflow generator "
            f"{os.path.relpath(generator, directory)}"
        )

    # checked before running the workflow generator, so that it is not run in vain
    plan = read_plan_config(directory) if plan_submit else None
    if plan_submit and not plan:
        raise click.ClickException(
            f"--plan-submit requires the workflow to plan, but there is no plan in "
            f"{os.path.join(directory, '.pegasushub.yml')}"
        )

    generator = os.path.abspath(generator)
    container = None if no_container else read_generator_container(directory)
    if container_image:
        # the interpreter in .pegasushub.yml still applies to the image given
        container = {
            "image": container_image,
            "interpreter": (container or {}).get("interpreter"),
        }

    if container:
        if "://" in container["image"]:
            click.echo(
                f"The container {container['image']} is downloaded the first time "
                "it is used, which may take a while"
            )
        cmd = container_workflow_generator_command(
            find_container_runtime(),
            container["image"],
            directory,
            generator,
            generator_args,
            interpreter=container["interpreter"],
            binds=binds,
        )
    else:
        if binds:
            raise click.UsageError(
                "--bind is only for a workflow generator that is run in a container"
            )
        cmd = workflow_generator_command(generator, generator_args)

    click.echo(f"Running the workflow generator in {directory}: {shlex.join(cmd)}")
    result = subprocess.run(cmd, cwd=directory)
    if result.returncode != 0:
        click.echo(
            f"The workflow generator failed with exit code {result.returncode}",
            err=True,
        )
        sys.exit(result.returncode)

    click.echo(f"Created the workflow in {directory}")

    if plan:
        # pegasus-plan is run on the host, not in the container, as submitting
        # the workflow requires HTCondor
        cmd = plan_submit_command(plan)
        click.echo(f"Planning and submitting the workflow: {shlex.join(cmd)}")
        result = subprocess.run(cmd, cwd=directory)
        if result.returncode != 0:
            click.echo(
                f"pegasus-plan failed with exit code {result.returncode}", err=True
            )
            sys.exit(result.returncode)


if __name__ == "__main__":
    main()
