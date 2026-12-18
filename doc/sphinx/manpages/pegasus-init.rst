.. _cli-pegasus-init:

============
pegasus-init
============

set up site catalogs and create workflows
::

      pegasus-init  [-h] setup

      pegasus-init  [-h] run [-d DIRECTORY] [-r REF]
                    [--container IMAGE | --no-container] [-B SPEC]...
                    [--plan-submit] REPO [GENERATOR_ARGS...]

      pegasus-init  [-h] legacy [-w WORKFLOW_GALLERY] DIRECTORY



Description
===========

**pegasus-init** sets up the site catalog to use for your workflows, and
creates workflows from GitHub repositories, or from the example workflows
at PegasusHub (https://pegasushub.github.io). It has three subcommands.

**setup**
---------

Lets you select a site catalog to use for all your workflows, and records it
in **~/.pegasusrc**. You can select either

- a :ref:`centrally hosted site catalog <sc-GitHub>` from the
  `pegasus-site-catalogs <https://github.com/pegasushub/pegasus-site-catalogs>`_
  repository, for the version of Pegasus you are running. The property
  **pegasus.catalog.site.repo.file** is set to the catalog selected.

- one of the execution environments listed. A site catalog for it is
  generated in **~/.pegasus/sites.yml**, and the property
  **pegasus.catalog.site.file** is set to point to it. You are prompted
  for the parent directory of the workflow scratch and output directories,
  which defaults to the current working directory.

  For a **Local HPC Cluster**, you are asked whether to configure the cluster
  for GPU jobs. If you do, you are prompted for the queue for the GPU jobs,
  the number of GPUs each job requests, and any additional scheduler
  (**glite.arguments**) and container (**container.arguments**) arguments.
  These are added as a **gpu** entry in the site's **x-tags**, and are applied
  to jobs that have the Pegasus profile **tag** set to **gpu**.

Selecting one removes the property set for the other from **~/.pegasusrc**,
as entries in a local site catalog override the entries in a hosted one.
Existing **~/.pegasusrc** and **~/.pegasus/sites.yml** files are backed up
to a timestamped *.bak* file in the same directory before they are changed.

Workflows are submitted to the local HTCondor, so **setup** then checks that
HTCondor is installed and running, and prints a warning if it is not. For a
**Local Machine Condor Pool**, it also checks that the pool has slots to run
jobs on, and for a **Local HPC Cluster**, that the HTCondor BLAHP the jobs are
submitted with is configured, i.e. that **BLAHPD_LOCATION** or
**GLITE_LOCATION** is set in the HTCondor configuration. If it is not, run
**pegasus configure-glite** after installing the BLAHP.

**run**
-------

Downloads the GitHub repository **REPO**, and runs its workflow generator in
the downloaded directory, with **GENERATOR_ARGS**. All the arguments after
**REPO** are passed to the workflow generator; they may optionally be
separated from **REPO** by **--**. The options of **run** itself must be
given before **REPO**.

The workflow generator is the **scripts.generator** in the repository's
*.pegasushub.yml* file, if specified, else *workflow_generator.py* at the top
of the repository. A Python generator that is not executable is run with
the Python running **pegasus-init**. **run** exits with the exit code of
the workflow generator.

As the workflow generator may plan and submit the workflow, **run** prints a
warning if HTCondor is not installed or not running, as **setup** does.

For example::

    pegasus-init run https://github.com/pegasus-isi/pegasus-ptycho \
        --data-dir /data/experiment --site-catalog-file usc-discovery.yml \
        --fold-slice-dir /home/user/fold_slice

Some workflow generators need tools that are only available in a container.
A repository specifies the container to run its workflow generator in with a
top level **container** in its *.pegasushub.yml*, either as just the image,
or with the interpreter to run the generator with::

    scripts:
      generator: montage-workflow.py
    container:
      image: https://download.pegasus.isi.edu/containers/montage/montage-workflow-v3-20260810.sif
      interpreter: python3.12

The **container** is not under **scripts**, as **legacy** runs every entry
in **scripts**. The workflow generator is then run in the container with
**apptainer**, or **singularity** if **apptainer** is not installed. The
current directory, and the repository directory if it is not in the current
directory, are bind mounted at the same paths in the container. Use **-B**
to bind mount other directories, e.g. the ones with the input data. A Python
generator that is not executable is run with the *python3* in the container.
The image is downloaded the first time it is used, and is cached by the
container runtime after that. For example::

    pegasus-init run https://github.com/pegasus-isi/montage-workflow-v3 \
        --center "56.7 24.0" --degrees 2.0 \
        --band dss:DSS2B:blue --band dss:DSS2R:green --band dss:DSS2IR:red

With **--plan-submit**, the workflow the generator creates is then planned
and submitted with **pegasus-plan**. A repository specifies the workflow to
plan, relative to the repository, and optionally the arguments for
**pegasus-plan**, with a top level **plan** in its *.pegasushub.yml*::

    plan:
      workflow: data/montage-workflow.yml
      arguments: --dir work --output-site local --cluster horizontal

**pegasus-plan** is run with the arguments, **--submit**, and the workflow, in
the repository directory. It is run on the host, and not in the container,
as submitting the workflow requires HTCondor. The arguments can also be
given as a list, and **plan** can be just the workflow, e.g.
``plan: workflow.yml``.

**legacy**
----------

An interactive tool that generates example workflows, ready to be executed
on common execution environments. The example workflows provided are a
subset of the workflows available at PegasusHub, which are marked as
examples. A site catalog for the execution environment you select is
generated along with the workflow.

Some of the example workflows might overwrite the configuration **pegasus-init**
generates. Be cautious when executing commands that may alter the workflow
and catalogs generated by **pegasus-init**.

Running **pegasus-init** without a subcommand, as in earlier versions of
Pegasus, runs **legacy**. This is deprecated.



Options
=======

**-h**; \ **--help**
   Prints a usage summary with all the available command-line options. Given
   after a subcommand, prints the usage of the subcommand.

**run** options
---------------

**-d** *DIRECTORY*; \ **--directory** *DIRECTORY*
   The directory to download the repository into. If it already exists,
   e.g. from an earlier **run**, a warning is printed, and it is used
   instead of downloading the repository again.
   [default: the name of the repository]

**-r** *REF*; \ **--ref** *REF*
   The branch, tag or commit of the repository to download. [default: the
   default branch of the repository, or *REF* if **REPO** is a /tree/*REF* URL]

**--container** *IMAGE*
   Run the workflow generator in the container *IMAGE*, instead of the
   container in the repository's *.pegasushub.yml*, e.g. an image in a local
   *.sif* file. The **interpreter** in *.pegasushub.yml* still applies. Can
   also be used for a repository that does not specify a container.

**--no-container**
   Run the workflow generator without a container, even if the repository
   specifies one, e.g. if the tools the generator needs are installed on
   the host.

**-B** *SPEC*; \ **--bind** *SPEC*
   An additional bind mount for the container, as accepted by the
   **--bind** option of **apptainer**, e.g. */scratch* or
   */data:/mnt/data*. Can be given multiple times. Only for a workflow
   generator that is run in a container.

**--plan-submit**
   Plan and submit the workflow with **pegasus-plan**, after the workflow
   generator succeeds, as specified by the **plan** in the repository's
   *.pegasushub.yml*. **run** then exits with the exit code of
   **pegasus-plan**.

**REPO**
   The GitHub repository, given as *https://github.com/ORG/REPO*,
   *https://github.com/ORG/REPO/tree/REF*, *git@github.com:ORG/REPO.git* or
   *ORG/REPO*.

**GENERATOR_ARGS**
   The arguments to pass to the workflow generator.

**legacy** options
------------------

**-w** *WORKFLOW_GALLERY*; \ **--workflow-gallery** *WORKFLOW_GALLERY*
   The location of the workflow gallery file, containing GitHub
   repositories. [default: ~/.pegasus/pegasushub/workflows.yml]

**DIRECTORY**
   The directory where you want to create the new workflow
   configuration. It must not exist.
