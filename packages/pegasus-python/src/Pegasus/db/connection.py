#
#  Copyright 2017-2021 University Of Southern California
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#  http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing,
#  software distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
#
__author__ = "Rafael Ferreira da Silva"

import getpass
import logging
import os
import subprocess
from sqlite3 import Connection as SQLite3Connection
from stat import ST_MODE
from urllib.parse import urlparse

from sqlalchemy import create_engine, event, exc, orm
from sqlalchemy.engine import Engine, make_url

from Pegasus import user as users
from Pegasus.tools import properties, utils

__all__ = ["connect"]

log = logging.getLogger(__name__)

# -------------------------------------------------------------------
# Connection Properties
PROP_CATALOG_ALL_TIMEOUT = "pegasus.catalog.*.timeout"
PROP_CATALOG_ALL_DB_TIMEOUT = "pegasus.catalog.*.db.timeout"
PROP_CATALOG_MASTER_URL = "pegasus.catalog.master.url"
PROP_CATALOG_MASTER_TIMEOUT = "pegasus.catalog.master.timeout"
PROP_CATALOG_MASTER_DB_TIMEOUT = "pegasus.catalog.master.db.timeout"
PROP_CATALOG_REPLICA_DB_URL = "pegasus.catalog.replica.db.url"
PROP_CATALOG_REPLICA_TIMEOUT = "pegasus.catalog.replica.timeout"
PROP_CATALOG_REPLICA_DB_TIMEOUT = "pegasus.catalog.replica.db.timeout"
PROP_CATALOG_WORKFLOW_URL = "pegasus.catalog.workflow.url"
PROP_CATALOG_WORKFLOW_TIMEOUT = "pegasus.catalog.workflow.timeout"
PROP_CATALOG_WORKFLOW_DB_TIMEOUT = "pegasus.catalog.workflow.db.timeout"
PROP_DASHBOARD_OUTPUT = "pegasus.dashboard.output"
PROP_MONITORD_OUTPUT = "pegasus.monitord.output"

CONNECTION_PROPERTIES = [
    PROP_CATALOG_MASTER_URL,
    PROP_CATALOG_REPLICA_DB_URL,
    PROP_CATALOG_WORKFLOW_URL,
    PROP_DASHBOARD_OUTPUT,
    PROP_MONITORD_OUTPUT,
]


# -------------------------------------------------------------------


class ConnectionError(Exception):
    def __init__(self, message, given_version=None, db_type=None):
        """
        :param message: Exception message
        :param given_version: Provided pegasus version
        :param db_type: Database type (JDBCRC, MASTER, WORKFLOW)
        """
        super().__init__(message)

        self.given_version = given_version
        self.db_type = db_type


class DBType:
    JDBCRC = "JDBCRC"
    MASTER = "MASTER"
    WORKFLOW = "WORKFLOW"


class DBKey:
    TIMEOUT = "timeout"


def connect(
    dburi,
    echo=False,
    schema_check=True,
    create=False,
    pegasus_version=None,
    force=False,
    props=None,
    db_type=None,
    backup=False,
    connect_args=None,
    verbose=True,
    print_version=True,
):
    """
    Connect to the provided URL database.
    :param dburi: DB URI
    :param echo:
    :param schema_check: Whether the schema should be checked
    :param create: Whether to create/update the database
    :param pegasus_version: Pegasus given version to create/check the database
    :param force:
    :param props:
    :param db_type: DB type (JDBCRC, MASTER, or WORKFLOW)
    :param backup: Whether to backup the database
    :param connect_args:
    :param verbose: Whether information log should be printed
    :param print_version: Whether to print the database version
    :return:
    """
    dburi = _parse_jdbc_uri(dburi)
    _validate(dburi)

    if not create:
        _check_db_exists(dburi, pegasus_version, db_type)

    mask = _backup_db(dburi) if backup else None
    init = _db_is_file(dburi)

    try:
        # parse connection properties
        # PM-898 monitord sends props as None and connect_args has the
        # right values for the connection
        connect_args = _parse_props(dburi, props, db_type, connect_args)
        log.debug(f"Connecting to: {dburi} with connection params as {connect_args}")

        engine = create_engine(
            dburi, echo=echo, pool_recycle=True, connect_args=connect_args
        )
        with engine.connect():
            pass
        if backup or not init:
            _check_db_permissions(dburi, db_type, mask)

    except exc.OperationalError as e:
        if "mysql" in dburi and "unknown database" in str(e).lower():
            raise ConnectionError(
                f"MySQL database should be previously created: {e} ({dburi})",
                given_version=pegasus_version,
                db_type=db_type,
            )
        raise ConnectionError(
            f"{e} ({dburi})", given_version=pegasus_version, db_type=db_type
        )
    except Exception as e:
        raise ConnectionError(
            f"{e} ({dburi})", given_version=pegasus_version, db_type=db_type
        )

    Session = orm.sessionmaker(
        bind=engine, autoflush=False, autocommit=False, expire_on_commit=False
    )
    db = orm.scoped_session(Session)

    # Database creation
    if create:
        try:
            from Pegasus.db.admin.admin_loader import db_create

            db_create(
                dburi,
                engine,
                db,
                pegasus_version=pegasus_version,
                force=force,
                verbose=verbose,
                print_version=print_version,
            )

        except exc.OperationalError as e:
            if "database is locked" in str(e).lower():
                # database is locked, getting PIDs and commands
                p = urlparse(dburi)
                out, err = subprocess.Popen(
                    f"fuser -u {p.path}",
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    shell=True,
                    cwd=os.getcwd(),
                ).communicate()

                pids = out.decode("utf8").strip().replace(" ", ",")
                out, err = subprocess.Popen(
                    f'ps -o "pid user command" -p {pids}',
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    shell=True,
                    cwd=os.getcwd(),
                ).communicate()
                if err:
                    raise ConnectionError(
                        f"Database is locked ({dburi}): Unable to run ps command: {err}",
                        given_version=pegasus_version,
                        db_type=db_type,
                    )

                output = out.decode("utf8").strip()
                output = output[output.find("\n") + 1 :]
                raise ConnectionError(
                    f"Database is locked ({dburi}):\n{output}",
                    given_version=pegasus_version,
                    db_type=db_type,
                )
            raise ConnectionError(
                f"{e} ({dburi})",
                given_version=pegasus_version,
                db_type=db_type,
            )

    if not create and schema_check:
        try:
            from Pegasus.db.admin.admin_loader import DBAdminError, db_verify

            db = orm.scoped_session(Session)
            db_verify(
                db,
                check=True,
                pegasus_version=pegasus_version,
                force=force,
                print_version=print_version,
            )
        except DBAdminError as e:
            e.db_type = db_type
            raise (e)

    return db


def connect_by_submitdir(
    submit_dir,
    db_type,
    config_properties=None,
    echo=False,
    schema_check=True,
    create=False,
    pegasus_version=None,
    force=False,
    cl_properties=None,
    print_version=True,
):
    """Connect to the database from submit directory and database type"""
    dburi = url_by_submitdir(
        submit_dir, db_type, config_properties, cl_properties=cl_properties
    )
    return connect(
        dburi,
        echo,
        schema_check,
        create=create,
        pegasus_version=pegasus_version,
        force=force,
        print_version=print_version,
    )


def connect_by_properties(
    config_properties,
    db_type,
    cl_properties=None,
    echo=False,
    schema_check=True,
    create=False,
    pegasus_version=None,
    force=False,
    verbose=True,
    print_version=True,
):
    """Connect to the database from properties file and database type"""
    props = properties.Properties()
    props.new(config_file=config_properties)
    _merge_properties(props, cl_properties)

    dburi = url_by_properties(config_properties, db_type, props=props)
    return connect(
        dburi,
        echo,
        schema_check,
        create=create,
        pegasus_version=pegasus_version,
        force=force,
        db_type=db_type,
        props=props,
        verbose=verbose,
        print_version=print_version,
    )


def url_by_submitdir(
    submit_dir, db_type, config_properties=None, top_dir=None, cl_properties=None
):
    """Get URL from the submit directory"""
    if not submit_dir:
        raise ConnectionError(
            "A submit directory should be provided with the type parameter.",
            db_type=db_type,
        )
    if not db_type:
        raise ConnectionError(
            "A type should be provided with the property file.", db_type=db_type
        )

    # From the submit dir, we need the wf_uuid
    # Getting values from the submit_dir braindump file
    top_level_wf_params = _parse_top_level_wf_params(submit_dir, top_dir)

    # Get the location of the properties file from braindump
    top_level_prop_file = None

    # Get properties tag from braindump
    if "properties" in top_level_wf_params:
        top_level_prop_file = top_level_wf_params["properties"]
        # Create the full path by using the submit_dir key from braindump
        if "submit_dir" in top_level_wf_params:
            top_level_prop_file = os.path.join(
                top_level_wf_params["submit_dir"], top_level_prop_file
            )

    return url_by_properties(
        config_properties,
        db_type,
        submit_dir,
        top_dir=top_dir,
        rundir_properties=top_level_prop_file,
        cl_properties=cl_properties,
    )


def url_by_properties(
    config_properties,
    db_type,
    submit_dir=None,
    top_dir=None,
    rundir_properties=None,
    cl_properties=None,
    props=None,
):
    """Get URL from the property file"""
    # Validate parameters
    if not db_type:
        raise ConnectionError(
            "A type should be provided with the property file.", db_type=db_type
        )

    # Parse, and process properties
    if not props:
        props = properties.Properties()
        props.new(config_file=config_properties, rundir_propfile=rundir_properties)
        _merge_properties(props, cl_properties)

    if db_type.upper() == DBType.JDBCRC:
        dburi = _get_jdbcrc_uri(props)
    elif db_type.upper() == DBType.MASTER:
        dburi = _get_master_uri(props)
    elif db_type.upper() == DBType.WORKFLOW:
        dburi = _get_workflow_uri(props, submit_dir, top_dir)
    else:
        raise ConnectionError(f"Invalid database type '{db_type}'.", db_type=db_type)

    if dburi:
        log.debug(f"Using database: {dburi}")
        return dburi

    raise ConnectionError("Unable to find a database URI to connect.", db_type=db_type)


def get_wf_uuid(submit_dir):
    # From the submit dir, we need the wf_uuid
    # Getting values from the submit_dir braindump file
    top_level_wf_params = utils.slurp_braindb(submit_dir)

    # Return if we cannot parse the braindump.yml file
    if not top_level_wf_params:
        log.error(f"Unable to process braindump.yml in {submit_dir}")
        return None

    # Get wf_uuid for this workflow
    wf_uuid = None
    if "wf_uuid" in top_level_wf_params:
        wf_uuid = top_level_wf_params["wf_uuid"]
    else:
        log.error("workflow id cannot be found in the braindump.yml ")
        return None

    return wf_uuid


def connect_to_master_db(user=None):
    """Connect to 'user's master database"""

    if user is None:
        user = getpass.getuser()

    u = users.get_user_by_username(user)

    dburi = u.get_master_db_url()

    return connect(dburi)


# -------------------------------------------------------------------


# This turns on foreign keys for SQLite3 connections
@event.listens_for(Engine, "connect")
def _set_sqlite_pragma(conn, record):
    if isinstance(conn, SQLite3Connection):
        log.debug("Turning on foreign keys")
        cursor = conn.cursor()
        cursor.execute("PRAGMA foreign_keys=ON;")
        cursor.close()


def _merge_properties(props, cl_properties):
    if cl_properties:
        for property in cl_properties:
            if "=" not in property:
                raise ConnectionError(f"Malformed property: {property}")
            key, value = property.split("=")
            props.property(key, val=value)


def _get_jdbcrc_uri(props=None):
    """Get JDBCRC URI from properties"""
    if props:
        replica_catalog = props.property("pegasus.catalog.replica")
        if not replica_catalog:
            raise ConnectionError("'pegasus.catalog.replica' property not set.")

        if replica_catalog.upper() != DBType.JDBCRC:
            return None

        rc_info = {
            "driver": props.property("pegasus.catalog.replica.db.driver"),
            "url": props.property(PROP_CATALOG_REPLICA_DB_URL),
            "user": props.property("pegasus.catalog.replica.db.user"),
            "password": props.property("pegasus.catalog.replica.db.password"),
        }

        url = rc_info["url"]
        if not url:
            raise ConnectionError(f"'{PROP_CATALOG_REPLICA_DB_URL}' property not set.")
        url = _parse_jdbc_uri(url)
        o = urlparse(url)
        host = o.netloc
        database = o.path.replace("/", "")

        driver = rc_info["driver"]
        if not driver:
            raise ConnectionError(
                "'pegasus.catalog.replica.db.driver' property not set."
            )

        if driver.lower() == "mysql":
            return (
                "mysql://"
                + rc_info["user"]
                + ":"
                + rc_info["password"]
                + "@"
                + host
                + "/"
                + database
            )

        if driver.lower() == "sqlite":
            if "sqlite:" in url:
                return url
            connString = os.path.join(host, "workflow.db")
            return "sqlite:///" + connString

        if driver.lower() == "postgresql":
            return (
                "postgresql://"
                + rc_info["user"]
                + ":"
                + rc_info["password"]
                + "@"
                + host
                + "/"
                + database
            )

        log.debug(f"Invalid JDBCRC driver: {rc_info['driver']}")
    return None


def _get_master_uri(props=None):
    """Get MASTER URI"""
    if props:
        dburi = props.property(PROP_CATALOG_MASTER_URL)
        if dburi:
            return dburi
        dburi = props.property(PROP_DASHBOARD_OUTPUT)
        if dburi:
            return dburi

    homedir = os.getenv("HOME", None)
    if homedir is None:
        raise ConnectionError(
            f"Environment variable HOME not defined, set {PROP_DASHBOARD_OUTPUT} property to point to the Dashboard database."
        )

    dir = os.path.join(homedir, ".pegasus")

    # check for writability and create directory if required
    if not os.path.isdir(dir):
        try:
            os.mkdir(dir, 0o755)
        except OSError:
            raise ConnectionError(f"Unable to create directory: {dir}")
    elif not os.access(dir, os.W_OK):
        log.warning(f"Unable to write to directory: {dir}")
        return None

    # Don't touch a missing file: an empty file is not a usable database.
    # connect(create=True) creates it (mode 0600, see _check_db_permissions);
    # readers get a "does not exist" error instead.
    filename = os.path.join(dir, "workflow.db")
    if os.access(filename, os.F_OK) and not os.access(filename, os.W_OK):
        log.warning(f"No read access for file: {filename}")
        return None

    return "sqlite:///" + filename


def _get_workflow_uri(props=None, submit_dir=None, top_dir=None):
    """Get WORKFLOW URI"""
    if props:
        dburi = props.property(PROP_CATALOG_WORKFLOW_URL)
        if dburi:
            return dburi
        dburi = props.property(PROP_MONITORD_OUTPUT)
        if dburi:
            return dburi

    top_level_wf_params = None
    if submit_dir or top_dir:
        # From the submit dir, we need the wf_uuid
        # Getting values from the submit_dir braindump file
        top_level_wf_params = _parse_top_level_wf_params(submit_dir, top_dir)

    if not top_level_wf_params:
        return None

    # The default case is a .stampede.db file with the dag name as base
    dag_file_name = ""
    if "dag" in top_level_wf_params:
        dag_file_name = top_level_wf_params["dag"]
    else:
        raise ConnectionError("DAG file name cannot be found in the braindump.yml.")

    # Create the sqlite db url
    dag_file_name = os.path.basename(dag_file_name)
    output_db_file = os.path.join(
        top_level_wf_params["submit_dir"],
        dag_file_name[: dag_file_name.find(".dag")] + ".stampede.db",
    )

    # if path does not exist, fallback on the submit_dir if provided
    if not os.path.exists(output_db_file) and submit_dir:
        output_db_file = os.path.join(
            submit_dir, dag_file_name[: dag_file_name.find(".dag")] + ".stampede.db"
        )

    return "sqlite:///" + output_db_file


def _parse_jdbc_uri(dburi):
    if dburi:
        if dburi.startswith("jdbc:"):
            dburi = dburi.replace("jdbc:", "")
            if dburi.startswith("sqlite:"):
                dburi = dburi.replace("sqlite:", "sqlite:///")
    return dburi


def _validate(dburi):
    try:
        if dburi:
            if dburi.startswith("postgresql:"):
                import psycopg2  # noqa: F401
            if dburi.startswith("mysql:"):
                import pymysql

                pymysql.install_as_MySQLdb()

    except ImportError as e:
        raise ConnectionError(f"Missing Python module: {e} ({dburi})")


def _sqlite_file_path(dburi):
    """Return the file path of an on-disk SQLite URI, or None for any other URI
    (non-SQLite, in-memory, or ``file:`` URIs with ``uri=true``)."""
    if not isinstance(dburi, str):
        return None
    try:
        url = make_url(dburi)
    except exc.ArgumentError:
        return None
    if url.get_backend_name() != "sqlite":
        return None
    path = url.database
    if not path or path == ":memory:" or "uri" in url.query or "mode" in url.query:
        return None
    return path


def _check_db_exists(dburi, pegasus_version=None, db_type=None):
    """
    Refuse to open a missing or empty SQLite file without create=True.

    SQLite creates a missing file on connect, which would leave an empty,
    schema-less database behind that every later reader fails on.
    """
    path = _sqlite_file_path(dburi)
    if path is None:
        return

    if not os.path.exists(path):
        problem = "Database does not exist"
    elif os.path.isfile(path) and os.path.getsize(path) == 0:
        problem = "Database is empty (not initialized)"
    else:
        return

    raise ConnectionError(
        f"{problem}: {path}. Create it with: pegasus-db-admin create {dburi}",
        given_version=pegasus_version,
        db_type=db_type,
    )


def _check_db_permissions(dburi, db_type, mask=None):
    if urlparse(dburi).scheme == "sqlite" and dburi.lower() != "sqlite://":
        path = urlparse(dburi).path[1:]
        if db_type == DBType.MASTER or path == os.path.expanduser(
            "~/.pegasus/workflow.db"
        ):
            # the master DB holds the user's workflow history: owner-only
            os.chmod(path, 0o600)
        elif db_type == DBType.WORKFLOW:
            os.chmod(path, 0o744)

        if mask:
            os.chmod(path, mask)


def _parse_props(dburi, props, db_type=None, connect_args=None):
    """

    :param db:
    :param props:
    :param db_type:
    :return:
    """
    if not connect_args:
        connect_args = {}

    if props and dburi.lower().startswith("sqlite") and db_type:
        if DBKey.TIMEOUT not in connect_args:
            try:
                timeout = None
                if db_type == DBType.MASTER:
                    timeout = _get_timeout_property(
                        props,
                        PROP_CATALOG_MASTER_TIMEOUT,
                        PROP_CATALOG_MASTER_DB_TIMEOUT,
                    )
                elif db_type == DBType.WORKFLOW:
                    timeout = _get_timeout_property(
                        props,
                        PROP_CATALOG_WORKFLOW_TIMEOUT,
                        PROP_CATALOG_WORKFLOW_DB_TIMEOUT,
                    )
                elif db_type == DBType.JDBCRC:
                    timeout = _get_timeout_property(
                        props,
                        PROP_CATALOG_REPLICA_TIMEOUT,
                        PROP_CATALOG_REPLICA_DB_TIMEOUT,
                    )
                if not timeout:
                    timeout = _get_timeout_property(
                        props, PROP_CATALOG_ALL_TIMEOUT, PROP_CATALOG_ALL_DB_TIMEOUT
                    )

                if timeout:
                    connect_args[DBKey.TIMEOUT] = timeout

            except ValueError as e:
                raise ConnectionError(
                    f"Timeout properties should be set in seconds: {e} ({dburi})",
                    db_type=db_type,
                )

    return connect_args


def _get_timeout_property(props, prop_name1, prop_name2):
    """

    :param props:
    :param prop_name1:
    :param prop_name2:
    :return:
    """
    if props.property(prop_name1):
        return int(props.property(prop_name1))

    if props.property(prop_name2):
        return int(props.property(prop_name2))

    return None


def _parse_top_level_wf_params(submit_dir, top_dir):
    """
    Parse the top level workflow parameters.
    :param submit_dir: path of the directory
    :param top_dir: path to the workflow top directory
    :return: top level workflow parameters
    """
    dir = submit_dir
    if top_dir:
        dir = top_dir

    top_level_wf_params = utils.slurp_braindb(dir)

    # Return if we cannot parse the braindump.yml file
    if not top_level_wf_params:
        raise ConnectionError(f"File 'braindump.yml' not found in {dir}.")

    if top_level_wf_params["root_wf_uuid"] == top_level_wf_params["wf_uuid"]:
        return top_level_wf_params

    while True:
        dir = os.path.abspath(os.path.join(os.path.abspath(dir), ".."))
        if dir == os.path.realpath("/.."):
            top_level_wf_params = None
            break

        top_level_wf_params = utils.slurp_braindb(dir)
        if (
            top_level_wf_params
            and top_level_wf_params["root_wf_uuid"] == top_level_wf_params["wf_uuid"]
        ):
            break

    if not top_level_wf_params:
        raise ConnectionError("Unable to find file 'braindump.yml' in parent folders.")

    return top_level_wf_params


def _backup_db(dburi):
    """
    Create a copy of the database (SQLite).
    :param dburi: DB URI
    """
    mask = None
    if urlparse(dburi).scheme == "sqlite":
        db_path = urlparse(dburi).path[1:]
        if os.path.isfile(db_path):
            log.info(f"Rotating sqlite db file {db_path}")
            mask = os.stat(db_path)[ST_MODE]
            rotated_backup_file = utils.rotate_log_file(db_path)
            log.info(f"Rotated sqlite db file to {rotated_backup_file}")

            if rotated_backup_file:
                # GH-2134 truncate one previous backup if it exists
                _truncate_previous_backup_file(rotated_backup_file, db_path)
            else:
                log.error(f"Database was not rotated {db_path}")

    return mask


def _truncate_previous_backup_file(backup_file, prefix):
    """
    Truncates the previous backed up file to zero bytes to ensure
    filesystem does not get clogged up on multiple restarts.

    :param backup_file:
    :param prefix:
    :return:
    """
    backup_number = utils.get_backup_number(backup_file, prefix)
    log.debug(f"backup number determined is {backup_number} backup file {backup_file}")
    if backup_number > 0:
        # we want to keep only one backup if current backup is
        # stampede*.db.001 then we zero out the one previous stampede*db.000
        file_to_truncate = utils.get_backedup_file(prefix, backup_number - 1)
        if file_to_truncate:
            utils.truncate_file(file_to_truncate)
            log.info(f"Truncated db file  {file_to_truncate} to 0 bytes")
        else:
            log.error(
                f"Unable to determine backup file to truncate for prefix {prefix} with suffix {backup_number - 1}"
            )


def _db_is_file(dburi):
    if urlparse(dburi).scheme == "sqlite":
        db_path = urlparse(dburi).path[1:]
        return os.path.isfile(db_path)
    return True
