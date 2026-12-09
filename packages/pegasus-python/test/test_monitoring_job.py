"""Tests for how monitord's Job picks the host a job ran on.

A PegasusLite job logs "Executing on host <name> IP=<addr>" to its stderr, and
each kickstart invocation record carries a ``hostaddr`` plus, only when that
address has reverse DNS, a ``hostname``. See GH-2282.
"""

import logging

import pytest

from Pegasus.monitoring.job import Job

PLITE_HOST = "82472384-node1.novalocal"
PLITE_IP = "10.30.6.155"
KS_HOST = "services-marketplace.example.net"
KS_IP = "23.134.233.66"


@pytest.fixture(autouse=True)
def _install_trace_level():
    """Pegasus adds a custom TRACE log level at startup (utils.configureLogging);
    Job calls logger.trace(). Install it for bare pytest runs."""
    cls = logging.getLoggerClass()
    if not hasattr(cls, "trace"):

        def trace(self, message, *args, **kwargs):
            pass

        cls.trace = trace
        yield
        del cls.trace
    else:
        yield


def make_job(tmp_path, stderr=None):
    """A Job whose .err file holds ``stderr`` and has already been read."""
    job = Job("wf-uuid", "job_ID0000001", str(tmp_path), 1)
    if stderr is not None:
        job._error_file = "job_ID0000001.err"
        (tmp_path / "job_ID0000001.err").write_text(stderr)
        job.read_job_error_file()
    return job


def plite_stderr(host=PLITE_HOST, ip=PLITE_IP):
    line = f"Executing on host {host}"
    if ip is not None:
        line += f" IP={ip}"
    return f"PegasusLite: version 6.0.0\n{line}\nsome job output\n"


def invocation(hostname=None, hostaddr=KS_IP):
    record = {"invocation": True, "transformation": "keg", "exitcode": 0}
    if hostaddr is not None:
        record["hostaddr"] = hostaddr
    if hostname is not None:
        record["hostname"] = hostname
    return record


def test_pegasuslite_host_used_when_kickstart_has_no_hostname(tmp_path):
    # GH-2282: no reverse DNS for kickstart's address, so no hostname key
    job = make_job(tmp_path, plite_stderr())
    record = invocation(hostname=None)

    assert job.extract_job_info([record]) is True

    assert record["hostname"] == PLITE_HOST
    assert record["hostaddr"] == PLITE_IP
    assert job._host_id == PLITE_HOST
    assert job._invocation_events[0]["hostname"] == PLITE_HOST
    assert job._invocation_events[0]["hostaddr"] == PLITE_IP


def test_pegasuslite_host_without_ip_keeps_kickstart_address(tmp_path):
    # 4.9 PegasusLite logged no IP; the host table needs one, so keep kickstart's
    job = make_job(tmp_path, plite_stderr(ip=None))
    record = invocation(hostname=None)

    job.extract_job_info([record])

    assert record["hostname"] == PLITE_HOST
    assert record["hostaddr"] == KS_IP


def test_pegasuslite_host_used_when_kickstart_has_no_address(tmp_path):
    job = make_job(tmp_path, plite_stderr())
    record = invocation(hostname=None, hostaddr=None)

    job.extract_job_info([record])

    assert record["hostname"] == PLITE_HOST
    assert record["hostaddr"] == PLITE_IP


def test_pegasuslite_host_applied_to_every_record_of_clustered_job(tmp_path):
    job = make_job(tmp_path, plite_stderr())
    records = [invocation(hostname=None), invocation(hostname=None)]

    job.extract_job_info(records)

    assert [r["hostname"] for r in records] == [PLITE_HOST, PLITE_HOST]
    assert [r["hostaddr"] for r in records] == [PLITE_IP, PLITE_IP]


def test_pegasuslite_host_preferred_over_kickstart_hostname(tmp_path):
    # PM-1355 / PM-1488 behaviour, unchanged by GH-2282
    job = make_job(tmp_path, plite_stderr())
    record = invocation(hostname=KS_HOST)

    job.extract_job_info([record])

    assert record["hostname"] == PLITE_HOST
    assert record["hostaddr"] == PLITE_IP
    assert job._host_id == PLITE_HOST


def test_kickstart_hostname_used_without_pegasuslite(tmp_path):
    job = make_job(tmp_path)
    record = invocation(hostname=KS_HOST)

    job.extract_job_info([record])

    assert record["hostname"] == KS_HOST
    assert record["hostaddr"] == KS_IP
    assert job._host_id == KS_HOST


def test_no_hostname_from_either_source_leaves_record_untouched(tmp_path):
    # monitord then stores the host as "unknown"
    job = make_job(tmp_path, "some job output, not from PegasusLite\n")
    record = invocation(hostname=None)

    job.extract_job_info([record])

    assert "hostname" not in record
    assert record["hostaddr"] == KS_IP
    assert job._host_id is None


def test_pegasuslite_host_not_added_to_multipart_records(tmp_path):
    # multipart records share the .out file with invocation records; a
    # hostname on one collides with the job's own in the composite event
    job = make_job(tmp_path, plite_stderr())
    multipart = {"multipart": True, "transfer_attempts": [{"src_url": "a"}]}
    record = invocation(hostname=None)

    job.extract_job_info([multipart, record])

    assert multipart == {"multipart": True, "transfer_attempts": [{"src_url": "a"}]}
    assert record["hostname"] == PLITE_HOST

    composite = job.create_composite_job_event({})
    assert composite["hostname"] == PLITE_HOST
    assert composite["transfer_attempts"] == [{"src_url": "a"}]
    assert composite["invocations"][0]["hostname"] == PLITE_HOST
