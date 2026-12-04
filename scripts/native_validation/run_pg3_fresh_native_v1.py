"""Validate source58 PG3 cases in disposable native custody."""

from __future__ import annotations

import argparse
import ctypes
import hashlib
import json
import os
import re
import select
import signal
import socket
import stat
import subprocess
import sys
import xml.etree.ElementTree as etree
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
MODULE = "scripts/native_validation/run_pg3_fresh_native_v1.py"
TEST = "tests/integration/test_retained0017_owner_upgrade_0055_v1_pg.py"
CASE = "test_actual0017_upgrade0055_genuine_outer_rehearsal_commit_and_two_readbacks"
NODE = f"{TEST}::{CASE}"
STOP_TEST = "tests/integration/test_retained0055_negative_stop_v1_pg.py"
STOP_CASE = (
    "test_actual0055_negative_stop_preserves_rows_reasons_counters_and_one_uuid_journal"
)
STOP_NODE = f"{STOP_TEST}::{STOP_CASE}"
SCHEMA = "ctcc.current0058.pg3_native_component.v1"
LAB_HOST = "ctcc-pg3-lab"
NAMESPACES = ("mnt", "net", "ipc", "pid", "uts")
MAX_JUNIT = 32768
MAX_ARCHIVE = 128 * 1024 * 1024
WORK = Path("/root/work")
INPUTS = WORK / "fresh-inputs"
OUTPUT = WORK / "ctcc-native-validation"
PG = Path("/root/ctcc-ci-pg17-f02121de-a07a7048-20261121/rootfs")
PYTHON = Path("/root/ctcc-ci-python312-2f17-1aeb49a7-20261121/rootfs")
PROVIDER = PYTHON.parent / "MAINTENANCE_VENDOR_LOCATOR_PRIVATE.json"
ELF_SHA = "0e6475dfda68a9b2d93501449fc47593ca169010e8f4881577b97463fd0c1263"
VENDOR_SHA = "f2864cee254e795416117789eda90fd97d6d3c9492fde7090737d08f34a3ae28"
PHASE = "admission"
RESULT_KEYS = {
    "schema",
    "status",
    "origin",
    "database_head",
    "migration_performed",
    "source17_bootstrap_catalog_verified",
    "rehearsal_rolled_back_verified",
    "cold_source_unchanged_verified",
    "distinct_working_copy_verified",
    "owned_server_fast_shutdown_verified",
    "emergency_stop",
    "restart_latch_required",
    "armed",
    "preserved_backup_lineage_verified",
    "schema_upgrade_authorized",
    "account_complete",
    "execution_authority",
    "independent_readbacks",
    "commit_attempts",
    "preserved_pg_inputs_read",
    "control_revision",
    "exchange_flat",
    "row_encoding",
    "cold_manifest_sha256",
    "origin_sha256",
    "system_identifier_sha256",
    "before_sha256",
    "after_sha256",
}
PYTEST_PROGRAM = """
import os
import sys
sys.path.insert(0, '/run/subject')
os.chdir('/run/subject')
from scripts import retained_pg_bootstrap_custody_v1 as custody
custody._linux()
if custody._current_executable_sha() != custody.PYTHON_ELF_SHA256:
    raise SystemExit(2)
custody._require_runtime_metadata_v1()
import pytest
raise SystemExit(pytest.main([
    '-p', 'no:cacheprovider', '-p', 'pytest_asyncio.plugin',
    '-o', 'addopts=', '-o', 'junit_logging=no', '-o', 'junit_log_passing_tests=false',
    '-o', 'junit_family=xunit2', '--rootdir=/run/subject', '--no-header', '--maxfail=1',
    '--junitxml=/run/result/positive.xml', '--basetemp=/run/tmp/pytest-private',
    '-q', '-s', sys.argv[1],
]))
"""


class NativeComponentRefused(ValueError):
    """The exact source, local custody, or verified result was refused."""


def need(condition):
    if not condition:
        raise NativeComponentRefused("pg3_fresh_native_component_refused") from None


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def canonical(value):
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
    ).encode("ascii")


def _protocol():
    if str(ROOT) not in sys.path:
        sys.path.insert(0, str(ROOT))
    from scripts.native_validation import prepare_pg3_fresh_native_v1 as protocol

    need(
        Path(protocol.__file__)
        == ROOT / "scripts/native_validation/prepare_pg3_fresh_native_v1.py"
    )
    return protocol


def parse_args(argv):
    parser = argparse.ArgumentParser(allow_abbrev=False)
    for key in ("archive", "fresh-request", "output"):
        parser.add_argument("--" + key, type=Path, required=True)
    for key in (
        "archive-sha256",
        "commit",
        "tree",
        "manifest-sha256",
        "run-id",
        "run-attempt",
    ):
        parser.add_argument("--" + key, required=True)
    parser.add_argument(
        "--lane", choices=tuple(_protocol().lane_contracts()), default="migration"
    )
    args = parser.parse_args(argv)
    args.source = {
        "commit": args.commit,
        "tree": args.tree,
        "archive": args.archive_sha256,
        "manifest": args.manifest_sha256,
    }
    for key, value in args.source.items():
        width = 40 if key in ("commit", "tree") else 64
        need(re.fullmatch(f"[0-9a-f]{{{width}}}", value) is not None)
    need(
        all(
            re.fullmatch(r"[1-9][0-9]{0,31}", item) is not None
            for item in (args.run_id, args.run_attempt)
        )
    )
    need(args.archive == INPUTS / "subject.tar")
    need(args.fresh_request == INPUTS / "fresh-request.private.json")
    need(args.output == OUTPUT)
    return args


def unshare_child():
    old = tuple(os.readlink(f"/proc/self/ns/{kind}") for kind in NAMESPACES)
    owner = os.pidfd_open(os.getpid())
    libc = ctypes.CDLL(None, use_errno=True)
    libc.unshare.argtypes = [ctypes.c_int]
    libc.mount.argtypes = [
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_ulong,
        ctypes.c_char_p,
    ]
    libc.prctl.argtypes = [
        ctypes.c_int,
        ctypes.c_ulong,
        ctypes.c_ulong,
        ctypes.c_ulong,
        ctypes.c_ulong,
    ]
    libc.sethostname.argtypes = [ctypes.c_char_p, ctypes.c_size_t]
    need(
        libc.unshare(0x00020000 | 0x04000000 | 0x08000000 | 0x20000000 | 0x40000000)
        == 0
    )
    need(libc.mount(None, b"/", None, 16384 | 262144, None) == 0)
    child = os.fork()
    if child != 0:
        os.close(owner)
        return child
    try:
        need(libc.prctl(1, signal.SIGKILL, 0, 0, 0) == 0)
        need(not select.select([owner], [], [], 0)[0])
    finally:
        os.close(owner)
    need(libc.mount(b"proc", b"/proc", b"proc", 2 | 4 | 8, None) == 0)
    current = tuple(os.readlink(f"/proc/self/ns/{kind}") for kind in NAMESPACES)
    need(
        os.getpid() == 1
        and all(before != after for before, after in zip(old, current, strict=True))
    )
    need(libc.sethostname(LAB_HOST.encode("ascii"), len(LAB_HOST)) == 0)
    need(socket.gethostname() == LAB_HOST and socket.if_nameindex() == [(1, "lo")])
    need(Path("/proc/self/task/1/children").read_bytes().strip() == b"")
    return 0


def inside_root(source, rootfs):
    need(source.is_absolute() and len(source.parts) >= 3 and source.parts[1] == "root")
    need(source.resolve(strict=True) == source)
    return rootfs.joinpath(*source.parts[1:])


def alias(custody, source, rootfs, *, readonly):
    target = inside_root(source, rootfs)
    target.parent.mkdir(mode=0o700, exist_ok=True, parents=True)
    if source.is_dir():
        target.mkdir(mode=0o700)
    else:
        need(source.is_file())
        target.touch(mode=0o600, exist_ok=False)
    if readonly:
        custody._readonly_bind(source, target)
    else:
        custody._mount(source, target, None, 4096)
    need(os.path.samestat(source.stat(), target.stat()))


def verify_junit(raw, *, normal_stop=False, node=None):
    need(type(normal_stop) is bool)
    need(type(raw) is bytes and 0 < len(raw) <= MAX_JUNIT)
    need(b"<!DOCTYPE" not in raw.upper() and b"<!ENTITY" not in raw.upper())
    root = etree.fromstring(raw)
    need(
        root.tag == "testsuites"
        and root.attrib == {"name": "pytest tests"}
        and len(root) == 1
    )
    suite = root[0]
    need(
        suite.tag == "testsuite"
        and len(suite) == 1
        and suite.get("hostname") == LAB_HOST
    )
    need(
        set(suite.attrib)
        == {
            "name",
            "errors",
            "failures",
            "skipped",
            "tests",
            "time",
            "timestamp",
            "hostname",
        }
    )
    need(suite.get("name") == "pytest")
    for key, expected in (
        ("tests", "1"),
        ("errors", "0"),
        ("failures", "0"),
        ("skipped", "0"),
    ):
        need(suite.get(key) == expected)
    case = suite[0]
    need(
        case.tag == "testcase"
        and not len(case)
        and set(case.attrib) == {"name", "classname", "time"}
    )
    need(
        not any(
            (node.text or "").strip() or (node.tail or "").strip()
            for node in (root, suite, case)
        )
    )
    if node is None:
        node = STOP_NODE if normal_stop else NODE
    need(type(node) is str and node.count("::") == 1)
    test_file, test_name = node.split("::")
    need(
        case.get("name") == test_name
        and case.get("classname") == test_file.removesuffix(".py").replace("/", ".")
    )


def check_inputs(custody, args, *, normal_stop):
    custody._private_parent(INPUTS)
    need(args.archive == args.archive.resolve(strict=True))
    need(args.fresh_request == args.fresh_request.resolve(strict=True))
    need(not os.path.lexists(OUTPUT))
    need(
        {path.name for path in INPUTS.iterdir()}
        == {
            "subject.tar",
            "pg-inventory.json",
            "python-inventory.json",
            "ca.pem",
            "server.pem",
            "server.key",
            "fresh-request.private.json",
            "operations",
        }
    )
    schema = (
        custody._FRESH_STOP_REQUEST_SCHEMA
        if normal_stop
        else custody._FRESH_REQUEST_SCHEMA
    )
    request, files, source = custody._read_fresh_request(
        args.fresh_request, expected_schema=schema
    )
    need(custody._private_bytes(args.fresh_request, 65536) == canonical(request))
    need(source == args.source)
    expected = {
        "pg_rootfs": str(PG),
        "pg_inventory_file": str(INPUTS / "pg-inventory.json"),
        "python_rootfs": str(PYTHON),
        "python_inventory_file": str(INPUTS / "python-inventory.json"),
        "private_output_parent": str(INPUTS / "operations"),
        "ca_certificate_file": str(INPUTS / "ca.pem"),
        "server_certificate_file": str(INPUTS / "server.pem"),
        "server_private_key_file": str(INPUTS / "server.key"),
        "runtime_provider_file": str(PROVIDER),
        "source_archive_file": str(args.archive),
    }
    need(request["resources"] == expected)
    operations = INPUTS / "operations"
    custody._private_parent(operations)
    need(not any(operations.iterdir()))
    return files, operations


def extract_subject(custody, manifest, args, outer, *, normal_stop):
    raw = custody._private_bytes(
        args.archive, MAX_ARCHIVE, expected=args.archive_sha256
    )
    subject = outer / "subject"
    members = custody._extract_source(raw, args.source, subject)
    for name in (
        MODULE,
        "scripts/retained_pg_bootstrap_custody_v1.py",
        "scripts/manifest.py",
        _protocol().SELECTOR,
        "scripts/native_validation/prepare_pg3_fresh_native_v1.py",
    ):
        need(members[name][0] == custody._bounded_regular(ROOT / name, 262144))
    need("tests/retained_custody_fresh_resource_v1.py" in members)
    if normal_stop:
        need(
            STOP_TEST in members
            and "tests/retained_custody_fresh_stop_resource_v1.py" in members
        )
    else:
        need(TEST in members)
    if args.lane in _protocol().FAULT_EXPECTED:
        module = (
            "tests/native_pg3_stop_faults_v1.py"
            if normal_stop
            else "tests/native_pg3_migration_faults_v1.py"
        )
        need({"tests/native_pg3_fault_driver_v1.py", module} <= members.keys())
    entries = manifest.read_manifest(subject / "MANIFEST.sha256")
    need(set(entries) == set(members) - {"MANIFEST.sha256"})
    need(
        all(
            manifest.canonical_digest(subject / name) == digest
            for name, digest in entries.items()
        )
    )
    return subject


def measured_vendor(custody, files):
    raw = custody._private_bytes(PROVIDER, 16384)
    _locator, venv, tree_manifest = custody._checked_provider_locator(raw)
    origin = venv.parents[1]
    need(origin.parent == Path("/root"))
    need(re.fullmatch(r"ctcc-python-vendor41-[a-f0-9]{32}", origin.name) is not None)
    observed, inventory, provider_sha = custody._require_runtime_provider(files)
    need(observed == venv and sha(inventory) == VENDOR_SHA and provider_sha == sha(raw))
    need(
        custody.PYTHON_ELF_SHA256 == ELF_SHA
        and custody.VENDOR_TREE_SHA256 == VENDOR_SHA
    )
    need(
        sha(custody._bounded_regular(venv / "bin/python", 64 * 1024 * 1024)) == ELF_SHA
    )
    return venv, tree_manifest


def prepare_chroot(
    custody, outer, subject, request_file, operations, venv, tree_manifest
):
    rootfs, runtime = outer / "rootfs", outer / "runtime"
    rootfs.mkdir(mode=0o700)
    runtime.mkdir(mode=0o700)
    for name in ("venv", "subject", "tmp", "result"):
        (runtime / name).mkdir(mode=0o700)
    custody._readonly_bind(PYTHON, rootfs)
    custody._mount("tmpfs", rootfs / "root", "tmpfs", 2 | 4 | 8, "mode=0700,size=1m")
    custody._mount(runtime, rootfs / "run", None, 4096)
    custody._mount("proc", rootfs / "proc", "proc", 1 | 2 | 4 | 8)
    custody._mount("tmpfs", rootfs / "tmp", "tmpfs", 2 | 4 | 8, "mode=0700,size=4m")
    custody._mount("tmpfs", rootfs / "dev", "tmpfs", 2 | 8, "mode=0755,size=1m")
    for name, minor in (("null", 3), ("random", 8), ("urandom", 9)):
        device = rootfs / "dev" / name
        os.mknod(device, stat.S_IFCHR | 0o666, os.makedev(1, minor))
        os.chmod(device, 0o666)
    custody._readonly_bind(subject, rootfs / "run/subject")
    custody._readonly_bind(venv, rootfs / "run/venv")
    # Never bind the host /root or a parent of the admitted files and images.
    for path in (
        PG,
        PYTHON,
        PROVIDER,
        venv,
        tree_manifest,
        request_file,
        INPUTS / "subject.tar",
        INPUTS / "pg-inventory.json",
        INPUTS / "python-inventory.json",
        INPUTS / "ca.pem",
        INPUTS / "server.pem",
        INPUTS / "server.key",
    ):
        alias(custody, path, rootfs, readonly=True)
    alias(custody, operations, rootfs, readonly=False)
    for path, original in (
        (rootfs / "run/venv/bin/python", venv / "bin/python"),
        (rootfs / "run/subject", subject),
    ):
        need(os.path.samestat(path.stat(), original.stat()))
    return rootfs, runtime


def read_fresh_custody(custody, operations, *, normal_stop, lane):
    entries = list(operations.iterdir())
    need(len(entries) == 1 and not entries[0].is_symlink() and entries[0].is_dir())
    need(
        re.fullmatch(r"ctcc-preserved-supervisor-[a-f0-9]{32}", entries[0].name)
        is not None
    )
    raw = custody._private_bytes(entries[0] / "supervisor.stdout.private", 65536)
    need(custody._private_bytes(entries[0] / "supervisor.stderr.private", 8192) == b"")
    result = json.loads(raw)
    need(type(result) is dict and raw == canonical(result) + b"\n")
    if lane in _protocol().FAULT_EXPECTED:
        _protocol().verify_fault_receipt(result, lane)
    elif normal_stop:
        from tests import retained_custody_fresh_stop_resource_v1 as fixture

        fixture.assert_fresh_stop_acceptance_data_v1(result)
    else:
        from tests import retained_custody_fresh_resource_v1 as fixture

        need(set(result) == RESULT_KEYS)
        fixture.assert_fresh_acceptance_data_v1(result)
        need(result["before_sha256"] != result["after_sha256"])
    return raw


def publish(custody, args, junit, fresh, *, node):
    identity = {
        "schema": SCHEMA,
        "commit": args.commit,
        "tree": args.tree,
        "archive_sha256": args.archive_sha256,
        "manifest_sha256": args.manifest_sha256,
        "github_run_id": args.run_id,
        "github_run_attempt": args.run_attempt,
        "nodeid": node,
        "pytest_exitstatus": 0,
        "junit_sha256": sha(junit),
        "fresh_custody_sha256": sha(fresh),
        "python_elf_sha256": ELF_SHA,
        "vendor_tree_sha256": VENDOR_SHA,
        "execution_authority": False,
    }
    args.output.mkdir(mode=0o700)
    files = (
        ("junit.xml", junit),
        ("fresh-custody.json", fresh),
        ("identity.json", canonical(identity) + b"\n"),
    )
    for name, raw in files:
        path = args.output / name
        custody._write_private(path, raw)
        need(custody._private_bytes(path, 65536) == raw)


def run_case(args, *, node, normal_stop):
    """Exercise one fixed case and read back its JUnit and supervisor receipt."""
    global PHASE
    need(type(normal_stop) is bool)
    PHASE = "source_and_resources"
    sys.path.insert(0, str(ROOT))
    from scripts import manifest
    from scripts import retained_pg_bootstrap_custody_v1 as custody

    need(Path(custody.__file__) == ROOT / "scripts/retained_pg_bootstrap_custody_v1.py")
    files, operations = check_inputs(custody, args, normal_stop=normal_stop)
    outer = WORK / ("ctcc-pg3-worker-" + uuid4().hex)
    outer.mkdir(mode=0o700)
    subject = extract_subject(custody, manifest, args, outer, normal_stop=normal_stop)
    PHASE = "runtime"
    venv, tree_manifest = measured_vendor(custody, files)
    rootfs, runtime = prepare_chroot(
        custody, outer, subject, args.fresh_request, operations, venv, tree_manifest
    )
    PHASE = "pytest_node"
    parent = os.getpid()
    request_environment = (
        "CTCC_NATIVE_MAINTENANCE_FRESH_STOP_REQUEST"
        if normal_stop
        else "CTCC_NATIVE_MAINTENANCE_FRESH_REQUEST"
    )
    result = custody._run_image(
        [
            "/run/venv/bin/python",
            "-I",
            "-B",
            "-c",
            PYTEST_PROGRAM,
            node,
        ],
        {
            "preexec_fn": lambda: custody._supervisor_preexec(rootfs, parent),
            "env": custody._fixed_environment()
            | {
                request_environment: str(args.fresh_request),
                "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1",
                "TMPDIR": "/run/tmp",
            }
            | (
                {"CTCC_PG3_FAULT_LANE": args.lane}
                if args.lane in _protocol().FAULT_EXPECTED
                else {}
            ),
            "stdin": subprocess.DEVNULL,
            "close_fds": True,
        },
        1480 if normal_stop else 900,
    )
    if result.returncode != 0 and len(result.stdout) <= 65536:
        traces = [
            trace
            for line in result.stdout.splitlines()
            if (trace := _protocol().validated_fault_trace(line, lane=args.lane))
            is not None
        ]
        if len(traces) == 1:
            print(traces[0], flush=True)
    need(
        result.returncode == 0 and len(result.stdout) <= 65536 and result.stderr == b""
    )
    PHASE = "same_run_readback"
    junit = custody._bounded_regular(runtime / "result/positive.xml", MAX_JUNIT)
    verify_junit(junit, node=node)
    fresh = read_fresh_custody(
        custody, operations, normal_stop=normal_stop, lane=args.lane
    )
    need(Path("/proc/self/task/1/children").read_bytes().strip() == b"")
    return junit, fresh


def run_worker(args):
    global PHASE
    protocol = _protocol()
    node, schema = protocol.lane_contracts()[args.lane]
    junit, fresh = run_case(
        args, node=node, normal_stop=schema == protocol.STOP_REQUEST
    )
    from scripts import retained_pg_bootstrap_custody_v1 as custody

    PHASE = "publication"
    publish(custody, args, junit, fresh, node=node)
    print("PG3_NATIVE_FRESH_COMPONENT_PASS", flush=True)
    return 0


def main(argv=None):
    global PHASE
    try:
        need(
            sys.platform == "linux"
            and os.getuid() == os.geteuid() == os.getgid() == os.getegid() == 0
        )
        need(
            sys.flags.isolated
            == sys.flags.no_site
            == sys.flags.dont_write_bytecode
            == 1
        )
        os.umask(0o077)
        args = parse_args(argv)
        PHASE = "namespace"
        child = unshare_child()
        if child == 0:
            return run_worker(args)
        _, status = os.waitpid(child, 0)
        if os.WIFEXITED(status):
            return os.WEXITSTATUS(status)
        PHASE = "isolated_child"
        need(False)
    except (Exception, KeyboardInterrupt):  # noqa: BLE001 - Worker publishes only fixed redacted diagnostics.
        print(f"PG3_NATIVE_FRESH_COMPONENT_REFUSED:{PHASE}", flush=True)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
