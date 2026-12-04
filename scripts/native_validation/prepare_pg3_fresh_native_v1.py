"""Admit the pinned public N537 inputs and publish a disposable PG3 proof."""

import argparse
import ast
import base64
import gzip
import hashlib
import io
import json
import os
import re
import stat
import subprocess
import tarfile
import xml.etree.ElementTree as etree
from pathlib import Path

HERE = Path(__file__).resolve().parent
SELECTOR = "scripts/current0058_collection_v1.py"
INPUTS = HERE / "prepare_pg3_fresh_native_v1.inputs"
PG = "N397-validation-wsl-pg-authenticity-20261121"
PY = "N434-pinned-linux-python-runtime-20261121"
DIFFIDS = "PINNED_OCI_ALL_DIFFIDS_VERIFIED.json"
CHAIN = "PINNED_OCI_COMPRESSED_CHAIN_VERIFIED.json"
INVENTORY = "PINNED_OCI_VIRTUAL_ROOTFS_INVENTORY.json"
VENDOR_INPUTS = "OFFLINE_DEPENDENCY_INPUTS_VERIFIED_V1.json"
OCI_RECEIPT = "PINNED_PUBLIC_OCI_COMPRESSED_BLOBS_VERIFIED.json"
WHEEL_RECEIPT = "pinned-wheels-receipt.json"
PUBLIC_INPUT_SCHEMA = "ctcc.hosted.native_pg3_public_inputs.v1"
MAX_PUBLIC_INPUT_BYTES = 256 * 1024 * 1024
WHEELS = Path("dependency-lock-tzdata/linux-wheels")
LOCK_DIR = Path("validation-results/n330runtime58/requirements")
METADATA = "validation-linux-py312.json"
LOCK = "validation-linux-py312.lock"
TOOLS = ("download_pinned_public_oci.py", "download_pinned_wheels.py")
PG_TOOL = "materialize_ci_rootfs.py"
PY_TOOL = "materialize_private_pinned_python_rootfs_v1.py"
VENDOR_TOOL = "prepare_offline_vendor_environment_v1.py"
PG_ROOT = Path("/root/ctcc-ci-pg17-f02121de-a07a7048-20261121/rootfs")
PY_ROOT = Path("/root/ctcc-ci-python312-2f17-1aeb49a7-20261121/rootfs")
WORK = Path("/root/work")
RESOURCES = WORK / "fresh-inputs"
PYTHON = "/usr/bin/python3"
CLEAN_ENV = {"PATH": "/usr/sbin:/usr/bin:/sbin:/bin", "LANG": "C", "LC_ALL": "C"}
_PROVISION_ERRORS = (
    OSError,
    KeyError,
    TypeError,
    ValueError,
    etree.ParseError,
    subprocess.SubprocessError,
    KeyboardInterrupt,
)
PINS = {
    TOOLS[0]: "c7d39ea36f932f05ce5743b9dcaa97cd5965952cb9c4b138fa31dae2321f7eaf",
    TOOLS[1]: "15d2e8f50898eba1f134db5b28f4c91e622a6445064c408fd263aed19c72824c",
    f"{PG}/{DIFFIDS}": "a07a704812da6def0876d42771477cc826340ea5e81ef3e8f08e75284b6a7a6e",
    f"{PG}/{CHAIN}": "db011a08d441d48ad1841d9d28dbd6671756dcdc6d56e549fce62fbb9715f605",
    f"{PG}/{INVENTORY}": "603f68e5f1059ea01a25ecc0a79a0f7f041b4640a24f5f16fcc3b3b40524f382",
    f"{PG}/{PG_TOOL}": "4cea19f3e77b972cb0e788707722b0438339b59c25bbcfda1410b4ce9e649ad6",
    f"{PY}/{DIFFIDS}": "1aeb49a7ec1749a7d403fa5cbfebe0b44eefe550da34d7842afef63c78722074",
    f"{PY}/{CHAIN}": "1bd7dc416b79ce021934b361c0d5ca41da0ddbfeb01f82f8147c7edda8b62ce2",
    f"{PY}/{INVENTORY}": "9b79bfd725a69bbf9ae2d386c3219f5110ffbc2efa5e4b7435552043c87c0a6a",
    f"{PY}/{PY_TOOL}": "da5f4d976f4a961bce6b7adc8c108b0e5f66f8ec48487770494fd50d018d77ba",
    f"{PY}/{VENDOR_TOOL}": "9cdc89eca799834987c17a7ab52badb3def4aa168c99bdc65b10e57f02e40142",
    f"{PY}/{VENDOR_INPUTS}": "cc4eec913361243481206d76a87d9f9b76296d2ab9df85ea018c4891792f2caf",
    f"{PY}/probe_pinned_python_execution_v1.py": "0d48e9abc3ed91eb1913a2a3c6048557737d6cfab37225a261a22e6869bac5ea",
}

# Retained N537 indexes and amd64 manifests use their OCI digest as filename.
for image, digests in (
    (
        PG,
        (
            "aa90e97ee862e558111d34cfb8b2c4bec768c2b039fb791341686928560263b3",
            "f02121de6f74d30d8a94cd1d9584125e2178d7e6c377d8130112d4e52d867995",
        ),
    ),
    (
        PY,
        (
            "2f17fc044b579bab302c2e8054d3a686e2cb9a83de48e70534b94cd8ebbe06a9",
            "44ff437bba879d4941b710a369a8f19266aea34b29002807f0c487fabc9eec9b",
        ),
    ),
):
    for digest in digests:
        PINS[f"{image}/public-assets/sha256-{digest}.json"] = digest

OCI_SHA = "58497c6fec03ebcd72d0fdfcb9282a787cedc963bd2972e66591f7ce9eee0abe"
WHEEL_SHA = "8c32b6c9bf42cc3c31eca056ff9c99a438273ba2869c6d38ea0b1e7d1f8e6237"
VENDOR_SHA = "f2864cee254e795416117789eda90fd97d6d3c9492fde7090737d08f34a3ae28"
PYTHON_ELF_SHA = "0e6475dfda68a9b2d93501449fc47593ca169010e8f4881577b97463fd0c1263"
NODE = (
    "tests/integration/test_retained0017_owner_upgrade_0055_v1_pg.py::"
    "test_actual0017_upgrade0055_genuine_outer_rehearsal_commit_and_two_readbacks"
)
STOP_NODE = (
    "tests/integration/test_retained0055_negative_stop_v1_pg.py::"
    "test_actual0055_negative_stop_preserves_rows_reasons_counters_and_one_uuid_journal"
)
MIGRATION_REQUEST = "ctcc.retained_pg.fresh_acceptance_request.v1"
STOP_REQUEST = "ctcc.retained_pg.fresh_stopped0055_negative_acceptance_request.v1"
FAULT_SCHEMA = "ctcc.retained_pg.fresh_fault_acceptance_result.v1"
FAULT_STATUS = "FRESH_PG3_FAULT_VERIFIED"
# Per-lane required post-fault head, terminal state, and real commit count.
FAULT_EXPECTED = {
    "migration-rehearsal-fault": ("0017", "rolled_back", 0),
    "migration-final-fault": ("0017", "rolled_back", 0),
    "migration-rehearsal-null": ("0017", "rolled_back", 0),
    "migration-final-null": ("0017", "rolled_back", 0),
    "migration-lost-commit": ("0055", "commit_unknown", 1),
    "migration-lost-readback": ("0055", "readback_required", 1),
    "stop-journal-rollback": ("0055", "rolled_back", 0),
    "stop-lost-commit": ("0055", "commit_unknown", 1),
    "stop-trigger-canary": ("0055", "callback_refused", 0),
    "stop-default-canary": ("0055", "callback_refused", 0),
}
OUTPUTS = {"junit.xml": 32768, "fresh-custody.json": 8192, "identity.json": 8192}
WORKER_PHASES = frozenset(
    (
        "admission",
        "namespace",
        "source_and_resources",
        "runtime",
        "pytest_node",
        "same_run_readback",
        "publication",
        "isolated_child",
    )
)
FRESH_FIELDS = {
    "schema": "ctcc.retained_pg.fresh_acceptance_result.v1",
    "status": "FRESH_CANONICAL17_COLD_TO_STOPPED0055_VERIFIED",
    "origin": "fresh_canonical17_cold_fixture",
    "database_head": "0055",
    "row_encoding": "ctcc.owner.retained_row_sql_null_bitmap.v2",
    "migration_performed": True,
    "source17_bootstrap_catalog_verified": True,
    "rehearsal_rolled_back_verified": True,
    "cold_source_unchanged_verified": True,
    "distinct_working_copy_verified": True,
    "owned_server_fast_shutdown_verified": True,
    "emergency_stop": True,
    "restart_latch_required": True,
    "armed": False,
    "preserved_backup_lineage_verified": False,
    "schema_upgrade_authorized": False,
    "account_complete": False,
    "execution_authority": False,
    "independent_readbacks": 2,
    "commit_attempts": 1,
    "preserved_pg_inputs_read": 0,
    "control_revision": 0,
    "exchange_flat": None,
}
FRESH_DIGESTS = {
    "cold_manifest_sha256",
    "origin_sha256",
    "system_identifier_sha256",
    "before_sha256",
    "after_sha256",
}
FRESH_STOP_FIELDS = {
    "schema": "ctcc.retained_pg.fresh_stopped0055_negative_acceptance_result.v1",
    "status": "FRESH_CANONICAL17_TO_STOPPED0055_NORMAL_NEGATIVE_STOP_VERIFIED",
    "origin": "fresh_stopped0055_negative_stop_fixture",
    "stopped_source_unchanged_verified": True,
    "distinct_working_copy_verified": True,
    "owned_server_fast_shutdown_verified": True,
    "commit_attempts": 1,
    "preserved_pg_inputs_read": 0,
    "execution_authority": False,
}
NORMAL_STOP_FIELDS = {
    "schema": "ctcc.retained0055.negative_stop_reassertion.v1",
    "status": "COMMITTED_NEGATIVE_STOP_READBACK_VERIFIED",
    "database_head": "0055",
    "control_revision": 1,
    "armed": False,
    "emergency_stop": True,
    "restart_latch_required": True,
    "independent_readbacks": 2,
    "old_rows_preserved_except_declared_control_delta": True,
    "new_journal_rows": 1,
    "schema_upgrade_authorized": False,
    "full_schema0055_verified": False,
    "human_arm_or_clear_authorization": False,
    "exchange_flat": None,
    "account_complete": False,
    "execution_authority": False,
    "verified_journal_uuid_utc": True,
    "same_scope_reapplication_refused": True,
}


class _FetchRefused(ValueError):
    """A fixed fetch phase and optional bounded hostname fingerprint."""


def need(value):
    if not value:
        raise ValueError("native_pg3_provision_refused") from None


def native_slots(raw):
    assignments = [
        node.value
        for node in ast.parse(raw).body
        if isinstance(node, ast.Assign)
        and any(
            isinstance(target, ast.Name) and target.id == "PG3_NATIVE_SLOTS"
            for target in node.targets
        )
    ]
    need(len(assignments) == 1)
    slots = ast.literal_eval(assignments[0])
    need(type(slots) is tuple and len(slots) == 2 + len(FAULT_EXPECTED))
    for slot in slots:
        need(type(slot) is tuple and len(slot) == 2)
        lane, node = slot
        need(type(lane) is type(node) is str)
        need(
            re.fullmatch(
                r"tests/integration/test_retained(?:0017_owner_upgrade_0055|0055_negative_stop)_v1_pg"
                r"\.py::test_[a-zA-Z0-9_]+(?:\[[a-zA-Z0-9_]+\])?",
                node,
            )
            is not None
        )
    need(slots[:2] == (("migration", NODE), ("normal-stop", STOP_NODE)))
    need(tuple(lane for lane, _ in slots[2:]) == tuple(FAULT_EXPECTED))
    need(len({node for _, node in slots}) == len(slots))
    return slots


def lane_contracts():
    path = HERE.parents[1] / SELECTOR
    need(path.resolve(strict=True) == path and path.is_file())
    selector = path.read_bytes()
    need(0 < len(selector) <= 256 * 1024)
    return {
        lane: (
            node,
            STOP_REQUEST
            if lane == "normal-stop" or lane.startswith("stop-")
            else MIGRATION_REQUEST,
        )
        for lane, node in native_slots(selector)
    }


def native_artifact_name(lane, commit):
    need(lane in ("migration", "normal-stop", *FAULT_EXPECTED))
    suffix = {"migration": "", "normal-stop": "-stop"}.get(lane, f"-{lane}")
    return f"ctcc-linux-native-pg3{suffix}-{commit}"


def validated_fault_trace(raw, *, lane=None):
    if type(raw) is not bytes or len(raw) > 512:
        return None
    matched = re.fullmatch(
        rb"PG3_NATIVE_FAULT_TRACE:([a-z0-9-]{1,40}):(admission|isolated_fault|readback):"
        rb"((?:(?:driver|migration|stop|custody|owner|negative)@[1-9][0-9]{0,5},){0,5}"
        rb"(?:driver|migration|stop|custody|owner|negative)@[1-9][0-9]{0,5}|none)",
        raw,
    )
    if matched is None:
        return None
    observed = matched[1].decode("ascii")
    if observed not in FAULT_EXPECTED or (lane is not None and observed != lane):
        return None
    return raw.decode("ascii")


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def canonical(document):
    return json.dumps(
        document,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("ascii")


def read(path, maximum, expected=None):
    need(path.is_absolute() and path.resolve(strict=True) == path)
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(descriptor, "rb") as stream:
        before = os.fstat(descriptor)
        need(stat.S_ISREG(before.st_mode) and 0 < before.st_size <= maximum)
        raw = stream.read(maximum + 1)
        after = os.fstat(descriptor)
    names = ("st_dev", "st_ino", "st_mode", "st_size", "st_mtime_ns", "st_ctime_ns")
    seen = tuple(getattr(before, name) for name in names)
    named = path.lstat()
    need(
        seen
        == tuple(getattr(after, name) for name in names)
        == tuple(getattr(named, name) for name in names)
    )
    need(len(raw) == before.st_size and (expected is None or sha(raw) == expected))
    return raw


def write(path, raw):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with path.open("xb") as stream:
        need(stream.write(raw) == len(raw))
        stream.flush()
        os.fsync(stream.fileno())


def support_path(root, relative):
    return (
        root / "validation-results" / relative if "/" in relative else root / relative
    )


def check_dir(path, uid):
    info = path.lstat()
    need(path.resolve(strict=True) == path and stat.S_ISDIR(info.st_mode))
    need(info.st_uid == uid and stat.S_IMODE(info.st_mode) == 0o700)


def execute(command, directory, timeout, *, capture=False, oci_diagnostics=False):
    completed = subprocess.run(
        command,
        cwd=directory,
        env=CLEAN_ENV,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE if capture else subprocess.DEVNULL,
        stderr=subprocess.PIPE if oci_diagnostics else subprocess.DEVNULL,
        check=False,
        timeout=timeout,
    )
    if oci_diagnostics and completed.returncode == 2 and len(completed.stderr) <= 192:
        refusal = re.fullmatch(
            rb"PINNED_PUBLIC_OCI_COMPRESSED_BLOBS_REFUSED:"
            rb"((?:auth|registry|cdn|r2|cloudflare-legacy)-(?:response|transport)|"
            rb"registry-redirect-policy-(?:cloudfront|r2|cloudflare-legacy|malformed|"
            rb"port|other-[a-f0-9]{16})|local-validation):"
            rb"(none|[1-5][0-9]{2})\n",
            completed.stderr,
        )
        if refusal:
            stage, status = (item.decode("ascii") for item in refusal.groups())
            raise _FetchRefused(
                f"native_pg3_provision_refused:fetch:oci_downloader:{stage}:{status}"
            ) from None
    need(completed.returncode == 0)
    return completed.stdout


def bundled_name(relative):
    return relative + ".source" if relative.endswith(".py") else relative


def frozen_inputs():
    return {
        relative: read(INPUTS / bundled_name(relative), 4 * 1024 * 1024, digest)
        for relative, digest in PINS.items()
    }


def lock_pins(inputs):
    return {
        f"requirements/{METADATA}": inputs["metadata_sha256"],
        f"requirements/{LOCK}": inputs["lock_sha256"],
        "pyproject.toml": inputs["pyproject_sha256"],
    }


def fetch(support, source_root):
    phase = "source_pins"
    try:
        need(os.geteuid() != 0 and source_root == HERE.parents[1])
        assets = frozen_inputs()
        inputs = json.loads(assets[f"{PY}/{VENDOR_INPUTS}"])
        locks = {
            name: read(source_root / name, 4 * 1024 * 1024, digest)
            for name, digest in lock_pins(inputs).items()
        }

        phase = "support_dir"
        need(support.parent.resolve(strict=True) == support.parent)
        support.mkdir(mode=0o700)
        check_dir(support, os.geteuid())
        for relative, raw in assets.items():
            write(support_path(support, relative), raw)
        for name in (METADATA, LOCK):
            write(support / LOCK_DIR / name, locks[f"requirements/{name}"])

        phase = "oci_downloader"
        execute(
            [PYTHON, "-I", "-S", "-B", str(support / TOOLS[0]), str(support)],
            support,
            900,
            oci_diagnostics=True,
        )

        phase = "oci_receipt"
        read(support / OCI_RECEIPT, 8192, OCI_SHA)

        phase = "wheel_downloader"
        report = execute(
            [PYTHON, "-I", "-S", "-B", str(support / TOOLS[1]), str(support)],
            support,
            900,
            capture=True,
        )

        phase = "wheel_receipt"
        need(sha(report) == WHEEL_SHA)
        write(support / WHEEL_RECEIPT, report)
    except _FetchRefused:
        raise
    except _PROVISION_ERRORS:
        raise _FetchRefused(f"native_pg3_provision_refused:fetch:{phase}") from None


def public_input_inventory():
    """The exact support files produced by fetch, with no private runtime state."""
    assets = frozen_inputs()
    pins = {
        support_path(Path(), relative).as_posix(): (PINS[relative], len(raw))
        for relative, raw in assets.items()
    }
    wheels = json.loads(assets[f"{PY}/{VENDOR_INPUTS}"])
    locks = lock_pins(wheels)
    for name in (METADATA, LOCK):
        relative = f"requirements/{name}"
        digest = locks[relative]
        data = read(HERE.parents[1] / relative, 4 * 1024 * 1024, digest)
        pins[(LOCK_DIR / name).as_posix()] = digest, len(data)

    for image in (PG, PY):
        chain = json.loads(assets[f"{image}/{CHAIN}"])
        diffids = json.loads(assets[f"{image}/{DIFFIDS}"])
        directory = f"{image}/public-assets"
        manifest = json.loads(assets[f"{directory}/{chain['manifest_file']}"])
        for layer, observed, diff in zip(
            manifest["layers"], chain["layers"], diffids["layers"], strict=True
        ):
            digest = layer["digest"]
            length = layer["size"]
            need(re.fullmatch(r"sha256:[a-f0-9]{64}", digest))
            need(digest == observed["digest"] == diff["compressed_digest"])
            need(type(length) is int and 0 < length <= 128 * 1024 * 1024)
            need(length == observed["size"])
            name = f"sha256-{digest[7:]}.blob"
            need(name == observed["file"])
            path = support_path(Path(), f"{directory}/{name}").as_posix()
            need(path not in pins)
            pins[path] = digest[7:], length

    for row in wheels["packages"]:
        name, digest, length = row["filename"], row["sha256"], row["byte_size"]
        need(re.fullmatch(r"[A-Za-z0-9_.-]+\.whl", name))
        need(re.fullmatch(r"[a-f0-9]{64}", digest))
        need(type(length) is int and 0 < length < 64 * 1024 * 1024)
        path = (WHEELS / name).as_posix()
        need(path not in pins)
        pins[path] = digest, length

    # These two exact digests pin short canonical receipts emitted by fetch.
    pins[OCI_RECEIPT] = OCI_SHA, None
    pins[WHEEL_RECEIPT] = WHEEL_SHA, None
    return dict(sorted(pins.items()))


def public_input_header(commit, run_id, attempt):
    need(re.fullmatch(r"[a-f0-9]{40}", commit))
    need(all(re.fullmatch(r"[1-9][0-9]{0,19}", v) for v in (run_id, attempt)))
    manifest = read(HERE.parents[1] / "MANIFEST.sha256", 1024 * 1024)
    return (
        canonical(
            {
                "schema": PUBLIC_INPUT_SCHEMA,
                "source_commit": commit,
                "source_manifest_sha256": sha(manifest),
                "run_id": run_id,
                "run_attempt": attempt,
                "execution_authority": False,
            }
        )
        + b"\n"
    )


def public_input_limit(header, pins):
    limit = len(header) + sum(8 + (size or 8192) for _, size in pins.values())
    need(0 < limit <= MAX_PUBLIC_INPUT_BYTES)
    return limit


def check_public_support(support, pins):
    files = {Path(name) for name in pins}
    directories = {Path()} | {parent for path in files for parent in path.parents}
    actual = set()
    uid = os.geteuid()
    for directory in directories:
        check_dir(support / directory, uid)
        actual.update(directory / name for name in os.listdir(support / directory))
    need(actual == files | (directories - {Path()}))
    for path in files:
        info = (support / path).lstat()
        need(stat.S_ISREG(info.st_mode) and info.st_uid == uid and info.st_nlink == 1)


def pack_public_inputs(support, capsule, commit, run_id, attempt):
    pins = public_input_inventory()
    header = public_input_header(commit, run_id, attempt)
    limit = public_input_limit(header, pins)
    need(
        capsule.is_absolute() and capsule.parent.resolve(strict=True) == capsule.parent
    )
    check_public_support(support, pins)
    # File names are never stored in the wire format. Both ends derive the
    # same ordered slots, sizes and digests from the reviewed source pins.
    with capsule.open("xb") as output:
        need(output.write(header) == len(header))
        for name, (digest, size) in pins.items():
            raw = read(support / name, size or 8192, digest)
            need(size is None or len(raw) == size)
            need(output.write(len(raw).to_bytes(8, "big")) == 8)
            need(output.write(raw) == len(raw))
        output.flush()
        os.fsync(output.fileno())
    return sha(read(capsule, limit))


def unpack_public_inputs(capsule, digest, support, commit, run_id, attempt):
    need(re.fullmatch(r"[a-f0-9]{64}", digest))
    need(capsule.lstat().st_nlink == 1)
    pins = public_input_inventory()
    header = public_input_header(commit, run_id, attempt)
    raw = read(capsule, public_input_limit(header, pins), digest)
    need(raw.startswith(header))
    offset = len(header)
    contents = {}
    view = memoryview(raw)
    for name, (expected, size) in pins.items():
        field = view[offset : offset + 8]
        need(len(field) == 8)
        length = int.from_bytes(field, "big")
        need(0 < length <= (size or 8192) and (size is None or length == size))
        offset += 8
        part = view[offset : offset + length]
        need(len(part) == length and sha(part) == expected)
        contents[name] = part
        offset += length
    need(offset == len(view))

    need(
        support.is_absolute() and support.parent.resolve(strict=True) == support.parent
    )
    support.mkdir(mode=0o700)
    for name, part in contents.items():
        write(support / name, part)
    check_public_support(support, pins)


def archive_member(archive, entries, name, limit):
    member = entries[name]
    need(member.isfile() and 0 < member.size <= limit)
    with archive.extractfile(member) as stream:
        raw = stream.read(limit + 1)
    need(len(raw) == member.size)
    return raw


def verify_subject(raw, source, assets):
    names = {
        "prepare_pg3_fresh_native_v1.py": read(
            HERE / "prepare_pg3_fresh_native_v1.py", 65536
        ),
        "prepare_pg3_fresh_native_v1.sh": read(
            HERE / "prepare_pg3_fresh_native_v1.sh", 16384
        ),
        "run_pg3_fresh_native_v1.py": read(HERE / "run_pg3_fresh_native_v1.py", 131072),
        **{
            f"{INPUTS.name}/{bundled_name(name)}": data for name, data in assets.items()
        },
    }
    inputs = json.loads(assets[f"{PY}/{VENDOR_INPUTS}"])
    with tarfile.open(fileobj=io.BytesIO(raw), mode="r:") as archive:
        need(archive.pax_headers.get("comment") == source["commit"])
        members = archive.getmembers()
        entries = {member.name: member for member in members}
        need(len(members) == len(entries))
        manifest = archive_member(archive, entries, "MANIFEST.sha256", 1024 * 1024)
        need(sha(manifest) == source["manifest"])
        manifest_entries = dict(
            line.split("  ", 1)[::-1] for line in manifest.decode("utf-8").splitlines()
        )
        for relative, data in names.items():
            name = "scripts/native_validation/" + relative
            need(manifest_entries[name] == sha(data))
            need(archive_member(archive, entries, name, 4 * 1024 * 1024) == data)
        selector = archive_member(archive, entries, SELECTOR, 256 * 1024)
        need(
            selector
            == read(HERE.parents[1] / SELECTOR, 256 * 1024, manifest_entries[SELECTOR])
        )
        native_slots(selector)
        for name, digest in lock_pins(inputs).items():
            data = archive_member(archive, entries, name, 4 * 1024 * 1024)
            need(sha(data) == digest)
            if name.endswith(".lock"):
                write(WORK / LOCK_DIR / LOCK, data)


def stage_layers(support, image, contents):
    receipt = json.loads(contents[f"{image}/{DIFFIDS}"])
    need(receipt["virtual_rootfs_inventory_sha256"] == PINS[f"{image}/{INVENTORY}"])
    relative = f"{image}/public-assets/"
    for index, layer in enumerate(receipt["layers"]):
        compressed = layer["compressed_digest"].removeprefix("sha256:")
        expected = layer["diff_id"].removeprefix("sha256:")
        need(
            re.fullmatch(r"[a-f0-9]{64}", compressed)
            and re.fullmatch(r"[a-f0-9]{64}", expected)
        )
        need(layer["layer"] == index and layer["tar_file"] == f"layer-{index}.tar")
        length = layer["uncompressed_bytes"]
        need(type(length) is int and 0 < length <= 512 * 1024 * 1024)
        blob = relative + f"sha256-{compressed}.blob"
        raw = read(support_path(support, blob), 128 * 1024 * 1024, compressed)
        write(support_path(WORK, blob), raw)
        target = support_path(WORK, relative + layer["tar_file"])
        digest = hashlib.sha256()
        count = 0
        with (
            gzip.GzipFile(fileobj=io.BytesIO(raw), mode="rb") as source,
            target.open("xb") as staged,
        ):
            while block := source.read(1024 * 1024):
                count += len(block)
                need(count <= length)
                digest.update(block)
                need(staged.write(block) == len(block))
        need(count == length and digest.hexdigest() == expected)


def stage_wheels(support, inputs):
    rows = inputs["packages"]
    need(
        len(rows)
        == len({row["filename"] for row in rows})
        == inputs["vendor_wheel_count"]
        == 41
    )
    for row in rows:
        filename, length = row["filename"], row["byte_size"]
        need(re.fullmatch(r"[A-Za-z0-9_.-]+\.whl", filename))
        need(type(length) is int and 0 < length < 64 * 1024 * 1024)
        raw = read(support / WHEELS / filename, length, row["sha256"])
        need(len(raw) == length)
        target = WORK / WHEELS / filename
        write(target, raw)
        os.chown(target, 0, 70, follow_symlinks=False)
        target.chmod(0o440)
        info = target.stat()
        need((info.st_uid, info.st_gid, stat.S_IMODE(info.st_mode)) == (0, 70, 0o440))
    directory = WORK / WHEELS
    os.chown(directory, 0, 70, follow_symlinks=False)
    directory.chmod(0o550)
    info = directory.stat()
    need((info.st_uid, info.st_gid, stat.S_IMODE(info.st_mode)) == (0, 70, 0o550))


def make_tls():
    # Short-lived loopback-only server certificate profile measured by N537.
    openssl = "/usr/bin/openssl"
    execute(
        [
            openssl,
            "req",
            "-new",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-sha256",
            "-days",
            "2",
            "-batch",
            "-config",
            "/dev/null",
            "-subj",
            "/CN=ctcc-fresh-ci-ca",
            "-addext",
            "basicConstraints=critical,CA:TRUE,pathlen:0",
            "-addext",
            "keyUsage=critical,keyCertSign,cRLSign",
            "-keyout",
            "ca.key",
            "-out",
            "ca.pem",
        ],
        RESOURCES,
        20,
    )
    execute(
        [
            openssl,
            "req",
            "-new",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-sha256",
            "-batch",
            "-config",
            "/dev/null",
            "-subj",
            "/CN=ctcc-fresh-ci-server",
            "-keyout",
            "server.key",
            "-out",
            "server.csr",
        ],
        RESOURCES,
        20,
    )
    write(
        RESOURCES / "tls.ext",
        b"basicConstraints=critical,CA:FALSE\nextendedKeyUsage=serverAuth\nsubjectAltName=IP:127.0.0.1\n",
    )
    execute(
        [
            openssl,
            "x509",
            "-req",
            "-in",
            "server.csr",
            "-CA",
            "ca.pem",
            "-CAkey",
            "ca.key",
            "-set_serial",
            "2",
            "-sha256",
            "-days",
            "1",
            "-extfile",
            "tls.ext",
            "-out",
            "server.pem",
        ],
        RESOURCES,
        20,
    )
    execute(
        [
            openssl,
            "verify",
            "-purpose",
            "sslserver",
            "-verify_ip",
            "127.0.0.1",
            "-CAfile",
            "ca.pem",
            "server.pem",
        ],
        RESOURCES,
        20,
    )
    for name in ("ca.key", "server.csr", "tls.ext"):
        (RESOURCES / name).unlink()
    for name in ("ca.pem", "server.pem", "server.key"):
        (RESOURCES / name).chmod(0o600)


def stage(archive, support, source, *, lane="migration"):
    lanes = lane_contracts()
    need(type(lane) is str and lane in lanes)
    _, schema = lanes[lane]
    need(os.geteuid() == 0)
    check_dir(WORK, 0)
    read(support / OCI_RECEIPT, 8192, OCI_SHA)
    read(support / WHEEL_RECEIPT, 8192, WHEEL_SHA)
    assets = frozen_inputs()
    raw = read(archive, 128 * 1024 * 1024, source["archive"])
    verify_subject(raw, source, assets)
    for relative, data in assets.items():
        if "/" in relative:
            need(
                read(support_path(support, relative), 4 * 1024 * 1024, PINS[relative])
                == data
            )
            write(support_path(WORK, relative), data)
    for image in (PG, PY):
        stage_layers(support, image, assets)
    stage_wheels(support, json.loads(assets[f"{PY}/{VENDOR_INPUTS}"]))
    for image, tool in ((PG, PG_TOOL), (PY, PY_TOOL), (PY, VENDOR_TOOL)):
        execute(
            [PYTHON, "-I", "-S", "-B", str(support_path(WORK, f"{image}/{tool}"))],
            WORK,
            480,
        )

    RESOURCES.mkdir(mode=0o700)
    check_dir(RESOURCES, 0)
    write(RESOURCES / "subject.tar", raw)
    write(RESOURCES / "pg-inventory.json", assets[f"{PG}/{INVENTORY}"])
    write(RESOURCES / "python-inventory.json", assets[f"{PY}/{INVENTORY}"])
    (RESOURCES / "operations").mkdir(mode=0o700)
    make_tls()
    files = {
        "pg_rootfs": PG_ROOT,
        "pg_inventory_file": RESOURCES / "pg-inventory.json",
        "python_rootfs": PY_ROOT,
        "python_inventory_file": RESOURCES / "python-inventory.json",
        "private_output_parent": RESOURCES / "operations",
        "ca_certificate_file": RESOURCES / "ca.pem",
        "server_certificate_file": RESOURCES / "server.pem",
        "server_private_key_file": RESOURCES / "server.key",
        "runtime_provider_file": PY_ROOT.parent
        / "MAINTENANCE_VENDOR_LOCATOR_PRIVATE.json",
        "source_archive_file": RESOURCES / "subject.tar",
    }
    write(
        RESOURCES / "fresh-request.private.json",
        canonical(
            {
                "schema": schema,
                "resources": {key: str(path) for key, path in files.items()},
                "source": source,
            }
        ),
    )


def verify_fields(value, fields, variable):
    need(type(value) is dict and value.keys() == fields.keys() | variable)
    need(
        all(
            type(value[key]) is type(expected) and value[key] == expected
            for key, expected in fields.items()
        )
    )


def is_digest(value):
    return type(value) is str and re.fullmatch(r"[a-f0-9]{64}", value) is not None


def verify_fresh_migration(fresh):
    verify_fields(fresh, FRESH_FIELDS, FRESH_DIGESTS)
    need(all(is_digest(fresh[key]) for key in FRESH_DIGESTS))
    need(fresh["before_sha256"] != fresh["after_sha256"])


def verify_fresh_stop(fresh):
    verify_fields(
        fresh,
        FRESH_STOP_FIELDS,
        {"fresh_migration", "normal_stop", "stopped_fixture_inventory_sha256"},
    )
    need(is_digest(fresh["stopped_fixture_inventory_sha256"]))
    verify_fresh_migration(fresh["fresh_migration"])
    stop = fresh["normal_stop"]
    verify_fields(
        stop,
        NORMAL_STOP_FIELDS,
        {"operation_id", "before_snapshot_sha256", "after_snapshot_sha256"},
    )
    operation = stop["operation_id"]
    need(
        type(operation) is str
        and re.fullmatch(
            r"[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}",
            operation,
        )
        is not None
    )
    before, after = stop["before_snapshot_sha256"], stop["after_snapshot_sha256"]
    need(is_digest(before) and is_digest(after) and before != after)


def verify_fault_receipt(fresh, lane):
    need(type(lane) is str and lane in FAULT_EXPECTED)
    head, terminal, commits = FAULT_EXPECTED[lane]
    expected = {
        "schema": FAULT_SCHEMA,
        "status": FAULT_STATUS,
        "fault": lane,
        "database_head": head,
        "terminal": terminal,
        "commit_attempts": commits,
        "fault_injection_verified": True,
        "persisted_state_verified": True,
        "cold_source_unchanged_verified": True,
        "distinct_working_copy_verified": True,
        "owned_server_fast_shutdown_verified": True,
        "repeat_write_refused": True,
        "canary_invocations": 0 if terminal == "callback_refused" else None,
        "execution_authority": False,
    }
    verify_fields(fresh, expected, {"origin_sha256", "system_identifier_sha256"})
    need(
        is_digest(fresh["origin_sha256"])
        and is_digest(fresh["system_identifier_sha256"])
        and fresh["origin_sha256"] != fresh["system_identifier_sha256"]
    )


def verify_result(files, source, run_id, attempt, *, lane="migration"):
    lanes = lane_contracts()
    need(type(lane) is str and lane in lanes)
    node, _ = lanes[lane]
    need(files.keys() == OUTPUTS.keys())
    need(all(0 < len(raw) <= OUTPUTS[name] for name, raw in files.items()))
    expected = {
        "schema": "ctcc.current0058.pg3_native_component.v1",
        "commit": source["commit"],
        "tree": source["tree"],
        "archive_sha256": source["archive"],
        "manifest_sha256": source["manifest"],
        "github_run_id": run_id,
        "github_run_attempt": attempt,
        "nodeid": node,
        "pytest_exitstatus": 0,
        "junit_sha256": sha(files["junit.xml"]),
        "fresh_custody_sha256": sha(files["fresh-custody.json"]),
        "python_elf_sha256": PYTHON_ELF_SHA,
        "vendor_tree_sha256": VENDOR_SHA,
        "execution_authority": False,
    }
    need(files["identity.json"] == canonical(expected) + b"\n")
    fresh = json.loads(files["fresh-custody.json"])
    need(
        type(fresh) is dict and files["fresh-custody.json"] == canonical(fresh) + b"\n"
    )
    if lane == "normal-stop":
        verify_fresh_stop(fresh)
    elif lane == "migration":
        verify_fresh_migration(fresh)
    else:
        verify_fault_receipt(fresh, lane)

    junit = files["junit.xml"]
    need(b"<!" not in junit and b"\x00" not in junit)
    root = etree.fromstring(junit)
    need(
        root.tag == "testsuites"
        and root.attrib == {"name": "pytest tests"}
        and len(root) == 1
    )
    suite = root[0]
    need(
        suite.tag == "testsuite"
        and len(suite) == 1
        and suite.get("hostname") == "ctcc-pg3-lab"
    )
    need(
        all(
            suite.get(key) == value
            for key, value in {
                "tests": "1",
                "failures": "0",
                "errors": "0",
                "skipped": "0",
            }.items()
        )
    )
    case = suite[0]
    module, function = node.split("::")
    need(
        case.tag == "testcase"
        and len(case) == 0
        and case.attrib.keys() == {"classname", "name", "time"}
    )
    need(
        case.get("classname") == module.removesuffix(".py").replace("/", ".")
        and case.get("name") == function
    )
    need(
        not any(
            (node.text or "").strip() or (node.tail or "").strip()
            for node in root.iter()
        )
    )


def collect(path, source, run_id, attempt, *, lane="migration"):
    need({item.name for item in path.iterdir()} == OUTPUTS.keys())
    files = {name: read(path / name, limit) for name, limit in OUTPUTS.items()}
    verify_result(files, source, run_id, attempt, lane=lane)
    packet = {
        name: base64.b64encode(raw).decode("ascii") for name, raw in files.items()
    }
    print(canonical(packet).decode("ascii"))


def publish(path, output, source, run_id, attempt, *, lane="migration"):
    check_dir(output, os.geteuid())
    need(not any(output.iterdir()))
    raw = read(path, 65536)
    packet = json.loads(raw)
    need(type(packet) is dict and packet.keys() == OUTPUTS.keys())
    need(raw == canonical(packet) + b"\n")
    decoded = {
        name: base64.b64decode(value, validate=True) for name, value in packet.items()
    }
    verify_result(decoded, source, run_id, attempt, lane=lane)
    for name, limit in OUTPUTS.items():
        target = output / name
        write(target, decoded[name])
        need(read(target, limit) == decoded[name])


def worker_status(path, success):
    marker = read(path, 1024)
    if success:
        need(marker == b"PG3_NATIVE_FRESH_COMPONENT_PASS\n")
        return
    lines = marker.splitlines()
    if len(lines) == 2:
        trace = validated_fault_trace(lines[0])
        need(
            trace is not None
            and lines[1] == b"PG3_NATIVE_FRESH_COMPONENT_REFUSED:pytest_node"
        )
        print(trace)
        marker = lines[1] + b"\n"
    for phase in WORKER_PHASES:
        status = f"PG3_NATIVE_FRESH_COMPONENT_REFUSED:{phase}"
        if marker == status.encode("ascii") + b"\n":
            print(status)
            return
    raise ValueError("native_pg3_worker_status_refused") from None


def main():
    lanes = lane_contracts()
    parser = argparse.ArgumentParser(allow_abbrev=False)
    commands = parser.add_subparsers(dest="command", required=True)
    command = commands.add_parser("fetch")
    command.add_argument("support", type=Path)
    command.add_argument("source_root", type=Path)
    command = commands.add_parser("artifact-name")
    command.add_argument("lane", choices=tuple(lanes))
    command.add_argument("commit")
    command = commands.add_parser("worker-status")
    command.add_argument("path", type=Path)
    command.add_argument("outcome", choices=("pass", "refused"))
    command = commands.add_parser("pack-public-inputs")
    command.add_argument("support", type=Path)
    command.add_argument("capsule", type=Path)
    command.add_argument("commit")
    command.add_argument("run_id")
    command.add_argument("attempt")
    command = commands.add_parser("unpack-public-inputs")
    command.add_argument("capsule", type=Path)
    command.add_argument("digest")
    command.add_argument("support", type=Path)
    command.add_argument("commit")
    command.add_argument("run_id")
    command.add_argument("attempt")
    for name in ("stage", "collect", "publish"):
        command = commands.add_parser(name)
        command.add_argument("path", type=Path)
        if name in ("stage", "publish"):
            command.add_argument("target", type=Path)
        for field in ("commit", "tree", "archive", "manifest"):
            command.add_argument(field)
        if name != "stage":
            command.add_argument("run_id")
            command.add_argument("attempt")
        command.add_argument(
            "lane", nargs="?", choices=tuple(lanes), default="migration"
        )
    args = parser.parse_args()
    os.umask(0o077)
    if args.command == "fetch":
        fetch(args.support, args.source_root)
        return
    if args.command == "pack-public-inputs":
        need(os.geteuid() != 0)
        print(
            pack_public_inputs(
                args.support, args.capsule, args.commit, args.run_id, args.attempt
            )
        )
        return
    if args.command == "unpack-public-inputs":
        need(os.geteuid() != 0)
        unpack_public_inputs(
            args.capsule,
            args.digest,
            args.support,
            args.commit,
            args.run_id,
            args.attempt,
        )
        return
    if args.command == "artifact-name":
        need(re.fullmatch(r"[a-f0-9]{40}", args.commit) is not None)
        print(native_artifact_name(args.lane, args.commit))
        return
    if args.command == "worker-status":
        worker_status(args.path, args.outcome == "pass")
        return
    source = {
        key: getattr(args, key) for key in ("commit", "tree", "archive", "manifest")
    }
    need(
        all(
            re.fullmatch(
                r"[a-f0-9]{40}" if key in ("commit", "tree") else r"[a-f0-9]{64}", value
            )
            for key, value in source.items()
        )
    )
    if args.command == "stage":
        stage(args.path, args.target, source, lane=args.lane)
        return
    need(
        all(
            re.fullmatch(r"[1-9][0-9]{0,19}", value)
            for value in (args.run_id, args.attempt)
        )
    )
    if args.command == "collect":
        collect(args.path, source, args.run_id, args.attempt, lane=args.lane)
    else:
        publish(
            args.path, args.target, source, args.run_id, args.attempt, lane=args.lane
        )


if __name__ == "__main__":
    try:
        main()
    except _FetchRefused as error:
        raise SystemExit(str(error)) from None
    except _PROVISION_ERRORS:
        raise SystemExit("native_pg3_provision_refused") from None
