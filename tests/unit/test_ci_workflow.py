from __future__ import annotations

import base64
import hashlib
import io
import os
import re
import runpy
import tarfile
from contextlib import contextmanager
from email.message import Message
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import quote, urlencode

import pytest
import yaml

from scripts import hermetic_workflow_profile_v1 as topology
from scripts.native_validation import prepare_pg3_fresh_native_v1 as native_provision

WORKFLOW = (
    Path(__file__).resolve().parents[2] / ".github" / "workflows" / "ctcc-v2-ci.yml"
)


def _branch_filters(workflow: str) -> dict[str, tuple[str, ...]]:
    pattern = re.compile(
        r"^  (?P<event>push|pull_request):\n"
        r"    branches:\n"
        r"(?P<branches>(?:      - .+\n)+)",
        flags=re.MULTILINE,
    )
    return {
        match.group("event"): tuple(
            line.removeprefix("      - ").strip().strip("'\"")
            for line in match.group("branches").splitlines()
        )
        for match in pattern.finditer(workflow)
    }


def test_hermetic_ci_covers_main_and_all_development_branches() -> None:
    workflow = WORKFLOW.read_text(encoding="utf-8")

    assert _branch_filters(workflow) == {
        "push": ("main", "develop/**"),
        "pull_request": ("main", "develop/**"),
    }
    assert "develop/v1.6.8" not in workflow


def test_required_aggregate_rejects_failed_windows_full_suite_union() -> None:
    jobs = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))["jobs"]
    aggregate = jobs["regression"]

    assert set(aggregate["needs"]) == {
        "source-profile",
        "linux-postgres",
        "linux-postgres-native-inputs",
        "linux-postgres-native",
        "linux-shard",
        "windows-union",
    }
    assert aggregate["if"] == "always()"
    assert aggregate["name"] == "Docker hermetic regression"
    guard = aggregate["steps"][0]["run"]
    for job in set(aggregate["needs"]) - {
        "linux-postgres-native-inputs",
        "linux-postgres-native",
    }:
        assert f"test '${{{{ needs.{job}.result }}}}' = success" in guard
    assert (
        "${{ needs.source-profile.outputs.native-pg3 }}:"
        "${{ needs.linux-postgres-native-inputs.result }}:"
        "${{ needs.linux-postgres-native.result }}"
    ) in guard
    assert "true:success:success|false:skipped:skipped" in guard
    assert "*) exit 1" in guard
    assert jobs["windows-union"]["needs"] == ["windows-shard"]
    assert jobs["windows-shard"]["strategy"]["matrix"]["shard"] == list(range(8))
    assert jobs["windows-shard"]["strategy"]["fail-fast"] is False


def test_postgres_topology_is_bound_to_verified_source_and_required_status():
    jobs = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))["jobs"]
    assert jobs["linux-postgres"]["needs"] == ["source-profile"]
    assert (
        jobs["linux-postgres"]["strategy"]["matrix"]["component"]
        == "${{ fromJSON(needs.source-profile.outputs.postgres-components) }}"
    )
    source = jobs["source-profile"]
    proof = next(step["run"] for step in source["steps"] if step.get("id") == "profile")
    assert 'test "$commit" = "$GITHUB_SHA"' in proof
    assert "scripts.hermetic_workflow_profile_v1" in proof
    assert '--archive-sha256 "$digest"' in proof and '--tree "$tree"' in proof


def test_native_pg3_acquires_pinned_public_inputs_only_once_per_attempt():
    jobs = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))["jobs"]
    job = jobs["linux-postgres-native-inputs"]
    assert job["needs"] == ["source-profile"]
    assert job["if"] == "${{ needs.source-profile.outputs.native-pg3 == 'true' }}"
    assert "strategy" not in job
    assert job["outputs"] == {
        "artifact-name": "${{ steps.pack.outputs.artifact-name }}",
        "capsule-sha256": "${{ steps.pack.outputs.capsule-sha256 }}",
        "source-commit": "${{ steps.pack.outputs.source-commit }}",
    }
    checkout, pack, publish = job["steps"]
    assert checkout["with"] == {"persist-credentials": False}
    assert pack["id"] == "pack"
    script = pack["run"]
    assert 'test "$commit" = "$GITHUB_SHA"' in script
    assert "python3 scripts/manifest.py --check" in script
    fetch_call = "prepare_pg3_fresh_native_v1.sh fetch"
    assert (
        sum(
            step.get("run", "").count(fetch_call)
            for candidate in jobs.values()
            for step in candidate["steps"]
        )
        == 1
    )
    assert script.index(fetch_call) < script.index("pack-public-inputs")
    assert (
        'pack-public-inputs "$support" "$capsule" "$commit" '
        '"$GITHUB_RUN_ID" "$GITHUB_RUN_ATTEMPT"'
    ) in script
    assert "ctcc-native-pg3-public-inputs-%s-%s" in script
    assert '[[ "$digest" =~ ^[a-f0-9]{64}$ ]]' in script
    assert publish["uses"].startswith(
        "actions/upload-artifact@ea165f8d65b6e75b540449e92b4886f43607fa02"
    )
    assert publish["with"] == {
        "name": "${{ steps.pack.outputs.artifact-name }}",
        "path": "${{ runner.temp }}/ctcc-native-pg3-public-inputs.bin",
        "if-no-files-found": "error",
        "compression-level": 0,
        "retention-days": 1,
    }


def test_native_pg3_uses_exact_source_and_only_publishes_public_evidence():
    jobs = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))["jobs"]
    job = jobs["linux-postgres-native"]
    assert job["needs"] == ["source-profile", "linux-postgres-native-inputs"]
    assert job["if"] == (
        "${{ needs.source-profile.outputs.native-pg3 == 'true' "
        "&& needs.linux-postgres-native-inputs.result == 'success' }}"
    )
    assert job["strategy"] == {
        "fail-fast": False,
        "matrix": {
            "lane": "${{ fromJSON(needs.source-profile.outputs.native-pg3-lanes) }}"
        },
    }
    checkout, download, verify, execute, publish = job["steps"]
    assert checkout["with"]["persist-credentials"] is False
    assert download["uses"].startswith(
        "actions/download-artifact@fa0a91b85d4f404e444e00e005971372dc801d16"
    )
    assert download["with"] == {
        "name": "${{ needs.linux-postgres-native-inputs.outputs.artifact-name }}",
        "path": "${{ runner.temp }}/ctcc-native-pg3-public-inputs",
    }
    assert verify["env"] == {
        "CTCC_NATIVE_INPUTS_NAME": "${{ needs.linux-postgres-native-inputs.outputs.artifact-name }}",
        "CTCC_NATIVE_INPUTS_SHA256": "${{ needs.linux-postgres-native-inputs.outputs.capsule-sha256 }}",
        "CTCC_NATIVE_INPUTS_COMMIT": "${{ needs.linux-postgres-native-inputs.outputs.source-commit }}",
    }
    assert 'test "$commit" = "$GITHUB_SHA"' in verify["run"]
    assert 'test "$CTCC_NATIVE_INPUTS_COMMIT" = "$commit"' in verify["run"]
    assert (
        'test "$CTCC_NATIVE_INPUTS_NAME" = '
        '"ctcc-native-pg3-public-inputs-$commit-$GITHUB_RUN_ATTEMPT"'
    ) in verify["run"]
    assert "python3 scripts/manifest.py --check" in verify["run"]
    assert "unpack-public-inputs" in verify["run"]
    assert (
        '"$RUNNER_TEMP/ctcc-native-pg3-public-inputs/ctcc-native-pg3-public-inputs.bin"'
        in verify["run"]
    )
    assert (
        '"$CTCC_NATIVE_INPUTS_SHA256" "$RUNNER_TEMP/ctcc-native-pg3-support"'
        in verify["run"]
    )
    assert '"$commit" "$GITHUB_RUN_ID" "$GITHUB_RUN_ATTEMPT"' in verify["run"]
    assert "python3 scripts/manifest.py --check" in execute["run"]
    assert 'test "$commit" = "$GITHUB_SHA"' in execute["run"]
    assert "git show HEAD:MANIFEST.sha256" in execute["run"]
    assert '"$GITHUB_RUN_ID" "$GITHUB_RUN_ATTEMPT"' in execute["run"]
    assert execute["env"] == {"CTCC_NATIVE_PG3_LANE": "${{ matrix.lane }}"}
    assert execute["id"] == "native"
    assert (
        "python3 -I -S -B scripts/native_validation/prepare_pg3_fresh_native_v1.py"
        in execute["run"]
    )
    assert 'artifact-name "$CTCC_NATIVE_PG3_LANE" "$GITHUB_SHA"' in execute["run"]
    assert '"$GITHUB_OUTPUT"' in execute["run"]
    assert execute["run"].splitlines()[-1].strip() == '"$CTCC_NATIVE_PG3_LANE"'
    assert publish["with"]["name"] == "${{ steps.native.outputs.artifact }}"
    temp = "${{ runner.temp }}/"
    assert publish["with"]["path"].splitlines() == [
        temp + "ctcc-source.tar",
        temp + "ctcc-native-validation/identity.json",
        temp + "ctcc-native-validation/junit.xml",
        temp + "ctcc-native-validation/fresh-custody.json",
    ]
    assert publish["with"]["if-no-files-found"] == "error"


def test_native_pg3_follows_only_pinned_docker_blob_redirects(monkeypatch, tmp_path):
    downloader = native_provision.INPUTS / (native_provision.TOOLS[0] + ".source")
    assert (
        native_provision.sha(downloader.read_bytes())
        == native_provision.PINS[native_provision.TOOLS[0]]
    )
    module = runpy.run_path(str(downloader))
    fetch = module["_fetch_blob"]
    registry = "registry-1.docker.io"
    cloudfront = "production.cloudfront.docker.com"
    r2 = "docker-images-prod.6aa30f8b08e16409b46e0173d6de2f56.r2.cloudflarestorage.com"
    cloudflare = "production.cloudflare.docker.com"
    blob = "a" * 64
    digest = "sha256:" + blob
    path = f"/registry-v2/docker/registry/v2/blobs/sha256/aa/{blob}/data"
    cf_query = "Expires=1796371800&Signature=fixture&Key-Pair-Id=sample"
    sigv4 = urlencode(
        {
            "X-Amz-Algorithm": "AWS4-HMAC-SHA256",
            "X-Amz-Credential": ("1" * 32) + "/20261204/auto/s3/aws4_request",
            "X-Amz-Date": "20261204T090000Z",
            "X-Amz-Expires": "1200",
            "X-Amz-SignedHeaders": "host",
            "X-Amz-Signature": "2" * 64,
        }
    )
    r2_location = f"https://{r2}{path}?{sigv4}"
    signature = quote(
        base64.b64encode(bytes([251, 255]) + bytes(18)).decode("ascii"), safe=""
    )
    legacy_query = f"verify=1796371200-{signature}"
    legacy_location = f"https://{cloudflare}{path}?{legacy_query}"
    unknown = "unrecognized.invalid"
    fingerprint = native_provision.sha(unknown.encode("ascii"))[:16]
    calls = []
    writes = []
    location = None
    cdn_status = 200

    @contextmanager
    def get(_context, host, target, *, token=None):
        calls.append((host, target, token))
        if host == registry:
            headers = Message()
            headers["Location"] = location
            yield SimpleNamespace(status=307, headers=headers)
        else:
            yield SimpleNamespace(status=cdn_status)

    def write(_response, destination, expected_digest, size):
        writes.append((destination, expected_digest, size))

    monkeypatch.setitem(fetch.__globals__, "_get", get)
    monkeypatch.setitem(fetch.__globals__, "_write_blob", write)
    request = f"/v2/library/postgres/blobs/{digest}"
    layer = ("test-layer.tar.gz", digest, 13)
    for host, query in (
        (cloudfront, cf_query),
        (r2, sigv4),
        (cloudflare, legacy_query),
    ):
        location = f"https://{host}{path}?{query}"
        fetch(None, "library/postgres", "fixture-token", tmp_path, layer)
        assert calls == [
            (registry, request, "fixture-token"),
            (host, f"{path}?{query}", None),
        ]
        assert writes == [(tmp_path / layer[0], digest, 13)]
        calls.clear()
        writes.clear()

    for location, reason in (
        (r2_location.replace("https://", "http://", 1), "malformed"),
        (r2_location.replace(r2, "reader@" + r2, 1), "malformed"),
        (r2_location.replace(blob, "b" * 64, 1), "r2"),
        (r2_location + "&X-Amz-Expires=1200", "r2"),
        (
            r2_location.replace(
                "X-Amz-SignedHeaders=host", "X-Amz-SignedHeaders=other"
            ),
            "r2",
        ),
        (r2_location + "#blob", "malformed"),
        (legacy_location.replace(cloudflare, cloudflare + ":8443"), "port"),
        (legacy_location.replace(blob, "b" * 64, 1), "cloudflare-legacy"),
        (legacy_location + "&verify=duplicate", "cloudflare-legacy"),
        (legacy_location.replace("1796371200", "179637120"), "cloudflare-legacy"),
        (legacy_location.replace("%2B", "+"), "cloudflare-legacy"),
        (legacy_location.replace("%3D", ""), "cloudflare-legacy"),
        (f"https://{unknown}{path}?{legacy_query}", f"other-{fingerprint}"),
        (f"https://{unknown}/unrelated?opaque=example", f"other-{fingerprint}"),
    ):
        with pytest.raises(module["Refused"]) as refused:
            fetch(None, "library/postgres", "fixture-token", tmp_path, layer)
        assert refused.value.stage == f"registry-redirect-policy-{reason}"
        assert refused.value.status == 307
        assert str(refused.value) == "pinned_public_oci_refused"
        assert calls == [(registry, request, "fixture-token")]
        assert writes == []
        calls.clear()

    cdn_status = 307
    for location, host, query, stage in (
        (r2_location, r2, sigv4, "r2-response"),
        (legacy_location, cloudflare, legacy_query, "cloudflare-legacy-response"),
    ):
        with pytest.raises(module["Refused"]) as refused:
            fetch(None, "library/postgres", "fixture-token", tmp_path, layer)
        assert refused.value.stage == stage
        assert calls == [
            (registry, request, "fixture-token"),
            (host, f"{path}?{query}", None),
        ]
        assert writes == []
        calls.clear()


@pytest.mark.parametrize(
    "suffix",
    [
        "registry-redirect-policy-cloudflare-legacy:307",
        "registry-redirect-policy-malformed:307",
        "registry-redirect-policy-port:307",
        "registry-redirect-policy-other-0123456789abcdef:307",
        "cloudflare-legacy-transport:none",
        "cloudflare-legacy-response:403",
    ],
)
def test_native_pg3_relays_only_bounded_oci_refusals(monkeypatch, tmp_path, suffix):
    stderr = f"PINNED_PUBLIC_OCI_COMPRESSED_BLOBS_REFUSED:{suffix}\n".encode("ascii")
    monkeypatch.setattr(
        native_provision.subprocess,
        "run",
        lambda *args, **kwargs: SimpleNamespace(returncode=2, stderr=stderr),
    )
    with pytest.raises(native_provision._FetchRefused) as refused:
        native_provision.execute(("fixture",), tmp_path, 1, oci_diagnostics=True)
    assert (
        str(refused.value)
        == f"native_pg3_provision_refused:fetch:oci_downloader:{suffix}"
    )


@pytest.mark.parametrize(
    "suffix",
    [
        "registry-redirect-policy-other-0123456789abcde:307\n",
        "registry-redirect-policy-other-0123456789abcdef0:307\n",
        "registry-redirect-policy-other-unrecognized.invalid:307\n",
        "registry-redirect-policy-other-0123456789abcdef:307\nunexpected detail\n",
        "cloudflare-legacy-response:wrong\n",
        "x" * 200,
    ],
)
def test_native_pg3_oci_refusal_redacts_unrecognized_stderr(
    monkeypatch, tmp_path, suffix
):
    stderr = ("PINNED_PUBLIC_OCI_COMPRESSED_BLOBS_REFUSED:" + suffix).encode("ascii")
    monkeypatch.setattr(
        native_provision.subprocess,
        "run",
        lambda *args, **kwargs: SimpleNamespace(returncode=2, stderr=stderr),
    )
    with pytest.raises(ValueError) as refused:
        native_provision.execute(("fixture",), tmp_path, 1, oci_diagnostics=True)
    assert type(refused.value) is ValueError
    assert str(refused.value) == "native_pg3_provision_refused"


def _source_members_archive(members, *, commit=None):
    raw = io.BytesIO()
    with tarfile.open(
        fileobj=raw,
        mode="w",
        format=tarfile.PAX_FORMAT,
        pax_headers={"comment": commit} if commit is not None else None,
    ) as stream:
        for name, data in members.items():
            member = tarfile.TarInfo(name)
            member.size = len(data)
            stream.addfile(member, io.BytesIO(data))
    return raw.getvalue()


def _native_lanes_from_members(members):
    with tarfile.open(fileobj=io.BytesIO(_source_members_archive(members))) as stream:
        return topology._native_pg3_lanes(stream, 58, members)


@pytest.mark.parametrize(
    ("change", "refusal"),
    (
        ("none", None),
        ("archive_without_guard", None),
        ("source_drift", "hermetic_workflow_demo_source_pin_mismatch"),
        ("missing_source", "hermetic_workflow_demo_source_pin_mismatch"),
        ("duplicate_pin", "hermetic_workflow_demo_source_pins_invalid"),
        ("dynamic_pins", "hermetic_workflow_demo_source_pins_invalid"),
    ),
)
def test_workflow_checks_demo_source_pins_from_exact_archive_without_import(
    change, refusal
):
    journal = "app/public_market_source/public_runtime_journal.py"
    guard = "app/trade_qualification/postpublication_sources_v1.py"
    journal_raw = b"# pinned journal fixture\n"
    digest = hashlib.sha256(journal_raw).hexdigest()
    entry = f"{journal!r}: {digest!r}"
    declaration = {
        "duplicate_pin": f"{{{entry}, {entry}}}",
        "dynamic_pins": f"dict({{{entry}}})",
    }.get(change, f"{{{entry}}}")
    members = {
        journal: journal_raw,
        guard: (
            "raise AssertionError('archive code must never execute')\n"
            f"_KNOWN_SOURCE_HASHES = {declaration}\n"
        ).encode(),
    }
    if change == "archive_without_guard":
        del members[guard]
    elif change == "source_drift":
        members[journal] = journal_raw.replace(b"pinned", b"edited")
    elif change == "missing_source":
        del members[journal]
    commit = "a" * 40
    raw = _source_members_archive(members, commit=commit)
    with tarfile.open(fileobj=io.BytesIO(raw)) as stream:
        tree = topology.archive_tree(stream)
    identity = {
        "commit": commit,
        "tree": tree,
        "archive_sha256": hashlib.sha256(raw).hexdigest(),
    }
    if refusal:
        with pytest.raises(ValueError, match=refusal):
            topology.profile(raw, **identity)
    else:
        assert topology.profile(raw, **identity)["validation_admission"] is False


def test_archive_topology_requires_closed_stop_adoption():
    migration = dict.fromkeys(topology.PG3_NATIVE_SOURCE_FILES, b"fixture\n")
    stop = dict.fromkeys(topology.PG3_NATIVE_STOP_SOURCE_FILES, b"fixture\n")
    workflow = {topology._WORKFLOW: WORKFLOW.read_bytes()}
    selector = {
        topology._SELECTOR: f"PG3_NATIVE_STOP_NODE = {topology.PG3_NATIVE_STOP_NODE!r}\n".encode()
    }
    assert _native_lanes_from_members({}) == []
    assert _native_lanes_from_members(migration | stop | workflow) == ["migration"]
    adopted = migration | stop | workflow | selector
    assert _native_lanes_from_members(adopted) == ["migration", "normal-stop"]

    missing_stop_resource = adopted.copy()
    del missing_stop_resource["tests/retained_custody_fresh_stop_resource_v1.py"]
    foreign_selector = adopted | {
        topology._SELECTOR: b"PG3_NATIVE_STOP_NODE = 'foreign'\n"
    }
    malformed_workflow = adopted | {
        topology._WORKFLOW: workflow[topology._WORKFLOW].replace(
            b"  linux-postgres-native:", b"  unrelated-job:", 1
        )
    }
    native_slots = topology.collection.PG3_NATIVE_SLOTS
    native_selector = topology._SELECTOR
    current = (
        migration
        | dict.fromkeys(topology.PG3_NATIVE_SLOT_SOURCE_FILES, b"fixture\n")
        | workflow
        | {native_selector: f"PG3_NATIVE_SLOTS = {native_slots!r}\n".encode()}
    )
    assert _native_lanes_from_members(current) == [
        "migration",
        "normal-stop",
        "migration-rehearsal-fault",
        "migration-final-fault",
        "migration-rehearsal-null",
        "migration-final-null",
        "migration-lost-commit",
        "migration-lost-readback",
        "stop-journal-rollback",
        "stop-lost-commit",
        "stop-trigger-canary",
        "stop-default-canary",
    ]
    missing_migration_resource = current.copy()
    del missing_migration_resource["tests/retained_custody_fresh_resource_v1.py"]
    missing_fault_driver = current.copy()
    del missing_fault_driver["tests/native_pg3_fault_driver_v1.py"]
    incomplete_slots = current | {
        native_selector: f"PG3_NATIVE_SLOTS = {native_slots[:-1]!r}\n".encode(),
    }
    changed_node = (*native_slots[:-1], ("stop-default-canary", native_slots[-2][1]))
    duplicated_native_case = current | {
        native_selector: f"PG3_NATIVE_SLOTS = {changed_node!r}\n".encode(),
    }
    dropped_slots = current | {
        native_selector: b"PG3_NATIVE_NODES = tuple(node for _, node in PG3_NATIVE_SLOTS)\n",
    }
    for incomplete in (
        missing_stop_resource,
        foreign_selector,
        malformed_workflow,
        missing_migration_resource,
        missing_fault_driver,
        incomplete_slots,
        duplicated_native_case,
        dropped_slots,
    ):
        with pytest.raises(ValueError, match="hermetic_workflow_native_pg3_incomplete"):
            _native_lanes_from_members(incomplete)


def test_image_includes_core_blueprint_acceptance_inputs_explicitly() -> None:
    root = WORKFLOW.parents[2]
    dockerfile = (root / "Dockerfile").read_text(encoding="utf-8")
    copy_lines = {
        line.strip() for line in dockerfile.splitlines() if line.startswith("COPY ")
    }
    assert (
        "COPY README.md Dockerfile MANIFEST.sha256 compose.yaml .env.example .gitignore .dockerignore .gitattributes Open-CTCC.cmd ./"
        in copy_lines
    )
    assert "COPY config ./config" in copy_lines
    assert (
        "COPY migrations_configuration_successor ./migrations_configuration_successor"
        in copy_lines
    )
    assert (
        "COPY migrations_operational_successor ./migrations_operational_successor"
        in copy_lines
    )
    assert (
        "COPY migrations_stopped_legacy_successor ./migrations_stopped_legacy_successor"
        in copy_lines
    )
    assert (
        "COPY migrations_retained_report_successor ./migrations_retained_report_successor"
        in copy_lines
    )
    # Keep build inputs allowlisted: no real configuration or workspace copy.
    assert "COPY . ." not in copy_lines
    assert "COPY .env " not in dockerfile
    ignored = (root / ".dockerignore").read_text(encoding="utf-8").splitlines()
    assert ".env*" in ignored and "!.env.example" in ignored
    for relative in (
        "README.md",
        "Dockerfile",
        "Open-CTCC.cmd",
        "config/ctcc_core_blueprint.json",
    ):
        assert (root / relative).is_file()


PUBLIC_INPUT_RUN = ("a" * 40, "123456", "1")


@pytest.fixture
def public_support(monkeypatch, tmp_path):
    if os.name != "posix":
        pytest.skip("the native GitHub fixture uses POSIX directory custody")
    files = {
        "download-receipt.json": b'{"public":true}',
        "validation-results/image/public-assets/layer.blob": b"pinned public layer",
    }
    inventory = {
        name: (native_provision.sha(raw), None if name.endswith(".json") else len(raw))
        for name, raw in sorted(files.items())
    }
    monkeypatch.setattr(native_provision, "public_input_inventory", lambda: inventory)
    directory = tmp_path / "support"
    previous_umask = os.umask(0o077)
    try:
        directory.mkdir(mode=0o700)
        for name, raw in files.items():
            native_provision.write(directory / name, raw)
        yield directory, files
    finally:
        os.umask(previous_umask)


def test_native_public_input_round_trip_is_run_bound_and_no_clobber(
    public_support, tmp_path
):
    source, files = public_support
    capsule, restored = tmp_path / "inputs.bin", tmp_path / "restored"
    digest = native_provision.pack_public_inputs(source, capsule, *PUBLIC_INPUT_RUN)
    assert digest == native_provision.sha(capsule.read_bytes())
    native_provision.unpack_public_inputs(capsule, digest, restored, *PUBLIC_INPUT_RUN)
    assert {
        path.relative_to(restored).as_posix(): path.read_bytes()
        for path in restored.rglob("*")
        if path.is_file()
    } == files
    with pytest.raises(FileExistsError):
        native_provision.pack_public_inputs(source, capsule, *PUBLIC_INPUT_RUN)
    with pytest.raises(FileExistsError):
        native_provision.unpack_public_inputs(
            capsule, digest, restored, *PUBLIC_INPUT_RUN
        )
    assert capsule.is_file() and digest == native_provision.sha(capsule.read_bytes())


@pytest.mark.parametrize(
    "change", ["commit", "run", "attempt", "digest", "payload", "length", "trailing"]
)
def test_native_public_input_refuses_reuse_or_tampering_before_materialization(
    public_support, tmp_path, change
):
    source, _ = public_support
    capsule, restored = tmp_path / "inputs.bin", tmp_path / "restored"
    identity = list(PUBLIC_INPUT_RUN)
    digest = native_provision.pack_public_inputs(source, capsule, *identity)
    for position, field in enumerate(("commit", "run", "attempt")):
        if change == field:
            identity[position] = "b" * 40 if field == "commit" else "2"
    if change == "digest":
        digest = "0" * 64
    if change in {"payload", "length", "trailing"}:
        raw = capsule.read_bytes()
        if change == "payload":
            tampered = raw[:-1] + bytes([raw[-1] ^ 1])
        elif change == "length":
            start = len(native_provision.public_input_header(*identity))
            tampered = raw[:start] + b"\0" * 8 + raw[start + 8 :]
        else:
            tampered = raw + b"trailing"
        capsule.write_bytes(tampered)
        digest = native_provision.sha(tampered)
    with pytest.raises(ValueError, match="native_pg3_provision_refused"):
        native_provision.unpack_public_inputs(capsule, digest, restored, *identity)
    assert not restored.exists()


@pytest.mark.parametrize("change", ["extra", "missing", "hardlink", "symlink"])
def test_native_public_input_pack_refuses_unknown_or_aliased_support(
    public_support, tmp_path, change
):
    support, _ = public_support
    receipt = support / "download-receipt.json"
    outside = tmp_path / "unrelated-copy"
    capsule = tmp_path / "inputs.bin"
    if change == "extra":
        (support / "unexpected.txt").write_bytes(b"not in the public inventory")
    elif change == "missing":
        receipt.unlink()
    elif change == "hardlink":
        outside.hardlink_to(receipt)
    else:
        receipt.rename(outside)
        receipt.symlink_to(outside)
    with pytest.raises(ValueError, match="native_pg3_provision_refused"):
        native_provision.pack_public_inputs(support, capsule, *PUBLIC_INPUT_RUN)
    assert not capsule.exists()


def test_native_public_inventory_matches_frozen_runtime_and_dependency_pins():
    if os.name != "posix":
        pytest.skip("the native GitHub fixture uses POSIX directory custody")
    inventory = native_provision.public_input_inventory()
    layers = [size for name, (_, size) in inventory.items() if name.endswith(".blob")]
    wheels = [size for name, (_, size) in inventory.items() if name.endswith(".whl")]
    assert len(inventory) == 76
    assert len(layers) == 14 and sum(layers) == 160_431_899
    assert len(wheels) == 41 and sum(wheels) == 40_556_618
    assert inventory[native_provision.OCI_RECEIPT][0] == native_provision.OCI_SHA
    assert inventory[native_provision.WHEEL_RECEIPT][0] == native_provision.WHEEL_SHA
