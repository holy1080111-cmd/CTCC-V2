"""Diagnostic preclaim pinning; synthetic source never grants trading authority."""

import asyncio
from dataclasses import replace
from datetime import timedelta

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.domain.source_primitives import canonical, decode, sha
from app.trade_evidence import g12_computational_proof_v1 as computation
from app.trade_evidence import gates
from app.trade_evidence.native_private_root_v2 import mkdir_private_evidence_child_v2
from app.trade_qualification import account_native_proof_storage as account_storage
from app.trade_qualification import g12_cold_readback_v1 as cold
from app.trade_qualification import g12_invocation_custody as custody
from app.trade_qualification import post_g12_public_runtime as runtime
from app.trade_qualification.engine import evaluate_pre_evidence
from tests.native_private_temp_v1 import _private_root_path
from tests.unit.qualification_engine_fixtures import engine_inputs, engine_source
from tests.unit.research.test_owned_public_runtime_v2 import policy as public_policy


class Clock:
    def __init__(self, at):
        self.values = [at + timedelta(milliseconds=n) for n in (1, 2, 3)]

    def __call__(self):
        return self.values.pop(0)


def original():
    source = engine_source("long")
    inputs = engine_inputs(source)
    run = evaluate_pre_evidence(source.market, **inputs)
    assert run.pre_evidence_complete
    return source, inputs, run


def test_preclaim_pins_fixed_original_without_uid_or_authority(tmp_path):
    source, inputs, run = original()
    claim = custody.prepare_g12_claim(
        tmp_path,
        source.market,
        run,
        inputs,
        account_uid=inputs["risk_inputs"].account.account_id,
        account_plan_sha256="a" * 64,
    )
    record = claim.values
    assert record["event_key"] and record["original_run_sha256"]
    assert record["entry"] == str(run.result.candidate_entry)
    assert record["stop_loss"] == str(run.result.stop_loss)
    assert record["take_profit"] == str(run.result.take_profit)
    assert record["admission"] == "DENY"
    assert record["source_authenticity_verified"] is False
    assert record["execution_authority"] is False
    assert inputs["risk_inputs"].account.account_id not in claim.claim_json.decode()
    assert "risk_inputs" not in claim.claim_json.decode()
    with pytest.raises(custody.G12InvocationCustodyError):
        custody.require_prepublication_root(claim, tmp_path)
    committed = replace(claim, db_claimed_at=source.evaluated_at - timedelta(seconds=1))
    custody.require_prepublication_root(committed, tmp_path)
    (tmp_path / source.report_id).mkdir()
    with pytest.raises(custody.G12InvocationCustodyError):
        custody.require_prepublication_root(committed, tmp_path)


def test_postpublication_requires_new_six_file_write_and_same_root(tmp_path):
    source, inputs, run = original()
    claim = custody.prepare_g12_claim(
        tmp_path,
        source.market,
        run,
        inputs,
        account_uid=inputs["risk_inputs"].account.account_id,
        account_plan_sha256="a" * 64,
    )
    committed = replace(claim, db_claimed_at=source.evaluated_at - timedelta(seconds=1))
    evidence = gates.publish_qualification_evidence(
        tmp_path,
        source.market,
        run=run,
        purpose="synthetic_test",
        clock=Clock(source.evaluated_at),
        **inputs,
    )
    publication = custody.prepare_g12_publication(committed, evidence, tmp_path)
    assert publication.admission == "DENY"
    assert publication.execution_authority is False
    assert decode(publication.publication_json)["file_sha256"]["summary.png"]
    assert publication.publication_sha256
    other = tmp_path.parent / "other-evidence-root"
    other.mkdir()
    with pytest.raises(custody.G12InvocationCustodyError):
        custody.prepare_g12_publication(committed, evidence, other)
    old = evidence.model_copy(
        update={
            "receipt": evidence.receipt.model_copy(update={"status": "already_present"})
        }
    )
    with pytest.raises(custody.G12InvocationCustodyError):
        custody.prepare_g12_publication(committed, old, tmp_path)
    report = tmp_path / source.report_id / "report.json"
    report.write_bytes(report.read_bytes() + b" ")
    with pytest.raises(custody.G12InvocationCustodyError):
        custody.prepare_g12_publication(committed, evidence, tmp_path)


def test_postcommit_computation_replays_exact_liquidity_packet(tmp_path, monkeypatch):
    source, inputs, run = original()
    claim = custody.prepare_g12_claim(
        tmp_path,
        source.market,
        run,
        inputs,
        account_uid=inputs["risk_inputs"].account.account_id,
        account_plan_sha256="a" * 64,
    )
    committed = replace(claim, db_claimed_at=source.evaluated_at - timedelta(seconds=1))
    evidence = gates.publish_qualification_evidence_liquidity_v2(
        tmp_path,
        source.market,
        run=run,
        purpose="synthetic_test",
        clock=Clock(source.evaluated_at),
        **inputs,
    )
    publication = custody.prepare_g12_publication(committed, evidence, tmp_path)
    recorded = replace(
        publication,
        db_recorded_at=evidence.receipt.completed_at + timedelta(milliseconds=1),
    )
    custody.require_committed_publication_files(committed, recorded, evidence, tmp_path)
    assert (
        custody.require_replayed_publication_computation(
            committed,
            recorded,
            evidence,
            tmp_path,
            source.market,
            run,
            inputs,
        )
        is None
    )
    original_renderer = computation.gates.render_evidence_liquidity_v2

    def changed_renderer(snapshot):
        packet = dict(original_renderer(snapshot))
        packet["summary.png"] += b"changed"
        return packet

    monkeypatch.setattr(
        computation.gates, "render_evidence_liquidity_v2", changed_renderer
    )

    async def committed_publication(_self, _claim, _publication):
        return recorded

    monkeypatch.setattr(
        custody.G12InvocationCustodyRepository,
        "publication",
        committed_publication,
    )
    repository = custody.G12InvocationCustodyRepository(async_sessionmaker())
    with pytest.raises(
        custody.G12InvocationCustodyError,
        match="^g12_custody_computation_replay_failed$",
    ):
        asyncio.run(
            runtime._complete_lineage_v2(
                repository,
                committed,
                tmp_path,
                evidence,
                source.market,
                run,
                inputs,
            )
        )
    assert (tmp_path / source.report_id / "summary.png").is_file()


def test_postcommit_original_change_denies_after_database_await(tmp_path, monkeypatch):
    source, inputs, run = original()
    claim = custody.prepare_g12_claim(
        tmp_path,
        source.market,
        run,
        inputs,
        account_uid=inputs["risk_inputs"].account.account_id,
        account_plan_sha256="a" * 64,
    )
    committed = replace(claim, db_claimed_at=source.evaluated_at - timedelta(seconds=1))
    evidence = gates.publish_qualification_evidence_liquidity_v2(
        tmp_path,
        source.market,
        run=run,
        purpose="synthetic_test",
        clock=Clock(source.evaluated_at),
        **inputs,
    )
    publication = custody.prepare_g12_publication(committed, evidence, tmp_path)
    recorded = replace(
        publication,
        db_recorded_at=evidence.receipt.completed_at + timedelta(milliseconds=1),
    )

    async def changed_after_commit(_self, _claim, _publication):
        inputs["consumed_event_keys"] = frozenset({"changed-after-commit"})
        return recorded

    monkeypatch.setattr(
        custody.G12InvocationCustodyRepository, "publication", changed_after_commit
    )
    repository = custody.G12InvocationCustodyRepository(async_sessionmaker())
    with pytest.raises(
        custody.G12InvocationCustodyError,
        match="^g12_custody_computation_replay_failed$",
    ):
        asyncio.run(
            runtime._complete_lineage_v2(
                repository,
                committed,
                tmp_path,
                evidence,
                source.market,
                run,
                inputs,
            )
        )
    assert (tmp_path / source.report_id / "report.json").is_file()


def test_postcommit_file_change_denies_before_fresh_capture(tmp_path, monkeypatch):
    source, inputs, run = original()
    claim = custody.prepare_g12_claim(
        tmp_path,
        source.market,
        run,
        inputs,
        account_uid=inputs["risk_inputs"].account.account_id,
        account_plan_sha256="a" * 64,
    )
    committed = replace(claim, db_claimed_at=source.evaluated_at - timedelta(seconds=1))
    evidence = gates.publish_qualification_evidence(
        tmp_path,
        source.market,
        run=run,
        purpose="synthetic_test",
        clock=Clock(source.evaluated_at),
        **inputs,
    )
    publication = custody.prepare_g12_publication(committed, evidence, tmp_path)
    returned = replace(
        publication,
        db_recorded_at=evidence.receipt.completed_at + timedelta(milliseconds=1),
    )

    async def changed_after_commit(_self, _claim, _publication):
        report = tmp_path / source.report_id / "report.json"
        report.write_bytes(report.read_bytes() + b" ")
        return returned

    monkeypatch.setattr(
        custody.G12InvocationCustodyRepository, "publication", changed_after_commit
    )
    repository = custody.G12InvocationCustodyRepository(async_sessionmaker())

    with pytest.raises(custody.G12InvocationCustodyError, match="postcommit"):
        asyncio.run(
            runtime._complete_lineage_v2(
                repository, committed, tmp_path, evidence, source.market, run, inputs
            )
        )


def test_postcommit_same_open_rejects_root_path_swap(tmp_path, monkeypatch):
    source, inputs, run = original()
    claim = custody.prepare_g12_claim(
        tmp_path,
        source.market,
        run,
        inputs,
        account_uid=inputs["risk_inputs"].account.account_id,
        account_plan_sha256="a" * 64,
    )
    committed = replace(claim, db_claimed_at=source.evaluated_at - timedelta(seconds=1))
    evidence = gates.publish_qualification_evidence(
        tmp_path,
        source.market,
        run=run,
        purpose="synthetic_test",
        clock=Clock(source.evaluated_at),
        **inputs,
    )
    publication = custody.prepare_g12_publication(committed, evidence, tmp_path)
    returned = replace(
        publication,
        db_recorded_at=evidence.receipt.completed_at + timedelta(milliseconds=1),
    )
    identity = custody.public_source_runtime._native_recheck_root_identity
    root_checks = 0

    def path_swapped_during_read(path):
        nonlocal root_checks
        value = identity(path)
        if path == tmp_path:
            root_checks += 1
            if root_checks == 2:
                return value[0], value[1] + 1
        return value

    monkeypatch.setattr(
        custody.public_source_runtime,
        "_native_recheck_root_identity",
        path_swapped_during_read,
    )
    with pytest.raises(custody.G12InvocationCustodyError, match="postcommit"):
        custody.require_committed_publication_files(
            committed, returned, evidence, tmp_path
        )
    assert root_checks == 2


def test_preclaim_rejects_changed_exact_account_and_existing_report(tmp_path):
    source, inputs, run = original()
    with pytest.raises(custody.G12InvocationCustodyError):
        custody.prepare_g12_claim(
            tmp_path,
            source.market,
            run,
            inputs,
            account_uid="different-account",
            account_plan_sha256="a" * 64,
        )
    (tmp_path / source.report_id).mkdir()
    with pytest.raises(custody.G12InvocationCustodyError):
        custody.prepare_g12_claim(
            tmp_path,
            source.market,
            run,
            inputs,
            account_uid=inputs["risk_inputs"].account.account_id,
            account_plan_sha256="a" * 64,
        )


def test_failed_preclaim_cannot_publish_g12_or_start_capture(tmp_path, monkeypatch):
    source, inputs, run = original()
    evidence_root, public_root = tmp_path / "evidence", tmp_path / "public"
    evidence_root.mkdir()
    public_root.mkdir()
    called = []

    async def denied(*_args, **_kwargs):
        raise custody.G12InvocationCustodyError("synthetic_preclaim_denied")

    def unexpected_publish(*_args, **_kwargs):
        called.append("g12")
        raise AssertionError("G12 after failed preclaim")

    async def unexpected_capture(*_args, **_kwargs):
        called.append("capture")
        raise AssertionError("capture after failed preclaim")

    monkeypatch.setattr(runtime, "_preclaim_lineage_v2", denied)
    monkeypatch.setattr(runtime, "_publish_lineage_v2", unexpected_publish)
    monkeypatch.setattr(runtime, "_capture_after_publication_v2", unexpected_capture)
    result = asyncio.run(
        runtime.publish_capture_public_v2(
            evidence_root,
            public_root,
            source.market,
            run=run,
            original_inputs=inputs,
            market_policy=public_policy(),
            g12_custody_repository=object(),
        )
    )
    assert result.code == "public_v2_denied" and not called
    assert result.execution_authority is False


def test_missing_custody_repository_cannot_publish_or_capture(tmp_path, monkeypatch):
    source, inputs, run = original()
    evidence_root, public_root = tmp_path / "evidence", tmp_path / "public"
    evidence_root.mkdir()
    public_root.mkdir()

    def forbidden(*_args, **_kwargs):
        pytest.fail("G12 publication without DB0039 custody")

    monkeypatch.setattr(runtime, "_publish_lineage_v2", forbidden)
    monkeypatch.setattr(runtime, "_capture_after_publication_v2", forbidden)
    result = asyncio.run(
        runtime.publish_capture_public_v2(
            evidence_root,
            public_root,
            source.market,
            run=run,
            original_inputs=inputs,
            market_policy=public_policy(),
        )
    )
    assert result.code == "public_v2_denied"
    assert result.evidence is None and result.packet is None
    assert result.execution_authority is False
    with pytest.raises(ValueError, match="^g12_custody_repository_required$"):
        asyncio.run(
            runtime._complete_lineage_v2(
                None, object(), evidence_root, object(), source.market, run, inputs
            )
        )


def test_failed_publication_readback_cannot_start_capture(tmp_path, monkeypatch):
    source, inputs, run = original()
    evidence_root, public_root = tmp_path / "evidence", tmp_path / "public"
    evidence_root.mkdir()
    public_root.mkdir()
    called = []
    token = runtime._Publication(runtime._ISSUER)

    async def preclaimed(*_args, **_kwargs):
        return object()

    def published(*_args, **_kwargs):
        called.append("g12")
        return token, object(), object(), None

    async def denied(*_args, **_kwargs):
        raise custody.G12InvocationCustodyError("synthetic_publication_readback_denied")

    async def unexpected_capture(*_args, **_kwargs):
        called.append("capture")
        raise AssertionError("capture after failed publication readback")

    monkeypatch.setattr(runtime, "_preclaim_lineage_v2", preclaimed)
    monkeypatch.setattr(runtime, "_publish_lineage_v2", published)
    monkeypatch.setattr(runtime, "_complete_lineage_v2", denied)
    monkeypatch.setattr(runtime, "_capture_after_publication_v2", unexpected_capture)
    result = asyncio.run(
        runtime.publish_capture_public_v2(
            evidence_root,
            public_root,
            source.market,
            run=run,
            original_inputs=inputs,
            market_policy=public_policy(),
            g12_custody_repository=object(),
        )
    )
    assert result.code == "public_v2_denied" and called == ["g12"]
    assert result.execution_authority is False


@pytest.fixture(scope="module")
def saved_g12_packet(tmp_path_factory):
    base = _private_root_path(tmp_path_factory.mktemp("cold-g12"))
    attempt_id = "a" * 32
    root = base / attempt_id / "g12-evidence"
    with account_storage._root_context(base) as directory:
        mkdir_private_evidence_child_v2(directory, attempt_id)
        with directory.child(attempt_id) as attempt:
            mkdir_private_evidence_child_v2(attempt, "g12-evidence")
    source, inputs, run = original()
    claim = custody.prepare_g12_claim(
        root,
        source.market,
        run,
        inputs,
        account_uid=inputs["risk_inputs"].account.account_id,
        account_plan_sha256="a" * 64,
    )
    committed = replace(claim, db_claimed_at=source.evaluated_at - timedelta(seconds=1))
    evidence = gates.publish_qualification_evidence(
        root,
        source.market,
        run=run,
        purpose="synthetic_test",
        clock=Clock(source.evaluated_at),
        **inputs,
    )
    publication = custody.prepare_g12_publication(committed, evidence, root)
    row = {
        "invocation_id": committed.invocation_id,
        "environment": "demo",
        "account_uid_sha256": committed.values["account_uid_sha256"],
        "event_key": committed.values["event_key"],
        "claim_json": committed.claim_json.decode("ascii"),
        "claim_sha256": committed.claim_sha256,
        "db_claimed_at": committed.db_claimed_at,
        "publication_claim_sha256": committed.claim_sha256,
        "publication_json": publication.publication_json.decode("ascii"),
        "publication_sha256": publication.publication_sha256,
        "db_recorded_at": evidence.receipt.completed_at + timedelta(milliseconds=1),
    }
    observed = source.evaluated_at + timedelta(days=1)
    return row, observed, base, attempt_id, root / source.report_id


@pytest.fixture
def saved_g12(saved_g12_packet):
    row, *inputs = saved_g12_packet
    return row.copy(), *inputs


def test_cold_g12_audits_exact_six_without_refreshing_the_old_deadline(saved_g12):
    row, observed, base, attempt_id, path = saved_g12
    result = cold.project_saved_g12(
        row, uid_sha256=row["account_uid_sha256"], observed_at=observed
    )
    assert result.invocation_id == row["invocation_id"] != attempt_id
    assert result.report_id == path.name
    assert result.publication_sha256 == row["publication_sha256"]
    original_bytes = (path / "report.json").read_bytes()
    assert result.report_sha256 == sha(original_bytes)
    assert cold.verify_saved_g12_files(result, base, attempt_id)
    assert cold.verify_saved_g12_files(result, base, attempt_id)
    assert not cold.verify_saved_g12_files(result, base, "../foreign")
    assert not cold.verify_saved_g12_files(result, base, result.invocation_id)
    changed_bytes = original_bytes.replace(b"synthetic_test", b"synthetic_Test", 1)
    assert changed_bytes != original_bytes and len(changed_bytes) == len(original_bytes)
    (path / "report.json").write_bytes(changed_bytes)
    assert not cold.verify_saved_g12_files(result, base, attempt_id)
    assert (path / "report.json").read_bytes() == changed_bytes
    (path / "report.json").write_bytes(original_bytes)
    assert cold.verify_saved_g12_files(result, base, attempt_id)
    extra = path / "foreign.txt"
    extra.write_bytes(b"Unexpected extra file")
    try:
        assert not cold.verify_saved_g12_files(result, base, attempt_id)
    finally:
        extra.unlink()
    assert cold.verify_saved_g12_files(result, base, attempt_id)


def test_cold_g12_same_path_with_exact_file_bytes_cannot_replace_original_root(
    saved_g12,
):
    row, observed, base, attempt_id, path = saved_g12
    result = cold.project_saved_g12(
        row, uid_sha256=row["account_uid_sha256"], observed_at=observed
    )
    root = path.parent
    backup = root.rename(root.with_name("original-attempt-evidence"))
    try:
        with account_storage._root_context(root.parent) as attempt:
            mkdir_private_evidence_child_v2(attempt, root.name)
        path.mkdir(mode=0o700)
        for file in (backup / path.name).iterdir():
            (path / file.name).write_bytes(file.read_bytes())
        assert not cold.verify_saved_g12_files(result, base, attempt_id)
    finally:
        if root.exists():
            root.rename(root.with_name("replacement-attempt-evidence"))
        backup.rename(root)
    assert cold.verify_saved_g12_files(result, base, attempt_id)


def test_cold_g12_claim_only_remains_distinct_from_complete_custody(saved_g12):
    row, observed, base, attempt_id, _ = saved_g12
    for key in (
        "publication_claim_sha256",
        "publication_json",
        "publication_sha256",
        "db_recorded_at",
    ):
        row[key] = None
    result = cold.project_saved_g12(
        row, uid_sha256=row["account_uid_sha256"], observed_at=observed
    )
    assert result.publication_sha256 is None and result.published_at is None
    assert result.report_sha256 is None
    assert not cold.verify_saved_g12_files(result, base, attempt_id)


@pytest.mark.parametrize(
    "change", ("uid", "claim", "alias", "clock", "files", "purpose")
)
def test_cold_g12_rejects_unbound_or_inconsistent_saved_rows(saved_g12, change):
    row, observed, _, _, _ = saved_g12
    uid = row["account_uid_sha256"]
    if change == "uid":
        uid = "f" * 64
    elif change == "claim":
        row["claim_json"] += " "
        row["claim_sha256"] = sha(row["claim_json"].encode("ascii"))
    elif change == "alias":
        row["publication_claim_sha256"] = None
    elif change == "clock":
        observed = row["db_claimed_at"]
    else:
        document = decode(row["publication_json"].encode("ascii"))
        if change == "files":
            document["file_sha256"]["report.json"] = "f" * 64
        else:
            document["execution_authority"] = True
        raw = canonical(document)
        row["publication_json"] = raw.decode("ascii")
        row["publication_sha256"] = sha(raw)
    with pytest.raises(
        cold.SavedG12ReadbackError, match="^saved_g12_custody_unverified$"
    ):
        cold.project_saved_g12(row, uid_sha256=uid, observed_at=observed)
