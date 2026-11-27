"""Normal typed requests and denied forged ownership; no DB, venue or Arm."""

import asyncio
import json
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from app.database.repositories import native_protective_hold_v1 as hold_repository
from app.demo_automation import DemoAutomationSafetyError
from app.demo_automation import native_caller_v2 as caller
from app.demo_automation.native_requests_v2 import (
    PROTECTED_ENTRY_CONFIRMATION_V1,
    NativeDemoArmExecuteRequestV2,
    NativeDemoProtectedEntryRequestV1,
)
from app.domain import native_protective_hold_schema_v58 as hold_schema
from app.domain import native_submission_binding_schema_v58 as submission_schema
from app.domain.demo_automation import ARM_PHRASE, EXECUTE_PHRASE
from app.exchange.okx import native_demo_write_v2 as write
from app.exchange.okx import native_reconciliation_observation_v1 as read
from app.trade_qualification import control_bound_ledger as bound
from app.trade_qualification import native_postsubmit_reconciliation_v1 as post
from app.trade_qualification import native_protected_hold_lifecycle_v1 as holding
from app.trade_qualification import native_protected_hold_recovery_v1 as recovery
from tests.unit.native_function_primitive_fixture_v1 import foreign_primitive_v1


def _retrospective_page(role, path, query, rows):
    """Synthetic typed DATA; it cannot register a source or create a GET lease."""
    started = datetime(2026, 11, 27, 1, 0, tzinfo=UTC)
    return (
        role,
        read.DemoReconciliationObservationV1(
            path=path,
            parameters=read.checked_query(path, query),
            request_url="https://www.okx.com" + path,
            request_signature_sha256="a" * 64,
            read_session_id="synthetic-only",
            started_at=started,
            started_monotonic_ns=1,
            headers_at=started,
            headers_monotonic_ns=2,
            eof_at=started,
            eof_monotonic_ns=3,
            http_status=200,
            raw_headers=(),
            raw_body=json.dumps({"code": "0", "data": rows}).encode(),
            certificate_sha256="b" * 64,
            tls_hostname="www.okx.com",
        ),
    )


def _retrospective_case(*, entry_state="filled", pending_oco=False, changes=None):
    """Clone the actual collector with only its source and GET edges replaced."""
    instrument = "BTC-USDT-SWAP"
    client_id = "CTCCOCO1"
    entry = {
        "ordId": "101",
        "state": entry_state,
        "cTime": "1795741200000",
        "attachAlgoOrds": [{"attachAlgoClOrdId": client_id}],
    }
    algo = {
        "algoId": "202",
        "algoClOrdId": client_id,
        "instId": instrument,
        "state": "effective",
        "ordIdList": ["303"],
    }
    child = {"ordId": "303", "instId": instrument}
    for key, value in (changes or {}).items():
        {"entry": entry, "algo": algo, "child": child}[key].update(value)
    prefix = [
        _retrospective_page(
            "order_before",
            "/api/v5/trade/order",
            {"instId": instrument, "clOrdId": "CTCCENTRY1"},
            [entry],
        ),
        _retrospective_page("positions", "/api/v5/account/positions", {}, []),
        _retrospective_page(
            "pending_orders", "/api/v5/trade/orders-pending", {"limit": "100"}, []
        ),
    ]
    for kind in read.ALGO_TYPES:
        rows = [{"algoId": "91"}] if pending_oco and kind == "oco" else []
        prefix.append(
            _retrospective_page(
                "algo_" + kind,
                "/api/v5/trade/orders-algo-pending",
                {"ordType": kind, "limit": "100"},
                rows,
            )
        )
        if rows:
            prefix.append(
                _retrospective_page(
                    "algo_" + kind,
                    "/api/v5/trade/orders-algo-pending",
                    {"ordType": kind, "limit": "100", "after": "91"},
                    [],
                )
            )
    inner = {
        "exact_order": {"instId": instrument, "clOrdId": "CTCCENTRY1"},
        "protection_client_order_id": client_id,
    }
    target = SimpleNamespace(
        intent=SimpleNamespace(
            canonical_json=json.dumps({"intent_json": json.dumps(inner)})
        )
    )
    state = {
        "kind": "recovery",
        "target": target,
        "recovery_protected_entry_purpose": object(),
        "recovery_history_loaded": True,
        "recovery_close_history": None,
        "normal_protected_history": None,
        "read_lease": object(),
        "observations": prefix,
    }
    calls = []

    responses = {
        "retrospective_parent_by_id": [entry],
        "retrospective_algo_by_client": [algo],
        "exit_order_before": [child],
    }

    async def synthetic_get(_state, role, path, query):
        assert _state is state
        calls.append((role, path, query))
        return responses.get(role, [])

    async def synthetic_pages(_state, role, path, query, cursor):
        assert _state is state
        calls.append((role, path, query, cursor))

    synthetic_post = SimpleNamespace(
        _source=lambda actual: SimpleNamespace(
            control_owner=actual.get("_control_owner")
        ),
        _need=post._need,
        _get=synthetic_get,
        _pages=synthetic_pages,
        facts=post.facts,
        read=post.read,
    )
    collector = foreign_primitive_v1(
        recovery.collect_retrospective_original_oco_v1,
        {"_NATIVE_GUARD": lambda: None, "post": synthetic_post},
    )
    return collector, state, calls, responses


@pytest.mark.asyncio
async def test_marked_retrospective_oco_collects_exact_reverse_id_routes():
    collector, state, calls, _ = _retrospective_case()
    assert await collector(state) is True
    assert state["phase"] == "fresh_retrospective_original_oco_gets"
    instrument = "BTC-USDT-SWAP"
    child_query = {"instId": instrument, "ordId": "303"}
    window = {
        "begin": "1795741200000",
        "end": str(int(state["observations"][0][1].started_at.timestamp() * 1000)),
    }
    assert calls == [
        (
            "retrospective_parent_by_id",
            "/api/v5/trade/order",
            {"instId": instrument, "ordId": "101"},
        ),
        (
            "retrospective_algo_by_client",
            "/api/v5/trade/order-algo",
            {"algoClOrdId": "CTCCOCO1"},
        ),
        ("exit_order_before", "/api/v5/trade/order", child_query),
        (
            "exit_fills_recent",
            "/api/v5/trade/fills",
            {"instType": "SWAP", **child_query},
            "billId",
        ),
        (
            "exit_fills_history",
            "/api/v5/trade/fills-history",
            {"instType": "SWAP", **child_query},
            "billId",
        ),
        (
            "exit_all_fills_recent",
            "/api/v5/trade/fills",
            {"instType": "SWAP", **window},
            "billId",
        ),
        (
            "exit_all_fills_history",
            "/api/v5/trade/fills-history",
            {"instType": "SWAP", **window},
            "billId",
        ),
        ("exit_bills_recent", "/api/v5/account/bills", window, "billId"),
        ("exit_bills_archive", "/api/v5/account/bills-archive", window, "billId"),
        ("exit_order_after", "/api/v5/trade/order", child_query),
        (
            "protection_after",
            "/api/v5/trade/order-algo",
            {"algoId": "202"},
        ),
        ("retrospective_config_after", "/api/v5/account/config", {}),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("entry_state", "pending_oco"),
    [("live", False), ("canceled", False), ("filled", True)],
)
async def test_retrospective_oco_keeps_active_or_nonflat_prefix_unextended(
    entry_state, pending_oco
):
    collector, state, calls, _ = _retrospective_case(
        entry_state=entry_state, pending_oco=pending_oco
    )
    assert await collector(state) is False
    assert calls == []
    assert "phase" not in state


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "missing_boundary",
    (
        "kind",
        "purpose",
        "history_loaded",
        "close_history",
        "normal_history",
        "read_lease",
        "control_owner",
    ),
)
async def test_retrospective_oco_needs_marked_fresh_recovery_before_get(
    missing_boundary,
):
    collector, state, calls, _ = _retrospective_case()
    if missing_boundary == "kind":
        state["kind"] = "current"
    elif missing_boundary == "purpose":
        del state["recovery_protected_entry_purpose"]
    elif missing_boundary == "history_loaded":
        state["recovery_history_loaded"] = False
    elif missing_boundary == "close_history":
        state["recovery_close_history"] = object()
    elif missing_boundary == "normal_history":
        state["normal_protected_history"] = object()
    elif missing_boundary == "read_lease":
        state["read_lease"] = None
    else:
        state["_control_owner"] = object()
    with pytest.raises(post.NativePostsubmitError):
        await collector(state)
    assert calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("conflict", "expected_roles"),
    (
        ("changed_parent", ("retrospective_parent_by_id",)),
        ("foreign_attached_client", ("retrospective_parent_by_id",)),
        (
            "multiple_algos",
            ("retrospective_parent_by_id", "retrospective_algo_by_client"),
        ),
        (
            "multiple_children",
            ("retrospective_parent_by_id", "retrospective_algo_by_client"),
        ),
        (
            "multiple_child_rows",
            (
                "retrospective_parent_by_id",
                "retrospective_algo_by_client",
                "exit_order_before",
            ),
        ),
    ),
)
async def test_retrospective_oco_rejects_conflicting_algo_or_child_before_pages(
    conflict, expected_roles
):
    changes = None
    if conflict == "foreign_attached_client":
        changes = {"entry": {"attachAlgoOrds": [{"attachAlgoClOrdId": "FOREIGN"}]}}
    elif conflict == "multiple_children":
        changes = {"algo": {"ordIdList": ["303", "304"]}}
    collector, state, calls, responses = _retrospective_case(changes=changes)
    if conflict == "changed_parent":
        responses["retrospective_parent_by_id"] = [
            {**responses["retrospective_parent_by_id"][0], "ordId": "999"}
        ]
    elif conflict == "multiple_algos":
        responses["retrospective_algo_by_client"].append(
            dict(responses["retrospective_algo_by_client"][0])
        )
    elif conflict == "multiple_child_rows":
        responses["exit_order_before"].append(dict(responses["exit_order_before"][0]))
    with pytest.raises(post.NativePostsubmitError):
        await collector(state)
    assert tuple(call[0] for call in calls) == expected_roles
    assert not any(len(call) == 4 for call in calls)


def _request(**changes):
    raw = {
        "instrument_id": "BTC-USDT-SWAP",
        "strategy": "trend_pullback",
        "contracts": "1",
        "leverage": 3,
        "arm_confirmation": ARM_PHRASE,
        "execute_confirmation": EXECUTE_PHRASE,
        "hold_confirmation": PROTECTED_ENTRY_CONFIRMATION_V1,
    }
    raw.update(changes)
    return NativeDemoProtectedEntryRequestV1(**raw)


def test_new_owned_lifecycle_and_data_recovery_guards_compile_coherently():
    holding._NATIVE_GUARD()
    recovery._NATIVE_GUARD()


def test_normal_mode_binds_extra_exact_phrase_to_same_original_frozen_entry():
    request = _request()
    planned = caller._freeze_request_v2(request)
    assert (
        planned.action == "arm_execute"
        and planned.confirmation == PROTECTED_ENTRY_CONFIRMATION_V1
    )
    original = request.model_dump(exclude={"hold_confirmation"})
    legacy = caller._freeze_request_v2(NativeDemoArmExecuteRequestV2(**original))
    assert legacy.confirmation is None and legacy != planned
    assert legacy.protected_request_sha256 is None
    assert (
        planned.instrument_id,
        planned.strategy,
        planned.contracts,
        planned.leverage,
    ) == (legacy.instrument_id, legacy.strategy, legacy.contracts, legacy.leverage)
    request.contracts = "1.0"
    assert caller._freeze_request_v2(request).contracts == planned.contracts
    with pytest.raises(DemoAutomationSafetyError):
        caller._check_request_v2(request, planned)


@pytest.mark.parametrize(
    "change",
    [
        {"hold_confirmation": "true"},
        {"hold_confirmation": True},
        {"hold_confirmation": None},
        {"hold_confirmation": PROTECTED_ENTRY_CONFIRMATION_V1 + " "},
    ],
)
def test_constructed_or_mutated_normal_phrase_cannot_grant_arm(change):
    with pytest.raises(ValidationError):
        _request(**change)
    request = NativeDemoProtectedEntryRequestV1.model_construct(
        **{**_request().model_dump(), **change}
    )
    with pytest.raises(DemoAutomationSafetyError):
        caller._freeze_request_v2(request)


def test_normal_holding_is_not_an_extra_flag_on_acceptance_request():
    raw = _request().model_dump()
    with pytest.raises(ValidationError):
        NativeDemoArmExecuteRequestV2(**raw)
    request = _request()
    planned = caller._freeze_request_v2(request)
    request.__dict__["hold_confirmation"] = "changed"
    with pytest.raises(DemoAutomationSafetyError):
        caller._check_request_v2(request, planned)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mismatch",
    (
        None,
        "unregistered_caller",
        "different_task",
        "acceptance_request",
        "forged_response_dto",
        "different_observed",
        "different_transport",
        "unfinished_attempt",
        "different_owner",
        "different_selection",
    ),
)
async def test_protected_entry_caller_requires_exact_owned_response(mismatch):
    """Exercise original validation logic with inert ownership and transport."""
    request = _request()
    observed, controller, selection, owner, service = (object() for _ in range(5))
    transport = {"state": "spent"}
    response = post.NativeSubmissionResponseDataV1(None, observed, None, transport)
    source = post.NativeReconciliationSourceContextV1(
        None, None, None, "synthetic", "a" * 64, object(), owner
    )
    attempt = object.__new__(write._SubmissionAttempt)
    attempt._state = transport
    attempt._closed = True
    protected_caller = {
        "service": service,
        "settings": SimpleNamespace(
            trading_mode="okx_demo",
            okx_demo_enabled=True,
            live_trading=False,
            okx_live_enabled=False,
            okx_live_allow_order_writes=False,
            okx_live_auto_execution=False,
            paper_auto_execution=False,
        ),
        "task": asyncio.current_task(),
        "revoked": False,
        "original_native_request": request,
        "frozen_native_plan": caller._freeze_request_v2(request),
        "submitted_or_unknown": True,
        "database_head": "0058",
        "observed": observed,
        "protected_entry_attempt": attempt,
        "controller": controller,
        "selection": selection,
    }
    state = {
        "kind": "current",
        "protected_entry_caller": protected_caller,
        "response_source": response,
    }
    owner_record = {"owner": owner, "identity_selection": selection}
    ready = foreign_primitive_v1(
        caller._ready,
        {
            "_service": lambda _: protected_caller["settings"],
            "_ACTIVE": {service: protected_caller},
        },
    )
    # This cloned primitive has foreign globals. No product registry or guard
    # is replaced and a matching synthetic graph grants no native authority.
    require_caller = foreign_primitive_v1(
        post._require_protected_entry_caller_v1,
        {
            "_caller": SimpleNamespace(
                _ready=ready, _check_request_v2=caller._check_request_v2
            ),
            "_control_owner55": SimpleNamespace(
                _REQUIRE_KERNEL=lambda: None, _HANDLES={controller: owner_record}
            ),
        },
    )
    if mismatch == "unregistered_caller":
        state["protected_entry_caller"] = protected_caller.copy()
    elif mismatch == "different_task":
        protected_caller["task"] = object()
    elif mismatch == "acceptance_request":
        protected_caller["original_native_request"] = NativeDemoArmExecuteRequestV2(
            **request.model_dump(exclude={"hold_confirmation"})
        )
    elif mismatch == "forged_response_dto":
        state["response_source"] = SimpleNamespace(
            observed=observed, transport_state=transport
        )
    elif mismatch == "different_observed":
        protected_caller["observed"] = object()
    elif mismatch == "different_transport":
        attempt._state = transport.copy()
    elif mismatch == "unfinished_attempt":
        attempt._closed = False
    elif mismatch == "different_owner":
        owner_record["owner"] = object()
    elif mismatch == "different_selection":
        owner_record["identity_selection"] = object()

    if mismatch is None:
        assert require_caller(state, source) is None
    else:
        with pytest.raises((DemoAutomationSafetyError, post.NativePostsubmitError)):
            require_caller(state, source)


@pytest.mark.parametrize("same_readback", (True, False))
def test_recovered_hold_result_requires_same_readback_as_protected_fill(same_readback):
    assessment = post.facts.NativeReconciliationAssessmentV1(
        b"synthetic-assessment", "filled_and_protected_hold_retained", False, True
    )
    generic = post.NativeReconciliationResultV1(
        "a" * 64,
        assessment.classification,
        "b" * 64,
        post.facts.sha(assessment.receipt_json),
        True,
    )
    pages, metadata = (object(),), ("synthetic-readback", object())
    binding = object()
    state = {
        "binding": binding,
        "kind": "recovery",
        "reservation_id": generic.reservation_id,
        "recovery_protected_entry_purpose": object(),
        "verified_filled_readback": (generic.outcome_id, assessment, pages, metadata),
        "durable_observations": pages,
        "normal_hold_committed": (
            "c" * 64,
            b"synthetic-HOLD",
            metadata if same_readback else ("synthetic-readback", metadata[1]),
        ),
    }
    with pytest.raises(post.NativePostsubmitError):
        post._recovered_protected_entry_result_v1(state, generic)
    assert "verified_normal_protected_recovery" not in state

    # Isolated DATA projection only. Even a matching synthetic proof failed
    # the defining-namespace native registry above.
    project = foreign_primitive_v1(
        post._recovered_protected_entry_result_v1, {"_identity": lambda _: None}
    )
    if not same_readback:
        with pytest.raises(post.NativePostsubmitError):
            project(state, generic)
        assert "verified_normal_protected_recovery" not in state
        return

    result = project(state, generic)
    assert result.classification == "original_position_protected_hold_retained"
    assert result.outcome_id == "c" * 64
    assert result.risk_hold_retained is True
    assert result.execution_authority is result.order_retry_authority is False
    assert state["verified_normal_protected_recovery"] == (
        result,
        assessment,
        pages,
        metadata,
    )
    assert "owned_filled_result" not in state


def test_durable_normal_purpose_refuses_close_without_original_caller_state():
    purpose = bound.NormalProtectedEntryPurposeV1(
        operator_request_sha256="a" * 64,
        reservation_id="b" * 64,
        reservation_request_sha256="c" * 64,
        inner_intent_sha256="d" * 64,
    )
    state = {
        "target": SimpleNamespace(
            intent=SimpleNamespace(normal_protected_entry_purpose=purpose)
        )
    }
    take_close = foreign_primitive_v1(
        post._take_native_filled_result_for_close_v1,
        {
            "_filled_result_record_for_close_v1": lambda *_args, **_kwargs: (
                state,
                None,
                None,
            )
        },
    )
    with pytest.raises(post.NativePostsubmitError):
        take_close(object(), key=object())
    assert "filled_result_taken_for_close" not in state


@pytest.mark.asyncio
async def test_constructed_hold_result_never_creates_owned_retirement():
    completion = holding.NativeProtectedHoldCompletionV1(
        "a" * 64, "b" * 64, "c" * 64, object()
    )
    with pytest.raises(ValueError):
        holding.take_owned_protected_hold_completion_v1(
            completion, {}, key=caller._SETTLEMENT_KEY_V1
        )
    assert completion.risk_hold_retained is completion.entry_authority_revoked is True
    assert completion.execution_authority is completion.order_retry_authority is False


@pytest.mark.asyncio
async def test_unowned_data_fields_never_invoke_foreign_hash_or_equality():
    class Foreign:
        def __hash__(self):
            raise AssertionError("unowned DATA hash executed")

        def __eq__(self, other):
            raise AssertionError("unowned DATA equality executed")

    completion = holding.NativeProtectedHoldCompletionV1(
        "a" * 64, "b" * 64, "c" * 64, Foreign()
    )
    with pytest.raises(ValueError):
        holding.take_owned_protected_hold_completion_v1(
            completion, {}, key=caller._SETTLEMENT_KEY_V1
        )


@pytest.mark.asyncio
async def test_unregistered_data_recovery_cannot_call_get_or_resolve(monkeypatch):
    called = []

    def refuse(_state):
        called.append("original-source-refusal")
        raise ValueError("synthetic-original-source-refusal")

    # Foreign primitive exercises ordering only; it is explicitly not a native
    # source/caller/DB witness and cannot pass the exported production guard.
    primitive = foreign_primitive_v1(
        recovery.reconcile_owned_protected_history_v1,
        {"_NATIVE_GUARD": lambda: None, "post": SimpleNamespace(_source=refuse)},
    )
    with pytest.raises(ValueError, match="synthetic-original-source-refusal"):
        await primitive({})
    assert called == ["original-source-refusal"]


@pytest.mark.asyncio
async def test_installed_schema_uses_bare_pg_argument_types_and_refuses_named_substitution():
    """Synthetic SQL metadata handoff only; not an actual PostgreSQL receipt."""
    rows = [
        (
            hold_schema.FUNCTION,
            hold_schema.FUNCTION_IDENTITY,
            hold_schema.PREDICATE_BODY_SHA256,
            False,
            ["search_path=pg_catalog, pg_temp"],
        ),
        (
            "qualification_reservation_update",
            "",
            hold_schema.CURRENT_BODY_SHA256,
            False,
            ["search_path=pg_catalog, pg_temp"],
        ),
        (
            submission_schema.FUNCTION,
            "",
            submission_schema.CURRENT_BODY_SHA256,
            False,
            None,
        ),
    ]

    class SyntheticSession:
        async def execute(self, query):
            sql = str(query)
            assert "pg_catalog.oidvectortypes(p.proargtypes)" in sql
            assert "pg_get_function_identity_arguments" not in sql
            return SimpleNamespace(all=lambda: rows)

    await hold_repository._require_installed_schema(None, SyntheticSession())
    rows[0] = (
        rows[0][0],
        "rid text, closing_at timestamp with time zone",
        *rows[0][2:],
    )
    with pytest.raises(ValueError):
        await hold_repository._require_installed_schema(None, SyntheticSession())
