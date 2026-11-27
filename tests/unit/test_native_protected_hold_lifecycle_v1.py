"""Normal typed requests and denied forged ownership; no DB, venue or Arm."""

import asyncio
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
from app.trade_qualification import control_bound_ledger as bound
from app.trade_qualification import native_postsubmit_reconciliation_v1 as post
from app.trade_qualification import native_protected_hold_lifecycle_v1 as holding
from app.trade_qualification import native_protected_hold_recovery_v1 as recovery
from tests.unit.native_function_primitive_fixture_v1 import foreign_primitive_v1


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
