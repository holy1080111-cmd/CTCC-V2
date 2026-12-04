"""Negative/pure DATA contracts only; no genuine owner, DB or remote credit."""

import asyncio
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from app.trade_evidence import delivery_source_authority as gate
from app.trade_evidence import native_notion_delivery_source_v55 as source
from app.trade_qualification import native_continuation_guard_v1 as guard
from tests.unit.test_trade_evidence_notion_adapter import destination


@pytest.mark.parametrize("value", (None, False, True, {}, object()))
def test_flags_and_data_do_not_authorize_a_notion_request(value):
    with pytest.raises(gate.DeliverySourceAuthorityUnavailable):
        gate.require_issuer_backed_projection(
            value, adapter=None, payload=None, claim=None
        )


def test_native_source_cannot_be_constructed_from_data():
    with pytest.raises(source.NativeNotionSourceUnavailable):
        source.OwnedNativeNotionDeliverySourceV55()


def test_exact_unregistered_shell_does_not_replace_live_source_registry(tmp_path):
    empty = object.__new__(source.OwnedNativeNotionDeliverySourceV55)
    with pytest.raises(source.NativeNotionSourceUnavailable):
        source.require_prepared_native_notion_source_v55(
            empty, root=tmp_path, report_ids=("report",)
        )
    with pytest.raises(source.NativeNotionSourceUnavailable):
        source.require_native_notion_preflight_v55(empty, client=None, destination=None)
    with pytest.raises(source.NativeNotionSourceUnavailable):
        source.consume_native_notion_dispatch_v55(
            empty, adapter=None, payload=None, claim=None
        )


def test_a_private_key_without_the_actual_issuing_context_is_not_a_factory():
    with pytest.raises(source.NativeNotionSourceUnavailable):
        source._replay_actual_reporting_factory_v55(
            object(), key=source.reports._SOURCE_FACTORY_KEY_V55
        )


def test_retrospective_reporting_readback_requires_the_exact_registered_context():
    with pytest.raises(source.NativeNotionSourceUnavailable):
        source._replay_retrospective60_reporting_lease_v1(
            object(), key=source._RETROSPECTIVE60_KEY_V1
        )


@pytest.mark.parametrize("head", ("63", "64"))
def test_stopped_reporting_readback_requires_its_own_registered_context(head):
    replay = getattr(source, f"_replay_retrospective{head}_reporting_lease_v1")
    own_key = getattr(source, f"_RETROSPECTIVE{head}_KEY_V1")
    other_key = (
        source._RETROSPECTIVE64_KEY_V1
        if head == "63"
        else source._RETROSPECTIVE63_KEY_V1
    )
    for key in (own_key, other_key, source._RETROSPECTIVE60_KEY_V1):
        with pytest.raises(source.NativeNotionSourceUnavailable):
            if head == "64":
                replay(
                    object(),
                    key=key,
                    factory_key=source.reports._SOURCE_FACTORY_KEY_V55,
                )
            else:
                replay(object(), key=key)


def test_db0064_full_replay_requires_the_factory_key_before_reading_its_lease(
    monkeypatch,
):
    binding = object()
    monkeypatch.setitem(source._ISSUING, binding, {"phase": "READING"})

    def unexpected(*args, **kwargs):
        pytest.fail("the factory key must be checked before reading the lease")

    monkeypatch.setattr(
        source.current58, "retrospective64_reporting_context_v1", unexpected
    )
    with pytest.raises(source.NativeNotionSourceUnavailable):
        source._replay_retrospective64_reporting_lease_v1(
            binding, key=source._RETROSPECTIVE64_KEY_V1, factory_key=object()
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("clock", ("utc", "monotonic"))
async def test_native_notion_expiry_refuses_on_each_exact_clock_boundary(
    monkeypatch, clock
):
    stamp = {"utc_ns": 1_800_000_000_000_000_000, "monotonic_ns": 10_000_000_000}
    wall = source.utc_from_ns(stamp["utc_ns"])
    task = asyncio.current_task()
    settings = SimpleNamespace(diagnostic=True)
    monkeypatch.setattr(guard, "check_saved_native_guard_v1", lambda _: None)
    monkeypatch.setattr(source.configured, "get_settings", lambda: settings)
    monkeypatch.setattr(source.native_clock, "native_stamp", lambda: stamp)
    state = {
        "task": lambda: task,
        "root_pin": SimpleNamespace(check=lambda: None),
        "last": stamp,
        "context": source.account._context()[:3],
        "settings": settings,
        "settings_pin": source.account._v3_data_pin(settings.__dict__),
        "expires_at": wall if clock == "utc" else wall + timedelta(seconds=1),
        "monotonic_deadline_ns": stamp["monotonic_ns"]
        + (0 if clock == "monotonic" else 1_000_000_000),
    }
    with pytest.raises(source.NativeNotionSourceUnavailable) as failure:
        source._check(state)
    assert failure.value.expired_clock == clock
    assert str(failure.value) == "notion_native_historical_source_unavailable"


@pytest.mark.asyncio
@pytest.mark.parametrize("head", ("63", "64"))
@pytest.mark.parametrize("admission_seconds", (29, 30))
async def test_stopped_reporting_admission_and_read_have_separate_deadlines(
    monkeypatch, tmp_path, head, admission_seconds
):
    # Exercise the issuing state machine only. No database or delivery source
    # is opened, and the synthetic reader always refuses before returning data.
    second = 1_000_000_000
    start = {"utc_ns": 1_800_000_000 * second, "monotonic_ns": 10 * second}
    elapsed = 0
    events = []
    budgets = []
    timeout = asyncio.timeout
    lease = object()
    factory = SimpleNamespace(kw={"bind": object()})
    selected = SimpleNamespace(writer_factory=factory)
    settings = source.configured.Settings.model_construct(
        **(
            dict.fromkeys(source.current58.native_only_lifespan._MUST_BE_FALSE, False)
            | {
                "environment": "production",
                "notion_outbox_enabled": True,
                "submission_outbox_enabled": True,
                "notion_outbox_root": str(tmp_path),
                "submission_outbox_root": str(tmp_path),
                "notion_outbox_destination_file": str(tmp_path / "unused"),
                "notion_outbox_destination_sha256": "b" * 64,
            }
        ),
    )

    def stamp():
        return {clock: value + elapsed * second for clock, value in start.items()}

    def record_timeout(seconds):
        budgets.append(seconds)
        return timeout(seconds)

    def load_destination(*_):
        nonlocal elapsed
        elapsed = 1
        return destination()

    async def admit():
        nonlocal elapsed
        assert not source._ISSUING
        events.append("admit")
        elapsed = admission_seconds
        return lease

    async def close(value):
        assert value is lease
        events.append("close")

    async def read(binding, *, key):
        nonlocal elapsed
        assert key is source._REPOSITORY_KEY_V55
        events.append("read")
        state = source._ISSUING[binding]
        elapsed = 31
        source._check(state)
        assert state["phase"] == "READING"
        assert state["monotonic_deadline_ns"] == start["monotonic_ns"] + 59 * second
        assert state["expires_at"] == source.utc_from_ns(start["utc_ns"] + 59 * second)
        raise source.current_projection.Current58NotionProjectionRefused("lineage")

    monkeypatch.setattr(source.configured, "get_settings", lambda: settings)
    monkeypatch.setattr(source.native_clock, "native_stamp", stamp)
    monkeypatch.setattr(source.asyncio, "timeout", record_timeout)
    monkeypatch.setattr(guard, "save_native_guard_v1", lambda *_: None)
    monkeypatch.setattr(guard, "check_saved_native_guard_v1", lambda _: None)
    monkeypatch.setattr(
        source.root_pin,
        "pin_outbox_root_v1",
        lambda _: nullcontext(SimpleNamespace(check=lambda: None)),
    )
    monkeypatch.setattr(source.notion_binding, "load_destination", load_destination)
    monkeypatch.setattr(source.history, "_factory_pin", lambda _: "fixture")
    monkeypatch.setattr(
        source.account, "_database_connection_pin_v4", lambda _: "fixture"
    )
    # The wrapper pins the I/O replaced in this test. Keep its settings predicate.
    monkeypatch.setattr(
        source.current58,
        f"require_retrospective{head}_reporting_settings_v1",
        source.current58._require_retrospective_reporting_settings,
    )
    monkeypatch.setattr(
        source.current58, f"acquire_retrospective{head}_reporting_v1", admit
    )
    monkeypatch.setattr(
        source.current58, f"close_retrospective{head}_reporting_v1", close
    )
    monkeypatch.setattr(
        source.current58,
        f"retrospective{head}_reporting_context_v1",
        lambda *_args, **_kwargs: (selected, None),
    )
    monkeypatch.setattr(
        source.current_projection,
        f"read_retrospective{head}_notion_projection_v1",
        read,
    )

    with pytest.raises(source.NativeNotionSourceUnavailable) as denied:
        await source._acquire_native_notion_delivery_source_v55(
            root=tmp_path,
            report_id="report",
            expected_envelope_sha256="a" * 64,
            retrospective_head=f"00{head}",
        )
    if admission_seconds == 29:
        assert denied.value.stage == "lineage"
        assert events == ["admit", "read", "close"]
        assert budgets == [29, 30]
    else:
        cause = denied.value.__context__
        assert isinstance(cause, source.NativeNotionSourceUnavailable)
        assert cause.expired_clock == "utc"
        assert events == ["admit", "close"]
        assert budgets == [29]
    assert not source._ISSUING and not source._CAPS and not source._UNKNOWN


def test_callback_object_is_rejected_before_any_attribute_is_called():
    class Callback:
        def __getattribute__(self, name):
            pytest.fail("caller object callback must not supply source authority")

    with pytest.raises(source.NativeNotionSourceUnavailable):
        source.require_native_notion_dispatch_v55(Callback(), adapter=None)


def test_metadata_shape_is_data_only_and_preserves_distinct_xid_requirement():
    now = datetime(2026, 11, 3, 1, tzinfo=UTC)
    data = ("writer", "writer", "none", 1, False, False, False, 1, "1", now)
    assert source._metadata(data) == data
    for offset, invalid in ((0, ""), (2, "writer"), (4, True), (7, 0), (8, "0")):
        changed = list(data)
        changed[offset] = invalid
        with pytest.raises(source.NativeNotionSourceUnavailable):
            source._metadata(tuple(changed))


def test_real_source_guard_rejects_a_replaced_db_reader(monkeypatch):
    monkeypatch.setattr(
        source.reports,
        "read_native_notion_projection_v55",
        lambda *args, **kwargs: None,
    )
    with pytest.raises(guard.NativeSourceClosureError):
        source._NATIVE_GUARD()


@pytest.mark.parametrize(
    "stage", ("metadata", "first_read", "dispose", "synthetic_private_dsn")
)
def test_source_diagnostic_phase_is_closed_and_never_echoes_private_text(stage):
    error = source.NativeNotionSourceUnavailable(stage)
    assert str(error) == "notion_native_historical_source_unavailable"
    assert error.stage == ("admission" if stage == "synthetic_private_dsn" else stage)


@pytest.mark.asyncio
async def test_current58_reader_refuses_foreign_binding_with_safe_phase_before_sql():
    from app.database.repositories import (
        native_current58_notion_projection_v1 as current,
    )

    with pytest.raises(current.Current58NotionProjectionRefused) as failure:
        await current.read_current58_notion_projection_v1(object(), key=object())
    assert str(failure.value) == "current58_notion_projection_refused"
    assert failure.value.stage == "lease"


@pytest.mark.asyncio
@pytest.mark.parametrize("head", ("63", "64"))
async def test_stopped_reader_refuses_foreign_binding_before_sql(head):
    from app.database.repositories import (
        native_current58_notion_projection_v1 as current,
    )

    with pytest.raises(current.Current58NotionProjectionRefused) as failure:
        reader = getattr(current, f"read_retrospective{head}_notion_projection_v1")
        await reader(object(), key=object())
    assert failure.value.stage == "lease"


@pytest.mark.parametrize("component", ("identity_pin", "private_acl"))
def test_real_notion_guard_pins_root_identity_and_nested_privacy_checks(
    monkeypatch, component
):
    if component == "identity_pin":
        monkeypatch.setattr(source.root_pin._RootIdentityPin, "check", lambda _: None)
    else:
        monkeypatch.setattr(
            source.root_pin.private_root, "_windows_private", lambda _: None
        )
    with pytest.raises(guard.NativeSourceClosureError):
        source._NATIVE_GUARD()
