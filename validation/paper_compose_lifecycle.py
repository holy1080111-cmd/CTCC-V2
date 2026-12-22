"""Run the synthetic stock Paper HTTP lifecycle against an isolated Compose stack."""

import hmac
import json
import re
from collections.abc import Callable
from contextlib import closing
from http.client import HTTPConnection, HTTPException
from time import monotonic, sleep
from uuid import UUID

_STATE = "/api/paper/runtime/state"
_ORDERS = "/api/paper/orders"
_READY = {
    "status": "ready",
    "database_head": "0058",
    "profile": "persistent_paper",
    "execution_authority": False,
}
_MAX_RESPONSE_BYTES = 1_048_576
_SYMBOL = "BTC-USDT-SWAP"
_READY_WINDOW_SECONDS = 15
_READY_RETRY_SECONDS = 0.25
_READY_REQUEST_TIMEOUT_SECONDS = 2


class _TransportFailure(RuntimeError):
    def __init__(self, stage: str, error: OSError | HTTPException) -> None:
        self.retryable = isinstance(error, (ConnectionError, TimeoutError))
        error_number = getattr(error, "errno", None)
        diagnostic = type(error).__name__
        if type(error_number) is int:
            diagnostic += f" errno={error_number}"
        super().__init__(
            f"Paper Compose lifecycle transport failure at {stage} ({diagnostic})"
        )


def _need(condition: bool, stage: str) -> None:
    if not condition:
        raise RuntimeError(f"Paper Compose lifecycle failed at {stage}")


def _unique_object(items):
    value = dict(items)
    if len(value) != len(items):
        raise ValueError("duplicate JSON field")
    return value


def _request(
    port: int,
    stage: str,
    path: str,
    status: int,
    *,
    method: str = "GET",
    token: str | None = None,
    runtime_id: str | None = None,
    body: dict[str, str] | None = None,
    wrong_host: bool = False,
    html: bool = False,
    timeout: float = 10,
):
    media_type = "text/html" if html else "application/json"
    headers = {"Connection": "close", "Accept": media_type}
    if token is not None:
        headers["X-CTCC-Token"] = token
    if runtime_id is not None:
        headers["X-CTCC-Paper-Runtime"] = runtime_id
    if wrong_host:
        headers["Host"] = "unrelated.invalid"
    encoded = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        encoded = json.dumps(body, separators=(",", ":")).encode("utf-8")

    # A direct connection does not read proxy settings or handle redirects.
    # Each call sends one request, including all mutations.
    with closing(HTTPConnection("127.0.0.1", port, timeout=timeout)) as connection:
        try:
            connection.connect()
            _need(connection.sock.getpeername() == ("127.0.0.1", port), stage)
            connection.request(method, path, body=encoded, headers=headers)
            with connection.getresponse() as response:
                _need(response.status == status, f"{stage} (HTTP {response.status})")
                content_type = response.getheader("Content-Type", "").split(";", 1)[0]
                _need(content_type == media_type, f"{stage} response type")
                _need(
                    response.getheader("Cache-Control") == "no-store",
                    f"{stage} cache policy",
                )
                raw = response.read(_MAX_RESPONSE_BYTES + 1)
        except (HTTPException, OSError) as error:
            raise _TransportFailure(stage, error) from None
    _need(0 < len(raw) <= _MAX_RESPONSE_BYTES, f"{stage} response size")
    if html:
        return raw
    try:
        result = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_object)
    except ValueError:
        raise RuntimeError(f"Paper Compose lifecycle invalid JSON at {stage}") from None
    _need(type(result) is dict, f"{stage} response object")
    return result


def _wait_ready(port: int, stage: str) -> int:
    deadline = monotonic() + _READY_WINDOW_SECONDS
    attempts = 0
    last_failure = None
    while (remaining := deadline - monotonic()) > 0:
        attempts += 1
        try:
            value = _request(
                port,
                stage,
                "/readiness",
                200,
                timeout=min(_READY_REQUEST_TIMEOUT_SECONDS, remaining),
            )
        except _TransportFailure as error:
            if not error.retryable:
                raise
            last_failure = error
            delay = min(_READY_RETRY_SECONDS, deadline - monotonic())
            if delay > 0:
                sleep(delay)
        else:
            _need(
                value == _READY and value["execution_authority"] is False,
                f"{stage} response body",
            )
            return attempts
    raise RuntimeError(
        f"{last_failure or stage}; readiness deadline expired after {attempts} probes"
    ) from None


def _order(label: str, **additional: str) -> dict[str, str]:
    # Same synthetic quote and protection geometry as the native Paper58 test.
    return {
        "symbol": _SYMBOL,
        "side": "long",
        "quantity": "1",
        "reference_price": "100",
        "stop_loss": "90",
        "take_profit": "120",
        "client_order_id": label,
        **additional,
    }


def _uuid(value: object, stage: str) -> str:
    if isinstance(value, str):
        try:
            if str(UUID(value)) == value:
                return value
        except ValueError:
            pass
    raise RuntimeError(f"Paper Compose lifecycle invalid identifier at {stage}")


def _installation_binding(token: str) -> str:
    _need(re.fullmatch(r"[A-Za-z0-9_-]{48,128}", token) is not None, "token format")
    return hmac.digest(
        token.encode("ascii"), b"ctcc.paper.local_runtime_installation.v1", "sha256"
    ).hex()


def _observe(
    port: int,
    stage: str,
    token: str,
    binding: str,
    read_sql_checksum,
    *,
    recovered: bool,
):
    from app.database.repositories.persistence import state_checksum
    from app.domain.paper import PaperStateView

    value = _request(port, stage, _STATE, 200, token=token)
    _need(value.get("persistent") is True, f"{stage} persistence")
    _need(value.get("recovered") is recovered, f"{stage} recovery")
    actual_binding = value.get("installation_binding")
    _need(
        isinstance(actual_binding, str)
        and actual_binding.isascii()
        and hmac.compare_digest(actual_binding, binding),
        f"{stage} installation binding",
    )
    runtime_id = _uuid(value.get("runtime_id"), stage)
    try:
        state = PaperStateView.model_validate(value.get("state"))
        checksum = state_checksum(state)
    except (TypeError, ValueError):
        raise RuntimeError(
            f"Paper Compose lifecycle invalid state at {stage}"
        ) from None
    database_checksum = read_sql_checksum()
    _need(
        isinstance(database_checksum, str)
        and re.fullmatch(r"[0-9a-f]{64}", database_checksum) is not None
        and hmac.compare_digest(database_checksum, checksum),
        f"{stage} independent SQL checksum",
    )
    return runtime_id, state, checksum


def exercise(
    base_url: str,
    token: str,
    restart: Callable[[], None],
    read_sql_checksum: Callable[[], str],
) -> dict[str, object]:
    """Exercise stock loopback HTTP against the supplied synthetic-only installation.

    restart must return after each restart is complete. read_sql_checksum must
    read the single persisted checksum through an independent SQL connection.
    """
    origin = re.fullmatch(r"http://127\.0\.0\.1:([1-9][0-9]{3,4})/?", base_url)
    _need(origin is not None, "loopback origin")
    port = int(origin.group(1))
    _need(1024 <= port <= 65535, "loopback port")
    binding = _installation_binding(token)
    sql_observations = 0

    def observe(stage: str, *, recovered: bool):
        nonlocal sql_observations
        observed = _observe(
            port, stage, token, binding, read_sql_checksum, recovered=recovered
        )
        sql_observations += 1
        return observed

    def mutate(stage, path, status, generation, body=None):
        return _request(
            port,
            stage,
            path,
            status,
            method="POST",
            token=token,
            runtime_id=generation,
            body=body,
        )

    readiness_attempts = {"initial": _wait_ready(port, "initial readiness")}
    dashboard = _request(port, "dashboard", "/dashboard/local-analysis", 200, html=True)
    _need(
        b"<title>CTCC " in dashboard and b'id="paper-section"' in dashboard, "dashboard"
    )
    _need(
        _request(port, "unauthenticated state denial", _STATE, 401)
        == {"detail": "invalid_ctcc_api_token"},
        "unauthenticated state denial",
    )
    _need(
        _request(port, "wrong Host denial", "/readiness", 403, wrong_host=True)
        == {"detail": "paper58_origin_refused"},
        "wrong Host denial",
    )

    first, empty, initial_checksum = observe("initial empty ledger", recovered=False)
    _need(not empty.orders and not empty.positions, "initial empty ledger")
    fill = mutate(
        "synthetic market fill", _ORDERS, 201, first, _order("compose-paper-market")
    )
    filled_id = _uuid(fill.get("id"), "filled order")
    _need(fill.get("status") == "filled", "synthetic market fill")
    runtime_id, filled, filled_checksum = observe(
        "committed market fill", recovered=False
    )
    _need(
        runtime_id == first
        and [(str(order.id), order.status) for order in filled.orders]
        == [(filled_id, "filled")]
        and len(filled.positions) == 1
        and str(filled.positions[0].order_id) == filled_id
        and filled.positions[0].status == "open"
        and filled_checksum != initial_checksum,
        "committed market fill",
    )
    position_id = str(filled.positions[0].id)
    pending = mutate(
        "synthetic limit order",
        _ORDERS,
        201,
        first,
        _order("compose-paper-limit", order_type="limit", limit_price="95"),
    )
    limit_id = _uuid(pending.get("id"), "pending order")
    _need(
        limit_id != filled_id and pending.get("status") == "pending",
        "synthetic limit order",
    )
    expected_orders = {filled_id: "filled", limit_id: "pending"}
    _, state, before_restart = observe("committed limit order", recovered=False)
    _need(
        len(state.orders) == 2
        and {str(order.id): order.status for order in state.orders} == expected_orders
        and [(str(position.id), position.status) for position in state.positions]
        == [(position_id, "open")]
        and before_restart != filled_checksum,
        "committed limit order",
    )

    restart()
    readiness_attempts["first_restart"] = _wait_ready(port, "first restart readiness")
    second, _, recovered = observe("first restart readback", recovered=True)
    _need(second != first and recovered == before_restart, "first restart")

    cancel_path = f"{_ORDERS}/{limit_id}/cancel"
    close_path = f"/api/paper/positions/{position_id}/close"
    close_body = {"price": "104"}
    stale = []
    for stage, path, body in (
        ("stale submit", _ORDERS, _order("compose-paper-stale")),
        ("stale cancel", cancel_path, None),
        ("stale close", close_path, close_body),
    ):
        response = mutate(stage, path, 409, first, body)
        _need(response == {"detail": "paper_runtime_changed"}, stage)
        stale.append(409)
    runtime_id, _, unchanged = observe(
        "ledger unchanged after stale writes", recovered=True
    )
    _need(
        runtime_id == second and unchanged == before_restart,
        "stale writes left ledger unchanged",
    )

    cancelled = mutate("current cancel", cancel_path, 200, second)
    _need(
        cancelled.get("id") == limit_id and cancelled.get("status") == "cancelled",
        "current cancel",
    )
    runtime_id, state, cancel_checksum = observe("committed cancel", recovered=True)
    expected_orders[limit_id] = "cancelled"
    _need(
        runtime_id == second
        and len(state.orders) == 2
        and {str(order.id): order.status for order in state.orders} == expected_orders
        and [(str(position.id), position.status) for position in state.positions]
        == [(position_id, "open")]
        and cancel_checksum != before_restart,
        "committed cancel",
    )

    closed = mutate("current close", close_path, 200, second, close_body)
    _need(
        closed.get("id") == position_id and closed.get("status") == "closed",
        "current close",
    )
    runtime_id, state, terminal = observe("committed close", recovered=True)
    _need(
        runtime_id == second
        and [(str(position.id), position.status) for position in state.positions]
        == [(position_id, "closed")]
        and terminal != cancel_checksum,
        "committed close",
    )

    restart()
    readiness_attempts["second_restart"] = _wait_ready(port, "second restart readiness")
    third, state, restored = observe("second restart readback", recovered=True)
    _need(
        third not in (first, second)
        and restored == terminal
        and len(state.orders) == 2
        and {str(order.id): order.status for order in state.orders} == expected_orders
        and [(str(position.id), position.status) for position in state.positions]
        == [(position_id, "closed")],
        "second restart terminal ledger",
    )
    return {
        "synthetic_paper_orders": len(state.orders),
        "closed_positions": len(state.positions),
        "restarts": 2,
        "readiness_probe_attempts": readiness_attempts,
        "stale_requests": stale,
        "independent_sql_observations": sql_observations,
        "initial_state_checksum": initial_checksum,
        "pre_restart_state_checksum": before_restart,
        "terminal_state_checksum": terminal,
    }


def exercise_maintenance_restart(
    port: int,
    token: str,
    maintain: Callable[[], dict[str, object]],
    read_sql_checksum: Callable[[], str],
    expected_checksum: str,
    operation: str,
) -> dict[str, object]:
    """Read back the same ledger across detached Paper maintenance."""
    binding = _installation_binding(token)
    before, _, checksum = _observe(
        port,
        f"{operation} prior ledger",
        token,
        binding,
        read_sql_checksum,
        recovered=True,
    )
    _need(checksum == expected_checksum, f"{operation} prior ledger identity")
    maintenance = maintain()
    readiness_attempts = _wait_ready(port, f"{operation} readiness")
    after, _, checksum = _observe(
        port,
        f"{operation} restored ledger",
        token,
        binding,
        read_sql_checksum,
        recovered=True,
    )
    _need(
        after != before and checksum == expected_checksum,
        f"{operation} restored ledger identity",
    )
    rejected = _request(
        port,
        f"{operation} stale runtime submit",
        _ORDERS,
        409,
        method="POST",
        token=token,
        runtime_id=before,
        body=_order("compose-paper-maintenance-stale"),
    )
    _need(
        rejected == {"detail": "paper_runtime_changed"},
        f"{operation} stale runtime denial",
    )
    final, _, checksum = _observe(
        port,
        f"{operation} stale write readback",
        token,
        binding,
        read_sql_checksum,
        recovered=True,
    )
    _need(
        final == after and checksum == expected_checksum,
        f"{operation} unchanged ledger",
    )
    return {
        **maintenance,
        "readiness_probe_attempts": readiness_attempts,
        "runtime_generation_changed": True,
        "stale_request": 409,
        "independent_sql_observations": 3,
        "preserved_state_checksum": checksum,
    }
