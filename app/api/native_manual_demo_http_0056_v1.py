"""Manual native Demo controls and stopped observation."""

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute

from app.api.routers import demo_automation as demo
from app.api.routers.system import liveness
from app.api.security import require_ctcc_token
from app.dashboard.native_manual_demo_0056_v1 import manual_demo_dashboard_0056_v1

_CURRENT_RECONCILIATION = "/api/demo-automation/native/current-reconciliation"
_G12_EVIDENCE = "/api/demo-automation/native/g12-evidence"
_STOPPED_HEADS = ("0062", "0063")
_RECOVERY_ROUTES = frozenset(
    {
        ("GET", "/"),
        ("GET", "/dashboard"),
        ("GET", "/liveness"),
        ("GET", "/readiness"),
        ("GET", "/api/demo-automation/status"),
        ("GET", "/api/demo-automation/history"),
        ("GET", "/api/demo-automation/native/journal"),
        ("GET", _G12_EVIDENCE),
        ("POST", "/api/demo-automation/stop"),
        ("POST", "/api/demo-automation/emergency-stop"),
        ("POST", "/api/demo-automation/native/reconcile"),
    }
)
_OBSERVATION_ROUTES = frozenset(
    {
        ("GET", "/"),
        ("GET", "/dashboard"),
        ("GET", "/liveness"),
        ("GET", "/readiness"),
        ("GET", "/api/demo-automation/status"),
        ("GET", "/api/demo-automation/history"),
        ("GET", _CURRENT_RECONCILIATION),
    }
)


async def _require_ready(request: Request):
    head = getattr(request.app.state, "native_manual_demo_database_head", None)
    if (
        getattr(request.app.state, "native_manual_demo_recovery_confirmed", None)
        is not True
        or type(head) is not str
        or head not in ("0056", "0057", "0058", "0059", *_STOPPED_HEADS)
    ):
        raise HTTPException(
            status_code=503, detail="native_manual_demo_recovery_unconfirmed"
        )
    if head == "0056" and request.url.path == _G12_EVIDENCE:
        raise HTTPException(
            status_code=409, detail="native_demo_g12_evidence_profile_required"
        )
    if head in ("0059", *_STOPPED_HEADS):
        observation_only = head in _STOPPED_HEADS
        allowed = _OBSERVATION_ROUTES if observation_only else _RECOVERY_ROUTES
        route = request.scope.get("route")
        if (
            not isinstance(route, APIRoute)
            or (request.method, route.path) not in allowed
        ):
            raise HTTPException(
                status_code=409,
                detail="native_manual_demo_observation_only"
                if observation_only
                else "native_manual_demo_recovery_only",
            )


router = APIRouter(dependencies=[Depends(_require_ready)])
router.add_api_route("/liveness", liveness, methods=["GET"])
router.add_api_route(
    "/", manual_demo_dashboard_0056_v1, methods=["GET"], include_in_schema=False
)
router.add_api_route(
    "/dashboard",
    manual_demo_dashboard_0056_v1,
    methods=["GET"],
    include_in_schema=False,
)


@router.get("/readiness")
async def readiness(request: Request):
    head = request.app.state.native_manual_demo_database_head
    if head in _STOPPED_HEADS:
        return {
            "status": "NATIVE_MANUAL_DEMO_POST_RECOVERY_STOPPED_V1",
            "database_head": head,
            "startup_recovery_confirmed": True,
            "execution_authority": False,
            "observation_only": True,
        }
    return {
        "status": "MANUAL_DEMO_RECOVERY_READY"
        if head == "0059"
        else "MANUAL_DEMO_CONTROL_READY",
        "database_head": head,
        "startup_recovery_confirmed": True,
        "execution_authority": False,
        **({"recovery_only": True} if head == "0059" else {}),
    }


@router.get(_CURRENT_RECONCILIATION, dependencies=[Depends(require_ctcc_token)])
async def current_reconciliation(request: Request):
    head = request.app.state.native_manual_demo_database_head
    if head not in _STOPPED_HEADS:
        raise HTTPException(
            status_code=409,
            detail="stopped_demo_current_reconciliation_profile_required",
        )
    if request.query_params:
        raise HTTPException(status_code=400, detail="stopped_demo_reconciliation_query")
    from app.core import native_stopped_demo_reconciliation_0062_v1 as reconciliation

    try:
        result = (
            await reconciliation.observe_stopped_demo_current_reconciliation_0062_v1(
                database_head=head
            )
        )
    except reconciliation.StoppedDemoReconciliation0062Error as error:
        reason = error.reason
        if type(reason) is not reconciliation.ReconciliationRefusalReason:
            reason = reconciliation.ReconciliationRefusalReason.UNAVAILABLE
        raise HTTPException(
            status_code=409,
            detail="stopped_demo_current_reconciliation_refused",
            headers={
                "Cache-Control": "no-store",
                "X-CTCC-Reconciliation-Reason": reason.value,
            },
        ) from None
    return JSONResponse(result, headers={"Cache-Control": "no-store"})


_ROUTES = {
    "/api/demo-automation/status": "GET",
    "/api/demo-automation/history": "GET",
    "/api/demo-automation/native/journal": "GET",
    _G12_EVIDENCE: "GET",
    "/api/demo-automation/stop": "POST",
    "/api/demo-automation/emergency-stop": "POST",
    "/api/demo-automation/native/arm-execute": "POST",
    "/api/demo-automation/native/entry-hold": "POST",
    "/api/demo-automation/native/configure-leverage": "POST",
    "/api/demo-automation/native/clear-stop": "POST",
    "/api/demo-automation/native/initialize-policy-counter": "POST",
    "/api/demo-automation/native/reconcile": "POST",
}
_selected = APIRouter()
_seen = set()
for _route in demo.router.routes:
    if _route.path in _ROUTES:
        if _route.methods != {_ROUTES[_route.path]} or _route.path in _seen:
            raise RuntimeError("native_manual_demo_http_scope_changed")
        _selected.routes.append(_route)
        _seen.add(_route.path)
if _seen != set(_ROUTES):
    raise RuntimeError("native_manual_demo_http_scope_changed")
router.include_router(_selected)
