import logging
from asyncio import CancelledError, timeout
from contextlib import asynccontextmanager, suppress

from fastapi import APIRouter, FastAPI
from fastapi.responses import RedirectResponse

from app.api.native_manual_demo_http_0056_v1 import router as native_manual_demo_router
from app.api.native_only_http import router as native_only_api_router
from app.api.router import api_router
from app.api.routers.paper import local_paper_runtime_router
from app.config.settings import get_settings
from app.core.logging import configure_logging
from app.core.native_only_lifespan import (
    require_native_only_settings,
    start_native_only,
)
from app.core.native_role_preflight_v1 import preflight_configured_native_roles_v1
from app.database.session import AsyncSessionFactory, engine
from app.demo_automation.runtime import safe_demo_automation
from app.market.realtime_service import realtime_client
from app.observability.runtime import demo_observability
from app.okx_demo.service import okx_demo_service
from app.okx_live.runtime import controlled_live_automation, okx_live_service
from app.orchestrator.runtime import auto_paper_orchestrator
from app.paper.service import paper_service
from app.trade_evidence.runtime import NotionOutboxRuntime
from app.trade_evidence.submission_runtime import SubmissionOutboxRuntime

configure_logging()
logger = logging.getLogger(__name__)
settings = get_settings()
notion_outbox_runtime = NotionOutboxRuntime(settings)
submission_outbox_runtime = SubmissionOutboxRuntime(settings)


async def _require_general_venue_schema():
    from scripts.current0058_migration_pin import HEAD
    from scripts.verify_migration_identity import database_head

    try:
        async with timeout(5), engine.connect() as connection:
            head = await connection.run_sync(database_head)
    except Exception:  # noqa: BLE001 -- database routes and errors stay private.
        raise RuntimeError("ctcc_venue_database_profile_unconfirmed") from None
    if head == "0059":
        raise RuntimeError("ctcc_db0059_requires_recovery_only_profile")
    if head == "0060":
        raise RuntimeError("ctcc_db0060_requires_report_only_profile")
    if head == "0061":
        raise RuntimeError("ctcc_db0061_requires_configuration_recovery_profile")
    if head != HEAD:
        raise RuntimeError("ctcc_venue_database_profile_unsupported")


@asynccontextmanager
async def lifespan(instance: FastAPI):
    logger.info(
        "ctcc_starting version=%s environment=%s trading_mode=%s",
        settings.app_version,
        settings.environment,
        settings.trading_mode,
    )
    if getattr(settings, "ctcc_native_demo_manual_lifespan_0056_v1", False):
        from app.core.native_manual_demo_lifespan_0056_v1 import (
            require_manual_demo_recovery_only_settings_0059_v1,
            start_manual_demo_0056_v1,
        )

        instance.state.native_manual_demo_recovery_confirmed = False
        instance.state.native_manual_demo_database_head = None
        try:
            head = await start_manual_demo_0056_v1(
                settings, AsyncSessionFactory, safe_demo_automation
            )
            if type(head) is not str or head not in (
                "0056",
                "0057",
                "0058",
                "0059",
                "0062",
                "0063",
            ):
                raise RuntimeError("native_manual_demo_database_head_unconfirmed")
            if head in ("0059", "0062", "0063"):
                require_manual_demo_recovery_only_settings_0059_v1(settings)
            instance.state.native_manual_demo_database_head = head
        except BaseException:
            with suppress(Exception, CancelledError):
                await engine.dispose()
            raise
        instance.state.native_manual_demo_recovery_confirmed = True
        reporting_workers = []
        try:
            for enabled, worker in (
                (settings.submission_outbox_enabled, submission_outbox_runtime),
                (settings.notion_outbox_enabled, notion_outbox_runtime),
            ):
                if enabled:
                    if head != "0058":
                        raise RuntimeError(
                            "native_manual_reporting_requires_actual0058"
                        )
                    reporting_workers.append(worker)
                    await worker.start()
            yield
        finally:
            instance.state.native_manual_demo_recovery_confirmed = False
            instance.state.native_manual_demo_database_head = None
            try:
                try:
                    await safe_demo_automation.stop()
                finally:
                    await engine.dispose()
            finally:
                # Workers own independent DATA/HTTP resources. A partial worker
                # start must be stopped too, after core cleanup has been attempted.
                for worker in reversed(reporting_workers):
                    with suppress(Exception, CancelledError):
                        await worker.stop()
        return
    if settings.ctcc_native_only_lifespan_v1:
        instance.state.native_only_recovery_confirmed = False
        try:
            # Actual restricted role proof precedes the first recovery CAS.
            # There is no owner-credential or shell-only fallback in this path.
            require_native_only_settings(settings)
            await preflight_configured_native_roles_v1(AsyncSessionFactory)
            await start_native_only(settings, AsyncSessionFactory, safe_demo_automation)
        except BaseException:
            # No service stop before recovery. Keep the original fixed refusal
            # or cancellation even when startup engine disposal fails.
            with suppress(Exception, CancelledError):
                await engine.dispose()
            raise
        instance.state.native_only_recovery_confirmed = True
        try:
            yield
        finally:
            instance.state.native_only_recovery_confirmed = False
            try:
                await safe_demo_automation.stop()
            finally:
                await engine.dispose()
        return

    if getattr(settings, "ctcc_local_analysis_only_v1", False):
        try:
            await paper_service.recover()
        except BaseException:
            with suppress(Exception, CancelledError):
                await engine.dispose()
            raise
        try:
            yield
        finally:
            try:
                await paper_service.persist_now("paper_state_shutdown_checkpoint")
            finally:
                await engine.dispose()
        return

    if settings.environment != "test" and settings.trading_mode in ("okx_demo", "live"):
        try:
            await _require_general_venue_schema()
        except BaseException:
            with suppress(Exception, CancelledError):
                await engine.dispose()
            raise
    if settings.environment != "test":
        await paper_service.recover()
        await auto_paper_orchestrator.recover()
    if settings.okx_ws_enabled and settings.environment != "test":
        await realtime_client.start()
    if settings.paper_auto_execution and settings.environment != "test":
        await auto_paper_orchestrator.start()
    if settings.environment != "test":
        await okx_demo_service.startup()
        await okx_live_service.startup()
        await safe_demo_automation.recover()
        await demo_observability.recover()
        await demo_observability.start_monitoring()
    await notion_outbox_runtime.start()
    await submission_outbox_runtime.start()
    try:
        yield
    finally:
        try:
            await demo_observability.shutdown()
            await controlled_live_automation.stop()
            await okx_live_service.shutdown()
            await safe_demo_automation.stop()
            await auto_paper_orchestrator.stop()
            await realtime_client.stop()
            if settings.environment != "test":
                await paper_service.persist_now("paper_state_shutdown_checkpoint")
            await engine.dispose()
        finally:
            try:
                await notion_outbox_runtime.stop()
            finally:
                await submission_outbox_runtime.stop()
        logger.info("ctcc_stopped")


async def root() -> dict[str, str]:
    return {
        "name": settings.app_name,
        "version": settings.app_version,
        "stage": "qualification_execution_unavailable",
        "docs": "/docs",
    }


_LOCAL_ANALYSIS_ROUTES = {
    "/dashboard/local-analysis": "GET",
    "/liveness": "GET",
    "/readiness": "GET",
    "/api/version": "GET",
    "/api/capabilities": "GET",
    "/api/market/supported-symbols": "GET",
    "/api/analysis/snapshot": "POST",
    "/api/paper/account": "GET",
    "/api/paper/state": "GET",
    "/api/paper/runtime/state": "GET",
    "/api/paper/orders": "POST",
    "/api/paper/orders/{order_id}": "GET",
    "/api/paper/orders/{order_id}/cancel": "POST",
    "/api/paper/ticks": "POST",
    "/api/paper/positions/{position_id}": "GET",
    "/api/paper/positions/{position_id}/close": "POST",
}


async def _local_dashboard_redirect() -> RedirectResponse:
    return RedirectResponse("/dashboard/local-analysis")


def _local_analysis_router() -> APIRouter:
    router = APIRouter()
    seen = set()
    for route in (*api_router.routes, *local_paper_runtime_router.routes):
        method = _LOCAL_ANALYSIS_ROUTES.get(route.path)
        if method is None:
            continue
        if route.methods != {method} or route.path in seen:
            raise RuntimeError("local_analysis_route_scope_changed")
        router.routes.append(route)
        seen.add(route.path)
    if seen != set(_LOCAL_ANALYSIS_ROUTES):
        raise RuntimeError("local_analysis_route_scope_changed")
    return router


def _build_app() -> FastAPI:
    native_only = settings.ctcc_native_only_lifespan_v1
    local_analysis = getattr(settings, "ctcc_local_analysis_only_v1", False)
    manual_demo = getattr(settings, "ctcc_native_demo_manual_lifespan_0056_v1", False)
    if sum(bool(mode) for mode in (native_only, local_analysis, manual_demo)) > 1:
        raise RuntimeError("ctcc_runtime_profile_conflict")
    docs_options = (
        {
            "openapi_url": None,
            "docs_url": None,
            "redoc_url": None,
            "redirect_slashes": False,
        }
        if native_only or local_analysis or manual_demo
        else {}
    )
    instance = FastAPI(
        title=settings.app_name,
        version=settings.app_version,
        lifespan=lifespan,
        **docs_options,
    )
    instance.state.notion_outbox_runtime = notion_outbox_runtime
    instance.state.submission_outbox_runtime = submission_outbox_runtime
    if manual_demo:
        instance.include_router(native_manual_demo_router)
    elif native_only:
        instance.include_router(native_only_api_router)
    elif local_analysis:
        instance.include_router(_local_analysis_router())
        instance.add_api_route(
            "/", _local_dashboard_redirect, methods=["GET"], include_in_schema=False
        )
        instance.add_api_route(
            "/dashboard",
            _local_dashboard_redirect,
            methods=["GET"],
            include_in_schema=False,
        )
    else:
        instance.include_router(api_router)
        instance.add_api_route("/", root, methods=["GET"], include_in_schema=False)
    return instance


app = _build_app()
