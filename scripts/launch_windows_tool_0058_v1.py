"""Run an installed tool from its verified private release profile."""

from __future__ import annotations

import asyncio
import os
import re
import stat
import sys
import threading
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path

from scripts import windows_tool_0058_v1 as package


def _desktop_startup(stream):
    """A bounded readiness nonce is DATA, never the API token or an Arm."""
    from scripts.desktop_windows_tool_0058_v1 import STARTUP_SCHEMA

    line = stream.readline(258)
    package.need(type(line) is bytes and 1 < len(line) <= 257 and line.endswith(b"\n"))
    raw = line[:-1]
    value = package.json.loads(raw)
    package.need(
        type(value) is dict and set(value) == {"schema", "nonce", "profile_sha256"}
    )
    package.need(package.canonical(value) == raw and value["schema"] == STARTUP_SCHEMA)
    package.need(
        type(value["nonce"]) is str
        and re.fullmatch(r"[a-f0-9]{64}", value["nonce"]) is not None
    )
    package.need(
        type(value["profile_sha256"]) is str
        and re.fullmatch(r"[a-f0-9]{64}", value["profile_sha256"]) is not None
    )
    return value


def _require_lifespan_shutdown(server):
    lifespan = server.lifespan
    package.need(
        lifespan.startup_failed is False
        and lifespan.shutdown_failed is False
        and lifespan.error_occurred is False
        and lifespan.shutdown_event.is_set()
    )


def _serve_foreground(server, *, require_lifespan):
    """Uvicorn can re-raise Ctrl+C after its listeners and lifespan close."""
    try:
        server.run()
    except KeyboardInterrupt:
        listeners = getattr(server, "servers", ())
        package.need(
            server.started is True
            and server.should_exit is True
            and server.force_exit is False
            and bool(listeners)
            and all(listener.is_serving() is False for listener in listeners)
        )
        if require_lifespan:
            _require_lifespan_shutdown(server)


def _serve_desktop(server, control_fd, *, require_lifespan):
    """The single retained stdin handle can only ask this server to stop."""
    owner_closed = threading.Event()

    def watch_owner():
        try:
            closed = os.read(control_fd, 1) == b""
        except OSError:
            closed = False
        if closed:
            owner_closed.set()
        server.should_exit = True

    # An unbuffered descriptor avoids a stdin buffer lock during interpreter
    # shutdown if the server fails before the parent closes its pipe.
    threading.Thread(target=watch_owner, daemon=True).start()
    server.run()
    package.need(
        owner_closed.is_set() and server.started is True and server.force_exit is False
    )
    if require_lifespan:
        _require_lifespan_shutdown(server)


class _DesktopReadiness:
    """Only launcher-wrapped apps expose this closed loopback DATA route."""

    def __init__(self, application, document, nonce):
        from scripts.desktop_windows_tool_0058_v1 import (
            READINESS_PATH,
            READINESS_SCHEMA,
        )

        package.need(
            type(nonce) is str and re.fullmatch(r"[a-f0-9]{64}", nonce) is not None
        )
        identity = package.verify(
            Path(document["package_root"]), document["package_identity_sha256"]
        )
        self.application, self.path, self.port = (
            application,
            READINESS_PATH,
            document["port"],
        )
        package.need(type(self.port) is int and 1024 <= self.port <= 65535)
        self.body = package.canonical(
            {
                "schema": READINESS_SCHEMA,
                "nonce": nonce,
                "pid": os.getpid(),
                "package_identity_sha256": document["package_identity_sha256"],
                "source_commit": identity["source_commit"],
                "mode": document["mode"],
                "execution_authority": False,
            }
        )

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope.get("path") != self.path:
            return await self.application(scope, receive, send)
        from starlette.responses import Response

        headers = scope.get("headers", ())
        shape = (
            type(headers) in (tuple, list)
            and len(headers) <= 64
            and all(
                type(pair) in (tuple, list)
                and len(pair) == 2
                and all(type(part) is bytes for part in pair)
                for pair in headers
            )
        )
        rows = [(key.lower(), value) for key, value in headers] if shape else []
        names = [key for key, _ in rows]
        expected = f"127.0.0.1:{self.port}".encode("ascii")
        origin = b"http://" + expected
        peer = scope.get("client")
        server = scope.get("server")
        valid = (
            shape
            and scope.get("method") == "GET"
            and scope.get("scheme") == "http"
            and scope.get("query_string", b"") == b""
            and type(peer) in (tuple, list)
            and len(peer) == 2
            and peer[0] == "127.0.0.1"
            and type(server) in (tuple, list)
            and tuple(server) == ("127.0.0.1", self.port)
            and names.count(b"host") == 1
            and dict(rows).get(b"host") == expected
            and len(names) == len(set(names))
            and not set(names).intersection(
                {
                    b"forwarded",
                    b"x-forwarded-host",
                    b"x-forwarded-for",
                    b"x-forwarded-proto",
                    b"authorization",
                    b"cookie",
                    b"x-ctcc-token",
                    b"transfer-encoding",
                }
            )
            and dict(rows).get(b"origin", origin) == origin
            and dict(rows).get(b"content-length", b"0") == b"0"
        )
        response = Response(
            self.body if valid else b'{"status":"REFUSED"}',
            status_code=200 if valid else 403,
            media_type="application/json",
            headers={"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff"},
        )
        return await response(scope, receive, send)


@contextmanager
def runtime_lock(root):
    """OS-owned byte lock; a crash releases it, no stale-lock deletion needed."""
    path = root / "runtime-operation.lock"
    with path.open("a+b") as stream:
        if stream.tell() == 0:
            stream.write(b"0")
            stream.flush()
        stream.seek(0)
        if os.name == "nt":
            import msvcrt

            msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            yield
        finally:
            stream.seek(0)
            if os.name == "nt":
                msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(stream.fileno(), fcntl.LOCK_UN)


async def _require_actual_demo_profile(permitted):
    from app.core.native_role_witness_0056_v1 import (
        observe_restricted_native_roles_0056_witness_v1,
    )
    from app.demo_automation import native_server_selectors_v2 as selectors
    from app.domain.native_database_profile_v1 import from_head

    selected = selectors.select_configured_native_demo_factories_v2()
    try:
        actual = await selectors._observe_runtime_database_head_v2(
            selected, manual_startup=True
        )
        profile = from_head(actual)
        package.need(profile in permitted)
        roles = await observe_restricted_native_roles_0056_witness_v1(
            selected, source=package._SOURCE, profile=profile
        )
        package.need(
            roles.observation.database_head == actual
            and roles.startup_admission is roles.execution_authority is False
        )
        return actual
    finally:
        await selectors._dispose_failed_selection_factories_v2(selected)


def build_tool(document):
    from app.config.settings import get_settings

    settings = get_settings()
    if document["mode"] == "analysis":
        from app.api.offline_snapshot_only import build_offline_snapshot_only_app

        identity = package.verify(
            Path(document["package_root"]), document["package_identity_sha256"]
        )
        return build_offline_snapshot_only_app(
            token=settings.api_token_value.encode(),
            source_commit=identity["source_commit"],
            port=document["port"],
        )
    if document["mode"] == "live":
        # The dedicated app stays usable with NOT_CONFIGURED and cannot import
        # the general API/legacy Live write routes as a fallback.
        from app.api.native_live_manual_v1 import app

        return app
    from app.domain import native_database_profile_v1 as profiles
    from app.main import app

    mode = document["mode"]
    package.need(mode in ("demo", "demo-recovery"))
    permitted = (
        (profiles.DB0059, profiles.DB0062, profiles.DB0063)
        if mode == "demo-recovery"
        else (profiles.DB0058,)
    )
    original = app.router.lifespan_context

    @asynccontextmanager
    async def physical_demo_lifespan(instance):
        # Genuine SQL head, full catalog and roles BEFORE signed recovery. A
        # label/descriptor is insufficient. Main independently repeats startup.
        async with asyncio.timeout(45):
            head = await _require_actual_demo_profile(permitted)
        async with original(instance):
            package.need(
                instance.state.native_manual_demo_database_head == head
                and instance.state.native_manual_demo_recovery_confirmed is True
            )
            yield

    app.router.lifespan_context = physical_demo_lifespan
    return app


def configure_process(profile, *, expected_mode=None):
    from app.config.windows_tool_profile_0058_v1 import (
        ENVIRONMENT_NAME,
        LIVE_RUNTIME_CONFIG_ENVIRONMENT_NAME,
        LIVE_RUNTIME_SHA256_ENVIRONMENT_NAME,
        REPORT_MODES,
        read_profile,
    )

    # No inherited runtime route or private Demo .env may select Live custody.
    os.environ.pop(LIVE_RUNTIME_CONFIG_ENVIRONMENT_NAME, None)
    os.environ.pop(LIVE_RUNTIME_SHA256_ENVIRONMENT_NAME, None)
    document = read_profile(profile)
    package.need(expected_mode is None or document["mode"] == expected_mode)
    package.need(expected_mode is not None or document["mode"] not in REPORT_MODES)
    os.environ[ENVIRONMENT_NAME] = str(profile)
    runtime = document["live_runtime"]
    if runtime is not None:
        os.environ[LIVE_RUNTIME_CONFIG_ENVIRONMENT_NAME] = runtime["path"]
        os.environ[LIVE_RUNTIME_SHA256_ENVIRONMENT_NAME] = runtime["sha256"]
    from app.config.settings import get_settings

    package.need(get_settings.cache_info().currsize == 0)
    get_settings()
    return document


def _require_installed_runtime(document):
    root = Path(document["package_root"])
    package.need(package._SOURCE == root / "source")
    # Never substitute host packages for the separately installed Windows lock.
    package.need(
        Path(sys.executable).resolve() == root / "runtime/Scripts/python.exe"
        and Path(sys.prefix).resolve() == root / "runtime"
    )
    package.verify_dependencies(root)
    return root


def _installed_demo_profile(profile):
    from app.config.windows_tool_profile_0058_v1 import (
        _private,
        decode_private_profile,
        read_profile,
    )

    selected = _private(profile)
    original = decode_private_profile(selected)
    document = read_profile(profile)
    package.need(
        document["mode"] == "demo"
        and package.canonical(document) == package.canonical(original)
    )
    root = _require_installed_runtime(document)
    return selected, document, root


def _check_installed_demo_connection(profile):
    from app.config.settings import Settings
    from app.config.windows_tool_profile_0058_v1 import _private, build_profile_settings
    from scripts.check_okx_demo_connection import check_demo_connection

    selected, document, root = _installed_demo_profile(profile)
    # Use an explicit settings instance from the selected bytes, with no API or DB startup.
    settings = build_profile_settings(Settings, document).model_copy(
        update={
            "okx_demo_allow_order_writes": False,
            "okx_demo_auto_execution": False,
        }
    )
    with runtime_lock(root):
        package.need(_private(profile) == selected)
        result = asyncio.run(
            check_demo_connection(settings=settings, include_key_policy=True)
        )
        package.need(_private(profile) == selected)
    print(package.canonical(result).decode("ascii"), flush=True)
    return 0 if result["status"] == "SIGNED_CONFIG_OBSERVED" else 1


def _observe_installed_demo_account(profile, instrument, *, operation="current"):
    from app.config.settings import Settings, get_settings
    from app.config.windows_tool_profile_0058_v1 import _private, build_profile_settings

    selected, document, root = _installed_demo_profile(profile)
    with runtime_lock(root):
        package.need(_private(profile) == selected)
        package.need(configure_process(profile, expected_mode="demo") == document)
        package.need(get_settings() == build_profile_settings(Settings, document))
        if operation == "bootstrap":
            from app.demo_automation.native_history_source_0056_v1 import (
                bootstrap_installed_demo_history_0058_v1 as observe,
            )

            status = "MEASURED_HISTORY_GENESIS_OBSERVED"
        elif operation == "verify-genesis":
            from app.demo_automation.native_history_source_0056_v1 import (
                verify_installed_demo_history_genesis_0058_v1 as observe,
            )

            status = "MEASURED_HISTORY_GENESIS_READBACK_VERIFIED"
        else:
            package.need(operation == "current")
            from app.demo_automation.native_current_source_0056_v1 import (
                observe_installed_current_account_0058_v1 as observe,
            )

            status = "CURRENT_ACCOUNT_SOURCE_OBSERVED"
        receipt = asyncio.run(
            observe(instrument, profile=profile, profile_sha256=package.sha(selected))
        )
        package.need(_private(profile) == selected and receipt.database_head == "0058")
    print(
        package.canonical(
            {
                "status": status,
                "database_head": receipt.database_head,
                "receipt_sha256": receipt.receipt_sha256,
                "account_complete": receipt.account_complete,
                "execution_authority": receipt.execution_authority,
                "admission": receipt.admission,
                **(
                    {"history_tail_closed": False, "order_writes": 0}
                    if operation != "current"
                    else {}
                ),
            }
        ).decode("ascii"),
        flush=True,
    )
    return 0


def main(arguments=None):
    parser = package.PrivateParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--profile", type=Path, required=True)
    parser.add_argument(
        "--expected-mode", choices=("analysis", "demo", "demo-recovery", "live")
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--check", action="store_true")
    mode.add_argument("--check-demo-connection", action="store_true")
    mode.add_argument("--observe-demo-current-account", metavar="INSTRUMENT")
    mode.add_argument("--bootstrap-demo-history", metavar="INSTRUMENT")
    mode.add_argument("--verify-demo-history-genesis", metavar="INSTRUMENT")
    mode.add_argument("--serve", action="store_true")
    mode.add_argument("--configuration-intent-id")
    parser.add_argument("--resolve-configuration", action="store_true")
    parser.add_argument("--desktop-readiness-stdin", action="store_true")
    args = parser.parse_args(arguments)
    try:
        package.need(not args.desktop_readiness_stdin or args.serve)
        intent_id = args.configuration_intent_id
        package.need(not args.resolve_configuration or intent_id is not None)
        if intent_id is not None:
            package.need(re.fullmatch(r"[a-f0-9]{64}", intent_id) is not None)
        profile = args.profile.absolute()
        if args.check_demo_connection:
            package.need(args.expected_mode in (None, "demo"))
            return _check_installed_demo_connection(profile)
        if args.observe_demo_current_account is not None:
            package.need(args.expected_mode in (None, "demo"))
            return _observe_installed_demo_account(
                profile, args.observe_demo_current_account
            )
        if args.bootstrap_demo_history is not None:
            package.need(args.expected_mode in (None, "demo"))
            return _observe_installed_demo_account(
                profile, args.bootstrap_demo_history, operation="bootstrap"
            )
        if args.verify_demo_history_genesis is not None:
            package.need(args.expected_mode in (None, "demo"))
            return _observe_installed_demo_account(
                profile, args.verify_demo_history_genesis, operation="verify-genesis"
            )
        # FileIO.readline does not read beyond the startup frame into the
        # control channel. Everything after that frame must be EOF.
        desktop_pipe = sys.stdin.buffer.raw if args.desktop_readiness_stdin else None
        startup = None
        if desktop_pipe is not None:
            package.need(stat.S_ISFIFO(os.fstat(desktop_pipe.fileno()).st_mode))
            startup = _desktop_startup(desktop_pipe)
        if startup is not None:
            from app.config.windows_tool_profile_0058_v1 import _private

            package.need(package.sha(_private(profile)) == startup["profile_sha256"])
        document = configure_process(profile, expected_mode=args.expected_mode)
        from app.config.windows_tool_profile_0058_v1 import REPORT_MODES

        package.need(document["mode"] not in REPORT_MODES)
        package.need(intent_id is None or document["mode"] == "demo-recovery")
        if startup is not None:
            package.need(package.sha(_private(profile)) == startup["profile_sha256"])
        root = _require_installed_runtime(document)
        with runtime_lock(root):
            if intent_id is not None:
                from scripts.recover_native_demo_leverage_0061_v1 import (
                    main as recover_configuration,
                )

                recovery_arguments = ["--intent-id", intent_id]
                if args.resolve_configuration:
                    recovery_arguments.append("--resolve")
                return recover_configuration(recovery_arguments)
            print(
                package.canonical(
                    {
                        "status": "LOCAL_CONFIGURATION_VERIFIED",
                        "mode": document["mode"],
                        "url": f"http://127.0.0.1:{document['port']}/dashboard"
                        if document["mode"] != "live"
                        else f"http://127.0.0.1:{document['port']}/",
                        "database_head": "NOT_OBSERVED",
                        "execution_authority": False,
                        "arm_restored": False,
                    }
                ).decode(),
                flush=True,
            )
            if args.check:
                return 0
            import uvicorn

            application = build_tool(document)
            if startup is not None:
                application = _DesktopReadiness(application, document, startup["nonce"])
            require_lifespan = document["mode"] != "analysis"
            config = uvicorn.Config(
                application,
                host="127.0.0.1",
                port=document["port"],
                workers=1,
                reload=False,
                proxy_headers=False,
                access_log=False,
                log_config=None,
                log_level="critical",
                lifespan="on" if require_lifespan else "off",
                timeout_keep_alive=2,
            )
            server = uvicorn.Server(config)
            if desktop_pipe is None:
                _serve_foreground(server, require_lifespan=require_lifespan)
            else:
                _serve_desktop(
                    server, desktop_pipe.fileno(), require_lifespan=require_lifespan
                )
        return 0
    except (Exception, KeyboardInterrupt):  # noqa: BLE001 -- keep private error text out of UI.
        print('{"status":"REFUSED","code":"windows_tool_0058_launch_refused"}')
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
