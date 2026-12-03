"""Optional native Linux Paper58 UDS/process test on the dedicated TLS SQL lab."""

import asyncio
import ctypes
import hashlib
import importlib.metadata
import os
import secrets
import shutil
import signal
import socket
import stat
import sys
import tempfile
import tomllib
from contextlib import ExitStack, asynccontextmanager, contextmanager
from dataclasses import asdict
from pathlib import Path

import httpx
import pytest
from sqlalchemy import text

from app.core.owned_paper58_runtime_v1 import (
    Paper58RuntimeRefused,
    observe_inherited_paper58_database_v1,
)
from app.database.repositories.persistence import state_checksum
from app.domain.paper import PaperStateView
from app.domain.source_primitives import canonical
from scripts import container_startup_0058_v1 as launcher
from scripts import retained_pg_bootstrap_custody_v1 as custody
from scripts.evidence_json import read_evidence_json
from tests.integration.test_paper58_owned_runtime_v1_pg import (
    _canonical_fresh55 as _canonical_fresh55,  # noqa: PLC0414 -- imported pytest fixture
)
from tests.integration.test_paper58_owned_runtime_v1_pg import (
    _fresh58 as _fresh58,  # noqa: PLC0414 -- imported pytest fixture
)
from tests.integration.test_paper58_owned_runtime_v1_pg import (
    _order,
)

pytestmark = [
    pytest.mark.integration,
    pytest.mark.asyncio,
    pytest.mark.skipif(
        sys.platform != "linux" or os.environ.get("CTCC_PAPER58_CONTAINER_TEST") != "1",
        reason="requires explicit disposable offline Linux Paper58 custody",
    ),
]
_SOURCE = Path(__file__).resolve().parents[2]
_RUN = Path("/run")
_PROFILE_ROOT = _RUN / "ctcc-paper-profile"
_SOCKET_ROOT = _RUN / "ctcc-analysis"
_SOCKET = _SOCKET_ROOT / "api.sock"
_PORT = 18058
_STARTUP_REFUSALS = frozenset(
    f"container_paper_{stage}_refused"
    for stage in ("platform", "profile", "source", "app", "socket", "lifespan")
)
_BOUNDARY = text(
    "SELECT (pg_catalog.pg_control_system()).system_identifier::text AS system_identifier, "
    "d.oid::bigint AS database_oid,d.datdba::bigint AS owner_oid,"
    "r.oid::bigint AS actor_oid, "
    "EXISTS(SELECT 1 FROM pg_catalog.pg_stat_ssl WHERE pid=pg_backend_pid() AND ssl) AS tls "
    "FROM pg_catalog.pg_database d CROSS JOIN pg_catalog.pg_roles r "
    "WHERE d.datname=pg_catalog.current_database() AND r.rolname=:actor"
)
_READY = {
    "status": "ready",
    "database_head": "0058",
    "profile": "persistent_paper",
    "execution_authority": False,
}


def _require_isolated_filesystem():
    assert os.geteuid() == 0 and os.getgid() == 0
    assert _SOURCE in (Path("/app"), _RUN / "subject")
    assert os.statvfs(_SOURCE).f_flag & os.ST_RDONLY
    assert Path("/proc/self/ns/mnt").is_symlink()
    assert Path("/proc/self/ns/net").is_symlink()
    # The curated chroot supplies a distinct tmpfs-backed /run. Refuse a
    # direct host invocation and any existing socket/profile destination.
    physical = [
        line.split(" - ", 1)
        for line in Path("/proc/self/mountinfo")
        .read_text(encoding="ascii")
        .splitlines()
    ]
    assert [
        right.split()[0] for left, right in physical if left.split()[4] == "/run"
    ] == ["tmpfs"]
    assert socket.if_nameindex() == [(1, "lo")]
    assert not os.path.lexists(_PROFILE_ROOT) and not os.path.lexists(_SOCKET_ROOT)


async def _database_observation(owner, actor, *, with_checksum=False):
    async with owner.connect() as connection, connection.begin():
        await connection.exec_driver_sql("SET TRANSACTION READ ONLY")
        identity = (
            (await connection.execute(_BOUNDARY, {"actor": actor})).mappings().one()
        )
        assert identity["tls"] is True
        system_identifier = identity["system_identifier"]
        assert system_identifier.isascii() and system_identifier.isdecimal()
        binding = {
            "system_sha256": hashlib.sha256(
                system_identifier.encode("ascii")
            ).hexdigest(),
            **{
                key: identity[key] for key in ("database_oid", "owner_oid", "actor_oid")
            },
        }
        assert all(
            type(binding[key]) is int and binding[key] >= 16384
            for key in ("database_oid", "owner_oid", "actor_oid")
        )
        assert binding["owner_oid"] != binding["actor_oid"]
        assert (
            await connection.scalar(
                text("SELECT version_num FROM public.alembic_version")
            )
            == "0058"
        )
        checksum = (
            await connection.scalar(
                text("SELECT state_checksum FROM public.paper_account_state WHERE id=1")
            )
            if with_checksum
            else None
        )
    return binding, checksum


def _unmount_profile():
    umount = ctypes.CDLL(None, use_errno=True).umount2
    umount.argtypes = [ctypes.c_char_p, ctypes.c_int]
    assert umount(os.fsencode(_PROFILE_ROOT), 0) == 0


@contextmanager
def _staged_private_profile(owner, actor, database_binding, ca, token):
    leaves = {
        "api_token": token.encode("ascii"),
        "paper_owner_database_url": owner.url.set(password=secrets.token_hex(32))
        .render_as_string(hide_password=False)
        .encode("ascii"),
        "paper_actor_database_url": owner.url.set(
            username=actor, password=secrets.token_hex(32)
        )
        .render_as_string(hide_password=False)
        .encode("ascii"),
    }
    profile = {
        "schema": "ctcc.paper58.owned_linux_container_profile.v1",
        "source_manifest_sha256": hashlib.sha256(
            (_SOURCE / "MANIFEST.sha256").read_bytes()
        ).hexdigest(),
        "port": _PORT,
        "secret_files_sha256": {
            name: hashlib.sha256(value).hexdigest() for name, value in leaves.items()
        },
        "ca_sha256": hashlib.sha256(ca).hexdigest(),
        "database_binding": database_binding,
    }
    with ExitStack() as cleanup:
        _PROFILE_ROOT.mkdir(mode=0o700)
        cleanup.callback(_PROFILE_ROOT.rmdir)
        _SOCKET_ROOT.mkdir(mode=0o700)
        cleanup.callback(_SOCKET_ROOT.rmdir)
        for name, data in {
            **leaves,
            "pg-ca.pem": ca,
            "paper-profile.json": canonical(profile) + b"\n",
        }.items():
            path = _PROFILE_ROOT / name
            fd = os.open(
                path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600
            )
            cleanup.callback(path.unlink)
            with os.fdopen(fd, "wb") as stream:
                assert stream.write(data) == len(data)
                stream.flush()
                os.fsync(stream.fileno())
        custody._mount(_PROFILE_ROOT, _PROFILE_ROOT, None, 4096)
        cleanup.callback(_unmount_profile)
        custody._mount(None, _PROFILE_ROOT, None, 4096 | 32 | 1 | 2 | 4)
        assert os.statvfs(_PROFILE_ROOT).f_flag & os.ST_RDONLY
        yield


def _base_environment():
    return {
        "PATH": "/usr/local/bin:/usr/bin:/bin",
        "LC_ALL": "C",
        "HOME": "/nonexistent",
    }


@asynccontextmanager
async def _installed_project():
    # Match the Docker project install using the same PEP 517 backend and
    # already-pinned build dependencies, without changing the vendor runtime.
    private_tmp = _RUN / "tmp"
    info = private_tmp.lstat()
    assert private_tmp.resolve(strict=True) == private_tmp
    assert stat.S_ISDIR(info.st_mode) and stat.S_IMODE(info.st_mode) == 0o700
    assert info.st_uid == os.geteuid() and os.statvfs(_SOURCE).f_flag & os.ST_RDONLY
    with tempfile.TemporaryDirectory(
        prefix="paper58-package-", dir=private_tmp
    ) as temporary:
        outer = Path(temporary)
        build = outer / "build"
        build.mkdir(mode=0o700)
        shutil.copyfile(_SOURCE / "pyproject.toml", build / "pyproject.toml")
        shutil.copytree(_SOURCE / "app", build / "app", symlinks=True)
        installed = outer / "installed"
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-I",
            "-B",
            "-m",
            "pip",
            "install",
            "--no-index",
            "--no-deps",
            "--no-build-isolation",
            "--no-compile",
            "--target",
            str(installed),
            str(build),
            cwd=build,
            env={
                **_base_environment(),
                "PIP_CONFIG_FILE": "/dev/null",
                "PIP_DISABLE_PIP_VERSION_CHECK": "1",
                "PIP_NO_CACHE_DIR": "1",
                "TMPDIR": str(outer),
            },
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            async with asyncio.timeout(90):
                stdout, stderr = await process.communicate()
        finally:
            if process.returncode is None:
                process.kill()
                await process.wait()
        assert process.returncode == 0, "paper58_offline_project_install_refused"
        assert len(stdout) + len(stderr) <= 65536
        expected = tomllib.loads(
            (build / "pyproject.toml").read_text(encoding="utf-8")
        )["project"]
        observed = {
            (distribution.metadata["Name"], distribution.version)
            for distribution in importlib.metadata.distributions(path=[str(installed)])
        }
        assert observed == {(expected["name"], expected["version"])}
        yield installed


def _closed_environment(installed):
    return {
        **_base_environment(),
        "PYTHONPATH": str(installed),
        "CTCC_CONTAINER_MODE_V1": "persistent_paper",
        "CTCC_PAPER_PUBLIC_PORT": str(_PORT),
        "ENVIRONMENT": "production",
        "TRADING_MODE": "analysis_only",
        "WEB_CONCURRENCY": "1",
        "CTCC_LOCAL_ANALYSIS_ONLY_V1": "true",
        "PAPER_PERSISTENCE_ENABLED": "true",
        **dict.fromkeys(launcher._FALSE, "false"),
    }


async def _wait_for_readiness(client, process):
    async with asyncio.timeout(60):
        while True:
            assert process.returncode is None
            try:
                response = await client.get("/readiness")
            except (httpx.ConnectError, httpx.ReadTimeout):
                await asyncio.sleep(0.1)
                continue
            assert response.status_code == 200
            assert response.json() == _READY
            break
    socket_info = _SOCKET.lstat()
    assert (
        stat.S_ISSOCK(socket_info.st_mode)
        and stat.S_IMODE(socket_info.st_mode) == 0o600
    )
    assert socket_info.st_uid == os.geteuid() and socket_info.st_nlink == 1
    for protocol in ("tcp", "tcp6"):
        rows = (
            Path(f"/proc/self/net/{protocol}")
            .read_text(encoding="ascii")
            .splitlines()[1:]
        )
        assert all(
            fields[3] != "0A"
            or int(fields[1].rsplit(":", 1)[-1], 16) not in {_PORT, 8000}
            for fields in map(str.split, rows)
        )


def _closed_startup_failure(raw, returncode):
    if returncode == 78 and 0 < len(raw) <= 512:
        try:
            value = read_evidence_json(raw)
        except (TypeError, ValueError):
            value = None
        if (
            type(value) is dict
            and value.keys() == {"status", "code"}
            and value["status"] == "REFUSED"
            and type(value["code"]) is str
            and value["code"] in _STARTUP_REFUSALS
        ):
            return value["code"]
    return "paper58_container_process_refused"


@asynccontextmanager
async def _paper_process(installed):
    assert not os.path.lexists(_SOCKET)
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-B",
        "-m",
        "scripts.container_startup_0058_v1",
        cwd=_SOURCE,
        env=_closed_environment(installed),
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        start_new_session=True,
    )
    try:
        async with httpx.AsyncClient(
            transport=httpx.AsyncHTTPTransport(
                uds=str(_SOCKET), retries=0, trust_env=False
            ),
            base_url=f"http://127.0.0.1:{_PORT}",
            trust_env=False,
            timeout=5,
        ) as client:
            await _wait_for_readiness(client, process)
            yield process.pid, client
    finally:
        stopped_while_owned = process.returncode is None
        if stopped_while_owned:
            process.send_signal(signal.SIGTERM)
        try:
            async with asyncio.timeout(25):
                stdout, stderr = await process.communicate()
        finally:
            if process.returncode is None:
                process.kill()
                await process.wait()
        if not stopped_while_owned or process.returncode != 0:
            pytest.fail(
                _closed_startup_failure(stdout, process.returncode), pytrace=False
            )
        assert len(stderr) == 0 and len(stdout) <= 8192
        assert not os.path.lexists(_SOCKET)


async def _runtime_state(client, headers):
    response = await client.get("/api/paper/runtime/state", headers=headers)
    assert response.status_code == 200
    value = response.json()
    assert value["persistent"] is True
    return value, PaperStateView.model_validate(value["state"])


async def test_actual58_paper_container_uds_restarts_on_same_ledger(
    _fresh58, record_property
):
    _require_isolated_filesystem()
    owner, actor = _fresh58
    assert os.environ.get("CTCC_DEVVAL_CUSTODY_TEST_DATABASE_URL")
    ca = custody._bounded_regular(
        Path(os.environ["CTCC_DEVVAL_CUSTODY_TEST_TLS_CA_FILE"]),
        32_768,
        expected=os.environ["CTCC_DEVVAL_CUSTODY_TEST_TLS_CA_SHA256"],
    )
    binding, _ = await _database_observation(owner, actor)
    token = secrets.token_hex(32)
    authorization = {"X-CTCC-Token": token}
    # Stock fixture TLS is real. Its isolated trust authentication does not
    # make these private synthetic URL password fields evidence of SCRAM.
    record_property("paper58_container_passwords", "synthetic_fixture")
    async with _installed_project() as installed:
        with _staged_private_profile(owner, actor, binding, ca, token):
            async with _paper_process(installed) as (first_pid, client):
                assert (
                    await client.get("/dashboard/local-analysis")
                ).status_code == 200
                assert (await client.get("/api/paper/runtime/state")).status_code == 401
                assert (
                    await client.get(
                        "/readiness", headers={"Host": "unrelated.invalid"}
                    )
                ).status_code == 403
                initial, initial_state = await _runtime_state(client, authorization)
                assert initial["recovered"] is False and not initial_state.orders
                current_headers = {
                    **authorization,
                    "X-CTCC-Paper-Runtime": initial["runtime_id"],
                }
                filled = await client.post(
                    "/api/paper/orders",
                    json=_order("native-linux-container-paper"),
                    headers=current_headers,
                )
                assert filled.status_code == 201 and filled.json()["status"] == "filled"
                pending = await client.post(
                    "/api/paper/orders",
                    json=_order(
                        "native-linux-container-paper-limit",
                        order_type="limit",
                        limit_price="95",
                    ),
                    headers=current_headers,
                )
                assert (
                    pending.status_code == 201 and pending.json()["status"] == "pending"
                )
                first, state = await _runtime_state(client, authorization)
                assert len(state.orders) == 2 and len(state.positions) == 1
                assert first["runtime_id"] == initial["runtime_id"]
                position_id = state.positions[0].id
                limit_id = pending.json()["id"]
                cancel_path = f"/api/paper/orders/{limit_id}/cancel"
                close_path = f"/api/paper/positions/{position_id}/close"
                close_request = {"price": "104"}
                checksum = state_checksum(state)
                assert await _database_observation(
                    owner, actor, with_checksum=True
                ) == (
                    binding,
                    checksum,
                )

            # The prior app has released its lease. Observe the adopted database
            # through the same TLS inputs without starting a new Paper runtime.
            owner_url = (_PROFILE_ROOT / "paper_owner_database_url").read_text(
                encoding="ascii"
            )
            actor_url = (_PROFILE_ROOT / "paper_actor_database_url").read_text(
                encoding="ascii"
            )
            inherited_inputs = {
                "owner_database_url": owner_url,
                "actor_database_url": actor_url,
                "ca_file": _PROFILE_ROOT / "pg-ca.pem",
                "ca_sha256": hashlib.sha256(ca).hexdigest(),
                "expected_system_sha256": binding["system_sha256"],
            }
            observed = await observe_inherited_paper58_database_v1(**inherited_inputs)
            assert asdict(observed) == binding
            wrong_system = "0" if binding["system_sha256"][0] != "0" else "1"
            with pytest.raises(Paper58RuntimeRefused):
                await observe_inherited_paper58_database_v1(
                    **(
                        inherited_inputs
                        | {
                            "expected_system_sha256": wrong_system
                            + binding["system_sha256"][1:]
                        }
                    )
                )
            with pytest.raises(Paper58RuntimeRefused):
                await observe_inherited_paper58_database_v1(
                    **(
                        inherited_inputs
                        | {
                            "owner_database_url": actor_url,
                            "actor_database_url": owner_url,
                        }
                    )
                )
            assert await _database_observation(owner, actor, with_checksum=True) == (
                binding,
                checksum,
            )

            async with _paper_process(installed) as (second_pid, client):
                second, state = await _runtime_state(client, authorization)
                assert first_pid != second_pid
                assert second["runtime_id"] != first["runtime_id"]
                assert second["installation_binding"] == first["installation_binding"]
                assert second["recovered"] is True
                assert state_checksum(state) == checksum
                stale_headers = {
                    **authorization,
                    "X-CTCC-Paper-Runtime": first["runtime_id"],
                }
                for request_path, payload in (
                    ("/api/paper/orders", _order("stale-native-linux-generation")),
                    (cancel_path, None),
                    (close_path, close_request),
                ):
                    refused = await client.post(
                        request_path, json=payload, headers=stale_headers
                    )
                    assert refused.status_code == 409 and refused.json() == {
                        "detail": "paper_runtime_changed"
                    }
                _, unchanged = await _runtime_state(client, authorization)
                assert state_checksum(unchanged) == checksum
                assert await _database_observation(
                    owner, actor, with_checksum=True
                ) == (
                    binding,
                    checksum,
                )

                current_headers = {
                    **authorization,
                    "X-CTCC-Paper-Runtime": second["runtime_id"],
                }
                cancelled = await client.post(cancel_path, headers=current_headers)
                assert cancelled.status_code == 200
                assert cancelled.json()["id"] == limit_id
                assert cancelled.json()["status"] == "cancelled"
                closed = await client.post(
                    close_path, json=close_request, headers=current_headers
                )
                assert closed.status_code == 200
                assert closed.json()["id"] == str(position_id)
                assert closed.json()["status"] == "closed"
                _, ended = await _runtime_state(client, authorization)
                final_checksum = state_checksum(ended)
                assert final_checksum != checksum
                assert await _database_observation(
                    owner, actor, with_checksum=True
                ) == (binding, final_checksum)

            async with _paper_process(installed) as (third_pid, client):
                third, restored = await _runtime_state(client, authorization)
                assert third_pid not in {first_pid, second_pid}
                assert third["runtime_id"] not in {
                    first["runtime_id"],
                    second["runtime_id"],
                }
                assert third["installation_binding"] == first["installation_binding"]
                assert third["recovered"] is True
                assert state_checksum(restored) == final_checksum
                assert {str(order.id): order.status for order in restored.orders} == {
                    filled.json()["id"]: "filled",
                    limit_id: "cancelled",
                }
                assert [
                    (position.id, position.status) for position in restored.positions
                ] == [(position_id, "closed")]

    assert await _database_observation(owner, actor, with_checksum=True) == (
        binding,
        final_checksum,
    )
