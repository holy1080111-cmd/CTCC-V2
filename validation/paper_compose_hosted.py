"""Run the unchanged Paper Compose runtime on a disposable GitHub Linux runner."""

import argparse
import base64
import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
from contextlib import redirect_stdout
from http.client import HTTPConnection, HTTPException
from io import StringIO
from pathlib import Path
from secrets import token_hex
from unittest.mock import patch

SOURCE_COMMIT = "5c3bd33107c62961d77a1ae9a1a08ecb00bcd93a"
SOURCE_TREE = "f199794e378fbc60de343024b1d7cd4cb5d0b778"
SOURCE_MANIFEST = "dcaf9ce1c8e310202e2db5f1bff8e74c48ef583195ad2186bca7ac40be625e6b"
SOURCE_ARCHIVE = "fd24e278437a8e9de85bd1bd4671b8fa345e8cac12683fe3409f3a8a42d0dd2b"
BRANCH = "refs/heads/work/ctcc-isolated-paper-compose-20261219"
SERVICES = ("api", "ingress", "postgres", "redis")
VERIFIED_OFF = (
    "AUTO_TRADE",
    "LIVE_TRADING",
    "OKX_WS_ENABLED",
    "OKX_DEMO_ENABLED",
    "OKX_DEMO_ALLOW_ORDER_WRITES",
    "OKX_DEMO_AUTO_EXECUTION",
    "OKX_LIVE_ENABLED",
    "OKX_LIVE_ALLOW_ORDER_WRITES",
    "OKX_LIVE_AUTO_EXECUTION",
    "PAPER_AUTO_TICKS",
    "PAPER_AUTO_EXECUTION",
    "NOTION_OUTBOX_ENABLED",
    "SUBMISSION_OUTBOX_ENABLED",
)
PORT = 18100

READ_SQL = """\
import asyncio
import base64
import re
import ssl
import sys
from pathlib import Path

import asyncpg
from sqlalchemy.engine import make_url


async def read():
    root = Path("/run/ctcc-paper-profile")
    url = make_url((root / "paper_owner_database_url").read_text("ascii"))
    assert url.host == "postgres" and url.port == 5432
    assert url.database == "ctcc_paper" and url.username == "ctcc_paper_owner"
    old_ca = (
        base64.b64decode(sys.argv[1], validate=True).decode("ascii")
        if len(sys.argv) == 2
        else None
    )
    tls = (
        ssl.create_default_context(cadata=old_ca)
        if old_ca is not None
        else ssl.create_default_context(cafile=str(root / "pg-ca.pem"))
    )
    assert tls.check_hostname and tls.verify_mode == ssl.CERT_REQUIRED
    try:
        db = await asyncpg.connect(
            user=url.username, password=url.password, host=url.host, port=url.port,
            database=url.database, ssl=tls, timeout=5, command_timeout=5,
        )
    except ssl.SSLCertVerificationError:
        assert old_ca is not None
        print("OLD_CA_REFUSED")
        return
    try:
        assert old_ca is None, "old CA accepted"
        async with db.transaction(readonly=True):
            assert await db.fetchval(
                "SELECT ssl FROM pg_catalog.pg_stat_ssl WHERE pid = pg_backend_pid()"
            ) is True
            assert await db.fetchval("SELECT version_num FROM public.alembic_version") == "0058"
            checksum = await db.fetchval(
                "SELECT state_checksum FROM public.paper_account_state WHERE id = 1"
            )
            assert isinstance(checksum, str) and re.fullmatch("[a-f0-9]{64}", checksum)
            print(checksum)
    finally:
        await db.close()


asyncio.run(read())
"""

READ_PUBLIC_CA = """\
from base64 import b64encode
from pathlib import Path

print(b64encode(Path("/run/ctcc-paper-profile/pg-ca.pem").read_bytes()).decode("ascii"))
"""

INTERRUPT_AFTER_FIRST_PROMOTION = """\
import hashlib
import json
import os
import sys

from scripts import renew_paper58_container_tls_v1 as renewal


def observe_promotion(frame, event, arg):
    if event == "exception":
        os._exit(98)
    if event == "return" and frame.f_locals["name"] == "ca.pem":
        digest = hashlib.sha256(frame.f_locals["candidate"]).hexdigest()
        print(json.dumps({"promoted_ca_sha256": digest}), flush=True)
        os._exit(97)
    return observe_promotion


def trace_worker(frame, event, arg):
    if event == "call" and frame.f_code is renewal._promote.__code__:
        return observe_promotion
    return None


sys.settrace(trace_worker)
raise SystemExit(renewal.main(sys.argv[1:]))
"""

RELAY_PROBE = """\
import json
import sys
from http.client import HTTPConnection, HTTPException

connection = HTTPConnection("127.0.0.1", 8000, timeout=3)
try:
    connection.request("GET", "/readiness", headers={"Host": f"127.0.0.1:{sys.argv[1]}"})
    with connection.getresponse() as response:
        print(json.dumps({"status": response.status}))
except (OSError, HTTPException) as error:
    print(json.dumps({"transport": type(error).__name__, "errno": getattr(error, "errno", None)}))
finally:
    connection.close()
"""


def require(condition, stage):
    if not condition:
        raise ValueError(stage)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def verify_product(source, temp):
    def git(*args):
        return subprocess.check_output(
            ["git", "-C", str(source), *args], text=True
        ).strip()

    require(git("rev-parse", "HEAD") == SOURCE_COMMIT, "wrong_product_commit")
    require(git("rev-parse", "HEAD^{tree}") == SOURCE_TREE, "wrong_product_tree")
    require(
        git("status", "--porcelain", "--untracked-files=all") == "", "dirty_product"
    )
    require(not (source / ".env").exists(), "unexpected_host_env")
    require(
        digest(source / "MANIFEST.sha256") == SOURCE_MANIFEST, "wrong_product_manifest"
    )
    path = temp / "exact-product.tar"
    git(
        "-c",
        "core.autocrlf=false",
        "archive",
        "--format=tar",
        "-o",
        str(path),
        SOURCE_COMMIT,
    )
    require(digest(path) == SOURCE_ARCHIVE, "wrong_product_archive")


def verify_policy_refusal(client, label, temp, service, approved):
    fixture = temp / "authentication-policy-fixture"
    fixture.mkdir(mode=0o755)
    path = fixture / "pg_hba.conf"
    path.write_bytes(approved + b"# isolated source identity fixture\n")
    path.chmod(0o444)
    shell, options, launcher, name = service["entrypoint"]
    (mount,) = service["tmpfs"]
    result = subprocess.run(
        (
            *client.command,
            "run",
            "--rm",
            "--pull",
            "never",
            "--label",
            label,
            "--network",
            "none",
            "--read-only",
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges:true",
            "--user",
            service["user"],
            "--tmpfs",
            mount,
            "--mount",
            f"type=bind,source={fixture},target=/run/ctcc-postgres-tls,readonly",
            "--entrypoint",
            shell,
            service["image"],
            options,
            launcher.replace("$$", "$"),
            name,
            *service["command"],
        ),
        env=client.environment,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        check=False,
        timeout=25,
    )
    require(
        result.returncode == 1
        and result.stdout == b""
        and result.stderr == b"CTCC_POSTGRES_AUTH_POLICY_REFUSED\n",
        "unexpected_authentication_policy_result",
    )


class Stack:
    def __init__(self, client, receipt, label):
        self.client = client
        self.receipt = receipt
        self.label = label
        self.project = receipt["project_name"]
        self.env_file = str(client.root / "compose.env")
        self.file = str(client.root / "compose.yaml")
        self.ids = {}
        self.images = {}
        self.starts = {}
        self.volumes = {}
        self.redis_key = "ctcc:paper-compose:isolated"
        self.redis_value = token_hex(16)
        self.restarts = 0

    def compose(self, stage, *args, timeout=60):
        return self.client.call(
            stage,
            "compose",
            "--env-file",
            self.env_file,
            "--project-directory",
            str(self.client.root),
            "-p",
            self.project,
            "-f",
            self.file,
            *args,
            timeout=timeout,
        )

    def config(self):
        data = json.loads(self.compose("compose_config", "config", "--format", "json"))
        require(set(data["services"]) == set(SERVICES), "unexpected_compose_services")
        require(
            data["networks"]["analysis_internal"]["internal"] is True, "public_backend"
        )
        api = data["services"]["api"]
        require(
            api["environment"]["TRADING_MODE"] == "analysis_only", "unexpected_mode"
        )
        for name in VERIFIED_OFF:
            require(
                api["environment"].get(name) == "false", "unsafe_compose_environment"
            )
        require(
            api["environment"]["PAPER_PERSISTENCE_ENABLED"] == "true",
            "paper_not_durable",
        )
        require(
            api["environment"]["READINESS_REQUIRE_REDIS"] == "true",
            "no_redis_readiness",
        )
        require(
            not any(service.get("env_file") for service in data["services"].values()),
            "env_file",
        )
        return data

    def up(self):
        self.compose(
            "compose_up",
            "up",
            "--detach",
            "--no-build",
            "--no-recreate",
            "--pull",
            "never",
            "--wait",
            "--wait-timeout",
            "180",
            timeout=210,
        )

    def observe(self, provision, *, recreated=False, socket_replaced=False):
        names, started, mounts = {}, {}, set()
        for service in SERVICES:
            identity = self.compose("compose_identity", "ps", "--quiet", service)
            require(re.fullmatch(r"[0-9a-f]{64}", identity), "bad_service_identity")
            item = self.client.inspect("service_inspect", "container", identity)
            # Image inspect with --platform can report the platform manifest.
            # Compare container identities with the same engine's container
            # readback from the first healthy, pinned Compose deployment.
            image = (item["Image"], item["Config"]["Image"])
            require(
                re.fullmatch(r"sha256:[0-9a-f]{64}", image[0])
                and bool(image[1])
                and (not self.ids or image == self.images[service]),
                "service_image_changed",
            )
            self.images[service] = image
            labels = item["Config"]["Labels"]
            require(
                labels["com.docker.compose.project"] == self.project
                and labels["com.docker.compose.service"] == service,
                "foreign_service",
            )
            state = item["State"]
            require(state["Running"] and not state["Restarting"], "service_not_running")
            restart_policy = "no" if service == "api" else "unless-stopped"
            require(
                item["HostConfig"]["RestartPolicy"]["Name"] == restart_policy,
                "stock_restart_policy_changed",
            )
            if service != "ingress":
                require(state["Health"]["Status"] == "healthy", "service_not_healthy")
            ports = item["NetworkSettings"]["Ports"] or {}
            if service == "ingress":
                require(
                    ports["8000/tcp"]
                    == [{"HostIp": "127.0.0.1", "HostPort": str(PORT)}],
                    "ingress_not_loopback",
                )
            else:
                require(not any(ports.values()), "backend_port_published")
                networks = item["NetworkSettings"]["Networks"]
                require(
                    set(networks) == {self.project + "_analysis_internal"},
                    "backend_network_changed",
                )
            if service in ("api", "ingress"):
                require(
                    item["Image"] == provision["paper_image_id"],
                    "unexpected_application_image",
                )
            if service == "api":
                environment = dict(
                    entry.split("=", 1) for entry in item["Config"]["Env"]
                )
                require(
                    all(environment.get(name) == "false" for name in VERIFIED_OFF),
                    "unsafe_live_container",
                )
                require(
                    not any(
                        key.startswith(
                            ("OKX_DEMO_API_", "OKX_LIVE_API_", "NOTION_API_")
                        )
                        for key in environment
                    ),
                    "unexpected_credential_env",
                )
            names[service], started[service] = identity, state["StartedAt"]
            mounts.update(
                part["Name"] for part in item["Mounts"] if part["Type"] == "volume"
            )
        network = self.client.inspect(
            "internal_network", "network", self.project + "_analysis_internal"
        )
        require(network["Internal"] is True, "nonisolated_runtime")
        require(
            mounts
            == {
                self.project + "-postgres-data",
                self.project + "-postgres-tls",
                self.project + "-paper-profile",
                self.project + "_analysis_socket",
                self.project + "_redis_data",
            },
            "volume_inventory_changed",
        )
        volumes = {
            name: self.client.inspect("volume_identity", "volume", name)
            for name in mounts
        }
        if self.ids:
            if recreated or socket_replaced:
                socket_volume = self.project + "_analysis_socket"
                require(
                    set(names.values()).isdisjoint(self.ids.values())
                    and all(
                        (volumes[name] != self.volumes[name])
                        == (socket_replaced and name == socket_volume)
                        for name in volumes
                    ),
                    "recreated_service_or_volume_identity_failed",
                )
            else:
                require(
                    names == self.ids and volumes == self.volumes,
                    "runtime_objects_changed",
                )
            require(
                all(started[name] != self.starts[name] for name in SERVICES),
                "service_not_restarted",
            )
        self.ids, self.starts, self.volumes = names, started, volumes

    def redis(self, *args):
        return self.compose(
            "redis_readback", "exec", "-T", "redis", "redis-cli", "--raw", *args
        )

    def stop(self):
        self.compose("compose_stop", "stop", "--timeout", "30", timeout=150)
        for identity in self.ids.values():
            state = self.client.inspect(
                "service_shutdown_readback", "container", identity
            )["State"]
            require(
                state["Status"] == "exited" and not state["OOMKilled"],
                "service_not_stopped",
            )
            require(state["ExitCode"] == 0, "service_shutdown_not_clean")

    def restart(self, provision):
        self.stop()
        self.up()
        self.observe(provision)
        require(self.redis("PING") == "PONG", "redis_unavailable_after_restart")
        require(
            self.redis("GET", self.redis_key) == self.redis_value,
            "redis_value_not_retained",
        )
        self.restarts += 1

    def require_container_exit(self, identity, code, stage):
        require(
            self.client.call(stage, "container", "wait", identity, timeout=60)
            == str(code),
            stage,
        )
        state = self.client.inspect(stage, "container", identity)["State"]
        require(
            state["Status"] == "exited"
            and state["ExitCode"] == code
            and state["OOMKilled"] is False,
            stage,
        )

    def recover_socket(self, provision, installation_cli):
        api = self.ids["api"]
        item = self.client.inspect("crash_target", "container", api)
        labels = item["Config"]["Labels"]
        require(
            item["Id"] == api
            and labels["com.docker.compose.project"] == self.project
            and labels["com.docker.compose.service"] == "api"
            and item["State"]["Running"] is True
            and item["HostConfig"]["RestartPolicy"]["Name"] == "no",
            "unowned_crash_target",
        )

        def run_recovery(exit_code):
            with redirect_stdout(StringIO()) as output:
                actual_exit = installation_cli(
                    ["--recover-socket", str(self.client.root)]
                )
            require(actual_exit == exit_code, "unexpected_socket_recovery_exit")
            return json.loads(output.getvalue())

        require(
            run_recovery(1)
            == {"status": "REFUSED", "code": "recover_socket_project_not_detached"},
            "attached_socket_recovery_not_refused",
        )
        self.client.call("crash_owned_api", "container", "kill", "--signal=KILL", api)
        self.require_container_exit(api, 137, "api_crash_exit")
        self.client.call("restart_with_stale_socket", "container", "start", api)
        self.require_container_exit(api, 78, "stale_socket_startup_exit")
        require(
            json.loads(
                self.client.call(
                    "stale_socket_startup", "container", "logs", "--tail", "1", api
                )
            )
            == {"status": "REFUSED", "code": "container_paper_socket_refused"},
            "expected_stale_socket_startup_refusal_missing",
        )

        # Detach the killed process and the relay, preserving every volume.
        self.compose("detach_crashed_project", "down", "--timeout", "30", timeout=150)
        receipt = run_recovery(0)
        require(
            receipt
            == {
                "schema": "ctcc.paper58.docker_socket_recovery.v1",
                "status": "STALE_SOCKET_VOLUME_REMOVED",
                "source_commit": SOURCE_COMMIT,
                "transient_volume_absent": True,
                "durable_volume_identities_preserved": True,
                "execution_authority": False,
            },
            "unexpected_socket_recovery_receipt",
        )
        self.up()
        self.observe(provision, socket_replaced=True)
        require(
            self.redis("GET", self.redis_key) == self.redis_value,
            "recovery_redis_value_not_retained",
        )
        return {
            "attached_recovery_refused": True,
            "crashed_api_exit": 137,
            "stale_socket_startup_exit": 78,
            "stale_socket_startup_code": "container_paper_socket_refused",
            "recovery": receipt,
            "socket_volume_replaced": True,
            "redis_value_retained": True,
        }

    def read_sql_checksum(self):
        return self.compose(
            "independent_tls_sql",
            "exec",
            "-T",
            "api",
            "python",
            "-I",
            "-B",
            "-c",
            READ_SQL,
        )

    def renew_db_tls(self, provision, installation_cli, inspect_tls, interrupt=None):
        def run_cli(action, expected_exit):
            with redirect_stdout(StringIO()) as output:
                exit_code = installation_cli([action, str(self.client.root)])
            require(exit_code == expected_exit, "unexpected_tls_renewal_exit")
            observation = json.loads(output.getvalue())
            require(type(observation) is dict, "invalid_tls_renewal_receipt")
            return observation

        require(
            run_cli("--renew-tls", 1)
            == {"status": "REFUSED", "code": "renew_tls_project_not_detached"},
            "attached_tls_renewal_not_refused",
        )
        old_ca = self.compose(
            "read_old_public_ca",
            "exec",
            "-T",
            "api",
            "python",
            "-I",
            "-B",
            "-c",
            READ_PUBLIC_CA,
        )
        previous_ca = hashlib.sha256(
            base64.b64decode(old_ca, validate=True)
        ).hexdigest()
        self.stop()
        self.compose("detach_tls_project", "down", "--timeout", "30", timeout=150)
        prior = inspect_tls(self.client.root)
        require(
            prior["status"] == "PAPER_TLS_CURRENT"
            and prior["ca_sha256"] == previous_ca,
            "tls_previous_ca_identity",
        )
        checkpoint = {}
        if interrupt is not None:
            checkpoint = interrupt(run_cli)
            require(
                run_cli("--renew-tls", 1)
                == {"status": "REFUSED", "code": "paper58_tls_probe_refused"},
                "interrupted_renewal_accepted_as_fresh",
            )
            checkpoint.update(self.require_pending_tls_start_refusal())
            checkpoint["fresh_renewal_after_interrupt_refused"] = True
        flag = "--resume-tls-renewal" if checkpoint else "--renew-tls"
        receipt = run_cli(flag, 0)
        observed = inspect_tls(self.client.root)
        require(
            observed["status"] == "PAPER_TLS_CURRENT"
            and observed["source_commit"] == SOURCE_COMMIT
            and observed["execution_authority"] is False
            and observed["ca_sha256"] != previous_ca
            and observed["server_sha256"] != prior["server_sha256"]
            and receipt
            == {
                "schema": "ctcc.paper58.docker_tls_renewal.v1",
                "status": "PAPER_TLS_RENEWED",
                "source_commit": SOURCE_COMMIT,
                "previous_ca_sha256": previous_ca,
                "ca_sha256": observed["ca_sha256"],
                "server_sha256": observed["server_sha256"],
                "server_not_after": observed["server_not_after"],
                "durable_volume_identities_preserved": True,
                "execution_authority": False,
            },
            "renewed_tls_identity_not_confirmed",
        )
        if checkpoint:
            require(
                observed["ca_sha256"] == checkpoint["promoted_ca_sha256"],
                "resume_replaced_interrupted_ca",
            )
        self.up()
        self.observe(provision, recreated=True)
        require(
            self.redis("GET", self.redis_key) == self.redis_value,
            "tls_renewal_redis_value_not_retained",
        )
        require(
            self.compose(
                "reject_old_ca",
                "exec",
                "-T",
                "api",
                "python",
                "-I",
                "-B",
                "-c",
                READ_SQL,
                old_ca,
            )
            == "OLD_CA_REFUSED",
            "old_ca_accepted_after_renewal",
        )
        return {
            "attached_renewal_refused": True,
            "exact_authentication_policy_verified": True,
            "old_ca_rejected_on_postgresql_tls": True,
            "preserved_volume_count": len(self.volumes),
            "redis_value_retained": True,
            "renewal": receipt,
            **checkpoint,
        }

    def require_pending_tls_start_refusal(self):
        checks = (
            (
                "api",
                78,
                {"status": "REFUSED", "code": "container_paper_profile_refused"},
            ),
            (
                "postgres",
                1,
                b"CTCC_POSTGRES_TLS_MAINTENANCE_PENDING\n",
            ),
        )
        exits = {}
        for service, code, expected in checks:
            self.compose(
                "create_pending_tls_startup_probe",
                "up",
                "--no-start",
                "--no-build",
                "--no-deps",
                "--pull",
                "never",
                service,
            )
            identity = self.compose(
                "pending_tls_service_id",
                "ps",
                "--all",
                "--quiet",
                service,
            )
            require(
                re.fullmatch(r"[0-9a-f]{64}", identity),
                "bad_pending_tls_service_identity",
            )
            item = self.client.inspect(
                "check_pending_tls_service", "container", identity
            )
            labels = item["Config"]["Labels"]
            require(
                labels["com.docker.compose.project"] == self.project
                and labels["com.docker.compose.service"] == service
                and item["Id"] == identity
                and item["State"]["Status"] == "created",
                "foreign_pending_tls_service",
            )
            require(
                (item["Image"], item["Config"]["Image"]) == self.images[service],
                "pending_tls_service_image_changed",
            )
            if service == "postgres":
                # Hold the failed probe for exit and stderr readback.
                self.client.call(
                    "disable_pending_tls_probe_restart",
                    "container",
                    "update",
                    "--restart=no",
                    identity,
                )
            checked = self.client.inspect(
                "verify_pending_tls_probe_restart", "container", identity
            )
            require(
                checked["HostConfig"]["RestartPolicy"]["Name"] == "no",
                "pending_tls_probe_restart_not_disabled",
            )
            self.client.call("start_pending_tls_probe", "container", "start", identity)
            self.require_container_exit(identity, code, "pending_tls_service_exit")
            logs = subprocess.run(
                (*self.client.command, "container", "logs", "--tail", "1", identity),
                cwd=self.client.root,
                env=self.client.environment,
                stdin=subprocess.DEVNULL,
                capture_output=True,
                timeout=30,
                check=False,
            )
            refusal = (
                not logs.stderr and json.loads(logs.stdout) == expected
                if service == "api"
                else not logs.stdout and logs.stderr == expected
            )
            require(
                logs.returncode == 0 and refusal,
                "missing_pending_tls_startup_refusal",
            )
            exits[service] = code
            self.compose(
                "detach_refused_tls_service", "down", "--timeout", "30", timeout=150
            )
        return {"pending_tls_startup_exit_codes": exits}

    def failure_states(self):
        observed = {}
        for service in SERVICES:
            identity = self.compose("failure_state", "ps", "--all", "--quiet", service)
            if re.fullmatch(r"[0-9a-f]{64}", identity):
                container = self.client.inspect(
                    "failure_inspect", "container", identity
                )
                require(
                    container["Config"]["Labels"]["com.docker.compose.project"]
                    == self.project,
                    "foreign_service",
                )
                state = container["State"]
                observed[service] = {
                    "status": state["Status"],
                    "exit_code": state["ExitCode"],
                    "health": state.get("Health", {}).get("Status"),
                }
        return observed

    def readiness_diagnostics(self, states):
        def backend():
            self.compose(
                "diagnose_api_uds",
                "exec",
                "-T",
                "api",
                "python",
                "-I",
                "-B",
                "-m",
                "scripts.local_analysis_ingress",
                "--check-backend",
            )
            return {"status": 200}

        def relay():
            return json.loads(
                self.compose(
                    "diagnose_container_relay",
                    "exec",
                    "-T",
                    "ingress",
                    "python",
                    "-I",
                    "-B",
                    "-c",
                    RELAY_PROBE,
                    str(PORT),
                )
            )

        def host():
            connection = HTTPConnection("127.0.0.1", PORT, timeout=3)
            try:
                connection.request("GET", "/readiness")
                with connection.getresponse() as response:
                    return {"status": response.status}
            except (OSError, HTTPException) as exc:
                return {
                    "transport": type(exc).__name__,
                    "errno": getattr(exc, "errno", None),
                }
            finally:
                connection.close()

        samples = {}
        for service, layer, probe in (
            ("api", "backend_uds", backend),
            ("ingress", "container_tcp_relay", relay),
            ("ingress", "host_loopback_port", host),
        ):
            if states.get(service, {}).get("status") == "running":
                try:
                    samples[layer] = probe()
                except (OSError, RuntimeError, ValueError, KeyError):
                    samples[layer] = "unavailable"
        return samples

    def cleanup(self):
        if Path(self.file).is_file():
            self.compose(
                "compose_down", "down", "--volumes", "--timeout", "30", timeout=150
            )
        for kind, listing in (
            ("container", ("ls", "-aq")),
            ("network", ("ls", "-q")),
            ("volume", ("ls", "-q")),
        ):
            identities = self.client.call(
                "owned_cleanup_inventory",
                kind,
                *listing,
                "--filter",
                f"label={self.label}",
            ).splitlines()
            for identity in identities:
                item = self.client.inspect("check_cleanup_label", kind, identity)
                labels = (
                    item["Config"]["Labels"] if kind == "container" else item["Labels"]
                )
                key, value = self.label.split("=", 1)
                require(labels.get(key) == value, "foreign_cleanup_target")
                flags = ("--force",) if kind == "container" else ()
                self.client.call("owned_cleanup", kind, "rm", *flags, identity)
        require(
            not self.client.call("cleanup_containers", "container", "ls", "-aq"),
            "runtime_left_behind",
        )
        require(
            all(
                not self.client.call(
                    "cleanup_inventory",
                    kind,
                    "ls",
                    "--quiet",
                    "--filter",
                    f"label={self.label}",
                )
                for kind in ("volume", "network")
            ),
            "owned_objects_left_behind",
        )


def measure(source, temp, result):
    verify_product(source, temp)
    sys.path[:0] = [str(source), str(Path(__file__).resolve().parent)]
    from paper_compose_lifecycle import exercise, exercise_maintenance_restart

    from scripts import inspect_paper58_docker_tls_v1 as tls
    from scripts import prepare_local_analysis_installation as installation
    from scripts import provision_paper58_docker_v1 as provision
    from scripts import recover_paper58_docker_socket_v1 as recovery
    from scripts import renew_paper58_docker_tls_v1 as renewal
    from scripts.paper58_container_provision_worker_v1 import _HBA

    docker = Path(shutil.which("docker") or "/missing").resolve()
    require(docker.is_file() and docker.is_absolute(), "docker_missing")
    require(
        stat.S_ISSOCK(Path("/var/run/docker.sock").stat().st_mode),
        "docker_socket_missing",
    )
    docker_config = temp / "docker-config"
    docker_config.mkdir(mode=0o700)

    class HostedDocker(provision._Docker):
        def __init__(self, root, installed, labels):
            self.command = (str(docker), "--host", "unix:///var/run/docker.sock")
            self.root, self.installation, self.labels = root, installed, labels
            self.environment = {
                "PATH": "/usr/local/bin:/usr/bin:/bin",
                "HOME": str(docker_config),
                "DOCKER_CONFIG": str(docker_config),
                "LC_ALL": "C",
            }

    def interrupt_renewal(run_cli):
        checkpoint = {}

        class InterruptedRenewalDocker(HostedDocker):
            def start(self, stage, name, *args):
                require(
                    stage == "renew_tls_worker"
                    and args[-6:]
                    == (
                        "-B",
                        "-m",
                        "scripts.renew_paper58_container_tls_v1",
                        "renew",
                        SOURCE_MANIFEST,
                        install_id,
                    ),
                    "unexpected_interruption_target",
                )
                return super().start(
                    stage,
                    name,
                    *args[:-6],
                    "-B",
                    "-c",
                    INTERRUPT_AFTER_FIRST_PROMOTION,
                    *args[-3:],
                )

            def stopped(self, stage, identity):
                state = super().stopped(stage, identity)
                require(
                    state["ExitCode"] == 97 and state["OOMKilled"] is False,
                    "tls_worker_not_interrupted_at_expected_checkpoint",
                )
                raw = self.call(stage, "container", "logs", identity)
                observed = json.loads(raw)
                require(
                    type(observed) is dict
                    and set(observed) == {"promoted_ca_sha256"}
                    and re.fullmatch(r"[0-9a-f]{64}", observed["promoted_ca_sha256"]),
                    "tls_interruption_checkpoint_missing",
                )
                checkpoint.update(worker_interrupted_exit=97, **observed)
                return state

        # Fault injection changes only this disposable worker invocation.
        with patch.object(renewal, "_Docker", InterruptedRenewalDocker):
            refusal = run_cli("--renew-tls", 1)
        require(
            refusal == {"status": "REFUSED", "code": "renew_tls_worker"} and checkpoint,
            "interrupted_renewal_did_not_fail_closed",
        )
        return checkpoint

    install_id = token_hex(16)
    root = temp / ("ctcc-analysis-" + install_id)
    root.mkdir(mode=0o700)

    def check_fixture_root(path):
        require(
            path == root
            and path.resolve(strict=True) == root
            and path.parent == temp
            and path.stat().st_uid == os.getuid()
            and stat.S_IMODE(path.stat().st_mode) == 0o700,
            "invalid_linux_fixture_root",
        )

    label = f"{provision._LABEL_INSTALL}={install_id}"
    client = HostedDocker(root, {}, {})
    result["stage"] = "docker_api_preflight"
    versions = json.loads(
        client.call("docker_version", "version", "--format", "{{json .}}")
    )
    engine_apis = [versions[role]["ApiVersion"] for role in ("Client", "Server")]
    require(
        all(re.fullmatch(r"[0-9]+\.[0-9]+", value) for value in engine_apis),
        "invalid_docker_api_version",
    )
    result["docker_client_api"], result["docker_server_api"] = engine_apis
    require(
        all(tuple(map(int, value.split("."))) >= (1, 49) for value in engine_apis),
        "docker_platform_inspect_unavailable",
    )
    require(
        not client.call("fresh_runner", "container", "ls", "-aq"),
        "runner_has_containers",
    )
    with (
        patch.object(
            installation.private_dir, "create_private_work", return_value=root
        ),
        patch.object(installation, "_checked_root", check_fixture_root),
        patch.object(provision, "_Docker", HostedDocker),
        patch.object(tls, "_Docker", HostedDocker),
        patch.object(recovery, "_Docker", HostedDocker),
        patch.object(renewal, "_Docker", HostedDocker),
    ):
        result["stage"] = "stock_preparation"
        expected = installation.prepare(host_port=PORT)
        stack = Stack(client, expected, label)
        try:
            config = stack.config()
            require(
                config["services"]["postgres"]["image"] == provision._POSTGRES,
                "unexpected_postgres_image_reference",
            )
            result["compose_sha256"] = digest(root / "compose.yaml")
            result["stage"] = "stock_provision"
            receipt = provision.provision_fresh(root, expected)
            require(
                receipt["execution_authority"] is False
                and receipt["database_head"] == "0058",
                "bad_provision_receipt",
            )
            result["image"] = receipt["paper_image_id"]
            result["postgres_image"] = receipt["postgres_image_id"]
            result["stage"] = "authentication_policy_inspection"
            observed_tls = tls.inspect_tls(root)
            require(
                observed_tls["status"] == "PAPER_TLS_CURRENT"
                and observed_tls["source_commit"] == SOURCE_COMMIT
                and observed_tls["execution_authority"] is False,
                "offline_authentication_policy_inspection",
            )
            result["offline_authentication_policy_verified"] = True
            result["stage"] = "authentication_policy_refusal"
            verify_policy_refusal(
                client, label, temp, config["services"]["postgres"], _HBA
            )
            result["changed_authentication_policy_refused"] = True
            result["redis_image"] = redis = config["services"]["redis"]["image"]
            require(
                re.fullmatch(r"redis:[a-z0-9.-]+@sha256:[0-9a-f]{64}", redis),
                "redis_unpinned",
            )
            client.call(
                "pinned_redis_pull",
                "pull",
                "--platform",
                "linux/amd64",
                redis,
                timeout=600,
                quiet=True,
            )
            result["stage"] = "stock_start"
            stack.up()
            stack.observe(receipt)
            require(
                stack.redis("CONFIG", "GET", "appendonly") == "appendonly\nyes",
                "redis_aof_disabled",
            )
            require(
                stack.redis("SET", stack.redis_key, stack.redis_value) == "OK",
                "redis_fixture_failed",
            )
            result["stage"] = "paper_lifecycle"
            token = (root / "api_token").read_text("ascii")
            result["lifecycle"] = exercise(
                f"http://127.0.0.1:{PORT}",
                token,
                lambda: stack.restart(receipt),
                stack.read_sql_checksum,
            )
            require(stack.restarts == 2, "restart_count")
            result["stage"] = "paper_socket_recovery"
            terminal = result["lifecycle"]["terminal_state_checksum"]
            result["socket_recovery"] = exercise_maintenance_restart(
                PORT,
                token,
                lambda: stack.recover_socket(receipt, installation.main),
                stack.read_sql_checksum,
                terminal,
                "socket recovery",
            )
            result["stage"] = "paper_tls_renewal"
            result["tls_renewal"] = {
                "ordinary": exercise_maintenance_restart(
                    PORT,
                    token,
                    lambda: stack.renew_db_tls(
                        receipt, installation.main, tls.inspect_tls
                    ),
                    stack.read_sql_checksum,
                    terminal,
                    "TLS renewal",
                ),
            }
            result["stage"] = "paper_tls_interrupted_renewal"
            result["tls_renewal"]["interrupted_and_resumed"] = (
                exercise_maintenance_restart(
                    PORT,
                    token,
                    lambda: stack.renew_db_tls(
                        receipt,
                        installation.main,
                        tls.inspect_tls,
                        interrupt_renewal,
                    ),
                    stack.read_sql_checksum,
                    terminal,
                    "TLS renewal resume",
                )
            )
            result["stage"] = "stock_shutdown"
            stack.stop()
            result.update(
                all_services_restarted_twice=True,
                same_five_volumes_verified=True,
                independent_tls_sql=True,
                redis_appendonly_retained=True,
                clean_stop=True,
            )
        except (OSError, RuntimeError, ValueError, KeyError):
            result["completed_restarts"] = stack.restarts
            try:
                states = stack.failure_states()
                result["failure_service_states"] = states
                result["failure_readiness_paths"] = stack.readiness_diagnostics(states)
            except (OSError, RuntimeError, ValueError, KeyError):
                result["failure_service_states"] = "unavailable"
            raise
        finally:
            stack.cleanup()
            result["isolated_docker_cleanup"] = True


def main():
    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument("source", type=Path)
    parser.add_argument("receipt", type=Path)
    args = parser.parse_args()
    require(
        sys.platform == "linux"
        and os.environ.get("GITHUB_ACTIONS") == "true"
        and os.environ.get("GITHUB_EVENT_NAME") == "push"
        and os.environ.get("GITHUB_REPOSITORY") == "holy1080111-cmd/CTCC-V2"
        and os.environ.get("GITHUB_REF") == BRANCH,
        "isolated_github_runner_required",
    )
    runner_temp = Path(os.environ["RUNNER_TEMP"]).resolve(strict=True)
    source = args.source.resolve(strict=True)
    require(
        args.receipt == runner_temp / "paper-compose-result.json", "wrong_receipt_path"
    )
    result = {
        "schema": "ctcc.paper58.github_compose_acceptance.v1",
        "status": "FAIL",
        "stage": "identity",
        "source_commit": SOURCE_COMMIT,
        "source_tree": SOURCE_TREE,
        "source_manifest_sha256": SOURCE_MANIFEST,
        "source_archive_sha256": SOURCE_ARCHIVE,
        "harness_commit": os.environ["GITHUB_SHA"],
        "github_run_id": os.environ["GITHUB_RUN_ID"],
        "fixture_credentials_only": True,
        "host_env_used": False,
        "execution_authority": False,
        "venue_order_writes": 0,
    }
    try:
        with tempfile.TemporaryDirectory(
            prefix="ctcc-paper-compose-", dir=runner_temp
        ) as working:
            measure(source, Path(working), result)
        result.update(status="PASS", stage="complete")
    except Exception as exc:  # noqa: BLE001 - Preserve a redacted refusal receipt.
        result["failure_type"] = type(exc).__name__
        if type(exc).__name__ in {
            "ValueError",
            "Paper58DockerProvisionRefused",
            "_SettledWorkerRefused",
        }:
            label = str(exc)
            if re.fullmatch(r"[a-z][a-z0-9_]{0,100}", label):
                result["failure_code"] = label
        elif isinstance(exc, RuntimeError) and re.fullmatch(
            r"Paper Compose lifecycle [A-Za-z0-9 ()_:=,;-]{1,155}", str(exc)
        ):
            result["failure_code"] = str(exc)
    args.receipt.write_text(
        json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    print(json.dumps(result, sort_keys=True))
    return 0 if result["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
