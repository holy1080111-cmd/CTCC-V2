"""Socket-free regression for the Paper relay readiness probe."""

import io

import pytest

from scripts import local_analysis_ingress as ingress


@pytest.mark.parametrize(
    ("port", "status", "ready"),
    [("1024", 200, True), ("8100", 403, False), ("65535", 200, True)],
)
def test_health_probe_uses_exact_paper_loopback_host(monkeypatch, port, status, ready):
    monkeypatch.setenv("CTCC_PAPER_PUBLIC_PORT", port)
    if not hasattr(ingress.socket, "AF_UNIX"):
        monkeypatch.setattr(ingress.socket, "AF_UNIX", object(), raising=False)
    sent = []

    class ProbeSocket:
        def __enter__(self):
            return self

        def __exit__(self, *_exc):
            return None

        def settimeout(self, timeout):
            assert timeout == 3

        def connect(self, path):
            assert path == "/run/ctcc-analysis/api.sock"

        def sendall(self, raw):
            sent.append(raw)

        def makefile(self, mode):
            assert mode == "rb"
            return io.BytesIO(
                f"HTTP/1.1 {status} Fixture\r\nContent-Length: 0\r\n\r\n".encode(
                    "ascii"
                )
            )

    def make_socket(family, kind):
        assert (family, kind) == (ingress.socket.AF_UNIX, ingress.socket.SOCK_STREAM)
        return ProbeSocket()

    monkeypatch.setattr(ingress.socket, "socket", make_socket)
    assert ingress._check_backend() is ready
    assert sent == [
        (
            "GET /readiness HTTP/1.1\r\n"
            f"Host: 127.0.0.1:{port}\r\n"
            "Connection: close\r\n\r\n"
        ).encode("ascii")
    ]


@pytest.mark.parametrize(
    "port",
    [
        None,
        "",
        "1023",
        "65536",
        "08100",
        "+8100",
        "8100 ",
        "８１００",
        "8100\r\nX: bad",
    ],
)
def test_health_probe_refuses_invalid_port_without_opening_socket(monkeypatch, port):
    if port is None:
        monkeypatch.delenv("CTCC_PAPER_PUBLIC_PORT", raising=False)
    else:
        monkeypatch.setenv("CTCC_PAPER_PUBLIC_PORT", port)

    def unexpected_socket(*_args):
        raise AssertionError("invalid health check port opened a socket")

    monkeypatch.setattr(ingress.socket, "socket", unexpected_socket)
    assert ingress._check_backend() is False


def test_health_probe_refuses_platform_without_unix_sockets(monkeypatch):
    monkeypatch.setenv("CTCC_PAPER_PUBLIC_PORT", "8100")
    monkeypatch.delattr(ingress.socket, "AF_UNIX", raising=False)
    assert ingress._check_backend() is False
