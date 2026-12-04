"""Native-argv bridge contract; no installation, credentials or application."""

import ast
import json
import re
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest


def _native_python_literal(name):
    source = Path(__file__).resolve().parents[2] / "scripts/Install-CTCC-0058.ps1"
    text = source.read_text(encoding="utf8")
    literal = r"'((?:[^'\n]|'')*)'"
    single = re.findall(rf"^\${name} = {literal}$", text, re.MULTILINE)
    if single:
        assert len(single) == 1
        statements = single
    else:
        blocks = re.findall(
            rf"^\${name} = @\(\n([\s\S]*?)^\) -join ';'$", text, re.MULTILINE
        )
        assert len(blocks) == 1
        lines = blocks[0].splitlines()
        statements = re.findall(rf"^    {literal}$", blocks[0], re.MULTILINE)
        assert statements and len(statements) == len(lines)
    code = ";".join(statements).replace("''", "'")
    assert '"' not in code and "`" not in code and "$" not in code
    return code


def test_powershell_bridge_has_no_double_quotes_for_windows51_to_strip(tmp_path):
    bridge = _native_python_literal("Bridge")
    parsed = ast.parse(bridge)
    call = parsed.body[-1].value
    assert isinstance(call, ast.Call)
    assert len(call.keywords) == 1 and call.keywords[0].arg == "run_name"
    assert isinstance(call.keywords[0].value, ast.Constant)
    assert call.keywords[0].value.value == "__main__"
    root = tmp_path / "source with spaces & $literal"
    root.mkdir()
    (root / "bridge_data.py").write_text(
        "import json,sys;print(json.dumps({'name':__name__,'args':sys.argv}))",
        encoding="utf8",
    )
    result = subprocess.run(
        [
            sys.executable,
            "-I",
            "-B",
            "-c",
            bridge,
            str(root),
            "bridge_data",
            "two words",
            "$literal:arg",
        ],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        timeout=10,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == {
        "name": "__main__",
        "args": ["bridge_data", "two words", "$literal:arg"],
    }


@pytest.mark.parametrize(
    ("version", "junctions", "requirement", "architecture", "bits", "expected"),
    [
        ((3, 11), False, "verify", "AMD64", 64, 1),
        ((3, 12), False, "verify", "AMD64", 64, 1),
        ((3, 12), True, "verify", "AMD64", 64, 0),
        ((3, 13), True, "verify", "AMD64", 64, 0),
        ((3, 13), True, "install", "AMD64", 64, 1),
        ((3, 12), True, "install", "AMD64", 64, 0),
        ((3, 12), True, "install", "ARM64", 64, 1),
        ((3, 12), True, "install", "AMD64", 32, 1),
    ],
)
def test_native_bootstrap_distinguishes_verification_from_wheel_installation(
    version, junctions, requirement, architecture, bits, expected
):
    path_type = SimpleNamespace()
    if junctions:
        path_type.is_junction = object()
    modules = {
        "pathlib": SimpleNamespace(Path=path_type),
        "platform": SimpleNamespace(machine=lambda: architecture),
        "sys": SimpleNamespace(
            argv=["-c", requirement],
            implementation=SimpleNamespace(name="cpython"),
            maxsize=2 ** (bits - 1) - 1,
            platform="win32",
            version_info=version,
        ),
    }

    def load(name, *_args):
        return modules[name]

    names = {"__import__": load, "hasattr": hasattr, "SystemExit": SystemExit}
    with pytest.raises(SystemExit) as result:
        exec(_native_python_literal("BootstrapProbe"), {"__builtins__": names})  # noqa: S102 -- Run the checked-in probe with controlled imports.
    assert result.value.code == expected
