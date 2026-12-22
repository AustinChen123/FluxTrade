import hashlib
import json
import os
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

PROJECT = Path(__file__).resolve().parents[1]
GENERAL = b"def match_orders(): pass\n"
PRIVATE = GENERAL + b"""
class RithmicOrderClient: pass
class RithmicLedgerOrder: pass
class RithmicLedgerFill: pass
class RithmicLedgerPosition: pass
class RithmicLedgerAccountSummary: pass
class RithmicLedgerSnapshot: pass
def rithmic_ledger_snapshot(): pass
"""
PROBE = """
import hashlib, json
from pathlib import Path
import fluxtrade_core as core

path = Path(core.__file__).resolve()
print(json.dumps({
    "path": str(path),
    "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
    "RithmicOrderClient": hasattr(core, "RithmicOrderClient"),
    "rithmic_ledger_snapshot": hasattr(core, "rithmic_ledger_snapshot"),
}))
"""


@pytest.mark.xfail(
    strict=True,
    reason="AUDIT-E2-24: pytest and main load the general src copy instead of the verified Rithmic package",
    raises=AssertionError,
)
def test_rithmic_extension_import_identity(tmp_path: Path) -> None:
    project = tmp_path / "python-strategy"
    src = project / "src"
    src.mkdir(parents=True)
    (src / "fluxtrade_core.py").write_bytes(GENERAL)
    site = tmp_path / "site-packages"
    package = site / "fluxtrade_core"
    package.mkdir(parents=True)
    designated = package / "__init__.py"
    designated.write_bytes(PRIVATE)

    config = tomllib.loads((PROJECT / "pyproject.toml").read_text())
    paths = [str(project / p) for p in config["tool"]["pytest"]["ini_options"]["pythonpath"]]
    main = (PROJECT / "src/main.py").read_text()
    setup = "\n".join(line for line in main.splitlines() if line.startswith("sys.path."))
    (src / "main.py").write_text(f"import os, sys\n{setup}\n{PROBE}")

    commands = {
        "installer": ["-c", PROBE],
        "pytest": ["-c", f"import sys\nsys.path[:1] = {paths!r}\n{PROBE}"],
        "main": ["src/main.py"],
    }
    observed = {
        name: json.loads(subprocess.check_output(
            [sys.executable, "-S", *args],
            cwd=project,
            env={**os.environ, "PYTHONPATH": str(site)},
            text=True,
        ))
        for name, args in commands.items()
    }
    expected = {
        "path": str(designated.resolve()),
        "sha256": hashlib.sha256(PRIVATE).hexdigest(),
        "RithmicOrderClient": True,
        "rithmic_ledger_snapshot": True,
    }
    print(json.dumps(observed, indent=2))
    assert observed == dict.fromkeys(("installer", "pytest", "main"), expected)
