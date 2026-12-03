"""Architecture fitness functions: the core/CLI split is a test, not a convention.

The contract lives in ``pyproject.toml`` under ``[tool.importlinter]``: no core
module imports the terminal-UI stack or openpyxl, directly or through a chain,
deferred imports included. A regression there is invisible in a dev install
(which always has the CLI stack) and breaks only a published core-only install,
so it is checked in the normal ``task fct`` loop.
"""

from __future__ import annotations

import pathlib
import subprocess
import sys
import tomllib

import pytest

pytestmark = pytest.mark.unit

REPO = pathlib.Path(__file__).resolve().parents[2]
PACKAGE = REPO / "src" / "cypher_graphdb"
# Top-level units allowed to import the CLI stack; everything else is core.
CLI_ENTRY_POINTS = {"cli", "args", "main", "__main__"}


def test_import_contracts():
    """Run the contracts as a subprocess, so a silent pass is impossible."""
    lint_imports = pathlib.Path(sys.executable).parent / "lint-imports"
    assert lint_imports.exists(), f"import-linter is not installed ({lint_imports}) -- run `task install`"

    result = subprocess.run([str(lint_imports), "--no-cache"], cwd=REPO, capture_output=True, text=True)
    assert "Contracts:" in result.stdout, f"import-linter did not report on any contract:\n\n{result.stdout}\n{result.stderr}"
    assert result.returncode == 0, f"architecture contracts broken:\n\n{result.stdout}\n{result.stderr}"


def test_every_unit_is_placed():
    """A new top-level module or package must be declared core or CLI deliberately."""
    unplaced = _units_on_disk() - _core_units() - CLI_ENTRY_POINTS
    assert not unplaced, f"add these to the core contract in pyproject.toml, or to CLI_ENTRY_POINTS: {sorted(unplaced)}"


def test_contract_names_no_deleted_unit():
    """Keeps the guard above honest: a contract over a deleted unit protects nothing."""
    stale = _core_units() - _units_on_disk()
    assert not stale, f"the core contract names units that no longer exist: {sorted(stale)}"


def test_import_leaves_cli_stack_unloaded():
    """The package root itself, which the contract does not cover, stays CLI-free."""
    probe = (
        "import sys; import cypher_graphdb; "
        "print(' '.join(sorted({'rich', 'typer', 'prompt_toolkit', 'art', 'lark', 'openpyxl'} & sys.modules.keys())))"
    )
    result = subprocess.run([sys.executable, "-c", probe], capture_output=True, text=True, check=True)
    assert result.stdout.strip() == "", f"import cypher_graphdb loaded: {result.stdout.strip()}"


def _units_on_disk() -> set[str]:
    units = {p.stem for p in PACKAGE.glob("*.py") if p.stem != "__init__"}
    units |= {p.name for p in PACKAGE.iterdir() if p.is_dir() and (p / "__init__.py").exists()}
    return units


def _core_units() -> set[str]:
    config = tomllib.loads((REPO / "pyproject.toml").read_text())["tool"]["importlinter"]
    (contract,) = config["contracts"]
    return {m.removeprefix("cypher_graphdb.") for m in contract["source_modules"]}
