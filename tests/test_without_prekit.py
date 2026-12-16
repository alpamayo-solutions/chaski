"""chaski runs without PREKIT (B51, B60).

The core is bound only to the broker's contracts (``colca-data-contracts``,
the door) and the shared package; PREKIT's own NodeSets, types and services
come with the optional extra ``chaski.prekit``. These tests hold that line:

* no core module imports the extra, names a PREKIT-only type or topic, or
  calls the graph routes outside :mod:`chaski.graph`;
* importing chaski (and every core package) loads nothing of the extra;
* the extra needs no dependency of its own;
* against a broker without graph routes the graph reader says so and the
  rest of chaski never asks.

The end-to-end half (``alpamayo-ai/edge`` with this chaski against a colcad
without PREKIT services) runs in that repository's CI; see
``code-fragen/chaski.md`` in the rebuild notes.
"""

from __future__ import annotations

import ast
import subprocess
import sys
import tomllib
from pathlib import Path

import httpx

from chaski.graph import GraphDoor

ROOT = Path(__file__).parent.parent
SRC = ROOT / "src" / "chaski"
#: NodeSets and names that are PREKIT's, not the shared package's.
PREKIT_ONLY = ("acquisition.", "calculation.", "infrastructure.", "prekit.", "$prekit/", "_DataPoint")


def _core_modules() -> list[Path]:
    return [p for p in SRC.rglob("*.py") if "prekit" not in p.relative_to(SRC).parts]


def test_no_core_module_imports_the_extra():
    offenders = []
    for path in _core_modules():
        tree = ast.parse(path.read_text("utf-8"))
        for node in ast.walk(tree):
            names = []
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                names = [mod] + ([f"{mod}.{a.name}" for a in node.names] if node.level else [])
                if node.level:
                    names += [a.name for a in node.names]
            if any(n in ("chaski.prekit", "prekit") or n.startswith(("chaski.prekit.", "prekit.")) for n in names):
                offenders.append(f"{path.relative_to(SRC)}:{node.lineno}")
    assert offenders == []


def test_no_core_code_names_a_prekit_only_type_or_topic():
    offenders = []
    for path in _core_modules():
        tree = ast.parse(path.read_text("utf-8"))
        docstrings = {
            id(n.body[0].value)
            for n in ast.walk(tree)
            if isinstance(n, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
            and n.body
            and isinstance(n.body[0], ast.Expr)
            and isinstance(n.body[0].value, ast.Constant)
        }
        for node in ast.walk(tree):
            if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in docstrings:
                hit = [p for p in PREKIT_ONLY if p in node.value]
                # prekit/v1 as a topic root in examples is the deployment's
                # choice of root, not a PREKIT type
                if hit:
                    offenders.append(f"{path.relative_to(SRC)}:{node.lineno}: {node.value!r}")
    assert offenders == []


def test_only_the_graph_reader_calls_the_graph_routes():
    offenders = []
    for path in _core_modules():
        rel = path.relative_to(SRC)
        if rel.parts[0] == "graph":
            continue
        if '"/graph/' in path.read_text("utf-8"):
            offenders.append(str(rel))
    assert offenders == []


def test_importing_chaski_loads_nothing_of_the_extra():
    code = (
        "import sys, importlib, importlib.util, chaski, chaski.graph, chaski.graph.follow, chaski.graph.nodeset;"
        # chaski.dataops needs its own extra; where it is installed it must not pull the PREKIT one either
        "importlib.util.find_spec('apscheduler') and importlib.import_module('chaski.dataops');"
        "bad = sorted(m for m in sys.modules if m == 'chaski.prekit' or m.startswith('chaski.prekit.'));"
        "assert not bad, bad;"
        "assert chaski.graph.nodeset.verify() == []"
    )
    subprocess.run([sys.executable, "-c", code], check=True, cwd=ROOT)  # noqa: S603 - fixed argv


def test_the_extra_needs_no_dependency_of_its_own():
    project = tomllib.loads((ROOT / "pyproject.toml").read_text("utf-8"))["project"]
    assert project["optional-dependencies"]["prekit"] == []
    assert not any("prekit" in d for d in project["dependencies"])


def test_the_shared_package_ships_with_the_wheel():
    tool = tomllib.loads((ROOT / "pyproject.toml").read_text("utf-8"))["tool"]["setuptools"]
    data = tool["package-data"]["chaski.graph"]
    assert "shared/*.json" in data and "shared/*/vectors/*.json" in data


def test_a_broker_without_graph_routes_is_no_error():
    client = httpx.Client(base_url="http://colca", transport=httpx.MockTransport(lambda r: httpx.Response(404)))
    assert GraphDoor(client).probe() is None
