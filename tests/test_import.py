"""What agent code may not import: the benchmark, the loader that has no gate, and what runs a
command."""

import ast
import re
from collections.abc import Callable
from pathlib import Path

import pytest

import pipeline_oncall_agent

SRC = Path(__file__).parents[1] / "src"
# load_evidence reads without the gate by default. Agent code calls Gate.evidence().
MAY_LOAD = {"evidence.py", "gate.py"}
# Files outside the evidence: the spending record, and a saved diagnosis that a person names. A new
# reader is added here on purpose.
MAY_READ = {"evidence.py", "gate.py", "schema.py", "model/spending.py", "diagnosis/saved.py"}
READERS = {"open", "read_text", "read_bytes", "iterdir", "glob", "rglob", "listdir", "walk"}
READERS |= {"scandir", "getline", "getlines"}


def test_package_imports() -> None:
    assert pipeline_oncall_agent.__version__ == "0.0.0"


def names(code: str) -> set[str]:
    """Every name the code imports or mentions, and every text that is only a dotted name."""
    found: set[str] = set()
    for node in ast.walk(ast.parse(code)):
        match node:
            case ast.Import():
                found |= {alias.name for alias in node.names}
            case ast.ImportFrom():
                found |= {node.module or "", *(alias.name for alias in node.names)}
            case ast.Name():
                found.add(node.id)
            case ast.Attribute():
                found.add(node.attr)
            case ast.Constant(value=str(text)) if re.fullmatch(r"[\w.]+", text):
                found.add(text)
    return found


def uses_benchmark(code: str) -> bool:
    return any(name.split(".")[0] == "evals" for name in names(code))


def uses_ungated_loader(code: str) -> bool:
    star = "*" in names(code) and "pipeline_oncall_agent.evidence" in names(code)
    return star or "load_evidence" in names(code)


def runs_something(code: str) -> bool:
    """`system` alone is also our name for the model's prompt."""
    starts = (
        r"(subprocess|multiprocessing|pty|popen|(posix_)?spawn|fork|exec([lv]|$)|eval$|create_sub)"
    )
    by_name = any(re.match(starts, name, re.IGNORECASE) for name in names(code))
    return by_name or bool(re.search(r"\bos\.system\b|\bos import .*\bsystem\b", code))


def test_agent_code_runs_no_command() -> None:
    """It shows the commands of the runbooks, for a person."""
    assert modules(runs_something) == set()


def test_agent_code_does_not_import_the_benchmark() -> None:
    files = sorted(SRC.rglob("*.py"))
    assert SRC / "pipeline_oncall_agent" / "gate.py" in files
    assert [f.name for f in files if uses_benchmark(f.read_text())] == []


def modules(uses: Callable[[str], bool]) -> set[str]:
    package = SRC / "pipeline_oncall_agent"
    return {f.relative_to(package).as_posix() for f in package.rglob("*.py") if uses(f.read_text())}


def test_agent_code_reads_files_only_where_it_may() -> None:
    assert modules(lambda code: bool(READERS & names(code))) == MAY_READ


def test_agent_code_loads_evidence_only_through_the_gate() -> None:
    using = modules(uses_ungated_loader)
    assert using <= MAY_LOAD
    assert "gate.py" in using


@pytest.mark.parametrize(
    "code",
    [
        "import evals",
        "import json, evals.expected as e",
        "from evals import expected",
        "def f():\n    from evals.expected import load_answer_key",
        "from .. import evals",
        "import importlib\nimportlib.import_module('evals.expected')",
        "__import__('evals')",
    ],
)
def test_each_way_to_import_the_benchmark_is_caught(code: str) -> None:
    assert uses_benchmark(code)
    assert not uses_benchmark(code.replace("evals", "evaluate"))


@pytest.mark.parametrize(
    "code",
    [
        "from pipeline_oncall_agent.evidence import load_evidence as load",
        "from pipeline_oncall_agent.evidence import *",
        "from pipeline_oncall_agent import evidence\nevidence.load_evidence(root, 'INC-0001')",
        "getattr(evidence, 'load_evidence')",
    ],
)
def test_each_way_around_the_gate_is_caught(code: str) -> None:
    assert uses_ungated_loader(code)


@pytest.mark.parametrize(
    "code",
    [
        "import subprocess",
        "from subprocess import run",
        "__import__('subprocess')",
        "import os\nos.system('make')",
        "from os import path, system",
        "import os\nos.popen('make')",
        "import os\nos.execvp('make', [])",
        "import os\nos.posix_spawn('make', [], {})",
        "import asyncio\nasyncio.create_subprocess_shell('make')",
        "exec('x')",
        "eval('x')",
    ],
)
def test_each_way_to_run_a_command_is_caught(code: str) -> None:
    assert runs_something(code)
