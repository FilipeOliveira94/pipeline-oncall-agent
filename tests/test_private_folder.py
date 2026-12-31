"""Nothing reaches the private folder unless a typed command gives it. Every folder is made up."""

import ast
import os
import pwd
import subprocess
import sys
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from evals import split
from evals.produce import __main__ as produce
from evals.split import KEPT_ASIDE, MISSING, PUBLIC, Places, real_places
from tests import private_guard

EVALS = Path(split.__file__).parent
NAMES = {"places", "private"}
ONLY_HERE = "real_places"


def test_the_private_folder_has_to_be_given() -> None:
    with pytest.raises(TypeError, match="private"):
        Places(PUBLIC, KEPT_ASIDE)
    with pytest.raises(TypeError, match="places"):
        split.main(["check"])
    with pytest.raises(TypeError, match="places"):
        produce.main(["ready"])


# --- No default comes back, there or in new code -------------------------------------


def _is_for_the_folder(name: str, annotation: ast.expr | None) -> bool:
    return name in NAMES or (annotation is not None and "Places" in ast.unparse(annotation))


def _defaults(node: ast.AST) -> Iterator[str]:
    if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda):
        given = node.args
        named = [*given.posonlyargs, *given.args]
        with_default = named[len(named) - len(given.defaults) :]
        with_default += [
            one for one, value in zip(given.kwonlyargs, given.kw_defaults, strict=True) if value
        ]
        yield from (one.arg for one in with_default if _is_for_the_folder(one.arg, one.annotation))
    elif isinstance(node, ast.ClassDef):
        for line in node.body:
            if isinstance(line, ast.AnnAssign) and line.value:
                if _is_for_the_folder(ast.unparse(line.target), line.annotation):
                    yield ast.unparse(line.target)
            elif isinstance(line, ast.Assign):
                yield from (n for n in map(ast.unparse, line.targets) if n in NAMES)


def _is_the_command_line(node: ast.AST) -> bool:
    return isinstance(node, ast.If) and ast.unparse(node.test) == "__name__ == '__main__'"


def _reaches(node: ast.AST) -> Iterator[str]:
    """The folder's name, or the function that gives it, outside their two places."""
    for child in ast.iter_child_nodes(node):
        if isinstance(child, ast.FunctionDef) and child.name == ONLY_HERE:
            continue
        if isinstance(node, ast.Module) and _is_the_command_line(child):
            continue
        if isinstance(child, ast.Constant) and "heldout" in str(child.value):
            yield "the name of the folder"
        names = {getattr(child, name, None) for name in ("id", "attr")}
        renamed = isinstance(child, ast.alias) and child.name == ONLY_HERE and child.asname
        if ONLY_HERE in names or renamed:
            yield ONLY_HERE
        yield from _reaches(child)


def problems(code: str) -> list[str]:
    tree = ast.parse(code)
    return [*(name for node in ast.walk(tree) for name in _defaults(node)), *_reaches(tree)]


def test_no_code_of_the_evaluation_has_the_folder_as_a_default() -> None:
    found = {file: problems(file.read_text()) for file in EVALS.rglob("*.py")}
    assert {EVALS / "split.py", EVALS / "produce/incident.py"} <= found.keys()
    assert {file: what for file, what in found.items() if what} == {}


@pytest.mark.parametrize(
    "code",
    [
        "class A:\n    private: Path = Path('x')",
        "class A:\n    folders: Places = field(default_factory=Places)",
        "class A:\n    private = Path('x')",
        "def f(argv, places=None): ...",
        "def f(where: Places | None = None): ...",
        "def f(*, where: 'Places' = None): ...",
        "async def f(private=Path('x'), /): ...",
        "f = lambda places=None: places",
        "def f():\n    def g(places=None): ...",
        "FOLDER = Path.home() / '.local/share/pipeline-oncall-agent/heldout'",
        "def f(home):\n    return f'{home}/heldout/incidents'",
        "FOLDER = real_places().private",
        "def f(folder=split.real_places().private): ...",
        "def f():\n    return real_places()",
        "from evals.split import real_places as given",
        "def f():\n    if __name__ == '__main__':\n        real_places()",
    ],
)
def test_the_scan_finds_a_default_in_every_form(code: str) -> None:
    assert problems(code)


def test_the_scan_accepts_a_folder_that_is_given() -> None:
    code = "class A:\n    places: Places\n    saved: Path = SAVED\ndef f(places, private, n=1): ..."
    assert problems(f"{code}\nif __name__ == '__main__':\n    f(real_places())") == []


# --- The guard of all tests ----------------------------------------------------------


def test_the_guard_protects_the_folder_that_the_commands_use(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only two texts are compared."""
    assert str(real_places().private).startswith(private_guard.NO_HOME)
    monkeypatch.setenv("HOME", pwd.getpwuid(os.getuid()).pw_dir)
    assert str(real_places().private) in private_guard.protected


def _child(*words: str, home: Path | str | None = None, folder: Path | None = None) -> None:
    env = {} if home is None else {"HOME": str(home)}
    subprocess.run([sys.executable, "-c", "", *words], env=env, cwd=folder, check=True)  # noqa: S603


@pytest.mark.parametrize(
    "use",
    [
        lambda f: (f / "a").read_text(),
        lambda f: (f / "b").write_text(""),
        lambda f: list(f.iterdir()),
        lambda f: list(f.rglob("*")),
        lambda f: (f / "new").mkdir(),
        lambda f: (f / "a").chmod(0o600),
        lambda f: (f / "a").rename(f.parent / "a"),
        lambda f: (f / "a").unlink(),
        lambda f: (f.parent / "link").symlink_to(f),
        lambda f: __import__("shutil").rmtree(f.parent, ignore_errors=True),
        lambda f: f.parent.rename(f.parent.with_name("other")),
        lambda f: os.listdir(os.path.relpath(f)),
        lambda f: _child(str(f / "a"), home="/x"),
        lambda f: _child(home="/x", folder=f),
        lambda f: _child(),
        lambda f: os.system(f"ls {f}"),  # noqa: S605
        lambda f: os.posix_spawn("/bin/ls", ["ls", str(f)], {"HOME": "/x"}),  # noqa: S606
        lambda f: _child(home=min(private_guard.HOMES)),
    ],
)
def test_the_guard_refuses_every_use(tmp_path: Path, use: Callable[[Path], object]) -> None:
    folder = tmp_path / "all/protected"
    folder.mkdir(parents=True)
    (folder / "a").write_text("sound")
    with private_guard.protecting(str(folder)):
        with pytest.raises(pytest.fail.Exception, match="private folder"):
            use(folder)
        with pytest.raises(AssertionError):  # Also when the code caught the first error.
            private_guard.fail_if_refused()
        private_guard.fail_if_refused()  # The next test is not to blame.
    assert [(path.name, path.read_text()) for path in folder.iterdir()] == [("a", "sound")]


def test_with_the_real_home_only_our_commands_are_refused() -> None:
    """As in the integration tests."""
    home = min(private_guard.HOMES)
    with private_guard.home_for(real=True), private_guard.protecting("/x/y"):
        _child(home=home)
        for command in ("evals.split", "evals/produce/__main__.py", "ls ~/heldout"):
            with pytest.raises(pytest.fail.Exception):
                _child(command, home=home)
    _child("evals.split", home="/x")
    with pytest.raises(KeyboardInterrupt), private_guard.home_for(real=True):
        raise KeyboardInterrupt
    _child(home=home)  # Now the fixture of an interrupted live test removes its stack.


# --- The folder is missing -----------------------------------------------------------


@pytest.mark.parametrize(
    "argv",
    [
        ["check"],
        ["amend", "--scenario", "1", "--set", "none.json", "--reason", "The log changed."],
        ["rewrite", "--rules", "none.json", "--reason", "The log changed."],
    ],
)
def test_the_commands_of_the_split_say_that_the_folder_is_missing(
    tmp_path: Path, capfd: pytest.CaptureFixture[str], argv: list[str]
) -> None:
    places = Places(PUBLIC, KEPT_ASIDE, tmp_path / "private")
    assert split.main(argv, places) == 1
    assert "".join(capfd.readouterr()) == f"failed: {MISSING}\n"
    assert not places.private.exists()
