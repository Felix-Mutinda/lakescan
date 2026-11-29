"""Checks on the installed package itself."""

import tomllib
from importlib.resources import files
from pathlib import Path

import lakescan

PYPROJECT = Path(__file__).parents[1] / "pyproject.toml"


def test_version_matches_pyproject() -> None:
    project = tomllib.loads(PYPROJECT.read_text(encoding="utf-8"))["project"]

    assert lakescan.__version__ == project["version"]


def test_type_marker_is_present() -> None:
    assert files("lakescan").joinpath("py.typed").is_file()
