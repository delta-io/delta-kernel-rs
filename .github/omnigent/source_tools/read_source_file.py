"""Omnigent entrypoint for bounded source-file reads."""

from __future__ import annotations

import importlib.util
from pathlib import Path
from typing import Literal

from omnigent_client import tool

Repository = Literal["pr", "delta", "iceberg", "guidance", "patch"]


def _implementation():
    path = Path(__file__).resolve().parents[2] / "lib" / "source_context.py"
    spec = importlib.util.spec_from_file_location("source_context_impl", path)
    if spec is None or spec.loader is None:
        raise RuntimeError("cannot load the source-context implementation")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@tool
def read_source_file(
    repository: Repository,
    path: str,
    start_line: int = 1,
    line_count: int = 400,
) -> str:
    """Read complete, numbered lines within the output limit.

    Continue from the returned "Next line" cursor until "End of file". A line too long to return
    produces an error that names the line to continue from.

    Args:
        repository: PR checkout, Delta reference, Iceberg spec reference, trusted guidance or effective PR patch.
        path: Repository-relative POSIX path to a text file. For patch, use pr_diff.txt.
        start_line: First line to return, using one-based numbering.
        line_count: Number of lines to return, from 1 through 1000.
    """
    return _implementation().read_source_file(repository, path, start_line, line_count)
