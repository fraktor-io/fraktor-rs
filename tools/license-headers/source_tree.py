"""One state of the repository: the working tree, or the commit that a change is compared with (#4168).

Everything that says where a Rust file comes from is read through its `Tree`. So a change cannot hide
the origin that the base commit shows by editing another file, such as the ledger, in the same step.
"""

import csv
import io
from collections.abc import Callable
from functools import cached_property
from typing import NamedTuple

LEDGER = "ledger/nodes.yaml"
MANIFEST = "docs/design/issue-206-file-origin.tsv"


def manifest_rows(text):
    rows = csv.DictReader(io.StringIO(text), delimiter="\t", quoting=csv.QUOTE_NONE)
    return {row["path"]: row for row in rows if row.get("path")}


class Tree:
    """The files of one state, with `read` for the text of a path (None for a path that it lacks)."""

    def __init__(self, read: Callable[[str], str | None]):
        self.read = read

    @cached_property
    def ledger(self):
        """The upstream file that the ledger records for each test file."""
        from classify_file_origin import ledger_index

        text = self.read(LEDGER)
        return {} if text is None else ledger_index(text)

    @cached_property
    def manifest(self):
        """The rows of the frozen manifest by path."""
        return manifest_rows(self.read(MANIFEST) or "")

    def manifest_sources(self, rel):
        """The upstream files that the frozen manifest records for `rel`."""
        row = self.manifest.get(rel)
        recorded = row.get("原典ファイル") if row else None
        return [source for source in (recorded or "").split(";") if source]


class Version(NamedTuple):
    """A file as one tree has it."""

    rel: str
    text: str
    tree: Tree
