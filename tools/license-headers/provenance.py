"""Which Pekko evidence a Rust file has, and which notice changes that evidence allows (#4168).

`license_headers.py` asks before it replaces a header, and `check_changed_origins.py` asks the same
questions about the files that a change touches. Only the gate asks for evidence in the body when an
author names a Lightbend upstream file with `--source`.
"""

import re
from contextlib import ExitStack
from pathlib import Path

from header_core import DEFAULT_PEKKO_NOTICE_LINES, strip_header_for_scan
from notice_render import render_pekko_notice_lines
from origin_evidence import classify, evidence_path
from origin_pekko import COPYRIGHT, LIGHTBEND_NOTICE, PekkoIndex, source_files, third_party_evidence

DERIVED = "Pekko 由来"
# A file without evidence of its own inherits only from a module root that was ported for certain.
INHERITED_KINDS = frozenset({"移植マーカー", "Ported from", "Port of", "Mirrors"})
# Any Lightbend or Typesafe copyright in an upstream file, in whatever wording.
UPSTREAM_LIGHTBEND = re.compile(r"Copyright[^\n]*(?:Lightbend|Typesafe)")
ASF_NOTICE = "Licensed to the Apache Software Foundation (ASF)"
NO_INDEX = PekkoIndex(paths=frozenset(), stems={}, types={}, folded={}, notices={})


def carries_lightbend(notice):
    return any(LIGHTBEND_NOTICE.search(line) for line in notice or ())


def only_lightbend_copyrights(notice):
    """Whether Lightbend is the one copyright holder that the notice names."""
    return carries_lightbend(notice) and all(LIGHTBEND_NOTICE.search(line) for line in notice if COPYRIGHT.search(line))


def drops_only_lightbend(before, after):
    """Whether `after` keeps each line of `before` except the Lightbend line and the ASF text that Pekko puts above it."""
    kept = set(after) | set(DEFAULT_PEKKO_NOTICE_LINES)
    return all(line in kept or LIGHTBEND_NOTICE.search(line) for line in before)


def module_root(rel):
    """`D.rs` for `D/x.rs`. A unit test inherits nothing: it is a port only when it says so."""
    return None if rel.endswith("_test.rs") else str(Path(rel).parent) + ".rs"


def has_text_evidence(repo, rel, text):
    """Whether the words of the file, or of its module root, name Pekko. Needs no upstream checkout.

    Accepts less than `Provenance.is_derived`, which also compares names with the upstream tree.
    """
    if classify(rel, strip_header_for_scan(text), "crates", {}, NO_INDEX)[0] == DERIVED:
        return True
    root = module_root(rel)
    if root is None or not (repo / root).is_file():
        return False
    body = strip_header_for_scan((repo / root).read_text(encoding="utf-8", errors="replace"))
    return classify(root, body, "crates", {}, NO_INDEX)[1] in INHERITED_KINDS


class Provenance:
    """Evidence against the pinned Pekko tree, which is unpacked on the first question only."""

    def __init__(self, repo, pekko_repo):
        self.repo = repo
        self._pekko_repo = pekko_repo
        self._stack = ExitStack()
        self._opened = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return self._stack.__exit__(*exc)

    def _open(self):
        if self._opened is None:
            from classify_file_origin import ledger_index
            from origin_pekko import open_pekko

            ledger = ledger_index(self.repo)
            self._opened = (ledger, self._stack.enter_context(open_pekko(self._pekko_repo)))
        return self._opened

    def _classify(self, rel, text):
        ledger, pekko = self._open()
        body = strip_header_for_scan(text)
        verdict, kind, snippet, _flag, _reason = classify(rel, body, "crates", ledger, pekko)
        if verdict != DERIVED:
            return verdict, kind, []
        hinted = [path for path in (evidence_path(snippet), snippet if kind == "原典同名" else None) if path]
        return verdict, kind, source_files(body, ledger.get(rel), hinted, pekko)

    def _named_sources(self, rel, text):
        """The upstream files that the body spells out or the ledger records, without guesses from equal names."""
        ledger, pekko = self._open()
        return source_files(strip_header_for_scan(text), ledger.get(rel), [], pekko)

    def _read(self, rel):
        return (self.repo / rel).read_text(encoding="utf-8", errors="replace")

    def _own_labels(self, rel, text):
        verdict, _kind, sources = self._classify(rel, text)
        if verdict != DERIVED:
            return []
        return third_party_evidence(strip_header_for_scan(text), sources, self._open()[1].notices)

    def third_party_labels(self, rel, text):
        """The third-party notices that the file, or the root of its module, has to show."""
        from classify_file_origin import inherit_notices

        labels = self._own_labels(rel, text)
        root = str(Path(rel).parent) + ".rs"
        if (self.repo / root).is_file():
            labels = inherit_notices(labels, self._own_labels(root, self._read(root)))
        return labels

    def is_derived(self, rel, text):
        """Whether anything at all ties the file to Pekko."""
        if self._classify(rel, text)[0] == DERIVED or self.third_party_labels(rel, text):
            return True
        root = module_root(rel)
        return (
            root is not None
            and (self.repo / root).is_file()
            and self._classify(root, self._read(root))[1] in INHERITED_KINDS
        )

    def _upstream(self, source):
        return (self._open()[1].tree / source).read_text(encoding="utf-8", errors="replace")

    def _is_asf_only(self, source):
        text = self._upstream(source)
        return ASF_NOTICE in text and not UPSTREAM_LIGHTBEND.search(text)

    def lightbend_refusal(self, rel, versions, before, after):
        """Why the notice `before` may not lose its Lightbend line and become `after`, or None if it may.

        `versions` are the texts of the file to judge, the current one last. Each of them may name only
        upstream files that carry no Lightbend copyright, so that rewording a comment hides nothing.
        A guess from an equal name can only refuse: every ASF-only file has the same notice, so nothing
        else would show that the guess is wrong.
        """
        if not drops_only_lightbend(before, after):
            return "the change drops a notice other than the Lightbend one"
        for text in versions:
            for source in self._classify(rel, text)[2]:
                if not self._is_asf_only(source):
                    return f"the upstream file {source} is not under the ASF notice alone"
        sources = self._named_sources(rel, versions[-1])
        if not sources:
            return "the file names no upstream file; cite the path of its source"
        rendered = [render_pekko_notice_lines(names, (), self._upstream, None) for names in [sources, *zip(sources)]]
        return None if after in rendered else "the notice is not the one of the upstream file that the file names"

    def may_leave_pekko(self, rel, versions, before):
        """Whether a reviewed original may lose the notice `before` (#3532, and #4168 for other years)."""
        if before == DEFAULT_PEKKO_NOTICE_LINES:
            return True
        return only_lightbend_copyrights(before) and not any(self.is_derived(rel, text) for text in versions)
