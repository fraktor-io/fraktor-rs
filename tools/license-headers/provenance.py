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
from source_tree import LEDGER, Tree, Version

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
        self._pekko = None
        self._working_tree = Tree(self._read)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return self._stack.__exit__(*exc)

    def _open(self):
        if self._pekko is None:
            from origin_pekko import open_pekko

            if not (self.repo / LEDGER).is_file():
                raise FileNotFoundError(f"{LEDGER} is missing in {self.repo}")
            self._pekko = self._stack.enter_context(open_pekko(self._pekko_repo))
        return self._pekko

    def _classify(self, version):
        rel, text, tree = version
        pekko = self._open()
        body = strip_header_for_scan(text)
        verdict, kind, snippet, _flag, _reason = classify(rel, body, "crates", tree.ledger, pekko)
        if verdict != DERIVED:
            return verdict, kind, []
        hinted = [path for path in (evidence_path(snippet), snippet if kind == "原典同名" else None) if path]
        return verdict, kind, source_files(body, tree.ledger.get(rel), hinted, pekko)

    def _named_sources(self, version):
        """The upstream files that the body spells out or the ledger records, without guesses from equal names."""
        rel, text, tree = version
        return source_files(strip_header_for_scan(text), tree.ledger.get(rel), [], self._open())

    def _read(self, rel):
        path = self.repo / rel
        return path.read_text(encoding="utf-8", errors="replace") if path.is_file() else None

    def working(self, rel, text):
        """The version of the file in the working tree."""
        return Version(rel, text, self._working_tree)

    def _ported_root(self, version):
        """The module root that passes its provenance on to `version`, or None."""
        rel = module_root(version.rel)
        text = None if rel is None else version.tree.read(rel)
        root = None if text is None else Version(rel, text, version.tree)
        return root if root is not None and self._classify(root)[1] in INHERITED_KINDS else None

    def _possible_sources(self, version):
        """Each upstream file that `version` may come from: its own, and those of its root unless it names one."""
        root = None if self._named_sources(version) else self._ported_root(version)
        return self._own_sources(version) + ([] if root is None else self._own_sources(root))

    def _own_sources(self, version):
        """The upstream files that the file itself, the ledger or the frozen manifest of its tree points to."""
        recorded = version.tree.manifest_sources(version.rel)
        return self._classify(version)[2] + [source for source in recorded if source in self._open().paths]

    def _own_labels(self, version):
        verdict, _kind, sources = self._classify(version)
        if verdict != DERIVED:
            return []
        return third_party_evidence(strip_header_for_scan(version.text), sources, self._open().notices)

    def third_party_labels(self, rel, text):
        """The third-party notices that the file has to show, with those of its module root if it is derived.

        A file that `is_derived` rejects needs none: it gets no Pekko notice that could show them.
        """
        from classify_file_origin import inherit_notices

        root = str(Path(rel).parent) + ".rs"
        root_text = self._read(root)
        version = self.working(rel, text)
        if root_text is None or not self.is_derived(version):
            return self._own_labels(version)
        return inherit_notices(self._own_labels(version), self._own_labels(self.working(root, root_text)))

    def is_derived(self, version):
        """Whether the file itself, or a module root that was ported for certain, ties it to Pekko."""
        return self._classify(version)[0] == DERIVED or self._ported_root(version) is not None

    def _upstream(self, source):
        return (self._open().tree / source).read_text(encoding="utf-8", errors="replace")

    def _is_asf_only(self, source):
        text = self._upstream(source)
        return ASF_NOTICE in text and not UPSTREAM_LIGHTBEND.search(text)

    def lightbend_refusal(self, versions, before, after):
        """Why the notice `before` may not lose its Lightbend line and become `after`, or None if it may.

        `versions` are the versions of the file to judge, the current one last. Each of them may come only
        from upstream files that carry no Lightbend copyright, judged by its own path and by the module
        root, ledger and frozen manifest of its own tree, so that rewording a comment, renaming the file,
        adding a citation or editing a record hides nothing.
        A guess from an equal name can only refuse: every ASF-only file has the same notice, so nothing
        else would show that the guess is wrong.
        """
        if not drops_only_lightbend(before, after):
            return "the change drops a notice other than the Lightbend one"
        for version in versions:
            for source in self._possible_sources(version):
                if not self._is_asf_only(source):
                    return f"the upstream file {source} is not under the ASF notice alone"
        sources = self._named_sources(versions[-1])
        if not sources:
            return "the file names no upstream file; cite the path of its source"
        rendered = [render_pekko_notice_lines(names, (), self._upstream, None) for names in [sources, *zip(sources)]]
        return None if after in rendered else "the notice is not the one of the upstream file that the file names"

    def may_leave_pekko(self, versions, before):
        """Whether a reviewed original may lose the notice `before` (#3532, and #4168 for other years).

        Each version brings the module root and the ledger of its own tree, so that evidence of the base
        commit stays when the same change removes it there.
        """
        if before == DEFAULT_PEKKO_NOTICE_LINES:
            return True
        return only_lightbend_copyrights(before) and not any(self.is_derived(version) for version in versions)
