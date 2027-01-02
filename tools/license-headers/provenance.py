"""Which Pekko evidence a Rust file has (#4168).

`license_headers.py` asks before it replaces a header, and `check_changed_origins.py` asks the same
questions about the files that a change touches. Only the gate asks for evidence in the body when an
author names a Lightbend upstream file with `--source`.

This module collects the facts. Which notice changes they allow is decided by
`check_domain::license_origin`, which `origin_verdict.py` asks.
"""

from contextlib import ExitStack
from pathlib import Path

from header_core import DEFAULT_PEKKO_NOTICE_LINES, strip_header_for_scan
from notice_render import leading_blocks, render_pekko_notice_lines
from origin_evidence import classify, equal_name_paths, pekko_mentioned
from origin_pekko import PekkoIndex, source_files, third_party_evidence
from origin_verdict import COPYRIGHT_LINE, ask, line_facts, names_lightbend, row_fact
from source_tree import LEDGER, Tree, Version

DERIVED = "Pekko 由来"
# A file without evidence of its own inherits only from a module root that was ported for certain.
INHERITED_KINDS = frozenset({"移植マーカー", "Ported from", "Port of", "Mirrors"})
EQUAL_NAME_KINDS = frozenset({"原典同名", "原典同名（型名）", "原典同名（型名・大文字小文字を区別しない）"})
ASF_NOTICE = "Licensed to the Apache Software Foundation (ASF)"
NO_INDEX = PekkoIndex(paths=frozenset(), stems={}, types={}, folded={}, notices={})


REFUSALS = {
    "no-lightbend-before": "the file has another notice, and only a wrong Lightbend one is replaced",
    "no-asf-notice": "the new notice is none, or one under a Lightbend copyright of other years",
    "other-notice-lost": "the change drops a notice other than the Lightbend one",
    "lightbend-source": "the upstream file {source} is not under the ASF notice alone",
    "no-named-source": "the file names no upstream file; cite the path of its source",
    "other-source": "the notice is not the one of the upstream file that the file names",
    "evidence-lost": "less ties the file to Pekko than in the base commit",
    "source-lost": "the file no longer leads to an upstream file with a Lightbend copyright",
}


def module_root(rel):
    """`D.rs` for `D/x.rs`. A unit test inherits nothing: it is a port only when it says so."""
    return None if rel.endswith("_test.rs") else str(Path(rel).parent) + ".rs"


def evidence_fact(rel, body, ledger, pekko):
    """The strongest evidence of the file itself, as `check_domain::license_origin::Evidence` names it.

    `classify` reports the first kind that it finds, and that may be a generic word of a file that also
    names Pekko or has a row in the ledger. So both are looked up here.
    """
    verdict, kind, *_rest = classify(rel, body, "crates", ledger, pekko)
    if kind in INHERITED_KINDS:
        return "port-marker"
    if rel in ledger:
        return "ledger"
    if pekko_mentioned(body):
        return "names-pekko"
    if verdict != DERIVED:
        return "nothing"
    return "equal-name" if kind in EQUAL_NAME_KINDS else "generic-words"


def origin_fact(version, ledger, pekko):
    """The evidence of a version, and of the module root that its tree has."""
    root = module_root(version.rel)
    root_text = None if root is None else version.tree.read(root)
    own = evidence_fact(version.rel, strip_header_for_scan(version.text), ledger, pekko)
    if root_text is None:
        return {"own": own, "root": "nothing"}
    return {"own": own, "root": evidence_fact(root, strip_header_for_scan(root_text), ledger, pekko)}


class Provenance:
    """Evidence against the pinned Pekko tree, which is unpacked on the first question only."""

    def __init__(self, repo, pekko_repo):
        self.repo = repo
        self._pekko_repo = pekko_repo
        self._stack = ExitStack()
        self._pekko = None
        self.working_tree = Tree(self._read)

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
        """The verdict and kind of `classify`, and the upstream files that the version may come from.

        `classify` stops at the first kind of evidence, which may be a generic word. So the files are
        looked up on their own: the ones that the version names, or else every one with an equal name.
        """
        rel, text, tree = version
        pekko = self._open()
        body = strip_header_for_scan(text)
        verdict, kind, *_rest = classify(rel, body, "crates", tree.ledger, pekko)
        return verdict, kind, self._named_sources(version) or equal_name_paths(rel, body, pekko)

    def _named_sources(self, version):
        """The upstream files that the body spells out or the ledger records, without guesses from equal names."""
        rel, text, tree = version
        return source_files(strip_header_for_scan(text), tree.ledger.get(rel), [], self._open())

    def _read(self, rel):
        path = self.repo / rel
        return path.read_text(encoding="utf-8", errors="replace") if path.is_file() else None

    def working(self, rel, text):
        """The version of the file in the working tree."""
        return Version(rel, text, self.working_tree)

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
        """Whether the upstream file has the ASF notice, and no copyright of Lightbend in any spelling."""
        text = self._upstream(source)
        signed = [line for line in text.splitlines() if COPYRIGHT_LINE.search(line.casefold())]
        return ASF_NOTICE in text and not any(map(names_lightbend, [*signed, *leading_blocks(text)]))

    def _origin(self, version):
        return origin_fact(version, version.tree.ledger, self._open())

    def gain_verdict(self, version, now, before):
        """Whether the file may have the notice `now`, when `before` has the lines of its predecessors."""
        facts = {"now": line_facts(now), "before": line_facts(before)}
        verdict = ask("gain", **facts, origin=None)
        return ask("gain", **facts, origin=self._origin(version)) if verdict == "read-origin" else verdict

    def default_notice_verdict(self, version, before):
        """Whether the tool may give the file the default notice. Needs no upstream checkout and no ledger.

        So it finds no equal names, and a file that only the ledger ties to Pekko needs `--source`.
        """
        facts = {"now": line_facts(DEFAULT_PEKKO_NOTICE_LINES), "before": line_facts(before)}
        return ask("gain", **facts, origin=origin_fact(version, {}, NO_INDEX))

    def lightbend_refusal(self, versions, before, after):
        """Why the notice `before` may not lose its Lightbend line and become `after`, or None if it may.

        `versions` are the versions of the file to judge, the current one last. Each of them may come only
        from upstream files that carry no Lightbend copyright, judged by its own path and by the module
        root, ledger and frozen manifest of its own tree, so that rewording a comment, renaming the file,
        adding a citation or editing a record hides nothing.
        A guess from an equal name can only refuse: every ASF-only file has the same notice, so nothing
        else would show that the guess is wrong.
        """
        facts = {"before": line_facts(before, after), "now": line_facts(after)}
        verdict, source = ask("swap", **facts, sources=None), None
        if verdict == "read-sources":
            possible = [path for version in versions for path in self._possible_sources(version)]
            source = next((path for path in possible if not self._is_asf_only(path)), None)
            named = self._named_sources(versions[-1])
            notices = [
                render_pekko_notice_lines(names, (), self._upstream, None) for names in [named, *zip(named)] if names
            ]
            read = {"lightbend": source is not None, "named": bool(named), "rendered": after in notices}
            verdict = ask("swap", **facts, sources=read)
        return None if verdict == "accepted" else REFUSALS[verdict].format(source=source)

    def _provenance(self, version):
        """What a later change of the notice finds when this version is its base."""
        return {
            "origin": self._origin(version),
            "row": row_fact(version.tree.manifest.get(version.rel)),
            "lightbend": not all(map(self._is_asf_only, self._possible_sources(version))),
        }

    def keep_refusal(self, base, now, before, after):
        """Why a file whose notice was `before` and is `after` may not have less provenance, or None if it may.

        The next change has this version as its base. So evidence that goes while the Lightbend notice
        stays would be missing when that change drops the notice.
        """
        facts = {"before": line_facts(before), "now": line_facts(after)}
        verdict = ask("keep", **facts, versions=None)
        if verdict == "read-provenance":
            verdict = ask("keep", **facts, versions={"base": self._provenance(base), "now": self._provenance(now)})
        return None if verdict == "accepted" else REFUSALS[verdict]

    def may_leave_pekko(self, versions, before):
        """Whether a reviewed original may lose the notice `before` (#3532, and #4168 for other years).

        `versions` are the one of the base commit, if there is one, and the current one. Each brings the
        module root, ledger and frozen manifest of its own tree, so that evidence of the base commit stays
        when the same change removes it there.
        """
        *base, now = versions
        first = versions[0]
        facts = {"row": row_fact(first.tree.manifest.get(first.rel)), "before": line_facts(before)}
        verdict = ask("original", **facts, versions=None)
        if verdict == "read-origin":
            read = {"base": self._origin(base[0]) if base else None, "now": self._origin(now)}
            verdict = ask("original", **facts, versions=read)
        return verdict == "accepted"
