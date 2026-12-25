"""The fixtures of `scripts/quint_run_fixtures.py`, one module per spec (#1103).

A module here is named after its fixture and defines `FIXTURE`, the spec's
runs, fields, mutants and output. To add a fixture, add a module; to add a
run or a mutant, edit the spec's module. This file holds the types they share.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent


@dataclass(frozen=True)
class Mutant:
    name: str
    edits: tuple[tuple[str, str], ...]
    # The runs of the mutant; the default is all of the fixture's runs.
    runs: tuple[str, ...] = ()
    # (run, steps): the steps of that run the copy does not take.
    skips: tuple[tuple[str, tuple[str, ...]], ...] = ()
    # (term, action): the spec's `invariant` fails on the copy because `term`,
    # one of its parts, fails right after `action`.
    violates: tuple[str, str] | None = None

    def apply(self, spec: str, source: str) -> str:
        for before, after in self.edits:
            if source.count(before) != 1:
                raise SystemExit(f"mutant {self.name} of {spec} must match {before!r} exactly once")
            source = source.replace(before, after, 1)
        for run, steps in self.skips:
            start, end = run_span(source, run)
            body = source[start:end]
            for step in steps:
                if body.count(f".then({step})") != 1:
                    raise SystemExit(f"mutant {self.name}: {run} must take {step} exactly once")
                body = body.replace(f".then({step})", "", 1)
            source = source[:start] + body + source[end:]
        return source


@dataclass(frozen=True)
class Fixture:
    spec: str
    out: str
    runs: tuple[str, ...]
    fields: tuple[str, ...]
    mutants: tuple[Mutant, ...] = ()
    # Keeps the parts of a field the replay reads, to keep the fixture small.
    project: Callable[[str, object], object] | None = None
    main: str | None = None

    def outputs(self) -> list[tuple[Path, str, tuple[str, ...], str | None]]:
        """Each fixture file with its spec source, its runs, and, for a mutant, its name."""
        source = (ROOT / self.spec).read_text()
        files = [(ROOT / self.out, source, self.runs, None)]
        for mutant in self.mutants:
            out = ROOT / self.out.replace("_traces.json", f"_{mutant.name}_traces.json")
            files.append((out, without_expects(mutant.apply(self.spec, source)), mutant.runs or self.runs, mutant.name))
        return files


_KIND_SUFFIX_BY_DIR = {
    "interface": "contract",
    "boundary": "boundary",
    "impl": "impl",
}


def _resolve_spec_path(family: str, crate: str, name: str, subdir: str | None) -> str:
    """Resolve a spec path across `specs/{interface,boundary,impl}/<name>_{contract,boundary,impl}.qnt`.

    Respects an explicit `subdir` and fails closed when more than one candidate matches.
    """
    spec_rel = f"{subdir}/{name}" if subdir else name
    direct = f"crates/{family}/{crate}/specs/{spec_rel}.qnt"
    if (ROOT / direct).is_file():
        return direct
    crates_to_try = [crate]
    if family == "actor" and crate == "bundle":
        crates_to_try.append("kernel")
    if subdir is not None:
        suffix = _KIND_SUFFIX_BY_DIR.get(subdir)
        kind_pairs = ((subdir, suffix),) if suffix is not None else ()
    else:
        kind_pairs = tuple(_KIND_SUFFIX_BY_DIR.items())
    matches: list[str] = []
    for candidate_crate in crates_to_try:
        for kind_dir, suffix in kind_pairs:
            candidate = f"crates/{family}/{candidate_crate}/specs/{kind_dir}/{name}_{suffix}.qnt"
            if (ROOT / candidate).is_file():
                matches.append(candidate)
    if len(matches) == 1:
        return matches[0]
    if len(matches) > 1:
        raise ValueError(f"ambiguous spec path for {family}/{crate}/{spec_rel}: {matches}")
    return direct


def actor_fixture(name: str, *, crate: str = "bundle", subdir: str | None = None, **fixture) -> Fixture:
    """The fixture of `crates/actor/<crate>/specs/[<subdir>/]<name>.qnt`, written next to the actor's tests."""
    stem = Path(name).name
    spec = _resolve_spec_path("actor", crate, name, subdir)
    out = f"crates/actor/{crate}/tests/{stem}_traces.json"
    return Fixture(spec=spec, out=out, **fixture)


def stream_fixture(name: str, *, crate: str = "kernel", subdir: str | None = None, **fixture) -> Fixture:
    """The stream fixture, with ITF integers decoded for Rust."""
    stem = Path(name).name
    return Fixture(
        spec=_resolve_spec_path("stream", crate, name, subdir),
        out=f"crates/stream/{crate}/tests/{stem}_traces.json",
        project=project_stream_value,
        **fixture,
    )


def project_stream_value(_field: str, value: object) -> object:
    if isinstance(value, dict):
        if "#bigint" in value:
            return int(value["#bigint"])
        return {field: project_stream_value(field, item) for field, item in value.items()}
    if isinstance(value, list):
        return [project_stream_value(_field, item) for item in value]
    return value


def run_span(source: str, run: str) -> tuple[int, int]:
    """The start and end in `source` of the run's chain, after its `=`."""
    match = re.search(rf"\brun\s+{re.escape(run)}\s*=", source)
    if match is None:
        raise SystemExit(f"run {run} not found")
    return match.end(), match.end() + declaration_end(source[match.end() :])


def declaration_end(rest: str) -> int:
    """The length of a declaration's body: `rest` up to the next declaration."""
    end = re.search(r"\n\s*(run|val|def|pure|action|var|type|temporal)\b|\n}|\n\s*//", rest)
    return end.start() if end else len(rest)


def without_expects(source: str) -> str:
    """`source` without the `.expect(...)` of its runs."""
    kept = []
    while (at := source.find(".expect(")) >= 0:
        kept.append(source[:at])
        source = source[balanced(source, at + len(".expect")) :]
    return "".join(kept) + source


def balanced(text: str, start: int) -> int:
    """Returns the index just past the parenthesis that closes text[start]."""
    depth = 0
    for index in range(start, len(text)):
        if text[index] == "(":
            depth += 1
        elif text[index] == ")":
            depth -= 1
            if depth == 0:
                return index + 1
    raise SystemExit(f"unbalanced parentheses in {text!r}")
