"""Regenerate the fixtures for named Quint runs (#739).

Every fixture step pairs an action from the run's `.then(...)` chain with
the ITF state it produced. Mutants get their own fixtures and omit the run's
expectations and any steps they cannot take. A mutant that names the
invariant term it breaks is also simulated: the spec's `invariant` must fail
on it right after the named action, and hold on the spec itself.

Run `python3 scripts/quint_run_fixtures.py` to write the fixtures with the
pinned Quint CLI. Add `--check` to compare them or a fixture name to select one.
`--shard=K/N` keeps every N-th of the selected fixtures from the K-th on, so the
N shards of ci.yml's quint (fixtures) part check each fixture once (#2541).
The fixtures are the modules of scripts/quint_fixtures, one per spec (#1103).
Each fixture prints `[fixture] <name>: <ms>ms (<s>s)`, the time it took, which
`xtask quint-shards --fixtures-log` reads to judge the shard balance (#1065).
"""

from __future__ import annotations

import importlib
import json
import os
import pkgutil
import re
import subprocess
import sys
import tempfile
import time
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

import quint_fixtures
from quint_fixtures import ROOT, Fixture, balanced, declaration_end, run_span

SEED = "0x739"


def load_fixtures() -> dict[str, Fixture]:
    """Each module of quint_fixtures by name, with the `FIXTURE` it defines."""
    fixtures = {}
    for module in sorted(info.name for info in pkgutil.iter_modules(quint_fixtures.__path__)):
        fixture = getattr(importlib.import_module(f"quint_fixtures.{module}"), "FIXTURE", None)
        if not isinstance(fixture, Fixture):
            raise SystemExit(f"scripts/quint_fixtures/{module}.py must define FIXTURE as a Fixture")
        fixtures[module] = fixture
    return fixtures


def run_body(source: str, run: str) -> str:
    start, end = run_span(source, run)
    return source[start:end]


def actions(source: str, run: str) -> list[str]:
    """The run's first action and each `.then(...)` argument, in order. An
    action defined as a `.then` chain (console_reporter's `finalReport`)
    leaves one state per link, so it stands for its links."""
    return [link for step in chain(run_body(source, run), run) for link in links(source, step)]


def chain(text: str, name: str) -> list[str]:
    body = " ".join(text.split())
    first = re.match(r"\s*([A-Za-z_][A-Za-z0-9_]*(?:\([^()]*\))?)", body)
    if first is None:
        raise SystemExit(f"{name} does not start with an action")
    found = [first.group(1)]
    position = first.end()
    while True:
        then = body.find(".then(", position)
        if then < 0:
            return found
        close = balanced(body, then + len(".then"))
        found.append(body[then + len(".then(") : close - 1].strip())
        position = close


def links(source: str, step: str) -> list[str]:
    match = re.search(rf"\baction\s+{re.escape(step)}\s*=", source)
    if match is None:
        return [step]
    start, end = match.end(), match.end() + declaration_end(source[match.end() :])
    if ".then(" not in source[start:end]:
        return [step]
    return [link for part in chain(source[start:end], step) for link in links(source, part)]


_RELATIVE_IMPORT_RE = re.compile(r'(\b(?:import|export)\b[^\n]*\bfrom\s+")(\.\.?/[^"]+)(")')


def _materialize_external_imports(
    source: str,
    source_dir: Path,
    target_dir: Path,
    *,
    specs_root: Path | None,
    copied: dict[Path, Path],
) -> str:
    """Copy relative imports that escape `specs_root` into `target_dir` and rewrite their `from` paths."""

    def rewrite(match: re.Match[str]) -> str:
        prefix, rel, suffix = match.groups()
        with_ext = rel if rel.endswith(".qnt") else f"{rel}.qnt"
        resolved = (source_dir / with_ext).resolve()
        if not resolved.is_file():
            return match.group(0)
        if specs_root is not None and resolved.is_relative_to(specs_root):
            return match.group(0)
        if resolved not in copied:
            dest_name = f"__ext_import_{len(copied)}.qnt"
            dest = target_dir / dest_name
            copied[resolved] = dest
            nested = _materialize_external_imports(
                resolved.read_text(),
                resolved.parent,
                target_dir,
                specs_root=None,
                copied=copied,
            )
            dest.write_text(nested)
        rel_dest = os.path.relpath(copied[resolved], target_dir).replace("\\", "/")
        rel_no_ext = rel_dest.removesuffix(".qnt")
        if not rel_no_ext.startswith(("./", "../")):
            rel_no_ext = f"./{rel_no_ext}"
        return f"{prefix}{rel_no_ext}{suffix}"

    return _RELATIVE_IMPORT_RE.sub(rewrite, source)


@contextmanager
def spec_copy(fixture: Fixture, source: str):
    """`source` as the fixture's spec in a temporary directory, beside links to the specs it may import."""
    with tempfile.TemporaryDirectory() as out:
        out_root = Path(out)
        normalized = fixture.spec.replace("\\", "/")
        source_dir = (ROOT / fixture.spec).parent.resolve()
        copied: dict[Path, Path] = {}
        if "/specs/" in normalized:
            prefix, rel_in_specs = normalized.rsplit("/specs/", 1)
            specs_root = (ROOT / prefix / "specs").resolve()
            spec = out_root / rel_in_specs
            spec.parent.mkdir(parents=True, exist_ok=True)
            rewritten = _materialize_external_imports(
                source, source_dir, spec.parent, specs_root=specs_root, copied=copied
            )
            spec.write_text(rewritten)
            for sibling in specs_root.rglob("*.qnt"):
                rel_parts = sibling.relative_to(specs_root).parts
                if any(part.startswith(".") for part in rel_parts):
                    continue
                target = out_root / sibling.relative_to(specs_root)
                if target != spec:
                    target.parent.mkdir(parents=True, exist_ok=True)
                    target.symlink_to(sibling)
        else:
            spec = out_root / Path(fixture.spec).name
            rewritten = _materialize_external_imports(
                source, source_dir, spec.parent, specs_root=source_dir, copied=copied
            )
            spec.write_text(rewritten)
            for sibling in (ROOT / fixture.spec).parent.glob("*.qnt"):
                if sibling.name != spec.name:
                    (out_root / sibling.name).symlink_to(sibling)
        yield spec


def resolve_main_arg(fixture: Fixture, source: str) -> list[str]:
    """Return `--main=<module>` when explicitly set or needed for a renamed multi-module spec."""
    if fixture.main:
        return [f"--main={fixture.main}"]
    modules = re.findall(r"^\s*module\s+([A-Za-z_][A-Za-z0-9_]*)\b", source, re.M)
    if len(modules) <= 1:
        return []
    stem = Path(fixture.spec).stem
    if stem in modules:
        return []
    stripped = re.sub(r"_(contract|boundary|impl)$", "", stem)
    if stripped != stem and stripped in modules:
        return [f"--main={stripped}"]
    return []


def generate(fixture: Fixture, source: str, runs: tuple[str, ...], mutant: str | None) -> str:
    with spec_copy(fixture, source) as spec:
        out = spec.parent
        main_arg = resolve_main_arg(fixture, source)
        result = subprocess.run(
            [
                str(ROOT / "node_modules/.bin/quint"),
                "test",
                f"--seed={SEED}",
                f"--out-itf={out}/{{test}}.itf.json",
                *main_arg,
                f"--match=^({'|'.join(runs)})$",
                str(spec),
            ],
            cwd=ROOT,
            check=mutant is None,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE if mutant is not None else None,
            text=True,
            errors="replace",
        )
        if mutant is not None and result.returncode not in (0, 1):
            raise SystemExit(
                f"{fixture.spec} (mutant {mutant}): quint test exited with status {result.returncode}\n"
                f"{result.stderr.rstrip()}"
            )
        traces = {}
        for run in runs:
            states = json.loads(Path(out, f"{run}.itf.json").read_text())["states"]
            steps = actions(source, run)
            if len(steps) != len(states):
                raise SystemExit(f"{run}: {len(steps)} actions but {len(states)} states")
            rows = []
            previous: dict | None = None
            for step, state in zip(steps, states):
                # A step that a run expects to fail (`.fail()`) leaves a state
                # with no variables; the state is the one before it.
                if not all(field in state for field in fixture.fields):
                    if previous is None:
                        raise SystemExit(f"{run}: first step {step!r} is missing required fields {fixture.fields}")
                    state = previous
                previous = state
                values = {field: state[field] for field in fixture.fields}
                if fixture.project:
                    values = {field: fixture.project(field, value) for field, value in values.items()}
                rows.append({"action": step, **values})
            traces[run] = rows
    lines = [f"{json.dumps(run)}:{json.dumps(states, separators=(',', ':'))}" for run, states in traces.items()]
    return "{\n" + ",\n".join(lines) + "\n}\n"


def failing_trace(fixture: Fixture, spec: Path, invariant: str) -> list[dict] | None:
    """The ITF states up to `invariant`'s first failure in a seeded simulation of `spec`, or None if it holds."""
    itf = spec.parent / "violation.itf.json"
    itf.unlink(missing_ok=True)
    main_arg = resolve_main_arg(fixture, spec.read_text())
    env = {key: value for key, value in os.environ.items() if key != "FORCE_COLOR"}
    env["NO_COLOR"] = "1"
    result = subprocess.run(
        [
            str(ROOT / "node_modules/.bin/quint"),
            "run",
            f"--invariant={invariant}",
            "--max-steps=20",
            "--max-samples=10000",
            f"--seed={SEED}",
            "--mbt",
            f"--out-itf={itf}",
            *main_arg,
            str(spec),
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        env=env,
    )
    output = result.stdout + result.stderr
    if "[violation]" in output:
        return json.loads(itf.read_text())["states"]
    if result.returncode == 0 and "[ok]" in output:
        return None
    raise SystemExit(f"quint run --invariant={invariant} on {fixture.spec} gave no result:\n{output}")


def fixture_jobs(env: Mapping[str, str] | None = None) -> int:
    """Worker count for violation_errors: QUINT_FIXTURE_JOBS or min(2, cpu_count)."""
    source = os.environ if env is None else env
    raw = source.get("QUINT_FIXTURE_JOBS")
    if raw is None:
        return min(2, os.cpu_count() or 1)
    if not re.fullmatch(r"[1-9][0-9]*", raw):
        raise SystemExit(f"QUINT_FIXTURE_JOBS must be a positive integer (got {raw!r})")
    return int(raw)


def _violation_traces(fixture: Fixture, tasks: list[tuple[str, str]], workers: int) -> list[list[dict] | None]:
    def run(task: tuple[str, str]) -> list[dict] | None:
        source, invariant = task
        with spec_copy(fixture, source) as spec:
            return failing_trace(fixture, spec, invariant)

    if workers == 1:
        return [run(task) for task in tasks]
    with ThreadPoolExecutor(max_workers=min(workers, len(tasks))) as executor:
        return list(executor.map(run, tasks))


def violation_errors(fixture: Fixture, jobs: int | None = None) -> list[str]:
    """How the fixture's spec and its mutants that name a broken term depart from what `violates` says."""
    mutants = [mutant for mutant in fixture.mutants if mutant.violates]
    if not mutants:
        return []
    workers = fixture_jobs() if jobs is None else jobs
    source = (ROOT / fixture.spec).read_text()
    tasks = [(source, "invariant")]
    for mutant in mutants:
        term, _ = mutant.violates
        mutated = mutant.apply(fixture.spec, source)
        tasks.extend(((mutated, "invariant"), (mutated, term)))

    traces = iter(_violation_traces(fixture, tasks, workers))
    errors = []
    if (trace := next(traces)) is not None:
        errors.append(f"{fixture.spec}: invariant must hold, but fails after {trace[-1]['mbt::actionTaken']}")
    for mutant in mutants:
        term, action = mutant.violates
        inv_trace, term_trace = next(traces), next(traces)
        for name, trace in (("invariant", inv_trace), (term, term_trace)):
            found = None if trace is None else trace[-1]["mbt::actionTaken"]
            if found != action:
                outcome = "holds" if found is None else f"fails after {found}"
                errors.append(f"mutant {mutant.name} of {fixture.spec}: {name} must fail after {action}, but {outcome}")
        if inv_trace is not None and term_trace is not None and inv_trace != term_trace:
            errors.append(
                f"mutant {mutant.name} of {fixture.spec}: {term} fails at step {len(term_trace) - 1} "
                f"on a different state than invariant (step {len(inv_trace) - 1})"
            )
    return errors


def shard_of(names: list[str], shard: str) -> list[str]:
    """Shard K of N of the names: the K-th, the (K+N)-th, and so on."""
    match = re.fullmatch(r"([1-9][0-9]*)/([1-9][0-9]*)", shard)
    if not match or int(match.group(1)) > int(match.group(2)):
        raise SystemExit(f"--shard={shard} must be K/N with 1 <= K <= N")
    index, count = int(match.group(1)), int(match.group(2))
    return names[index - 1 :: count]


def timing_line(name: str, elapsed_ns: int) -> str:
    """`[fixture] <name>: <ms>ms (<s>s)`, the time in whole milliseconds and in seconds to one decimal."""
    ms = elapsed_ns // 1_000_000
    return f"[fixture] {name}: {ms}ms ({ms // 1000}.{ms % 1000 // 100}s)"


def main(argv: list[str]) -> int:
    jobs = fixture_jobs()
    fixtures = load_fixtures()
    check = "--check" in argv
    shards = [arg.removeprefix("--shard=") for arg in argv if arg.startswith("--shard=")]
    names = [arg for arg in argv if arg != "--check" and not arg.startswith("--shard=")] or list(fixtures)
    if shards:
        names = shard_of(names, shards[-1])
    unknown = [name for name in names if name not in fixtures]
    if unknown:
        print(f"unknown fixture(s): {', '.join(unknown)}; known: {', '.join(fixtures)}", file=sys.stderr)
        return 2
    failed = False
    for name in names:
        started = time.monotonic_ns()
        fixture = fixtures[name]
        for path, source, runs, mutant in fixture.outputs():
            text = generate(fixture, source, runs, mutant)
            if check:
                if not path.exists() or path.read_text() != text:
                    print(
                        f"{path.relative_to(ROOT)} differs from {fixture.spec}; rerun scripts/quint_run_fixtures.py {name}",
                        file=sys.stderr,
                    )
                    failed = True
            else:
                path.write_text(text)
        for error in violation_errors(fixture, jobs=jobs):
            print(error, file=sys.stderr)
            failed = True
        print(timing_line(name, time.monotonic_ns() - started), flush=True)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
