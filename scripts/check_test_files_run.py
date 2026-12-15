#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check that every tracked Python test file is run in full by a gate.

A `*_test.py` that no gate runs rots unseen: `report_qnt_gaps_test.py` was
run by ci.yml only as `report_qnt_gaps_test.py EvidencePolicyTests`, so its
`ReportTests` broke with the kernel crate split (#1122) and stayed red on
main (#1383, #1500). A test file counts as run when
`scripts/select_fast_gates.py --python-tests --all` of the checked repository
prints it, since the fast gates run every printed test in full on GitHub Actions,
or when a tracked shell script or a workflow invokes it with `python3`, outside a
comment, with no unittest selector after the path (options such as `-v` that
select nothing are allowed). The selector prints every tracked `*_test.py`
except those in RUN_ELSEWHERE of `scripts/select_fast_gates_inputs.py`, so only
those need a runner here. The error names the file and where to run it.

A file that is run but has no `if __name__ == "__main__":` block calling a
runner executes zero tests and exits 0, so it passed every gate unseen (#542).
Every tracked test file and every test the selector prints must have such a block.
"""

from __future__ import annotations

import argparse
import ast
import re
import shlex
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from select_fast_gates_git import tracked_files  # noqa: E402
from select_fast_gates_inputs import PYTHON_TEST_FILES  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
RUNNERS = ("*.sh", ".github/workflows/*.yml", ".github/workflows/*.yaml")
SELECTOR = "scripts/select_fast_gates.py"
FIX = (
    "Run {path} in full from the runner that RUN_ELSEWHERE in scripts/select_fast_gates_inputs.py names for it,"
    " or drop it from RUN_ELSEWHERE so the fast gates run it"
)


class SelectorError(Exception):
    """The fast-gate selector of the checked repository failed."""


def fast_gate_tests(root: Path) -> set[str]:
    """The tests the fast gates of root run in full, or none when root has no selector."""
    if not (root / SELECTOR).is_file():
        return set()
    result = subprocess.run(
        [sys.executable, SELECTOR, "--python-tests", "--all"], cwd=root, capture_output=True, text=True, check=False
    )
    if result.returncode != 0:
        raise SelectorError(result.stderr.strip() or f"{SELECTOR} exited with {result.returncode}")
    return set(result.stdout.splitlines())


# unittest options that do not narrow which tests run.
FULL_RUN_OPTIONS = {
    "-v",
    "--verbose",
    "-q",
    "--quiet",
    "-b",
    "--buffer",
    "-f",
    "--failfast",
    "-c",
    "--catch",
    "--locals",
}


def without_comments(text: str) -> str:
    """`text` with each `#` comment of a shell or YAML line removed (a `#` inside quotes is kept)."""
    lines = []
    for line in text.splitlines():
        quote, kept = None, []
        for index, char in enumerate(line):
            if quote:
                quote = None if char == quote else quote
            elif char in "'\"":
                quote = char
            elif char == "#" and (index == 0 or line[index - 1].isspace()):
                break
            kept.append(char)
        lines.append("".join(kept))
    return "\n".join(lines)


PUNCTUATION = "();<>|&"
SEPARATORS = {"|", "||", "&", "&&", ";", ";;", "(", ")", "|&"}
REDIRECTIONS = {">", ">>", "<", "<<", "<<<", ">&", "<&", "&>", "&>>", ">|", "<>"}
OPERATORS = sorted(SEPARATORS | REDIRECTIONS, key=len, reverse=True)


def operators(token: str) -> list[str]:
    """`token` split into shell operators when it is a run of punctuation (`);` is `)` and `;`)."""
    if not token or any(char not in PUNCTUATION for char in token):
        return [token]
    parts = []
    while token:
        operator = next((candidate for candidate in OPERATORS if token.startswith(candidate)), token[0])
        parts.append(operator)
        token = token[len(operator) :]
    return parts


def arguments_of(command: str) -> list[str]:
    """The words of `command` up to the end of the command, without redirections and their targets."""
    lexer = shlex.shlex(command, posix=True, punctuation_chars=PUNCTUATION)
    lexer.whitespace_split = True
    lexer.commenters = ""
    try:
        tokens = [part for token in lexer for part in operators(token)]
    except ValueError:
        tokens = command.split()
    kept: list[str] = []
    skip_target = False
    for index, token in enumerate(tokens):
        if skip_target:
            skip_target = False
        elif token in SEPARATORS:
            break
        elif token in REDIRECTIONS:
            skip_target = True
        elif token.isdigit() and index + 1 < len(tokens) and tokens[index + 1] in REDIRECTIONS:
            continue
        else:
            kept.append(token)
    return kept


def invocations(text: str, path: str) -> list[list[str]]:
    """The arguments that follow each `python3 [options] <path>` outside comments in `text`, up to the end of the command."""
    pattern = re.compile(r"python3?(?:\s+-\S+)*\s+(?:\./)?" + re.escape(path) + r"(?![\w./-])(?=([^\n]*))")
    return [arguments_of(match[1]) for match in pattern.finditer(without_comments(text))]


def runs_in_full(arguments: list[str]) -> bool:
    """Whether unittest runs every test with these arguments: only options that select nothing."""
    return all(argument in FULL_RUN_OPTIONS for argument in arguments)


def unrun(root: Path) -> dict[str, str]:
    """Map each test file no runner runs in full to the reason."""
    texts = [(root / runner).read_text(encoding="utf-8") for runner in tracked_files(root, *RUNNERS)]
    selected = fast_gate_tests(root)
    problems = {}
    for path in tracked_files(root, PYTHON_TEST_FILES):
        if path in selected:
            continue
        found = [arguments for text in texts for arguments in invocations(text, path)]
        if not found:
            problems[path] = "どの検査からも流れていない"
        elif not any(runs_in_full(arguments) for arguments in found):
            problems[path] = f"一部だけ流れている（{'、'.join(sorted({' '.join(arguments) for arguments in found}))}）"
    return problems


ENTRY_POINT_FIX = 'add `if __name__ == "__main__":` followed by `unittest.main()` at the end of the file'


def is_main_guard(node: ast.stmt) -> bool:
    """Whether `node` is `if __name__ == "__main__":` (either operand order)."""
    if not isinstance(node, ast.If) or not isinstance(node.test, ast.Compare):
        return False
    test = node.test
    if len(test.ops) != 1 or not isinstance(test.ops[0], ast.Eq):
        return False
    operands = [test.left, *test.comparators]
    return any(isinstance(o, ast.Name) and o.id == "__name__" for o in operands) and any(
        isinstance(o, ast.Constant) and o.value == "__main__" for o in operands
    )


DEFERRED = (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)


def calls_when_run(node: ast.AST) -> bool:
    """Whether running `node` makes a call, not counting the bodies of functions it only defines."""
    if isinstance(node, ast.Call):
        return True
    if isinstance(node, DEFERRED):
        return False
    return any(calls_when_run(child) for child in ast.iter_child_nodes(node))


def entry_point_problem(source: str) -> str | None:
    """Why running `source` as a script runs no test, or None when a main block calls a runner."""
    try:
        tree = ast.parse(source)
    except SyntaxError as error:
        return f"does not parse ({error.msg}, line {error.lineno})"
    for guard in filter(is_main_guard, tree.body):
        if any(calls_when_run(statement) for statement in guard.body):
            return None
    return 'has no `if __name__ == "__main__":` block that calls a test runner, so running it executes zero tests'


def without_entry_point(root: Path) -> dict[str, str]:
    """Map each tracked test file or selected fast-gate test whose script run executes no test to the reason."""
    problems = {}
    for path in sorted(set(tracked_files(root, PYTHON_TEST_FILES)) | fast_gate_tests(root)):
        file = root / path
        if file.is_file() and (problem := entry_point_problem(file.read_text(encoding="utf-8"))):
            problems[path] = problem
    return problems


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=ROOT)
    args = parser.parse_args(argv)
    try:
        problems = unrun(args.root)
        zero_runs = without_entry_point(args.root)
    except SelectorError as error:
        print(error, file=sys.stderr)
        return 1
    for path, reason in problems.items():
        print(f"{path}: {reason}。{FIX.format(path=path)}", file=sys.stderr)
    for path, reason in zero_runs.items():
        print(f"{path}: {reason}; {ENTRY_POINT_FIX}", file=sys.stderr)
    print(f"test files run: {len(problems)} not run in full, {len(zero_runs)} without an entry point")
    return 1 if problems or zero_runs else 0


if __name__ == "__main__":
    sys.exit(main())
