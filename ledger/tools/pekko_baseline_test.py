#!/usr/bin/env python3
"""pekko_baseline.py（基準の読み込み、verified_against の検査、現役経路の旧タグ検査）のテスト。

使い方:
    uv run --with pyyaml python3 ledger/tools/pekko_baseline_test.py

合成の基準ファイルと小さな git repo で規則を確かめ、最後に実際の基準ファイル・台帳・
現役の経路に対して check-ledger と check-refs が通ることを確かめる。
"""

import os
import re
import subprocess
import sys
import tempfile
import traceback
from pathlib import Path

import yaml

TOOLS = Path(__file__).resolve().parent
REPO = TOOLS.parents[1]
sys.path.insert(0, str(TOOLS))

import pekko_baseline  # noqa: E402
import pekko_reverse_coverage  # noqa: E402
from ledger_case_check import NOT_COUNTED, OUTSIDE, check_node  # noqa: E402
from ledger_case_fields import _open_difference_issues  # noqa: E402
from ledger_lines import node_span  # noqa: E402
from ledger_rust_cases import build_module_map, case_from_comments, parse_rust_tests, read_scala_cases  # noqa: E402

CURRENT = "vTEST-2"
OLD = "vTEST-1"


def git(*args: str, cwd: Path) -> str:
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    return subprocess.run(
        ["git", "-c", "user.name=takt-test", "-c", "user.email=takt-test@example.invalid", *args],
        cwd=str(cwd),
        env=env,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def make_repo(path: Path, label: str) -> str:
    path.mkdir(parents=True, exist_ok=True)
    git("init", "-q", cwd=path)
    (path / "marker.txt").write_text(label, encoding="utf-8")
    git("add", "-A", cwd=path)
    git("commit", "-q", "-m", label, cwd=path)
    return git("rev-parse", "HEAD", cwd=path)


def baseline(current_commit: str = "a" * 40, old_commit: str = "b" * 40) -> pekko_baseline.Baseline:
    return pekko_baseline.Baseline(CURRENT, current_commit, None, None, {OLD: old_commit})


def write_baseline(path: Path, text: str) -> Path:
    path.write_text(text, encoding="utf-8")
    return path


def test_load_reads_current_and_historical() -> None:
    with tempfile.TemporaryDirectory() as root:
        path = write_baseline(
            Path(root) / "b.env",
            (
                "# comment\n\n"
                f"PEKKO_BASELINE_TAG={CURRENT}\nPEKKO_BASELINE_COMMIT={'a' * 40}\n"
                "PEKKO_BASELINE_DECIDED_AT=2026-11-25\n"
                f"PEKKO_HISTORICAL_BASELINES={OLD}:{'b' * 40}\n"
            ),
        )
        b = pekko_baseline.load(path)
        assert (b.tag, b.commit, b.decided_at) == (CURRENT, "a" * 40, "2026-11-25"), b
        assert b.historical == {OLD: "b" * 40}, b
        assert b.known_tags() == {CURRENT, OLD}
        assert b.historical_tokens() == {OLD, "b" * 40}
        two = write_baseline(
            Path(root) / "two.env",
            (
                f"PEKKO_BASELINE_TAG={CURRENT}\nPEKKO_BASELINE_COMMIT={'a' * 40}\n"
                f"PEKKO_HISTORICAL_BASELINES={OLD}:{'b' * 40},vTEST-0:{'c' * 40}\n"
            ),
        )
        assert pekko_baseline.load(two).historical == {OLD: "b" * 40, "vTEST-0": "c" * 40}


def test_load_rejects_malformed_files() -> None:
    cases = {
        "no tag": f"PEKKO_BASELINE_COMMIT={'a' * 40}\n",
        "short commit": f"PEKKO_BASELINE_TAG={CURRENT}\nPEKKO_BASELINE_COMMIT=abc\n",
        "bad historical": f"PEKKO_BASELINE_TAG={CURRENT}\nPEKKO_BASELINE_COMMIT={'a' * 40}\n"
        f"PEKKO_HISTORICAL_BASELINES={OLD}\n",
        "current is historical": f"PEKKO_BASELINE_TAG={CURRENT}\nPEKKO_BASELINE_COMMIT={'a' * 40}\n"
        f"PEKKO_HISTORICAL_BASELINES={CURRENT}:{'b' * 40}\n",
        "not key=value": f"PEKKO_BASELINE_TAG {CURRENT}\n",
    }
    with tempfile.TemporaryDirectory() as root:
        for label, text in cases.items():
            path = write_baseline(Path(root) / "b.env", text)
            try:
                pekko_baseline.load(path)
            except pekko_baseline.BaselineError:
                continue
            raise AssertionError(f"{label}: load must reject {text!r}")


def test_source_tag_accepts_only_the_current_commit() -> None:
    with tempfile.TemporaryDirectory() as root:
        pekko = Path(root) / "pekko"
        head = make_repo(pekko, "current")
        assert pekko_baseline.source_tag(baseline(current_commit=head), pekko) == CURRENT
        try:
            pekko_baseline.source_tag(baseline(old_commit=head), pekko)
        except pekko_baseline.BaselineError as error:
            assert OLD in str(error) and head in str(error), error
        else:
            raise AssertionError("a historical baseline checkout must not resolve to the current tag")


def test_source_tag_rejects_local_changes_and_keeps_them() -> None:
    """HEAD が基準 commit でも、変更・未追跡・印付きのファイルがあれば拒否し、中身は変えない。"""
    changes = {
        "modified": lambda repo: (repo / "marker.txt").write_text("older baseline content", encoding="utf-8"),
        "staged": lambda repo: (
            (repo / "marker.txt").write_text("staged", encoding="utf-8"),
            git("add", "marker.txt", cwd=repo),
        ),
        "untracked": lambda repo: (repo / "Extra.java").write_text("x", encoding="utf-8"),
        "assume-unchanged": lambda repo: (
            git("update-index", "--assume-unchanged", "marker.txt", cwd=repo),
            (repo / "marker.txt").write_text("hidden", encoding="utf-8"),
        ),
        "skip-worktree": lambda repo: (
            git("update-index", "--skip-worktree", "marker.txt", cwd=repo),
            (repo / "marker.txt").write_text("hidden", encoding="utf-8"),
        ),
    }
    for label, change in changes.items():
        with tempfile.TemporaryDirectory() as root:
            pekko = Path(root) / "pekko"
            head = make_repo(pekko, "current")
            change(pekko)
            before = {p.name: p.read_bytes() for p in pekko.iterdir() if p.is_file()}
            try:
                pekko_baseline.source_tag(baseline(current_commit=head), pekko)
            except pekko_baseline.BaselineError:
                pass
            else:
                raise AssertionError(f"{label}: a changed source must not resolve to the current tag")
            assert {p.name: p.read_bytes() for p in pekko.iterdir() if p.is_file()} == before, label


def test_source_tag_rejects_a_source_git_cannot_inspect() -> None:
    """index が壊れて git status が失敗したら拒否する（変更なしと見なさない）。原典は残す。"""
    with tempfile.TemporaryDirectory() as root:
        pekko = Path(root) / "pekko"
        head = make_repo(pekko, "current")
        index = pekko / ".git" / "index"
        index.write_bytes(b"not an index")
        try:
            pekko_baseline.source_tag(baseline(current_commit=head), pekko)
        except pekko_baseline.BaselineError as error:
            assert "status" in str(error) or "ls-files" in str(error), error
        else:
            raise AssertionError("a source git cannot inspect must not resolve to the current tag")
        assert index.read_bytes() == b"not an index" and (pekko / "marker.txt").exists()


def test_source_root_follows_pekko_original_root() -> None:
    old = os.environ.pop("PEKKO_ORIGINAL_ROOT", None)
    try:
        assert pekko_baseline.source_root() == Path("pekko")
        os.environ["PEKKO_ORIGINAL_ROOT"] = "/somewhere/pekko"
        assert pekko_baseline.source_root() == Path("/somewhere/pekko")
    finally:
        os.environ.pop("PEKKO_ORIGINAL_ROOT", None)
        if old is not None:
            os.environ["PEKKO_ORIGINAL_ROOT"] = old


def test_source_tag_rejects_missing_and_nested_directories() -> None:
    with tempfile.TemporaryDirectory() as root:
        outer = Path(root) / "outer"
        head = make_repo(outer, "outer")
        nested = outer / "pekko"
        nested.mkdir()
        for path in (Path(root) / "absent", nested):
            try:
                pekko_baseline.source_tag(baseline(current_commit=head), path)
            except pekko_baseline.BaselineError:
                continue
            raise AssertionError(f"{path}: must not resolve (absent or inside another repo)")


def test_check_nodes_rules() -> None:
    b = baseline()
    ok = [
        {"id": "a", "status": "green", "verified_against": OLD},
        {"id": "b", "status": "green", "verified_against": CURRENT},
        {"id": "c", "status": "do_not_port", "verified_against": OLD},
        {"id": "d", "status": "not_built", "verified_against": CURRENT},
        {"id": "e", "status": "unported"},
        {"id": "f", "status": "red", "verified_against": None},
    ]
    assert pekko_baseline.check_nodes(ok, b) == []
    bad = [
        {"id": "g", "status": "green"},
        {"id": "h", "status": "do_not_port", "verified_against": None},
        {"id": "i", "status": "not_built", "verified_against": "v9.9.9"},
        {"id": "j", "status": "unported", "verified_against": CURRENT},
        {"id": "k", "status": "green", "verified_against": 2},
    ]
    errors = pekko_baseline.check_nodes(bad, b)
    assert [e.split(":")[0] for e in errors] == ["g", "h", "i", "j", "k"], errors


def test_summarize_separates_current_from_unverified() -> None:
    nodes = [
        {"id": "a", "status": "green", "verified_against": OLD},
        {"id": "b", "status": "green", "verified_against": CURRENT},
        {"id": "c", "status": "not_built", "verified_against": OLD},
        {"id": "d", "status": "unported"},
    ]
    summary = pekko_baseline.summarize(nodes, baseline())
    assert [n["id"] for n in summary["unverified"]] == ["a", "c"], summary
    assert summary["by_tag"][("green", CURRENT)] == 1 and summary["by_tag"][("green", OLD)] == 1


def test_find_stale_refs_allows_only_history_directory_paths() -> None:
    with tempfile.TemporaryDirectory() as root:
        root = Path(root)
        git("init", "-q", cwd=root)
        # git が無視する生成物は現役の参照ではない
        (root / "tools" / "pekko-source").mkdir(parents=True)
        (root / ".gitignore").write_text("tools/pekko-source/ignored/\n", encoding="utf-8")
        report = root / "tools" / "pekko-source" / "ignored" / "triage.md"
        report.parent.mkdir(parents=True)
        report.write_text(f"原典: Pekko {OLD}\n", encoding="utf-8")
        active = root / "tools" / "pekko-source" / "x.md"
        active.write_text(
            f"原典は Pekko {CURRENT}\n"
            f"語彙の正は docs/baseline/pekko-{OLD}/supplement-recount.md\n"
            f"原典は Pekko {OLD}\n"
            f"commit {'b' * 40}\n",
            encoding="utf-8",
        )
        history_tool = root / "ledger" / "tools" / "convert_baseline.py"
        history_tool.parent.mkdir(parents=True)
        history_tool.write_text(f"# {OLD}\n", encoding="utf-8")
        (root / "docs").mkdir()
        (root / "docs" / "old-goal.md").write_text(f"{OLD}\n", encoding="utf-8")
        hits = pekko_baseline.find_stale_refs(root, baseline())
        assert [h.split(": ", 1)[0] for h in hits] == ["tools/pekko-source/x.md:3", "tools/pekko-source/x.md:4"], hits
        # 同じ行を現役の経路に追跡ファイルとして置けば検出する
        git("add", "tools/pekko-source/x.md", cwd=root)
        tracked = root / "tools" / "pekko-source" / "y.md"
        tracked.write_text(f"原典: Pekko {OLD}\n", encoding="utf-8")
        git("add", "tools/pekko-source/y.md", cwd=root)
        hits = pekko_baseline.find_stale_refs(root, baseline())
        assert "tools/pekko-source/y.md:1" in [h.split(": ", 1)[0] for h in hits], hits


def run_cli(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, str(TOOLS / "pekko_baseline.py"), *args],
        cwd=str(REPO),
        capture_output=True,
        text=True,
        check=False,
    )


def test_real_baseline_file_ledger_and_active_paths() -> None:
    real = pekko_baseline.load()
    assert real.tag not in real.historical, real
    ledger = run_cli("check-ledger", "--ledger", str(REPO / "ledger" / "nodes.yaml"))
    assert ledger.returncode == 0, (ledger.stdout, ledger.stderr)
    assert "verified_against: OK" in ledger.stdout, ledger.stdout
    refs = run_cli("check-refs")
    assert refs.returncode == 0, (refs.stdout, refs.stderr)


def test_read_scala_cases_keeps_cases_under_consecutive_headings() -> None:
    with tempfile.TemporaryDirectory() as root:
        spec = Path(root) / "ExampleSpec.scala"
        spec.write_text(
            """class ExampleSpec extends AnyWordSpec {
  "First" must {
    "start" in {
    }
    "finish" in {
    }
  }
  "Second" must {
    "start" in {
    }
    "finish" in {
    }
  }
}
""",
            encoding="utf-8",
        )
        cases, unreadable = read_scala_cases(spec)
    assert unreadable is None, unreadable
    expected = {(heading, name) for heading in ("First must", "Second must") for name in ("start", "finish")}
    assert cases == expected, f"expected {len(expected)} cases, got {len(cases)}: {cases}"


def test_issue_414_unlisted_v200_specs_registered_in_ledger() -> None:
    """Issue #414: v2.0.0 追加の未記載原典テスト 3 件が台帳に正しく登録されていること。"""
    ledger_path = REPO / "ledger" / "nodes.yaml"
    text = ledger_path.read_text(encoding="utf-8")
    doc = yaml.safe_load(text)
    nodes = doc.get("nodes") if isinstance(doc, dict) else None
    assert isinstance(nodes, list), f"{ledger_path}: nodes list missing"
    by_id = {n["id"]: n for n in nodes if isinstance(n, dict) and "id" in n}

    expected = {
        "testkit/src/test/scala/org/apache/pekko/testkit/metrics/FileDescriptorMetricSetSpec.scala": (1, []),
        "actor-tests/src/test/scala/org/apache/pekko/event/DeadLetterListenerShutdownSpec.scala": (
            4,
            ["extends-pekko-spec", "pekko-spec", "test-kit", "expect-msg", "expect-no-message", "test-probe"],
        ),
        "actor-tests/src/test/scala/org/apache/pekko/dispatch/DispatchFailureReportingSpec.scala": (
            5,
            ["extends-pekko-spec", "pekko-spec", "expect-msg", "test-probe", "await-assert"],
        ),
    }

    # #1386 ported three of the five cases of DispatchFailureReportingSpec.
    dispatch_id = "actor-tests/src/test/scala/org/apache/pekko/dispatch/DispatchFailureReportingSpec.scala"
    missing = [node_id for node_id in expected if node_id not in by_id]
    assert not missing, f"Issue #414 nodes missing from ledger/nodes.yaml: {missing}"

    for node_id, (expected_cases, expected_testkit) in expected.items():
        node = by_id[node_id]
        # A registered node starts unported; once ported it is green and
        # carries the tag it was checked against.
        if node.get("status") == "green":
            assert node.get("verified_against") == "v2.0.0", (node_id, node.get("verified_against"))
        else:
            expected_status = "red" if node_id == dispatch_id else "unported"
            assert node.get("status") == expected_status, (node_id, node.get("status"))
            assert "verified_against" not in node, (node_id, node.get("verified_against"))
        assert node.get("pekko", {}).get("test_cases_approx") == expected_cases, (
            node_id,
            node.get("pekko", {}).get("test_cases_approx"),
        )
        assert node.get("needs", {}).get("testkit") == expected_testkit, (node_id, node.get("needs", {}).get("testkit"))

    lines = text.splitlines()
    span = node_span(lines, dispatch_id)
    assert span is not None, f"raw node block not found for {dispatch_id}"
    block_lines = lines[span[0] : span[1]]
    assert any(re.search(r"#.*(?<![A-Za-z0-9_])#393(?!\d)", line) for line in block_lines), (
        f"{dispatch_id}: raw block must contain a #393 reference comment"
    )


def _write(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def _make_outside_fixture(
    root: Path, scala_text: str, main_text: str, outside_files: dict[str, str], lib_rs: str
) -> tuple[Path, Path]:
    _write(root / "crates/c/Cargo.toml", '[package]\nname = "c"\nversion = "0.1.0"\nedition = "2021"\n')
    _write(root / "crates/c/src/lib.rs", lib_rs)
    _write(root / "crates/c/tests/s.rs", main_text)
    for rel, content in outside_files.items():
        _write(root / rel, content)
    pekko = root / "pekko"
    _write(pekko / "S.scala", scala_text)
    return root, pekko


def test_check_node_allows_do_not_port_and_unstarted_unported_with_null_counts() -> None:
    """#463 H1 guard: do_not_port(test_file=null, counts=null) と #271 未着手 unported を誤拒否しない。"""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        pekko = root / "pekko"
        pekko.mkdir()
        dnp = {
            "id": "Skip.scala",
            "status": "do_not_port",
            "verified_against": CURRENT,
            "rust": {"crate": None, "test_file": None},
            "cases": {"total": None, "ported": None, "passing": None, "excluded": []},
        }
        assert check_node(dnp, root, pekko, True) == [], "do_not_port must remain valid"
        main = "crates/c/tests/s.rs"
        _write(root / main, "#[test]\nfn one() {}\n")
        unstarted = {
            "id": "Unstarted.scala",
            "status": "unported",
            "rust": {"crate": "c", "test_file": main},
            "cases": {"total": None, "ported": None, "passing": None, "excluded": []},
        }
        assert check_node(unstarted, root, pekko, True) == [], "#271 unstarted unported must remain valid"


def test_not_counted_reason_accepts_backticked_existing_doc() -> None:
    """#463 M3c guard: バッククォート付きの実在 docs/ ファイル参照は通過する。"""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        pekko = root / "pekko"
        pekko.mkdir()
        _write(root / "docs/decisions/ledger-schema-draft.md", "# draft\n")
        main = "crates/c/tests/s.rs"
        _write(root / main, "#[test]\nfn a() {}\n#[test]\nfn aux() {}\n")
        node = {
            "id": "S.scala",
            "status": "unported",
            "rust": {
                "crate": "c",
                "test_file": main,
                NOT_COUNTED: [
                    {"test": "aux", "kind": "auxiliary", "reason": "根拠: `docs/decisions/ledger-schema-draft.md`。"}
                ],
            },
            "cases": {"total": 1, "ported": 1, "passing": 1, "excluded": []},
        }
        assert check_node(node, root, pekko, True) == []


def test_check_node_rejects_missing_main_file_null_ported_and_null_total_with_outside() -> None:
    """#463 A1: test_file null/不在・ported null・outside あり total null を拒否する。"""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        pekko = root / "pekko"
        pekko.mkdir()
        # A1a: test_file: null かつ status: green, ported: 2
        n_null_tf = {
            "id": "NullTf.scala",
            "status": "green",
            "verified_against": CURRENT,
            "rust": {"crate": "c", "test_file": None},
            "cases": {"total": 2, "ported": 2, "passing": 2, "excluded": []},
        }
        assert check_node(n_null_tf, root, pekko, True), "A1a: test_file=null with ported=2 must fail"

        # A1b: test_file 非空だが不在（例外欄なし）
        n_missing = {
            "id": "Missing.scala",
            "status": "green",
            "verified_against": CURRENT,
            "rust": {"crate": "c", "test_file": "crates/c/tests/missing.rs"},
            "cases": {"total": 1, "ported": 1, "passing": 1, "excluded": []},
        }
        assert check_node(n_missing, root, pekko, True), "A1b: missing main test_file must fail"

        # A1c: test_file 実在・total=4 だが ported=null（全件数未確定ではない）
        main = "crates/c/tests/s.rs"
        _write(root / main, "#[test]\nfn a() {}\n#[test]\nfn b() {}\n")
        n_null_ported = {
            "id": "NullPorted.scala",
            "status": "unported",
            "rust": {"crate": "c", "test_file": main},
            "cases": {"total": 4, "ported": None, "passing": None, "excluded": []},
        }
        assert check_node(n_null_ported, root, pekko, True), "A1c: ported=null with total=4 must fail"

        # A1d: outside 非空だが total: null
        scala = 'class S extends PekkoSpec {\n  "A" must {\n    "normal" in {}\n    "overflow" in {}\n  }\n}\n'
        _make_outside_fixture(
            root,
            scala,
            "// A must: normal\n#[test]\nfn a_normal() {}\n",
            {"crates/c/src/a_test.rs": "// A must: overflow\n#[test]\nfn a_overflow() {}\n"},
            "#[cfg(test)]\nmod a_test;\n",
        )
        n_outside_null_total = {
            "id": "S.scala",
            "status": "unported",
            "rust": {
                "crate": "c",
                "test_file": main,
                OUTSIDE: [{"case": "A must: overflow", "file": "crates/c/src/a_test.rs", "test": "a_overflow"}],
            },
            "cases": {"total": None, "ported": 2, "passing": 2, "excluded": []},
        }
        assert check_node(n_outside_null_total, root, pekko, True), "A1d: outside with total=null must fail"


def test_check_node_rejects_invalid_not_counted_reasons() -> None:
    """#463 A2/M3: tests_not_counted.reason の実在確認・docs/ ディレクトリ拒否・deferred/split 検査。"""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        pekko = root / "pekko"
        pekko.mkdir()
        _write(root / "docs/decisions/ledger-schema-draft.md", "# draft\n")
        _write(
            root / "docs/pekko-differences/420.yaml",
            (
                "category: 一時的（原典どおりに戻す）\n"
                "topic: open diff\n"
                "pekko_source: ''\n"
                "current_behavior: temporary\n"
                "issue: '#420'\n"
                "resolution_plan: ''\n"
                "status: open\n"
            ),
        )
        _write(
            root / "docs/pekko-differences/375.yaml",
            (
                "category: 一時的（原典どおりに戻す）\n"
                "topic: closed diff\n"
                "pekko_source: ''\n"
                "current_behavior: resolved\n"
                "issue: '#375'\n"
                "resolution_plan: ''\n"
                "status: closed\n"
            ),
        )
        main = "crates/c/tests/s.rs"
        _write(root / main, "#[test]\nfn rep_fn() {}\n#[test]\nfn d1() {}\n#[test]\nfn d2() {}\n")

        def run_reason(entries, ported=2):
            node = {
                "id": "S.scala",
                "status": "unported",
                "rust": {"crate": "c", "test_file": main, NOT_COUNTED: entries},
                "cases": {"total": 3, "ported": ported, "passing": ported, "excluded": []},
            }
            return check_node(node, root, pekko, True)

        assert run_reason([{"test": "d1", "kind": "auxiliary", "reason": "設計"}]), "A2a: bare word '設計'"
        assert run_reason([{"test": "d1", "kind": "auxiliary", "reason": "docs/design/does-not-exist.md"}]), (
            "A2b: non-existent docs path"
        )
        assert run_reason([{"test": "d1", "kind": "auxiliary", "reason": "docs/"}]), "M3a: directory docs/"
        assert run_reason([{"test": "d1", "kind": "deferred", "reason": "#999999"}]), "A2c: unknown deferred issue"
        assert run_reason([{"test": "d1", "kind": "deferred", "reason": "#375"}]), "A2d: closed-only deferred issue"
        assert run_reason([{"test": "d1", "kind": "split", "reason": "#225 foo::bar"}]), (
            "A2e: split without real main representative function"
        )
        # M3b: split entry 0 names entry 1 (d2), which is also in tests_not_counted (all_deducted)
        assert run_reason(
            [
                {"test": "d1", "kind": "split", "reason": "原典 case X は d2 で計上 (#225)"},
                {"test": "d2", "kind": "auxiliary", "reason": "#225 helper"},
            ],
            ported=1,
        ), "M3b: split representative function is itself deducted"


def test_check_node_normalizes_carried_and_outside_paths() -> None:
    """#463 A3: ./・../・絶対パスで主ファイル同居や重複をすり抜けさせない。"""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        scala = 'class S extends PekkoSpec {\n  "A" must {\n    "normal" in {}\n    "overflow" in {}\n  }\n}\n'
        main = "crates/c/tests/s.rs"
        _, pekko = _make_outside_fixture(
            root,
            scala,
            "// A must: normal\n#[test]\nfn a_normal() {}\n",
            {"crates/c/src/a_test.rs": "// A must: overflow\n#[test]\nfn a_overflow() {}\n"},
            "#[cfg(test)]\nmod a_test;\n",
        )
        for bad_carried_path in ("./crates/c/tests/s.rs", "crates/c/tests/../tests/s.rs", str((root / main).resolve())):
            node = {
                "id": "S.scala",
                "status": "unported",
                "rust": {"crate": "c", "test_file": main},
                "cases": {
                    "total": 2,
                    "ported": 2,
                    "passing": 2,
                    "excluded": [],
                    "carried": [
                        {
                            "name": "A must: normal",
                            "from": "Old.scala",
                            "source": "S.scala L1",
                            "rust_test": bad_carried_path,
                            "verified_against": CURRENT,
                            "evidence": "1 passed",
                        }
                    ],
                },
            }
            assert check_node(node, root, pekko, True), f"A3a/b: {bad_carried_path} must not add +1 or pass"

        # A3c: outside duplicate via ./
        node_dup = {
            "id": "S.scala",
            "status": "unported",
            "rust": {
                "crate": "c",
                "test_file": main,
                OUTSIDE: [
                    {"case": "A must: overflow", "file": "crates/c/src/a_test.rs", "test": "a_overflow"},
                    {"case": "A must: normal", "file": "crates/c/src/./a_test.rs", "test": "a_overflow"},
                ],
            },
            "cases": {"total": 2, "ported": 2, "passing": 2, "excluded": []},
        }
        errors = check_node(node_dup, root, pekko, True)
        assert any("duplicates the function" in e for e in errors), errors


def test_check_node_checks_each_outside_file_against_its_own_crate() -> None:
    """#950: an outside case is checked in the crate that contains its file.

    After the kernel moved to crate fraktor-actor-kernel, the main test file
    stays in the bundle while the cases outside it live in the kernel crate.
    The file must still be a *_test.rs under the src of its own crate and be
    reached by exactly one module path from that crate's entry point.
    """
    scala = 'class S extends PekkoSpec {\n  "A" must {\n    "normal" in {}\n    "overflow" in {}\n  }\n}\n'
    main = "crates/c/tests/s.rs"
    main_text = "// A must: normal\n#[test]\nfn a_normal() {}\n"
    case_text = "// A must: overflow\n#[test]\nfn a_overflow() {}\n"
    declared = "#[cfg(test)]\nmod a_test;\n"

    def node(file):
        return {
            "id": "S.scala",
            "status": "green",
            "verified_against": CURRENT,
            "rust": {
                "crate": "c",
                "test_file": main,
                OUTSIDE: [{"case": "A must: overflow", "file": file, "test": "a_overflow"}],
            },
            "cases": {"total": 2, "ported": 2, "passing": 2, "excluded": []},
        }

    def other_crate(root, lib_rs):
        _write(root / "crates/k/Cargo.toml", '[package]\nname = "k"\nversion = "0.1.0"\nedition = "2021"\n')
        _write(root / "crates/k/src/lib.rs", lib_rs)
        _write(root / "crates/k/src/a_test.rs", case_text)

    def same_crate(root):
        _write(root / "crates/c/src/lib.rs", declared)
        _write(root / "crates/c/src/a_test.rs", case_text)
        return "crates/c/src/a_test.rs"

    def reached_in_other_crate(root):
        other_crate(root, declared)
        return "crates/k/src/a_test.rs"

    def reached_from_no_crate(root):
        other_crate(root, "\n")
        return "crates/k/src/a_test.rs"

    def outside_other_src(root):
        other_crate(root, declared)
        _write(root / "crates/k/tests/a_test.rs", case_text)
        return "crates/k/tests/a_test.rs"

    # (name, layout, expected diagnostic or None for a clean node)
    controls = (
        # Today's shape: the case lives in the crate of the main test file.
        ("same_crate", same_crate, None),
        # The case lives in another crate, reached from that crate's lib.rs.
        ("reached_in_other_crate", reached_in_other_crate, None),
        # The file sits under another crate's src, but no lib.rs declares it.
        (
            "reached_from_no_crate",
            reached_from_no_crate,
            "crates/k/src/a_test.rs is not reached by exactly one module path",
        ),
        # The file is in another crate but outside its src.
        ("outside_other_src", outside_other_src, "is not a *_test.rs under the src of the crate that contains it"),
    )
    failed = []
    for name, layout, expected in controls:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _, pekko = _make_outside_fixture(root, scala, main_text, {}, "\n")
            errors = check_node(node(layout(root)), root, pekko, True)
            ok = errors == [] if expected is None else any(expected in e for e in errors)
            if not ok:
                failed.append((name, errors))
    assert not failed, failed


def test_rust_parser_handles_block_comments_attrs_char_literals_and_modules() -> None:
    """#463 A4/B4/B5/M4a: ブロックコメント・同一行属性・空行・文字リテラル・モジュール解決。"""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        rs = _write(
            root / "sample.rs",
            (
                "/* #[test] fn fake_block() {} */\n"
                "/* outer /* #[test] fn fake_nested() {} */ still comment */\n"
                "#[test] fn inline_test() {}\n"
                "#[test]\n\nfn blank_line_test() {}\n"
                "const Q: char = '\"';\n"
                "#[test]\nfn after_char_quote() {}\n"
                "#[cfg(not(test))]\n"
                "mod skipped {\n"
                "    #[test]\n"
                "    fn skipped_test() {}\n"
                "}\n"
            ),
        )
        names = [t.name for t in parse_rust_tests(rs)]
        assert "fake_block" not in names and "fake_nested" not in names, names
        assert "inline_test" in names, names
        assert "blank_line_test" in names, names
        assert "after_char_quote" in names, names
        assert "skipped::skipped_test" not in names, names

        src = root / "crate/src"
        _write(
            src / "lib.rs",
            ('#[cfg(test)] mod a_test;\nmod outer {\n    mod inner;\n}\n// #[path = "fake.rs"]\nmod real_mod;\n'),
        )
        _write(src / "main.rs", "mod only_in_main;\n")
        _write(src / "a_test.rs", "")
        _write(src / "outer/inner.rs", "")
        _write(src / "real_mod.rs", "")
        _write(src / "fake.rs", "")
        _write(src / "only_in_main.rs", "")
        mod_map = build_module_map(src)
        assert mod_map.get(str((src / "a_test.rs").resolve())) == [["a_test"]], mod_map
        assert mod_map.get(str((src / "outer/inner.rs").resolve())) == [["outer", "inner"]], mod_map
        assert mod_map.get(str((src / "real_mod.rs").resolve())) == [["real_mod"]], mod_map
        assert str((src / "fake.rs").resolve()) not in mod_map, mod_map
        assert str((src / "only_in_main.rs").resolve()) not in mod_map, mod_map


def test_module_map_looks_beside_a_file_loaded_by_a_path_attribute() -> None:
    """`#[path]` で読んだファイルの子モジュールは、mod.rs と同じく、そのファイルの隣から探す。"""
    with tempfile.TemporaryDirectory() as tmp:
        src = Path(tmp) / "crate/src"
        _write(src / "lib.rs", "mod list;\n")
        _write(src / "list.rs", "mod value;\n")
        _write(src / "list/value.rs", '#[cfg(test)]\n#[path = "value_test.rs"]\nmod tests;\n')
        _write(src / "list/value_test.rs", "mod list_spec_test;\n")
        _write(src / "list/list_spec_test.rs", "")
        _write(src / "list/value_test/list_spec_test.rs", "")
        mod_map = build_module_map(src)
        beside = str((src / "list/list_spec_test.rs").resolve())
        assert mod_map.get(beside) == [["list", "value", "tests", "list_spec_test"]], mod_map
        assert str((src / "list/value_test/list_spec_test.rs").resolve()) not in mod_map, mod_map


def test_comment_attribution_preserves_section_heading_and_rejects_ambiguous_bare_quote() -> None:
    """#463 A5: 空行を跨ぐ節見出し引き継ぎ・見出し無し引用の拒否・曖昧主テストの拒否。"""
    assert case_from_comments([' "overflow"']) is None, "A5c: bare quoted comment without heading must return None"
    scala = (
        "class S extends PekkoSpec {\n"
        '  "A" must {\n'
        '    "normal" in {}\n'
        '    "overflow" in {}\n'
        "  }\n"
        '  "B" must {\n'
        '    "normal" in {}\n'
        '    "overflow" in {}\n'
        "  }\n"
        "}\n"
    )
    outside_files = {
        "crates/c/src/a_test.rs": "// A must: overflow\n#[test]\nfn a_overflow() {}\n",
        "crates/c/src/b_test.rs": "// B must: overflow\n#[test]\nfn b_overflow() {}\n",
    }
    lib_rs = "#[cfg(test)]\nmod a_test;\n#[cfg(test)]\nmod b_test;\n"
    node = {
        "id": "S.scala",
        "status": "green",
        "verified_against": CURRENT,
        "rust": {
            "crate": "c",
            "test_file": "crates/c/tests/s.rs",
            OUTSIDE: [
                {"case": "A must: overflow", "file": "crates/c/src/a_test.rs", "test": "a_overflow"},
                {"case": "B must: overflow", "file": "crates/c/src/b_test.rs", "test": "b_overflow"},
            ],
        },
        "cases": {"total": 4, "ported": 4, "passing": 4, "excluded": []},
    }
    with tempfile.TemporaryDirectory() as tmp:
        # A5a: section heading followed by blank line resolves ambiguous "normal" under "A must"
        root_ok = Path(tmp) / "ok"
        main_ok = (
            '// --- "A must" ---\n\n'
            '// "normal"\n#[test]\nfn a_normal() {}\n\n'
            '// --- "B must" ---\n\n'
            '// "normal"\n#[test]\nfn b_normal() {}\n'
        )
        _, pekko_ok = _make_outside_fixture(root_ok, scala, main_ok, outside_files, lib_rs)
        assert check_node(node, root_ok, pekko_ok, True) == [], "A5a: section heading across blank line must pass"

        # A5b: bare "normal" without section heading is ambiguous across A must / B must
        root_bad = Path(tmp) / "bad"
        main_bad = '// "normal"\n#[test]\nfn a_normal() {}\n// B must: normal\n#[test]\nfn b_normal() {}\n'
        _, pekko_bad = _make_outside_fixture(root_bad, scala, main_bad, outside_files, lib_rs)
        assert check_node(node, root_bad, pekko_bad, True), "A5b: ambiguous bare quote in main file must fail"


def test_scala_parser_handles_inline_braces_interpolated_duplicates_helpers_and_headingless() -> None:
    """#463 A6/M4b: 同一行 } "B" must {・補間文字列・重複・後続ヘルパー・outside 見出しなし。"""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        inline = _write(
            root / "Inline.scala",
            (
                "class S extends AnyWordSpec {\n"
                '  "A" must {\n'
                '    "first" in {}\n'
                '  } "B" must {\n'
                '    "second" in {}\n'
                "  }\n"
                "}\n"
            ),
        )
        cases, unreadable = read_scala_cases(inline)
        assert unreadable is None and ("B must", "second") in cases, (cases, unreadable)

        interp = _write(root / "Interp.scala", 'class S {\n  "A" must {\n    s"case $x" in {}\n  }\n}\n')
        assert read_scala_cases(interp).unreadable, 'A6b: interpolated s"..." in is unreadable'

        dup = _write(root / "Dup.scala", 'class S {\n  "A" must {\n    "x" in {}\n    "x" in {}\n  }\n}\n')
        assert read_scala_cases(dup).unreadable, "A6d: a duplicate Scala case is unreadable"

        helper = _write(
            root / "Helper.scala",
            ('class S {\n  "A" must {\n    "x" in {}\n    for (i <- 1 to 2) s"h $i" in {}\n  }\n}\n'),
        )
        assert read_scala_cases(helper).unreadable, "A6e/M4b: a loop/helper in { is unreadable"

        # A6c: headingless Scala original used with outside must be rejected
        repo = root / "repo"
        headingless = 'class S extends PekkoSpec {\n  "one" in {}\n  "two" in {}\n}\n'
        _, pekko = _make_outside_fixture(
            repo,
            headingless,
            '// "one"\n#[test]\nfn one() {}\n',
            {"crates/c/src/a_test.rs": '// "two"\n#[test]\nfn two() {}\n'},
            "#[cfg(test)]\nmod a_test;\n",
        )
        node = {
            "id": "S.scala",
            "status": "green",
            "verified_against": CURRENT,
            "rust": {
                "crate": "c",
                "test_file": "crates/c/tests/s.rs",
                OUTSIDE: [{"case": "two", "file": "crates/c/src/a_test.rs", "test": "two"}],
            },
            "cases": {"total": 2, "ported": 2, "passing": 2, "excluded": []},
        }
        assert check_node(node, repo, pekko, True), "A6c: headingless original with outside must fail"


def test_check_node_rejects_category_overlap_and_non_list_when_unported() -> None:
    """#463 A7/C4: 非 green・非 completion 行でも承認区分重複と非配列 excluded/not_built を拒否する。"""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        pekko = root / "pekko"
        pekko.mkdir()
        main = "crates/c/tests/s.rs"
        _write(root / main, "#[test]\nfn one() {}\n")
        approval = {"reason": "r", "approved_by": "tester", "approved_at": "2026-11-20"}

        overlap = {
            "id": "Overlap.scala",
            "status": "unported",
            "rust": {"crate": "c", "test_file": main},
            "cases": {
                "total": 3,
                "ported": 1,
                "passing": 1,
                "excluded": [{"name": "dup", **approval}],
                "not_built": [{"name": "dup", "alternative": "type", **approval}],
            },
        }
        assert check_node(overlap, root, pekko, True), "A7: excluded/not_built overlap on unported row must fail"

        for field, bad_val in (("excluded", "bad"), ("not_built", 1)):
            non_list = {
                "id": "BadType.scala",
                "status": "unported",
                "rust": {"crate": "c", "test_file": main},
                "cases": {"total": 1, "ported": 1, "passing": 1, "excluded": [], field: bad_val},
            }
            assert check_node(non_list, root, pekko, True), f"C4: non-list {field} on unported row must fail"


def test_check_node_rejects_outside_duplicate_after_canonicalization() -> None:
    """#463 B3: outside の重複判定を原典正規化後の識別子（A must: only_in_a と only_in_a）に揃える。"""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        scala = 'class S extends PekkoSpec {\n  "A" must {\n    "normal" in {}\n    "only_in_a" in {}\n  }\n}\n'
        _, pekko = _make_outside_fixture(
            root,
            scala,
            "// A must: normal\n#[test]\nfn a_normal() {}\n",
            {
                "crates/c/src/a_test.rs": "// A must: only_in_a\n#[test]\nfn f1() {}\n",
                "crates/c/src/b_test.rs": "// A must: only_in_a\n#[test]\nfn f2() {}\n",
            },
            "#[cfg(test)]\nmod a_test;\n#[cfg(test)]\nmod b_test;\n",
        )
        node = {
            "id": "S.scala",
            "status": "unported",
            "rust": {
                "crate": "c",
                "test_file": "crates/c/tests/s.rs",
                OUTSIDE: [
                    {"case": "A must: only_in_a", "file": "crates/c/src/a_test.rs", "test": "f1"},
                    {"case": "only_in_a", "file": "crates/c/src/b_test.rs", "test": "f2"},
                ],
            },
            "cases": {"total": 2, "ported": 3, "passing": 3, "excluded": []},
        }
        errors = check_node(node, root, pekko, True)
        assert any("duplicates the case" in e for e in errors), errors


def test_open_difference_issues_reads_only_the_issue_column() -> None:
    """Bugbot #558: a closed issue in the return-step cell is not an open issue."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        pekko = root / "pekko"
        pekko.mkdir()
        _write(
            root / "docs/pekko-differences/420.yaml",
            (
                "category: 一時的（原典どおりに戻す）\n"
                "topic: open\n"
                "pekko_source: x\n"
                "current_behavior: y\n"
                "issue: '#420'\n"
                "resolution_plan: ずれを戻す（#9999 で対応）\n"
                "status: open\n"
            ),
        )
        _write(
            root / "docs/pekko-differences/375.yaml",
            (
                "category: 一時的（原典どおりに戻す）\n"
                "topic: closed\n"
                "pekko_source: x\n"
                "current_behavior: y\n"
                "issue: '#375'\n"
                "resolution_plan: old\n"
                "status: closed（#375）\n"
            ),
        )
        main = "crates/c/tests/s.rs"
        _write(root / main, "#[test]\nfn rep_fn() {}\n#[test]\nfn deferred_fn() {}\n")

        def run_reason(reason):
            node = {
                "id": "S.scala",
                "status": "unported",
                "rust": {
                    "crate": "c",
                    "test_file": main,
                    NOT_COUNTED: [{"test": "deferred_fn", "kind": "deferred", "reason": reason}],
                },
                "cases": {"total": 1, "ported": 1, "passing": 1, "excluded": []},
            }
            return check_node(node, root, pekko, True)

        assert run_reason("#420") == [], "the open issue in the issue column must pass"
        errors = run_reason("#9999")
        assert any("deferred" in e for e in errors), errors


def test_open_difference_issues_recognizes_english_temporary_category() -> None:
    """Issue #276: recognize English temporary categories with word/delimiter boundary."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        pekko = root / "pekko"
        pekko.mkdir()
        entries = [
            ("101-ja.yaml", "一時的（原典どおりに戻す）", "#101", "open"),
            ("102-en-paren.yaml", "Temporary (to be aligned with upstream Pekko)", "#102", "open"),
            ("103-en-lower.yaml", "temporary", "#103", "open"),
            ("104-en-colon.yaml", "temporary: follow-up", "#104", "open"),
            ("105-en-fullwidth-paren.yaml", "TEMPORARY（later）", "#105", "open"),
            ("201-en-closed.yaml", "Temporary (resolved)", "#201", "closed"),
            ("202-env.yaml", "Environment difference (JVM-specific)", "#202", "open"),
            ("203-word-boundary.yaml", "temporarily deferred", "#203", "open"),
            ("204-hyphen-boundary.yaml", "temporary-like", "#204", "open"),
            ("205-not-prefix.yaml", "Not temporary", "#205", "open"),
        ]
        for filename, category, issue, status in entries:
            doc = {
                "category": category,
                "topic": filename,
                "pekko_source": "x",
                "current_behavior": "y",
                "issue": issue,
                "resolution_plan": "plan",
                "status": status,
            }
            _write(root / "docs/pekko-differences" / filename, yaml.safe_dump(doc, allow_unicode=True, sort_keys=False))

        assert _open_difference_issues(root) == {101, 102, 103, 104, 105}

        main = "crates/c/tests/s.rs"
        _write(root / main, "#[test]\nfn rep_fn() {}\n#[test]\nfn deferred_fn() {}\n")

        def run_reason(reason):
            node = {
                "id": "S.scala",
                "status": "unported",
                "rust": {
                    "crate": "c",
                    "test_file": main,
                    NOT_COUNTED: [{"test": "deferred_fn", "kind": "deferred", "reason": reason}],
                },
                "cases": {"total": 1, "ported": 1, "passing": 1, "excluded": []},
            }
            return check_node(node, root, pekko, True)

        assert run_reason("#102") == [], "open English Temporary entry must satisfy deferred reason"
        assert run_reason("#103") == [], "open lowercase temporary entry must satisfy deferred reason"
        for rejected in ("#201", "#202", "#203", "#204", "#205"):
            errors = run_reason(rejected)
            assert any("deferred" in e for e in errors), (rejected, errors)


def test_check_node_rejects_headingless_original_with_outside() -> None:
    """Bugbot #558/A6c: a Scala original without heading blocks must be rejected."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        scala = 'class S extends PekkoSpec {\n  "one" in {}\n  "two" in {}\n}\n'
        _, pekko = _make_outside_fixture(
            root,
            scala,
            '// "one"\n#[test]\nfn one() {}\n',
            {"crates/c/src/a_test.rs": '// "two"\n#[test]\nfn two() {}\n'},
            "#[cfg(test)]\nmod a_test;\n",
        )
        node = {
            "id": "S.scala",
            "status": "unported",
            "rust": {
                "crate": "c",
                "test_file": "crates/c/tests/s.rs",
                OUTSIDE: [{"case": "two", "file": "crates/c/src/a_test.rs", "test": "two"}],
            },
            "cases": {"total": 2, "ported": None, "passing": None, "excluded": []},
        }
        errors = check_node(node, root, pekko, True)
        assert any("cannot be fully accounted" in error for error in errors), errors


def test_outside_cases():
    from outside_cases_test_fixture import check_outside_cases

    check_outside_cases("pekko_baseline")


def test_issue_556_unlisted_28_specs_registered_in_ledger() -> None:
    """Issue #556: 監査済み 4 モジュールの未記載原典テスト残り 28 件（計 135 ケース）が台帳に登録されていること。"""
    ledger_path = REPO / "ledger" / "nodes.yaml"
    doc = yaml.safe_load(ledger_path.read_text(encoding="utf-8"))
    nodes = doc.get("nodes") if isinstance(doc, dict) else None
    assert isinstance(nodes, list), f"{ledger_path}: nodes list missing"
    by_id = {n["id"]: n for n in nodes if isinstance(n, dict) and "id" in n}

    expected = {
        "actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/JUnitJupiterTestKitBuilderSpec.scala": (
            5,
            [],
            [],
        ),
        "actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/ManualTimeSpec.scala": (
            2,
            ["actor-test-kit", "test-probe", "expect-message", "receive-message", "log-capturing", "manual-time"],
            [],
        ),
        "actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/ScalaTestWithActorTestKitSpec.scala": (
            1,
            ["actor-test-kit", "default-timeout"],
            [],
        ),
        "actor-tests/src/test/java-jdk21-only/org/apache/pekko/actor/UntypedStashJavaAPI.java": (
            3,
            ["expect-msg", "test-probe"],
            [],
        ),
        "actor-tests/src/test/java/org/apache/pekko/actor/AbstractActorPreRestartFinalTest.java": (6, [], []),
        "actor-tests/src/test/java/org/apache/pekko/actor/JavaAPI.java": (
            9,
            ["pekko-spec", "expect-msg", "test-probe"],
            [],
        ),
        "actor-tests/src/test/java/org/apache/pekko/actor/JavaExtension.java": (2, ["pekko-spec"], []),
        "actor-tests/src/test/java/org/apache/pekko/actor/LoggingVariantActorsTest.java": (
            22,
            ["expect-msg", "expect-no-message", "test-probe", "event-filter"],
            [],
        ),
        "actor-tests/src/test/java/org/apache/pekko/actor/StashJavaAPI.java": (3, ["expect-msg", "test-probe"], []),
        "actor-tests/src/test/java/org/apache/pekko/japi/FunctionLawTest.java": (5, [], []),
        "actor-tests/src/test/java/org/apache/pekko/japi/JavaAPITestBase.java": (2, [], ["java-serialization"]),
        "actor-tests/src/test/java/org/apache/pekko/util/JavaDuration.java": (1, [], []),
        "actor-tests/src/test/scala-jdk21-only/org/apache/pekko/dispatch/ThreadPoolVirtualThreadSpec.scala": (
            1,
            ["extends-pekko-spec", "pekko-spec", "implicit-sender", "expect-msg"],
            [],
        ),
        "actor-tests/src/test/scala/org/apache/pekko/actor/AbstractActorPreRestartFinalSpec.scala": (
            6,
            ["extends-pekko-spec", "pekko-spec", "implicit-sender", "expect-msg", "test-probe"],
            [],
        ),
        "actor-tests/src/test/scala/org/apache/pekko/dataflow/Future2Actor.scala": (
            4,
            ["extends-pekko-spec", "pekko-spec", "test-actor", "default-timeout", "expect-msg", "last-sender"],
            [],
        ),
        "actor-tests/src/test/scala/org/apache/pekko/dispatch/InstrumentationPointsSpec.scala": (6, [], []),
        "actor-tests/src/test/scala/org/apache/pekko/dispatch/MailboxTaskSubmissionSpec.scala": (
            4,
            ["extends-pekko-spec", "pekko-spec", "await-assert"],
            [],
        ),
        "actor-tests/src/test/scala/org/apache/pekko/event/LogSourceSpec.scala": (
            3,
            ["extends-pekko-spec", "pekko-spec"],
            [],
        ),
        "actor-tests/src/test/scala/org/apache/pekko/io/InetSocketOptionSpec.scala": (
            4,
            ["extends-pekko-spec", "pekko-spec"],
            [],
        ),
        "actor-tests/src/test/scala/org/apache/pekko/routing/ConsistentHashSpec.scala": (7, [], []),
        "actor-tests/src/test/scala/org/apache/pekko/serialization/WireManifestClassLoadingSpec.scala": (
            3,
            ["extends-pekko-spec", "pekko-spec"],
            [],
        ),
        "actor-tests/src/test/scala/org/apache/pekko/util/HashCodeSpec.scala": (3, [], []),
        "actor-tests/src/test/scala/org/apache/pekko/util/LineNumbersConstantPoolSpec.scala": (
            4,
            ["extends-pekko-spec", "pekko-spec"],
            [],
        ),
        "actor-tests/src/test/scala/org/apache/pekko/util/SWARUtilSpec.scala": (18, [], []),
        "actor-tests/src/test/scala/org/apache/pekko/util/ScheduledClockSpec.scala": (
            3,
            ["extends-pekko-spec", "pekko-spec"],
            ["thread-sleep"],
        ),
        "actor-typed-tests/src/test/java/org/apache/pekko/actor/typed/javadsl/FunctionWildcardBoundsTest.java": (
            6,
            ["actor-test-kit", "test-probe", "fish-for-message", "expect-message", "receive-message"],
            [],
        ),
        "actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/CancelReceiveTimeoutSpec.scala": (
            1,
            ["actor-test-kit", "test-probe", "expect-message", "receive-message", "log-capturing"],
            [],
        ),
        "actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/internal/StashBufferInstrumentationPointsSpec.scala": (
            1,
            [],
            [],
        ),
    }

    assert len(expected) == 28
    assert sum(v[0] for v in expected.values()) == 135
    missing = [node_id for node_id in expected if node_id not in by_id]
    assert not missing, f"Issue #556 nodes missing from ledger/nodes.yaml ({len(missing)}): {missing}"

    for node_id, (expected_cases, expected_testkit, expected_flags) in expected.items():
        node = by_id[node_id]
        assert node.get("kind") == "test", (node_id, node.get("kind"))
        assert node.get("status") in ("unported", "red", "green", "not_built"), (node_id, node.get("status"))
        if node.get("status") == "unported":
            assert "verified_against" not in node, (node_id, node.get("verified_against"))
        assert node.get("pekko", {}).get("test_cases_approx") == expected_cases, (
            node_id,
            node.get("pekko", {}).get("test_cases_approx"),
        )
        assert node.get("needs", {}).get("testkit") == expected_testkit, (node_id, node.get("needs", {}).get("testkit"))
        assert node.get("needs", {}).get("premise_flags") == expected_flags, (
            node_id,
            node.get("needs", {}).get("premise_flags"),
        )


def test_find_unlisted_source_tests_detects_omitted_file_and_ignores_fixtures() -> None:
    """Issue #556: 逆方向網羅検査は 1 件抜きを RED 検出し、0 ケース fixture・コメント・対象外モジュールを無視する。"""
    with tempfile.TemporaryDirectory() as tmp:
        pekko = Path(tmp) / "pekko"
        scala_test = "actor-tests/src/test/scala/org/apache/pekko/SampleSpec.scala"
        scala_fixture_ctx = "actor-tests/src/test/scala/org/apache/pekko/FixtureContextSpec.scala"
        java_test = "actor-tests/src/test/java/org/apache/pekko/SampleTest.java"
        retired_test = "actor-tests/src/test/scala/org/apache/pekko/RetiredSpec.scala"
        fixture_file = "actor-tests/src/test/scala/org/apache/pekko/TestFixture.scala"
        commented_file = "actor-tests/src/test/java/org/apache/pekko/CommentedOut.java"
        string_slash_star = "actor-tests/src/test/java/org/apache/pekko/StringLiteralCommentTest.java"
        other_module = "stream-tests/src/test/scala/org/apache/pekko/OtherSpec.scala"

        _write(pekko / scala_test, 'class SampleSpec {\n  "A" must { "work" in { assert(true) } }\n}\n')
        _write(
            pekko / scala_fixture_ctx,
            'class FixtureContextSpec {\n  "A" must { "use fixture" in new Fixture { assert(true) } }\n}\n',
        )
        _write(pekko / java_test, "public class SampleTest {\n  @Test public void ok() {}\n}\n")
        _write(pekko / retired_test, 'class RetiredSpec {\n  "R" must { "old" in {} }\n}\n')
        _write(pekko / fixture_file, "abstract class TestFixture {\n  def helper(): Unit = ()\n}\n")
        _write(
            pekko / commented_file,
            "public class CommentedOut {\n  // @Test public void a() {}\n  /* @Test public void b() {} */\n}\n",
        )
        _write(
            pekko / string_slash_star,
            'public class StringLiteralCommentTest {\n  String s = "/* not a comment";\n  @Test public void ok() {}\n  String e = "*/";\n}\n',
        )
        _write(pekko / other_module, 'class OtherSpec {\n  "O" must { "skip" in {} }\n}\n')

        full_known = {scala_test, scala_fixture_ctx, java_test, retired_test, string_slash_star}
        assert pekko_reverse_coverage.find_unlisted_source_tests(pekko, full_known) == []

        # 意図的に 1 件抜くと、その 1 件だけが検出される（fixture-context・文字列内 /* も含む）
        omitted_known = {scala_test, scala_fixture_ctx, retired_test, string_slash_star}
        assert pekko_reverse_coverage.find_unlisted_source_tests(pekko, omitted_known) == [java_test]

        omitted_fixture_ctx = {scala_test, java_test, retired_test, string_slash_star}
        assert pekko_reverse_coverage.find_unlisted_source_tests(pekko, omitted_fixture_ctx) == [scala_fixture_ctx]

        omitted_string_comment = {scala_test, scala_fixture_ctx, java_test, retired_test}
        assert pekko_reverse_coverage.find_unlisted_source_tests(pekko, omitted_string_comment) == [string_slash_star]


def test_check_ledger_and_check_coverage_cli_behavior() -> None:
    """Issue #556: check-coverage / check-ledger の 1 件抜き RED 検出と Pekko 不在・非基準時の安全スキップ。"""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        pekko = root / "pekko"
        scala_test = "actor-tests/src/test/scala/org/apache/pekko/SampleSpec.scala"
        java_test = "actor-tests/src/test/java/org/apache/pekko/SampleTest.java"
        _write(pekko / scala_test, 'class SampleSpec {\n  "A" must { "work" in {} }\n}\n')
        _write(pekko / java_test, "public class SampleTest {\n  @Test public void ok() {}\n}\n")
        head = make_repo(pekko, "baseline")

        bfile = write_baseline(
            root / "baseline.env",
            (
                f"PEKKO_BASELINE_TAG={CURRENT}\n"
                f"PEKKO_BASELINE_COMMIT={head}\n"
                f"PEKKO_HISTORICAL_BASELINES={OLD}:{'b' * 40}\n"
            ),
        )
        ledger_full = _write(
            root / "full.yaml",
            (f"nodes:\n- id: {scala_test}\n  status: unported\n- id: {java_test}\n  status: unported\n"),
        )
        ledger_omitted = _write(root / "omitted.yaml", (f"nodes:\n- id: {scala_test}\n  status: unported\n"))

        def run_with_env(extra_env: dict[str, str], *args: str) -> subprocess.CompletedProcess:
            env = {**os.environ, "PEKKO_BASELINE_FILE": str(bfile), **extra_env}
            return subprocess.run(
                [sys.executable, str(TOOLS / "pekko_baseline.py"), *args],
                cwd=str(root),
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )

        ok_cov = run_with_env({}, "check-coverage", "--ledger", str(ledger_full), "--pekko", str(pekko))
        assert ok_cov.returncode == 0, (ok_cov.stdout, ok_cov.stderr)
        assert "reverse_coverage: OK" in ok_cov.stdout, ok_cov.stdout

        red_cov = run_with_env({}, "check-coverage", "--ledger", str(ledger_omitted), "--pekko", str(pekko))
        assert red_cov.returncode == 1, (red_cov.stdout, red_cov.stderr)
        assert java_test in red_cov.stderr, red_cov.stderr

        # 明示指定した --modules に存在しないモジュールが含まれる場合は黙ってスキップせず失敗する
        bad_mod = run_with_env(
            {}, "check-coverage", "--ledger", str(ledger_full), "--pekko", str(pekko), "--modules", "no-such-module"
        )
        assert bad_mod.returncode == 1, (bad_mod.stdout, bad_mod.stderr)
        assert "no-such-module" in bad_mod.stderr, bad_mod.stderr

        red_ledger = run_with_env({}, "check-ledger", "--ledger", str(ledger_omitted), "--pekko", str(pekko))
        assert red_ledger.returncode == 1, (red_ledger.stdout, red_ledger.stderr)
        assert java_test in red_ledger.stderr, red_ledger.stderr

        # Pekko 不在環境（--pekko 省略、PEKKO_ORIGINAL_ROOT 不在）では逆方向網羅検査で落ちない
        absent_res = run_with_env(
            {"PEKKO_ORIGINAL_ROOT": str(root / "no-such-pekko")}, "check-ledger", "--ledger", str(ledger_omitted)
        )
        assert absent_res.returncode == 0, (absent_res.stdout, absent_res.stderr)

        # --pekko 省略時に汚れた pekko/ があっても catch-and-skip で落ちない
        (pekko / "dirty.txt").write_text("dirty", encoding="utf-8")
        dirty_res = run_with_env({"PEKKO_ORIGINAL_ROOT": str(pekko)}, "check-ledger", "--ledger", str(ledger_omitted))
        assert dirty_res.returncode == 0, (dirty_res.stdout, dirty_res.stderr)


def main() -> int:
    tests = [
        test_outside_cases,
        test_read_scala_cases_keeps_cases_under_consecutive_headings,
        test_check_node_allows_do_not_port_and_unstarted_unported_with_null_counts,
        test_not_counted_reason_accepts_backticked_existing_doc,
        test_check_node_rejects_missing_main_file_null_ported_and_null_total_with_outside,
        test_check_node_rejects_invalid_not_counted_reasons,
        test_check_node_normalizes_carried_and_outside_paths,
        test_check_node_checks_each_outside_file_against_its_own_crate,
        test_rust_parser_handles_block_comments_attrs_char_literals_and_modules,
        test_module_map_looks_beside_a_file_loaded_by_a_path_attribute,
        test_comment_attribution_preserves_section_heading_and_rejects_ambiguous_bare_quote,
        test_scala_parser_handles_inline_braces_interpolated_duplicates_helpers_and_headingless,
        test_check_node_rejects_category_overlap_and_non_list_when_unported,
        test_check_node_rejects_outside_duplicate_after_canonicalization,
        test_open_difference_issues_reads_only_the_issue_column,
        test_open_difference_issues_recognizes_english_temporary_category,
        test_check_node_rejects_headingless_original_with_outside,
        test_load_reads_current_and_historical,
        test_load_rejects_malformed_files,
        test_source_tag_accepts_only_the_current_commit,
        test_source_tag_rejects_local_changes_and_keeps_them,
        test_source_tag_rejects_a_source_git_cannot_inspect,
        test_source_root_follows_pekko_original_root,
        test_source_tag_rejects_missing_and_nested_directories,
        test_check_nodes_rules,
        test_summarize_separates_current_from_unverified,
        test_find_stale_refs_allows_only_history_directory_paths,
        test_real_baseline_file_ledger_and_active_paths,
        test_issue_414_unlisted_v200_specs_registered_in_ledger,
        test_issue_556_unlisted_28_specs_registered_in_ledger,
        test_find_unlisted_source_tests_detects_omitted_file_and_ignores_fixtures,
        test_check_ledger_and_check_coverage_cli_behavior,
    ]
    failures = 0
    for test in tests:
        try:
            test()
        except Exception:
            failures += 1
            print(f"FAIL {test.__name__}:")
            traceback.print_exc()
        else:
            print(f"ok   {test.__name__}")
    print(f"{len(tests) - failures} passed, {failures} failed")
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
