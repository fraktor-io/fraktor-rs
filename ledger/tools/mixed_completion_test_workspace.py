"""混合ケースの完了判定テストで使う原典、台帳、作業ツリーを組み立てる。"""

import json
import os
import shutil
import subprocess
import sys

import yaml
from verify_red_test import BASELINE_TAG, TOOLS, fixture_env, prepare_baseline_source, write

NODE = "S.scala"
JAVA_NODE = "S.java"
MAIN = "crates/c/tests/s.rs"
CARRIED_FILE = "crates/c/tests/carried.rs"
RESPONSE = ("--response", "response")


def rust_tests(*names, failing=(), ignored=()):
    """原典のケース名を直前の注記に持つ Rust のテスト関数を、rustfmt の形で並べる。"""
    functions = []
    for name in names:
        attributes = "#[test]\n#[ignore]\n" if name in ignored else "#[test]\n"
        body = '{\n    panic!("not yet");\n}' if name in failing else "{}"
        functions.append(f'// "{name}"\n{attributes}fn {name}() {body}\n')
    return "".join(functions)


# クレートのほかのテスト。クレート全体の合格本数は対象行の passing ではない。
UNRELATED = "".join(f"#[test]\nfn unrelated_{i}() {{}}\n" for i in range(3))


# 同じ名前のテストを 2 つのモジュールに置き、2 件目だけを ignored にする（rustfmt の形）。
SAME_NAME_IN_TWO_MODULES = """mod a {
    // "one"
    #[test]
    fn same() {}
}
mod b {
    // "two"
    #[test]
    #[ignore]
    fn same() {}
}
"""
# 引き継ぎの対象ではない、別ファイル側のテスト（項目 7）。
OTHER_TEST = "#[test]\nfn unrelated() {}\n"


def scala(*names):
    return "class S extends PekkoSpec {\n" + "".join(f'  "{name}" in {{ }}\n' for name in names) + "}\n"


def java(count):
    body = "".join(f"  @Test\n  public void case{i}() {{}}\n" for i in range(count))
    return "public class S {\n" + body + "}\n"


def excluded(name):
    return {"name": name, "reason": "fixture", "approved_by": "tester", "approved_at": "2026-11-20"}


def not_built(name):
    return {**excluded(name), "alternative": "type-level check"}


def counts(total, ported, passing):
    return {"total": total, "ported": ported, "passing": passing}


UNFILLED = counts(None, None, None)


def row(status, recorded, *, node_id=NODE, test_file=MAIN, **cases):
    node = {
        "id": node_id,
        "status": status,
        "rust": {"crate": "c", "test_file": test_file},
        "cases": {**recorded, "excluded": [], **cases},
    }
    if status == "green":
        node["verified_against"] = BASELINE_TAG
    return node


def carried(name, rust_test, origin="Old.scala"):
    return {
        "name": name,
        "from": origin,
        "source": "S.scala L2-2",
        "rust_test": rust_test,
        "verified_against": BASELINE_TAG,
        "evidence": "1 passed",
    }


def retired(origin="Old.scala", successor=NODE):
    return {
        "id": origin,
        "cases": {"ported": 1},
        "retired": {"at": "2026-11-20", "reason": "moved", "successor": successor},
    }


class Workspace:
    """一時のリポジトリ。ledger・原典・クレート・応答を持ち、台帳ツールを CLI で走らせる。"""

    def __init__(self, root, *, nodes, tests, originals, retired_rows=()):
        self.root = root
        write(root / "Cargo.toml", '[workspace]\nmembers = ["crates/c"]\nresolver = "2"\n')
        write(root / "crates/c/Cargo.toml", '[package]\nname = "c"\nversion = "0.1.0"\nedition = "2021"\n')
        write(root / "crates/c/src/lib.rs", "\n")
        write(root / "scripts/aislop-check-bootstrap.mjs", "process.exit(0);\n")
        for path, text in tests.items():
            write(root / path, text)
        (root / "pekko").mkdir()
        for name, text in originals.items():
            write(root / "pekko" / name, text)
        baseline = prepare_baseline_source(root)
        self.commit = dict(line.split("=", 1) for line in baseline.read_text(encoding="utf-8").splitlines())[
            "PEKKO_BASELINE_COMMIT"
        ]
        ledger = {"nodes": nodes}
        if retired_rows:
            ledger["retired"] = list(retired_rows)
        self.ledger = root / "ledger/nodes.yaml"
        write(self.ledger, yaml.safe_dump(ledger, sort_keys=False))
        target = nodes[0]
        write(root / "response", f"node: {target['id']}\ncrate: c\ntest_file: {target['rust']['test_file']}\n")
        cargo = root / "bin/cargo"
        write(cargo, '#!/bin/sh\nif [ "$1" = run ]; then exit 0; fi\nexec "$FIXTURE_CARGO" "$@"\n')
        cargo.chmod(0o755)
        self.env = fixture_env(
            PATH=str(cargo.parent) + os.pathsep + os.environ["PATH"],
            FIXTURE_CARGO=shutil.which("cargo"),
            PEKKO_BASELINE_FILE=str(baseline),
            PEKKO_ORIGINAL_ROOT=str(root / "pekko"),
            TAKT_PREVIOUS_RESPONSE_FILE=str(root / "response"),
        )

    def run(self, tool, *args, env=None):
        proc = subprocess.run(
            [sys.executable, str(TOOLS / f"{tool}.py"), *args],
            cwd=self.root,
            env=env or self.env,
            capture_output=True,
            text=True,
        )
        if proc.returncode != 0:
            raise AssertionError(f"{tool} exited {proc.returncode}: {proc.stdout}{proc.stderr}")
        return json.loads(proc.stdout)

    def verify_green(self, test, *args, env=None):
        """verify_green を走らせる。結果を返し、台帳を保存していないことを確かめる。"""
        before = self.ledger.read_bytes()
        result = self.run("verify_green", *args, env=env)
        test.assertEqual(self.ledger.read_bytes(), before, "verify_green must not write the ledger")
        return result
