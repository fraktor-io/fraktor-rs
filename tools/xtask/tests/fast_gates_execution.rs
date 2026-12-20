// SPDX-License-Identifier: Apache-2.0
//! Run the actual fast gates and their task runner, with recorded commands instead of CI workloads.
use std::{
  env, fs,
  os::unix::fs::symlink,
  path::{Path, PathBuf},
  process::Command,
};

use tempfile::tempdir;
use workflow_verify::xtask_cli;

const SCRIPT: &str = include_str!("../../../scripts/check_fast_gates.sh");
const GATE: &str = "scripts/check_mbt_gate.py";

fn executable(name: &str) -> PathBuf {
  env::split_paths(&env::var_os("PATH").unwrap()).map(|dir| dir.join(name)).find(|p| p.is_file()).unwrap()
}

fn aislop_diff(root: &Path) {
  let git = |args: &[&str]| {
    let out = Command::new("git")
      .args(["-c", "user.name=Test", "-c", "user.email=test@example.invalid", "-c", "commit.gpgsign=false"])
      .args(args)
      .current_dir(root)
      .output()
      .unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
  };
  fs::create_dir_all(root.join("docs/design")).unwrap();
  fs::write(root.join("docs/design/issue-206-file-origin.tsv"), "path\torigin\n").unwrap();
  fs::write(root.join(".gitignore"), "/bin/\n/calls\n/pekko/\n").unwrap();
  git(&["init", "-q", "-b", "main"]);
  git(&["add", "."]);
  git(&["commit", "-qm", "fixture"]);
  fs::create_dir(root.join(".aislop")).unwrap();
  fs::write(root.join(".aislop/config.json"), "{}\n").unwrap();
}

fn setup(root: &Path) {
  let bin = root.join("bin");
  fs::create_dir(&bin).unwrap();
  fs::create_dir(root.join("node_modules")).unwrap();
  fs::create_dir_all(root.join("pekko/.git")).unwrap();
  fs::create_dir(root.join("scripts")).unwrap();
  let selector = "scripts/select_fast_gates.py";
  symlink(Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").join(selector), root.join(selector)).unwrap();
  fs::write(root.join("scripts/check_fast_gates.sh"), SCRIPT).unwrap();
  fs::write(
    root.join("scripts/run_fast_gates_parallel.py"),
    include_str!("../../../scripts/run_fast_gates_parallel.py"),
  )
  .unwrap();
  let compiled = Command::new("rustc")
    .args(["--edition=2021", "-Ccodegen-units=1", "tests/fast_gates/recorder.rs", "-o"])
    .arg(bin.join("python3"))
    .output()
    .unwrap();
  assert!(compiled.status.success(), "{}", String::from_utf8_lossy(&compiled.stderr));
  for tool in ["cargo", "npm", "uv", "makers"] {
    symlink("python3", bin.join(tool)).unwrap();
  }
  for tool in ["dirname", "mktemp", "rm", "git"] {
    symlink(executable(tool), bin.join(tool)).unwrap();
  }
  aislop_diff(root);
}

fn run(root: &Path, args: &[&str], fail: &str, exit: i32) -> Vec<String> {
  fs::write(root.join("calls"), "").unwrap();
  let output = Command::new("/bin/bash")
    .arg("scripts/check_fast_gates.sh")
    .args(args)
    .current_dir(root)
    .env_clear()
    .env("PATH", root.join("bin"))
    .env("REAL_PYTHON", executable("python3"))
    .env("GITHUB_ACTIONS", if args.is_empty() { "false" } else { "true" })
    .env("FAST_GATES_JOBS", "1")
    .env("FAIL_CALL", fail)
    .output()
    .unwrap();
  let err = String::from_utf8_lossy(&output.stderr);
  assert_eq!(output.status.code(), Some(exit), "{args:?} {fail}: {err}");
  if exit == 2 {
    assert!(err.contains("'uv' is required"), "{err}");
  } else if exit == 1 {
    let label = fail.split_once(GATE).unwrap().1.replace('\t', " ");
    assert!(err.contains(&format!("fast gates failed (1): {GATE}{label}\n")), "{err}");
  }
  fs::read_to_string(root.join("calls")).unwrap().lines().map(String::from).collect()
}

fn check_modes(root: &Path, args: &[&str], interpreter: &str) {
  let every = format!("{interpreter}\t{GATE}");
  let io = format!("{every}\t--io-adaptor");
  for (fail, exit) in [("", 0), (every.as_str(), 1), (io.as_str(), 1)] {
    let calls = run(root, args, fail, exit);
    let mbt: Vec<_> = calls.iter().filter(|line| line.contains(GATE)).collect();
    assert_eq!(mbt, [&every, &io], "{args:?} {fail}: {calls:?}");
    if args.is_empty() && exit == 0 {
      assert!(calls.iter().any(|c| c == "python3\tscripts/check_public_hygiene.py"));
      assert!(calls.iter().any(|c| c == "npm\trun\tcheck:aislop"));
      assert!(!calls.iter().any(|c| c.starts_with("uv\t")));
    }
  }
}

#[test]
fn both_modes_run_once_and_propagate_each_failure() {
  let dir = tempdir().unwrap();
  let root = dir.path();
  setup(root);
  let paths = ["--docs-only", "--skip-aislop"];
  for arg in paths {
    check_modes(root, &[arg], "uv\trun\tpython3");
  }
  fs::remove_file(root.join("bin/uv")).unwrap();
  for arg in paths {
    let calls = run(root, &[arg], "", 2);
    assert!(!calls.iter().any(|c| c.contains(GATE)), "{calls:?}");
  }
  check_modes(root, &[], "python3");
}

#[path = "fast_gates/fixture.rs"]
mod fixture;
#[path = "fast_gates/selection.rs"]
mod selection;

// Exercise check_pr.sh with the same committed Python-only diff on either side of #1847.
fn oversized_python(before: bool) {
  let mut db = fixture::Repo::new();
  let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
  for file in ["syn_check.sh", "select_rust_scope.py", "select_check_pr_jobs.py", "select_formal_targets.py"] {
    let path = format!("scripts/{file}");
    fs::copy(root.join(&path), db.root().join(path)).unwrap();
  }
  let mut script = include_str!("../../../scripts/check_pr.sh").to_owned();
  if before {
    let stage = script.find("stage \"fast gates\"").unwrap();
    let branch = stage + script[stage..].find("\nelse\n").unwrap() + 1;
    script.insert_str(
      branch,
      concat!(
        "elif [ -z \"$scope\" ] || [ \"$scope\" = syn-check ]; then\n",
        "  FAST_GATES_SKIPPED_REPORT=\"$skipped_report\" bash scripts/check_fast_gates.sh --skip-aislop\n"
      ),
    );
  }
  db.write("scripts/check_pr.sh", &script);
  db.git(&["rm", "-q", "scripts/run_fast_gates_parallel.py", "crates/a/src/lib.rs"]);
  fs::create_dir_all(db.root().join("crates/demo")).unwrap();
  db.write("pekko/.git", "");
  for name in ["bash", "node"] {
    fs::remove_file(db.file(&format!("bin/{name}"))).unwrap();
  }
  fs::rename(db.file("bin/npm"), db.file("bin/scan-aislop")).unwrap();
  db.write("package.json", r#"{"scripts":{"check:aislop":"scan-aislop"}}"#);
  let logs = db.file("logs");
  db.command
    .env("TEST_XTASK", xtask_cli().get_program())
    .env("TEST_AISLOP", root.join("node_modules/aislop/dist/cli.js"))
    .env("PYTHONPATH", root.join("scripts"))
    .env("FRAKTOR_CHECK_PR_LOG_DIR", logs);
  db.base();
  db.write("scripts/oversized.py", &"x = 1\n".repeat(445));
  db.commit();

  let (out, log) = db.run_script("scripts/check_pr.sh", &[], 60.0);
  let output = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
  let gates = if before { "ledger" } else { r#""ledger aislop""# };
  let call = format!("cargo run --locked -j2 --manifest-path tools/xtask/Cargo.toml -p xtask -- check-workflows --if-needed --gates {gates}");
  eprintln!("pre-1847={before} status={}\n{log}\n{output}", out.status);
  assert_eq!(log.lines().filter(|line| *line == call).count(), 1, "{log}\n{output}");
  assert_eq!(log.lines().filter(|line| *line == "scan-aislop").count(), usize::from(!before), "{log}\n{output}");
  if before {
    assert_eq!(out.status.code(), Some(0), "{output}");
    assert!(!output.contains("complexity/file-too-large"), "{output}");
  } else {
    assert_eq!(out.status.code(), Some(1), "{output}");
    assert!(output.contains("scripts/oversized.py:0  code-quality  complexity/file-too-large"), "{output}");
  }
}

#[test]
fn oversized_python_fails_current_check_pr_and_passes_pre_1847() {
  oversized_python(false);
  oversized_python(true);
}

fn replay_execution(ignore_failure: bool) -> Result<(), (usize, &'static str, bool, bool)> {
  let trace: serde_json::Value = serde_json::from_str(include_str!("fast_gate_execution.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 5);
  for (step, state) in states.iter().enumerate() {
    let mut db = fixture::Repo::new();
    let scenario = state["scenario"].as_str().unwrap();
    if scenario == "regular" {
      db.command.env_remove("GITHUB_ACTIONS").env("CI", "true");
    } else if scenario != "parallel-failure" {
      db.command.env("GITHUB_ACTIONS", "true");
    }
    if scenario.starts_with("docs") {
      db.command.env("TEST_XTASK", xtask_cli().get_program());
    }
    match scenario {
      | "paused-ci" => fs::write(db.file("pause"), r#"{"active":true}"#).unwrap(),
      | "parallel-failure" => {
        db.command.env("FAST_GATES_JOBS", "4");
        if !ignore_failure {
          db.command.env("FAIL_CALL", fixture::HYGIENE);
        }
      },
      | "docs-failure" => {
        db.command.env("FAIL_CALL", fixture::PUBLIC);
      },
      | "regular" => db.write("pekko/.git", ""),
      | "docs" => (),
      | _ => panic!("{scenario}"),
    }
    let args: &[&str] = if scenario.starts_with("docs") { &["--docs-only"] } else { &["--all", "--skip-aislop"] };
    let (out, log) = db.run(args);
    let err = String::from_utf8_lossy(&out.stderr);
    if scenario == "parallel-failure" {
      eprintln!("parallel failure injected={} status={}\n{err}", !ignore_failure, out.status);
    }
    let accepted = match out.status.code() {
      | Some(0) => true,
      | Some(1) => false,
      | code => panic!("{scenario}: {code:?} {err}"),
    };
    for (field, actual) in [("started", !log.is_empty()), ("accepted", accepted)] {
      let expected = state[field].as_bool().unwrap();
      if actual != expected {
        return Err((step, field, expected, actual));
      }
    }
    match scenario {
      | "paused-ci" => assert!(err.contains("停止中"), "{err}"),
      | "parallel-failure" => {
        assert!(err.contains("[FAIL] (hygiene) scripts/check_src_hygiene.py (exit=7"), "{err}");
        assert!(err.contains("gate-stdout-marker"), "missing child stdout: {err}");
        assert!(err.contains("gate-stderr-marker"), "missing child stderr: {err}");
        for (_, call) in &fixture::GATES[..5] {
          fixture::require_call(&log, call);
        }
      },
      | "docs-failure" => assert!(err.contains("gate-stderr-marker"), "{err}"),
      | "regular" => {
        assert_eq!(log.lines().next(), Some("uv run python3 -c pass"), "first command after the pause guard");
        assert!(String::from_utf8_lossy(&out.stdout).contains("==> [1/5]"));
      },
      | _ => (),
    }
    if scenario.starts_with("docs") {
      let docs = "cargo run --locked -j2 --manifest-path tools/xtask/Cargo.toml -p xtask -- check-workflows --if-needed --gates docs";
      assert_eq!(log.lines().filter(|line| *line == docs).count(), 1);
    }
  }
  Ok(())
}

#[test]
fn gate_execution() {
  assert_eq!(replay_execution(false), Ok(()));
}

#[test]
fn rejects_lost_gate_failure() {
  assert_eq!(replay_execution(true), Err((1, "accepted", false, true)));
}
