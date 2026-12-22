// SPDX-License-Identifier: Apache-2.0
//! The ledger tools run the xtask binary from a path no cargo command of the fast gates writes,
//! so a gate task that builds or tests xtask in the parallel phase cannot replace it under a
//! running caller (#1183).

use std::{fs, path::Path};

const EXEC_PREFIX: &str = "_XTASK = Path(__file__).resolve().parents[2] / \"";

/// What is wrong with how `script` installs the binary that `python` runs.
fn problems(script: &str, python: &str) -> Vec<String> {
  let Some(exec) = python.lines().find_map(|l| l.strip_prefix(EXEC_PREFIX)?.strip_suffix('"')) else {
    return vec!["ledger_scala_cases.py names no _XTASK path".to_owned()];
  };
  let mut problems = vec![];
  if exec.split('/').any(|part| matches!(part, "debug" | "release")) {
    problems.push(format!("{exec} is a path cargo writes, so a parallel gate task can replace it under a caller"));
  }
  let parallel = script.find("fast-gates-run").unwrap_or(script.len());
  let serial = script[..parallel].replace("\\\n", " ");
  let installs = exec.strip_suffix("/bin/xtask").is_some_and(|root| {
    serial.lines().any(|l| l.trim_start().starts_with("cargo install ") && l.contains(&format!("--root {root} ")))
  });
  if !installs {
    problems.push(format!("check_fast_gates.sh does not install the binary at {exec} before the parallel phase"));
  }
  problems
}

fn repo_file(path: &str) -> String {
  fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").join(path)).unwrap()
}

#[test]
fn the_ledger_tools_run_a_binary_no_gate_task_rewrites() {
  let (script, python) = (repo_file("scripts/check_fast_gates.sh"), repo_file("ledger/tools/ledger_scala_cases.py"));
  assert_eq!(problems(&script, &python), Vec::<String>::new());
}

#[test]
fn running_the_binary_cargo_builds_is_rejected() {
  let python = format!("{EXEC_PREFIX}tools/xtask/target/debug/xtask\"\n");
  let script = "cargo build --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin xtask\ncargo run --locked \
                --manifest-path tools/xtask/Cargo.toml -p xtask -- fast-gates-run\n";
  assert_eq!(
    problems(script, &python),
    vec![
      "tools/xtask/target/debug/xtask is a path cargo writes, so a parallel gate task can replace it under a caller",
      "check_fast_gates.sh does not install the binary at tools/xtask/target/debug/xtask before the parallel phase",
    ]
  );
}
