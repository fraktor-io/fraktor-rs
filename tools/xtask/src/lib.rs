// SPDX-License-Identifier: Apache-2.0
//! What the replays of the repository tools share.

pub mod quint_content;
#[path = "../xtask/src/workspace_crates.rs"]
pub mod workspace_crates;

use std::{collections::BTreeMap, path::PathBuf, process::Command, sync::OnceLock};

use serde_json::{json, Value};

/// Build and return a command targeting the `xtask` CLI binary in this workspace.
pub fn xtask_cli() -> Command {
  static BIN: OnceLock<PathBuf> = OnceLock::new();
  Command::new(BIN.get_or_init(|| {
    let result = match Command::new(env!("CARGO"))
      .current_dir(env!("CARGO_MANIFEST_DIR"))
      .args(["build", "--locked", "-p", "xtask", "--bin", "xtask", "--message-format=json"])
      .output()
    {
      | Ok(output) => output,
      | Err(err) => panic!("failed to invoke cargo build for xtask: {err}"),
    };
    assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
    let stdout = match String::from_utf8(result.stdout) {
      | Ok(text) => text,
      | Err(err) => panic!("cargo build output was not valid UTF-8: {err}"),
    };
    match stdout
      .lines()
      .filter_map(|l| serde_json::from_str::<Value>(l).ok())
      .find_map(|v| v["executable"].as_str().map(PathBuf::from))
    {
      | Some(path) => path,
      | None => panic!("cargo build JSON output did not report an xtask executable path"),
    }
  }))
}

/// The names that `xtask matrix-plan` gives a shard of `check-tools`: its steps, and the test
/// targets of the step that every shard runs, which start with `--`.
pub fn tools_names() -> &'static [String] {
  static NAMES: OnceLock<Vec<String>> = OnceLock::new();
  NAMES.get_or_init(|| {
    let mut command = xtask_cli();
    command.current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/../..")).args([
      "matrix-plan",
      "--github-output",
      "/dev/null",
    ]);
    for variable in ["CHECK_TESTS_WORKSPACE_SHARDS", "CHECK_TOOLS_SHARDS", "ITF_MBT_SHARDS"] {
      command.env_remove(variable);
    }
    let ran = match command.output() {
      | Ok(output) => output,
      | Err(error) => panic!("failed to start xtask matrix-plan: {error}"),
    };
    assert!(ran.status.success(), "{}", String::from_utf8_lossy(&ran.stderr));
    let text = String::from_utf8_lossy(&ran.stdout);
    let owners = text.lines().find_map(|line| line.strip_prefix("check-tools-owners="));
    match owners.map(serde_json::from_str::<BTreeMap<String, u32>>) {
      | Some(Ok(owners)) => owners.into_keys().collect(),
      | other => panic!("xtask matrix-plan gave no check-tools-owners: {other:?}"),
    }
  })
}

/// The steps context of a shard of `check-tools` that ran everything `owners` give it.
pub fn tools_outcomes(owners: &BTreeMap<String, u32>, shard: u32) -> Value {
  let own = owners.iter().filter(|(_, owner)| **owner == shard).map(|(name, _)| name);
  let (parts, steps): (Vec<_>, Vec<_>) = own.partition(|name| name.starts_with("--"));
  let mut outcomes = json!({
    "Workflow": {"outcome": "success", "outputs": {"parts": json!(parts).to_string()}},
    "Replays": {"outcome": "success"}
  });
  for step in steps {
    outcomes[step] = json!({"outcome": "success"});
  }
  outcomes
}

/// The command that plays the release path on `lib-release.yml`, with `fault` in it unless that is
/// empty.
pub fn release_path(fault: &str) -> Command {
  let mut command = Command::new("python3");
  command.current_dir(env!("CARGO_MANIFEST_DIR")).args(["observe.py", fault]);
  command
}
