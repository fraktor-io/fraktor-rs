// SPDX-License-Identifier: Apache-2.0
//! Offline observations of the Python workflows for comparison with Quint.

pub mod quint_content;
pub mod quint_spec_bounds;
pub mod quint_tool_runs;
#[path = "../xtask/src/workspace_crates.rs"]
pub mod workspace_crates;

use std::{path::PathBuf, process::Command, sync::OnceLock};

use serde_json::Value;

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

/// Run a workflow against scripted GitHub or registry responses.
pub fn observe(workflow: &str, inputs: &Value, fault: &str) -> Vec<Value> {
  let output = Command::new("python3")
    .current_dir(env!("CARGO_MANIFEST_DIR"))
    .args(["observe.py", workflow, &inputs.to_string(), fault])
    .output()
    .expect("start workflow adapter");
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  serde_json::from_slice(&output.stdout).expect("workflow observations")
}
