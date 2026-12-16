// SPDX-License-Identifier: Apache-2.0
//! Offline observations of the Python workflows for comparison with Quint.

use std::process::Command;

use serde_json::Value;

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
