// SPDX-License-Identifier: Apache-2.0
//! The scripts of the workflow steps that the merge group replays run.

use std::{fs, path::Path};

/// The `run` script of the step `step_name` in `workflow_file`.
pub fn extract_gate_script(workflow_file: &str, step_name: &str) -> String {
  let workflows = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.github/workflows");
  let content = fs::read_to_string(workflows.join(workflow_file)).unwrap();
  let after_run = content.split_once(&format!("- name: {step_name}\n")).unwrap().1.split_once("run: |\n").unwrap().1;
  after_run
    .lines()
    .take_while(|l| l.is_empty() || l.starts_with("          "))
    .map(|l| l.strip_prefix("          ").unwrap_or(""))
    .collect::<Vec<_>>()
    .join("\n")
}
