// SPDX-License-Identifier: Apache-2.0
use std::fs;

use serde_json::Value;
use workflows_domain::{contract::CI_SUCCESS_APP_ID, pinned};

/// `xtask protection-pin <file>`: reads main's required_status_checks as GitHub returns them and
/// accepts them only when CI Success alone is required, pinned to its App (#1269, G5).
pub fn execute(args: &[String]) -> Result<(), String> {
  let [file] = args else { return Err("usage: xtask protection-pin <required_status_checks.json>".into()) };
  let text = fs::read_to_string(file).map_err(|e| format!("{file}: {e}"))?;
  let body: Value = serde_json::from_str(&text).map_err(|e| format!("{file}: {e}"))?;
  let checks = body["checks"].as_array().ok_or("CI Success pin: the JSON has no checks")?;
  let contexts = body["contexts"].as_array();
  let only = matches!(checks.as_slice(), [check] if check["context"] == "CI Success")
    && contexts.is_none_or(|c| matches!(c.as_slice(), [only] if only == "CI Success"));
  let app = checks.first().and_then(|c| c["app_id"].as_i64());
  if pinned(only, app) {
    println!("pinned");
    return Ok(());
  }
  let found = checks.iter().map(|c| format!("{} (app_id {})", c["context"], c["app_id"])).collect::<Vec<_>>().join(", ");
  Err(format!("CI Success must be the only required check, pinned to app {CI_SUCCESS_APP_ID}; found {found}"))
}
