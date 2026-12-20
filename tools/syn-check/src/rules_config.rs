use std::{env, fs, io, path::PathBuf};

use serde::Deserialize;

use crate::{
  rules::{function_complexity::Policy as ComplexityPolicy, type_per_file::TypeFileNamePolicy},
  run_error::RunError,
};

/// The configured policy for rules whose severity comes from `rules.json`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RulesConfig {
  #[serde(rename = "function-complexity")]
  pub(crate) function_complexity: ComplexityPolicy,
  #[serde(rename = "type-file-name")]
  pub(crate) type_file_name: TypeFileNamePolicy,
}

impl RulesConfig {
  pub(crate) fn load() -> Result<Self, RunError> {
    let cwd = env::current_dir().map_err(|error| RunError::Io(PathBuf::from("."), error))?;
    let ledger = cwd
      .ancestors()
      .map(|ancestor| ancestor.join("tools/syn-check"))
      .find(|tool_dir| tool_dir.is_dir())
      .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")))
      .join("rules.json");
    let bytes = fs::read(&ledger).map_err(|error| RunError::Io(ledger.clone(), error))?;
    serde_json::from_slice(&bytes)
      .map_err(|error| RunError::Io(ledger, io::Error::new(io::ErrorKind::InvalidData, error)))
  }
}
