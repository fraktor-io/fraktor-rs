use std::{
  fs, io,
  path::{Path, PathBuf},
};

use complexity_domain::{LedgerSource, ledger_source};
use serde::Deserialize;

use crate::{
  cohesion,
  rules::{function_complexity::Policy as ComplexityPolicy, type_per_file::TypeFileNamePolicy},
  run_error::RunError,
};

const LEDGER: &str = "tools/syn-check/rules.json";
const BUILT_IN: &str = include_str!("../rules.json");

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
  /// Read the built-in rules.json, or `explicit` for scanned paths with no rules.json of a checkout
  /// above them. When `explicit` is `None`, the built-in rules.json is always used without probing
  /// scanned paths for a checkout ledger.
  pub(crate) fn load(roots: &[PathBuf], files: &[PathBuf], explicit: Option<&Path>) -> Result<Self, RunError> {
    let checkout = match explicit {
      | Some(_) => cohesion::checkout_file(roots, files, LEDGER)?,
      | None => None,
    };
    let (ledger, bytes) = match (ledger_source(explicit.is_some(), checkout.is_some()), explicit, checkout) {
      | (LedgerSource::Explicit, Some(path), _) => {
        (path.to_path_buf(), fs::read(path).map_err(|error| RunError::Io(path.to_path_buf(), error))?)
      },
      | (LedgerSource::Refused, _, Some(ledger)) => {
        return Err(RunError::Io(
          ledger,
          io::Error::new(
            io::ErrorKind::InvalidInput,
            "--ledger is refused inside a checkout that has its own rules.json; the built-in rules.json judges it",
          ),
        ));
      },
      | _ => (PathBuf::from(format!("{LEDGER} (built in)")), BUILT_IN.as_bytes().to_vec()),
    };
    serde_json::from_slice(&bytes)
      .map_err(|error| RunError::Io(ledger, io::Error::new(io::ErrorKind::InvalidData, error)))
  }
}
