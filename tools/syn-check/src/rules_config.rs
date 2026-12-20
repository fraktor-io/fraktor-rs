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
  /// above them. Every ancestor of each canonical root counts, however deep it is.
  pub(crate) fn load(roots: &[PathBuf], explicit: Option<&Path>) -> Result<Self, RunError> {
    let mut checkout = None;
    for root in roots {
      let absolute = cohesion::canonical(root)?;
      checkout = absolute.ancestors().map(|dir| dir.join(LEDGER)).find(|ledger| ledger.is_file());
      if checkout.is_some() {
        break;
      }
    }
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
