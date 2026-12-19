// SPDX-License-Identifier: Apache-2.0
use std::{
  fs, io,
  num::NonZeroUsize,
  path::{Path, PathBuf},
};

use complexity_domain::{Finding, LedgerSource, Severity, classify, ledger_source};
use serde::Deserialize;

use crate::{
  cohesion,
  metrics::{Scope, analyze_parsed},
  position::Position,
  remediation::Remediation,
  report::Report,
  run_error::RunError,
  source_file::SourceFile,
  violation::Violation,
};

pub(crate) const ID: &str = "function-complexity";
pub(crate) const HELP: &str = "Extract independent decisions into named functions or use early returns to reduce nesting; rerun the structural check.";
const LEDGER: &str = "tools/syn-check/rules.json";
// The base checker of a change judges the candidate checkout with the rules it was built with (#1873).
const BUILT_IN: &str = include_str!("../../rules.json");

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum ConfiguredSeverity {
  Warn,
  Error,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MetricPolicy {
  limit: NonZeroUsize,
  severity: ConfiguredSeverity,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Policy {
  cyclomatic: MetricPolicy,
  cognitive: MetricPolicy,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TypeFileNamePolicy {
  #[serde(rename = "severity")]
  _severity: ConfiguredSeverity,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Ledger {
  #[serde(rename = "function-complexity")]
  complexity: Policy,
  #[serde(rename = "type-file-name", default)]
  _type_file_name: Option<TypeFileNamePolicy>,
}

impl Policy {
  /// Read the built-in rules.json, or `explicit` for scanned paths with no rules.json of a checkout
  /// above them. Every ancestor of each canonical path counts, however deep the path is.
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
    let data: Ledger = serde_json::from_slice(&bytes)
      .map_err(|error| RunError::Io(ledger, io::Error::new(io::ErrorKind::InvalidData, error)))?;
    Ok(data.complexity)
  }

  pub(crate) fn check(&self, file: &SourceFile, report: &mut Report) {
    let path = checkout_relative(file.path());
    for function in analyze_parsed(file, path).into_iter().filter(|function| function.scope == Scope::Prod) {
      let values =
        [("cyclomatic", function.cyclomatic, &self.cyclomatic), ("cognitive", function.cognitive, &self.cognitive)];
      for (metric, score, policy) in values {
        let severity = match policy.severity {
          | ConfiguredSeverity::Warn => Severity::Warn,
          | ConfiguredSeverity::Error => Severity::Error,
        };
        let findings = match classify(score, policy.limit.get(), severity) {
          | Finding::WithinLimit => continue,
          | Finding::Warning => &mut report.warnings,
          | Finding::Error => &mut report.violations,
        };
        findings.push(Violation {
          rule: ID.to_string(),
          path: path.to_path_buf(),
          position: Position::new(function.line, 1),
          message: format!("{} {metric} {score}, limit {}", function.function, policy.limit),
          help: Remediation::from_non_empty(HELP),
        });
      }
    }
  }
}

fn checkout_relative(path: &Path) -> &Path {
  if path.is_relative() {
    return path;
  }
  let checkout = path.ancestors().find(|dir| dir.join(".git").exists() || dir.join("tools/syn-check").is_dir());
  let anchor =
    path.ancestors().find(|dir| dir.ends_with("crates") || dir.ends_with("tools") || dir.ends_with("examples"));
  checkout.or_else(|| anchor.and_then(Path::parent)).and_then(|dir| path.strip_prefix(dir).ok()).unwrap_or(path)
}
