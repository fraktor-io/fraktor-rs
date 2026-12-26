//! Static checker for the fraktor-rs structure rules.
//!
//! The checker parses each file once with syn and runs every selected rule on
//! it. It never compiles the code it checks, so it has no type information,
//! does not expand macros, and does not resolve names.

use std::{
  io,
  path::{Path, PathBuf},
  time::Instant,
};

pub mod ast;
mod base_files;
mod cargo_targets;
pub mod check_context;
mod cohesion;
pub mod cohesion_lock;
mod generic_exception_lock;
pub mod layout;
pub mod lock_issues;
pub mod metrics;
pub mod options;
pub mod parse_failure;
mod paths;
pub mod position;
pub mod pub_api;
pub mod remediation;
pub mod report;
pub mod rule;
mod rules;
mod rules_config;
pub mod run_error;
pub mod sink;
pub mod source_file;
mod suppression;
mod time_factor_helpers;
pub mod violation;
pub mod workspace;

pub use time_factor_helpers::non_wall_clock_call_sites;

use check_context::CheckContext;
use cohesion_lock::CohesionLock;
use options::Options;
use parse_failure::ParseFailure;
use remediation::Remediation;
use report::Report;
use rule::Rule;
use rules::function_complexity;
use rules::generic_exception_usage;
use rules::type_per_file;
use rules_config::RulesConfig;
use run_error::RunError;
use sink::Sink;
use suppression::SUPPRESSION_RULE;
use violation::Violation;
use workspace::Workspace;

/// The id of every rule, and whether it runs by default.
pub fn rule_ids() -> Vec<(&'static str, bool)> {
  rules::all()
    .iter()
    .map(|rule| (rule.id(), rule.default_enabled()))
    .chain([(cohesion::ID, true), (function_complexity::ID, true), (type_per_file::TYPE_FILE_NAME_ID, true)])
    .collect()
}

/// The id and default remediation guidance of every rule.
pub fn rule_helps() -> Vec<(&'static str, &'static str)> {
  rules::all()
    .iter()
    .map(|rule| (rule.id(), rule.help()))
    .chain([
      (cohesion::ID, cohesion::HELP),
      (function_complexity::ID, function_complexity::HELP),
      (type_per_file::TYPE_FILE_NAME_ID, type_per_file::TYPE_FILE_NAME_HELP),
    ])
    .collect()
}

/// Resolves the scan roots for `--workspace` from `CargoTargets` (`cargo metadata --no-deps`):
/// every workspace product crate under `crates/`, plus `examples` when present.
pub fn resolve_workspace_roots(dir: &Path) -> Result<Vec<PathBuf>, RunError> {
  let targets = cargo_targets::CargoTargets::read(dir)
    .map_err(|message| RunError::Io(dir.to_path_buf(), io::Error::new(io::ErrorKind::InvalidData, message)))?;
  targets
    .workspace_scan_roots(dir)
    .map_err(|message| RunError::Io(dir.to_path_buf(), io::Error::new(io::ErrorKind::InvalidData, message)))
}

/// Checks every `.rs` file under `roots`.
pub fn run(roots: &[PathBuf], options: &Options) -> Result<Report, RunError> {
  run_with_baseline(roots, options, None)
}

/// Check a separate source tree with its own cohesion locks, or use the workspace ratchet.
pub fn run_with_baseline(roots: &[PathBuf], options: &Options, baseline: Option<&Path>) -> Result<Report, RunError> {
  let lock = baseline.map_or(CohesionLock::Embedded, |path| CohesionLock::External(path.into()));
  run_with_cohesion(roots, options, &lock)
}

/// Run the checker with an explicit source for the package-cohesion lock.
pub fn run_with_cohesion(roots: &[PathBuf], options: &Options, lock: &CohesionLock) -> Result<Report, RunError> {
  run_with_ledger(roots, options, lock, None)
}

/// Run the checker with the built-in rules.json, or with `ledger` outside a checkout that has its own.
pub fn run_with_ledger(
  roots: &[PathBuf],
  options: &Options,
  lock: &CohesionLock,
  ledger: Option<&Path>,
) -> Result<Report, RunError> {
  let started = Instant::now();
  let all = rules::all();
  let known: Vec<_> = all
    .iter()
    .map(|rule| rule.id())
    .chain([cohesion::ID, function_complexity::ID, type_per_file::TYPE_FILE_NAME_ID])
    .collect();
  if let Some(unknown) = options.rules.iter().flatten().find(|id| !known.contains(&id.as_str())) {
    return Err(RunError::UnknownRule(unknown.clone()));
  }
  let selected: Vec<&dyn Rule> = all
    .iter()
    .map(Box::as_ref)
    .filter(|rule| match &options.rules {
      | Some(ids) => ids.iter().any(|id| id == rule.id()),
      | None => rule.default_enabled(),
    })
    .collect();

  if matches!(lock, CohesionLock::Base(_))
    && let Some(file) = roots.iter().find(|root| !root.is_dir())
  {
    return Err(RunError::Io(
      file.clone(),
      io::Error::new(io::ErrorKind::InvalidInput, "--cohesion-base-lock requires directory roots"),
    ));
  }
  let files = Workspace::discover(roots)?;
  let enabled = |rule| options.rules.as_ref().is_none_or(|ids| ids.iter().any(|id| id == rule));
  let complexity_enabled = enabled(function_complexity::ID);
  let type_file_name_enabled = enabled(type_per_file::TYPE_FILE_NAME_ID);
  let config = match (complexity_enabled || type_file_name_enabled)
    .then(|| RulesConfig::load(roots, &files, ledger))
    .transpose()
  {
    | Ok(config) => config,
    | Err(error) => {
      let is_invalid_input =
        |err: &RunError| matches!(err, RunError::Io(_, io_err) if io_err.kind() == io::ErrorKind::InvalidInput);
      if !is_invalid_input(&error)
        && enabled(cohesion::ID)
        && let Err(lock_error) = cohesion::refuse_external_lock(roots, &files, lock)
        && is_invalid_input(&lock_error)
      {
        return Err(lock_error);
      }
      return Err(error);
    },
  };
  let complexity = config.as_ref().filter(|_| complexity_enabled).map(|config| &config.function_complexity);
  let type_file_name = config.as_ref().filter(|_| type_file_name_enabled).map(|config| &config.type_file_name);
  if complexity.is_some() && files.is_empty() {
    return Err(RunError::Io(
      PathBuf::from("."),
      io::Error::new(io::ErrorKind::InvalidInput, "function-complexity did not run: no Rust files discovered"),
    ));
  }
  let workspace = Workspace::new();
  let cx = CheckContext { layout: options.layout, workspace: &workspace };
  let mut report = Report {
    layout: options.layout,
    rules: selected.iter().map(|rule| rule.id()).collect(),
    files_checked: files.len(),
    violations: Vec::new(),
    warnings: Vec::new(),
    parse_failures: Vec::new(),
    elapsed: started.elapsed(),
  };

  if enabled(cohesion::ID) {
    report.rules.push(cohesion::ID);
    report.violations = cohesion::check(roots, &files, lock)?;
  }
  if complexity.is_some() {
    report.rules.push(function_complexity::ID);
  }
  if type_file_name.is_some() {
    report.rules.push(type_per_file::TYPE_FILE_NAME_ID);
  }

  for path in files.iter().cloned() {
    let Some(file) = workspace.source(&path) else {
      report.parse_failures.push(ParseFailure { path, message: "the file cannot be read as UTF-8 text".to_string() });
      continue;
    };
    if let Some(message) = file.parse_error() {
      report.parse_failures.push(ParseFailure { path: path.clone(), message: message.to_string() });
    }
    if let Some(policy) = &complexity {
      policy.check(&file, &mut report);
    }
    if let Some(policy) = &type_file_name {
      policy.check(&file, &mut report);
    }

    for rule in &selected {
      let mut sink = Sink::new();
      rule.check(&file, &cx, &mut sink);
      let default_help = Remediation::from_non_empty(rule.help());
      let findings = if rule.warn_only() { &mut report.warnings } else { &mut report.violations };
      for (position, message, help) in sink.into_findings() {
        findings.push(Violation {
          rule: rule.id().to_string(),
          path: path.clone(),
          position,
          message,
          help: help.unwrap_or_else(|| default_help.clone()),
        });
      }
    }
    for position in suppression::find(&file) {
      report.violations.push(Violation {
        rule: SUPPRESSION_RULE.to_string(),
        path: path.clone(),
        position,
        message: suppression::MESSAGE.to_string(),
        help: Remediation::from_non_empty(suppression::HELP),
      });
    }
  }

  if enabled(generic_exception_usage::ID) {
    generic_exception_lock::check(roots, &files, &mut report)?;
  }

  report
    .violations
    .sort_by(|left, right| (&left.path, left.position, &left.rule).cmp(&(&right.path, right.position, &right.rule)));
  report.elapsed = started.elapsed();
  Ok(report)
}
