// SPDX-License-Identifier: Apache-2.0
//! `xtask public-api-coverage [--root DIR] [--inventory]` (#1909, #1741).
//!
//! Compares the Rust public API AST inventory against `docs/verification/public-api-coverage.tsv`
//! and `docs/verification/public-api-evidence.json`, memoizing `.qnt`/`.rs`/`.lean`/replay reads
//! and verifying all unique MBT registrations in one batched in-process `trace-read` pass.
mod evidence;
mod inventory;
pub(crate) mod lean_scan;
mod ledger;
mod mbt_check;
mod quint_scan;
mod rust_scan;

use std::{
  env,
  path::{Path, PathBuf},
};

use public_api_coverage_domain::{gate_verdict, GateCounts, GateOutcome};

use crate::workspace_crates::load_product_crates;

use self::{
  evidence::check_evidence,
  inventory::collect_inventory,
  ledger::{check_entries, load_ledger, load_profiles, AXES},
};

struct CliArgs {
  root: PathBuf,
  inventory: bool,
}

fn parse_args(args: &[String]) -> Result<CliArgs, String> {
  let mut root: Option<PathBuf> = None;
  let mut inventory = false;
  let mut iter = args.iter();
  while let Some(arg) = iter.next() {
    match arg.as_str() {
      | "--root" => {
        let Some(value) = iter.next() else {
          return Err("public API coverage: --root requires a directory path".into());
        };
        root = Some(PathBuf::from(value));
      },
      | "--inventory" => inventory = true,
      | other => return Err(format!("public API coverage: unknown argument `{other}`")),
    }
  }
  let root = match root {
    | Some(path) => path,
    | None => env::current_dir().map_err(|e| format!("public API coverage: {e}"))?,
  };
  let root = root.canonicalize().map_err(|e| format!("public API coverage: {}: {e}", root.display()))?;
  Ok(CliArgs { root, inventory })
}

fn count_violation_categories(errors: &[String]) -> GateCounts {
  let mut counts = GateCounts::default();
  for err in errors {
    if err.starts_with("[UNREGISTERED_API]") {
      counts.unregistered += 1;
    } else if err.starts_with("[STALE_API]") {
      counts.stale += 1;
    } else if err.starts_with("[UNKNOWN_PROFILE]") {
      counts.unknown_profile += 1;
    } else if err.starts_with("[INVALID_EXCLUSION]") {
      counts.invalid_exclusion += 1;
    } else if err.starts_with("[INVALID_PROFILE]") {
      counts.invalid_profile += 1;
    } else if err.starts_with("[UNUSED_PROFILE]") {
      counts.unused_profile += 1;
    } else {
      counts.broken_evidence += 1;
    }
  }
  counts
}

fn run_check(root: &Path, dump_inventory: bool) -> Result<(), String> {
  let product_crates = load_product_crates(root).map_err(|e| format!("public API coverage: {e}"))?;
  let inventory = collect_inventory(root, &product_crates).map_err(|e| format!("public API coverage: {e}"))?;
  if dump_inventory {
    let json = serde_json::to_string_pretty(&inventory).map_err(|e| format!("public API coverage: {e}"))?;
    println!("{json}");
    return Ok(());
  }
  let mut errors = Vec::new();
  let rows = load_ledger(root).map_err(|e| format!("public API coverage: {e}"))?;
  let profiles = load_profiles(root, &mut errors).map_err(|e| format!("public API coverage: {e}"))?;
  let counts =
    check_entries(root, &inventory, &rows, &profiles, &mut errors).map_err(|e| format!("public API coverage: {e}"))?;
  let batch = check_evidence(root, &product_crates, &rows, &profiles, &mut errors);

  let verified = counts.get("verified").copied().unwrap_or(0);
  let summary = AXES
    .iter()
    .map(|axis| format!("{axis}={}", counts.get(*axis).copied().unwrap_or(0)))
    .collect::<Vec<_>>()
    .join(", ");
  let violation_label =
    if errors.is_empty() { "0 violations".to_owned() } else { format!("{} violation(s)", errors.len()) };
  println!(
    "public API coverage: {} API entries, {verified} with evidence ({summary}), {} MBT trace-read ({} cached), {violation_label}",
    inventory.len(),
    batch.evaluated,
    batch.reused,
  );
  for error in &errors {
    eprintln!("{error}");
  }
  if gate_verdict(count_violation_categories(&errors)) == GateOutcome::Fail {
    return Err(format!("public API coverage: {} violation(s)", errors.len()));
  }
  let extra = counts
    .iter()
    .filter(|(key, _)| key.as_str() != "verified" && !AXES.contains(&key.as_str()))
    .map(|(key, val)| format!("{key}={val}"))
    .collect::<Vec<_>>()
    .join(", ");
  println!("  {extra}");
  Ok(())
}

pub(super) fn execute(args: &[String]) -> Result<(), String> {
  let parsed = parse_args(args)?;
  run_check(&parsed.root, parsed.inventory)
}
