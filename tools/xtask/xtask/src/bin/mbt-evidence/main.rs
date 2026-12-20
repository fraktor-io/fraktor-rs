// SPDX-License-Identifier: Apache-2.0
//! Runtime MBT trace evidence recorder and verifier CLI (#1982).
//!
//! Usage:
//!   mbt-evidence verify <root> [--evidence <path-or-dir>] <registration.json>...
//!   mbt-evidence record [--evidence <path-or-dir>] (--package <pkg> | --manifest <path>)
//!     --target <target> --test <test> --spec <spec> --steps <u64> [--mode <mode>] [--role <role>]

mod decision;
mod schema;

use decision::evaluate;
use schema::{load_evidence, load_registration, write_evidence_record, EvidenceRecord};
use std::{env, path::PathBuf, process::ExitCode};

const ENV_EVIDENCE_DIR: &str = "FRAKTOR_MBT_EVIDENCE_DIR";
const ENV_EVIDENCE_PATH: &str = "FRAKTOR_MBT_EVIDENCE_PATH";

fn default_evidence_path() -> Result<PathBuf, String> {
  if let Some(dir) = env::var_os(ENV_EVIDENCE_DIR).filter(|v| !v.is_empty()) {
    return Ok(PathBuf::from(dir));
  }
  if let Some(path) = env::var_os(ENV_EVIDENCE_PATH).filter(|v| !v.is_empty()) {
    return Ok(PathBuf::from(path));
  }
  Err(format!("missing --evidence <path-or-dir> (or {ENV_EVIDENCE_DIR} / {ENV_EVIDENCE_PATH})"))
}

fn next_flag_value(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
  args.next().ok_or_else(|| format!("expected value after {flag}"))
}

fn run_verify(args: Vec<String>) -> Result<(), String> {
  let mut iter = args.into_iter();
  let Some(root_arg) = iter.next() else {
    return Err("usage: mbt-evidence verify <root> [--evidence <path-or-dir>] <registration.json>...".to_string());
  };
  let root = PathBuf::from(root_arg);
  let mut evidence_path: Option<PathBuf> = None;
  let mut registration_paths: Vec<PathBuf> = Vec::new();

  while let Some(arg) = iter.next() {
    if arg == "--evidence" {
      evidence_path = Some(PathBuf::from(next_flag_value(&mut iter, "--evidence")?));
    } else if let Some(value) = arg.strip_prefix("--evidence=") {
      evidence_path = Some(PathBuf::from(value));
    } else if arg.starts_with("--") {
      return Err(format!("unknown flag: {arg}"));
    } else {
      registration_paths.push(PathBuf::from(arg));
    }
  }

  if registration_paths.is_empty() {
    return Err("at least one registration JSON path is required".to_string());
  }
  let evidence_path = match evidence_path {
    | Some(path) => path,
    | None => default_evidence_path()?,
  };

  let mut registrations = Vec::with_capacity(registration_paths.len());
  for reg_path in &registration_paths {
    registrations.push(load_registration(&root, reg_path)?);
  }
  let (records, malformed) = load_evidence(&evidence_path)?;
  let divergences = evaluate(&registrations, &records, &malformed);

  if !divergences.is_empty() {
    let lines: Vec<String> = divergences
      .iter()
      .map(|d| format!("[{}] {} ({}): {}", d.code.as_str(), d.registration_id, d.test, d.detail))
      .collect();
    return Err(lines.join("\n"));
  }

  println!("verified {} registration(s) against {} evidence record(s)", registrations.len(), records.len());
  Ok(())
}

fn run_record(args: Vec<String>) -> Result<(), String> {
  let mut iter = args.into_iter();
  let mut evidence_path: Option<PathBuf> = None;
  let mut package: Option<String> = None;
  let mut manifest: Option<String> = None;
  let mut target: Option<String> = None;
  let mut test: Option<String> = None;
  let mut spec: Option<String> = None;
  let mut steps: Option<u64> = None;
  let mut mode: Option<String> = None;
  let mut role: Option<String> = None;

  while let Some(arg) = iter.next() {
    match arg.as_str() {
      | "--evidence" => evidence_path = Some(PathBuf::from(next_flag_value(&mut iter, "--evidence")?)),
      | "--package" => package = Some(next_flag_value(&mut iter, "--package")?),
      | "--manifest" => manifest = Some(next_flag_value(&mut iter, "--manifest")?),
      | "--target" => target = Some(next_flag_value(&mut iter, "--target")?),
      | "--test" => test = Some(next_flag_value(&mut iter, "--test")?),
      | "--spec" => spec = Some(next_flag_value(&mut iter, "--spec")?),
      | "--steps" => {
        let raw = next_flag_value(&mut iter, "--steps")?;
        steps = Some(raw.parse::<u64>().map_err(|err| format!("invalid --steps `{raw}`: {err}"))?);
      },
      | "--mode" => mode = Some(next_flag_value(&mut iter, "--mode")?),
      | "--role" => role = Some(next_flag_value(&mut iter, "--role")?),
      | other => return Err(format!("unknown argument: {other}")),
    }
  }

  if package.is_some() == manifest.is_some() {
    return Err("specify exactly one of --package or --manifest".to_string());
  }
  let target = target.ok_or_else(|| "missing --target".to_string())?;
  let test = test.ok_or_else(|| "missing --test".to_string())?;
  let spec = spec.ok_or_else(|| "missing --spec".to_string())?;
  let steps_replayed = steps.ok_or_else(|| "missing --steps".to_string())?;
  let evidence_path = match evidence_path {
    | Some(path) => path,
    | None => default_evidence_path()?,
  };

  let record = EvidenceRecord { package, manifest, target, test, spec, steps_replayed, mode, role };
  let written = write_evidence_record(&evidence_path, &record)?;
  println!("{}", written.display());
  Ok(())
}

fn main() -> ExitCode {
  let mut args = env::args().skip(1);
  let Some(command) = args.next() else {
    eprintln!("usage: mbt-evidence <verify|record> ...");
    return ExitCode::FAILURE;
  };
  let rest: Vec<String> = args.collect();
  let result = match command.as_str() {
    | "verify" => run_verify(rest),
    | "record" => run_record(rest),
    | other => Err(format!("unknown subcommand `{other}`; expected `verify` or `record`")),
  };
  match result {
    | Ok(()) => ExitCode::SUCCESS,
    | Err(err) => {
      eprintln!("{err}");
      ExitCode::FAILURE
    },
  }
}
