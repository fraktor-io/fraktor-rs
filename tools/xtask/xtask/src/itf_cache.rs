// SPDX-License-Identifier: Apache-2.0
//! `xtask itf-cache <verify|generate|size-cap|fetch|push|round-trip>` (#2879, #2887, #2888, #4084,
//! #4112): hash-verified ITF trace cache management.

mod domain;
mod generate;
mod layout_issue;
mod manifest_dir;
mod qnt_closure;
mod remote;
mod size_cap;
mod verify;

use std::path::PathBuf;

pub(crate) use domain::DEFAULT_MANIFEST_DIR_REL;
use generate::{run_generate, GenerateOptions};
pub(crate) use manifest_dir::read_manifest_dir;
use size_cap::{run_size_cap, SizeCapOptions};
use verify::{run_verify, VerifyOptions};

const USAGE: &str = "usage:\n  xtask itf-cache verify [--root <dir>] [--manifest <rel-dir>] [--require-full-coverage] \
                     [--entry <id>]...\n  xtask itf-cache generate [--root <dir>] [--manifest <rel-dir>] [--quint-bin \
                     <path>] [--skip-mutants] [--mutant-spec <path> | --mutant-edits <json-path>] (--all | \
                     <entry-or-spec>...)\n  xtask itf-cache size-cap [--root <dir>] [--base <git-ref> | --no-base] \
                     [--write-lock]";

pub fn execute(args: &[String]) -> Result<(), String> {
  let Some((sub, rest)) = args.split_first() else {
    return Err(format!("{USAGE}\n{}", remote::USAGE));
  };
  match sub.as_str() {
    | "verify" => execute_verify(rest),
    | "generate" => execute_generate(rest),
    | "size-cap" => execute_size_cap(rest),
    | "fetch" => remote::execute_fetch(rest),
    | "push" => remote::execute_push(rest),
    | "round-trip" => remote::execute_round_trip(rest),
    | other => Err(format!("unknown itf-cache subcommand `{other}`\n{USAGE}\n{}", remote::USAGE)),
  }
}

fn execute_verify(args: &[String]) -> Result<(), String> {
  let mut root = PathBuf::from(".");
  let mut manifests_rel = DEFAULT_MANIFEST_DIR_REL.to_owned();
  let mut require_full_coverage = false;
  let mut entries = Vec::new();
  let mut iter = args.iter();

  while let Some(arg) = iter.next() {
    match arg.as_str() {
      | "--root" => {
        let value = iter.next().ok_or_else(|| format!("missing value for `--root`\n{USAGE}"))?;
        root = PathBuf::from(value);
      },
      | "--manifest" => {
        let value = iter.next().ok_or_else(|| format!("missing value for `--manifest`\n{USAGE}"))?;
        manifests_rel = value.clone();
      },
      | "--require-full-coverage" => require_full_coverage = true,
      | "--entry" => {
        let value = iter.next().ok_or_else(|| format!("missing value for `--entry`\n{USAGE}"))?;
        entries.push(value.clone());
      },
      | flag if flag.starts_with('-') => return Err(format!("unknown option `{flag}`\n{USAGE}")),
      | positional => entries.push(positional.to_owned()),
    }
  }

  if require_full_coverage && !entries.is_empty() {
    return Err(format!(
      "`--require-full-coverage` cannot be combined with `--entry` or explicit entry filters (full coverage must \
       verify every manifest entry)\n{USAGE}"
    ));
  }

  run_verify(&VerifyOptions { root, manifests_rel, selected_entries: entries, require_full_coverage })
}

fn execute_generate(args: &[String]) -> Result<(), String> {
  let mut root = PathBuf::from(".");
  let mut manifests_rel = DEFAULT_MANIFEST_DIR_REL.to_owned();
  let mut quint_bin = None;
  let mut skip_mutants = false;
  let mut mutant_spec = None;
  let mut mutant_edits = None;
  let mut all = false;
  let mut targets = Vec::new();
  let mut iter = args.iter();

  while let Some(arg) = iter.next() {
    match arg.as_str() {
      | "--root" => {
        let value = iter.next().ok_or_else(|| format!("missing value for `--root`\n{USAGE}"))?;
        root = PathBuf::from(value);
      },
      | "--manifest" => {
        let value = iter.next().ok_or_else(|| format!("missing value for `--manifest`\n{USAGE}"))?;
        manifests_rel = value.clone();
      },
      | "--quint-bin" => {
        let value = iter.next().ok_or_else(|| format!("missing value for `--quint-bin`\n{USAGE}"))?;
        quint_bin = Some(value.clone());
      },
      | "--skip-mutants" => skip_mutants = true,
      | "--mutant-spec" => {
        let value = iter.next().ok_or_else(|| format!("missing value for `--mutant-spec`\n{USAGE}"))?;
        mutant_spec = Some(PathBuf::from(value));
      },
      | "--mutant-edits" => {
        let value = iter.next().ok_or_else(|| format!("missing value for `--mutant-edits`\n{USAGE}"))?;
        mutant_edits = Some(PathBuf::from(value));
      },
      | "--all" => all = true,
      | flag if flag.starts_with('-') => return Err(format!("unknown option `{flag}`\n{USAGE}")),
      | positional => targets.push(positional.to_owned()),
    }
  }

  if all && !targets.is_empty() {
    return Err(format!("`--all` cannot be combined with explicit targets\n{USAGE}"));
  }
  if mutant_spec.is_some() && mutant_edits.is_some() {
    return Err(format!("`--mutant-spec` and `--mutant-edits` cannot be combined\n{USAGE}"));
  }

  run_generate(&GenerateOptions {
    root,
    manifests_rel,
    targets,
    all,
    quint_bin,
    skip_mutants,
    mutant_spec,
    mutant_edits,
  })
}

fn execute_size_cap(args: &[String]) -> Result<(), String> {
  let mut options =
    SizeCapOptions { root: PathBuf::from("."), base: None, no_base: false, write_lock: false };
  let mut iter = args.iter();
  while let Some(arg) = iter.next() {
    let mut value = || iter.next().cloned().ok_or_else(|| format!("missing value for `{arg}`\n{USAGE}"));
    match arg.as_str() {
      | "--root" => options.root = PathBuf::from(value()?),
      | "--base" => options.base = Some(value()?),
      | "--no-base" => options.no_base = true,
      | "--write-lock" => options.write_lock = true,
      | other => return Err(format!("unknown argument `{other}`\n{USAGE}")),
    }
  }
  if options.no_base && options.base.is_some() {
    return Err(format!("`--base` and `--no-base` cannot be combined\n{USAGE}"));
  }
  run_size_cap(&options)
}
