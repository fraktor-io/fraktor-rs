// SPDX-License-Identifier: Apache-2.0
//! `xtask mbt-replay-policy [--root <path>] [--base <git-ref>] [--no-base] [--write-lock]` (#2158).
//!
//! Standardizes new MBT replays on `mode: "quint-connect"`, freezes legacy `mode: "fixture"`
//! registrations in `mbt-replays/frozen-fixtures.lock` (strictly non-increasing), enforces
//! migrate-on-touch when frozen fixtures are edited, and validates approved exception categories
//! (`simulation`, `cli-replay`, `negative-control`) 1:1 against
//! `docs/verification/mbt-fixture-exceptions.md`.
mod crate_moves;
pub(crate) mod git_diff;
mod inventory;
mod qnt_moves;
mod registry;

use std::{
  collections::{BTreeMap, BTreeSet},
  env, fs, io,
  path::{Path, PathBuf},
};

use inventory::{check_inventory_sync, load_inventory};
use registry::{load_replays, parse_lock_text, validate_exception, ExceptionDecl, ReplayRecord, LOCK_REL, REPLAYS_DIR};

const USAGE: &str =
  "usage: xtask mbt-replay-policy [ROOT | --root <path>] [--base <git-ref>] [--no-base] [--write-lock]";

struct Options {
  root:       PathBuf,
  base:       Option<String>,
  no_base:    bool,
  write_lock: bool,
}

fn parse_args(args: &[String]) -> Result<Options, String> {
  let mut root: Option<PathBuf> = None;
  let mut base: Option<String> = None;
  let mut no_base = false;
  let mut write_lock = false;
  let mut iter = args.iter();

  while let Some(arg) = iter.next() {
    match arg.as_str() {
      | "--root" => {
        let value = iter.next().ok_or_else(|| format!("missing value for `--root`\n{USAGE}"))?;
        if root.replace(PathBuf::from(value)).is_some() {
          return Err(format!("root path specified more than once\n{USAGE}"));
        }
      },
      | "--base" => {
        let value = iter.next().ok_or_else(|| format!("missing value for `--base`\n{USAGE}"))?;
        if base.replace(value.clone()).is_some() {
          return Err(format!("`--base` specified more than once\n{USAGE}"));
        }
      },
      | "--no-base" => no_base = true,
      | "--write-lock" => write_lock = true,
      | flag if flag.starts_with('-') => return Err(format!("unknown option `{flag}`\n{USAGE}")),
      | positional => {
        if root.replace(PathBuf::from(positional)).is_some() {
          return Err(format!("unexpected argument `{positional}`\n{USAGE}"));
        }
      },
    }
  }

  if no_base && base.is_some() {
    return Err(format!("`--base` and `--no-base` are mutually exclusive\n{USAGE}"));
  }
  Ok(Options { root: root.unwrap_or_else(|| PathBuf::from(".")), base, no_base, write_lock })
}

fn write_lock(root: &Path) -> Result<(), String> {
  let replays = load_replays(root)?;
  let mut content = String::new();
  let mut count = 0usize;
  for (path, rec) in &replays {
    if rec.mode == "fixture" && rec.raw_exception_kind.is_none() && rec.raw_exception_reason.is_none() {
      content.push_str(path);
      content.push('\n');
      count += 1;
    }
  }
  fs::write(root.join(LOCK_REL), content).map_err(|err| format!("write {LOCK_REL}: {err}"))?;
  println!("wrote {count} frozen fixture(s) to {LOCK_REL}");
  Ok(())
}

fn load_lock(root: &Path, violations: &mut Vec<String>) -> (BTreeSet<String>, bool) {
  match fs::read_to_string(root.join(LOCK_REL)) {
    | Ok(text) => match parse_lock_text(&text, LOCK_REL) {
      | Ok(entries) => (entries, true),
      | Err(mut errs) => {
        violations.append(&mut errs);
        (BTreeSet::new(), false)
      },
    },
    | Err(err) if err.kind() == io::ErrorKind::NotFound => (BTreeSet::new(), false),
    | Err(err) => {
      violations.push(format!("[MISSING_LOCK] {LOCK_REL}: freeze lock file is unreadable ({err})"));
      (BTreeSet::new(), false)
    },
  }
}

fn collect_exceptions(
  root: &Path,
  replays: &BTreeMap<String, ReplayRecord>,
  violations: &mut Vec<String>,
) -> (BTreeMap<String, ExceptionDecl>, BTreeSet<String>) {
  let mut exceptions = BTreeMap::new();
  let mut invalid_paths = BTreeSet::new();
  for (path, rec) in replays {
    if rec.mode != "fixture" && rec.mode != "quint-connect" {
      violations.push(format!(
        "[INVALID_MODE] {path}: unsupported `mode` `{}` (expected `\"quint-connect\"` or `\"fixture\"`)",
        rec.mode
      ));
      continue;
    }
    match validate_exception(root, rec) {
      | Ok(Some(decl)) => {
        exceptions.insert(path.clone(), decl);
      },
      | Ok(None) => {},
      | Err(mut errs) => {
        invalid_paths.insert(path.clone());
        violations.append(&mut errs);
      },
    }
  }
  (exceptions, invalid_paths)
}

fn check_lock_membership(
  replays: &BTreeMap<String, ReplayRecord>,
  current_lock: &BTreeSet<String>,
  exceptions: &BTreeMap<String, ExceptionDecl>,
  invalid_paths: &BTreeSet<String>,
  violations: &mut Vec<String>,
) {
  for locked in current_lock {
    match replays.get(locked) {
      | None => violations
        .push(format!("[STALE_LOCK_ENTRY] {LOCK_REL}: `{locked}` no longer exists; remove it from `{LOCK_REL}`")),
      | Some(rec) if rec.mode != "fixture" => violations.push(format!(
        "[STALE_LOCK_ENTRY] {LOCK_REL}: `{locked}` is now `mode: \"{}\"` and must be removed from `{LOCK_REL}`",
        rec.mode
      )),
      | Some(_) if exceptions.contains_key(locked) => violations.push(format!(
        "[STALE_LOCK_ENTRY] {LOCK_REL}: `{locked}` declares an approved exception and must be removed from \
         `{LOCK_REL}`"
      )),
      | Some(_) => {},
    }
  }

  for (path, rec) in replays {
    if rec.mode == "fixture"
      && !current_lock.contains(path)
      && !exceptions.contains_key(path)
      && !invalid_paths.contains(path)
    {
      violations.push(format!(
        "[UNAPPROVED_FIXTURE] {path}: new `mode: \"fixture\"` registration is forbidden; use `\"mode\": \
         \"quint-connect\"` or declare an approved exception (`fixture_exception_kind`, `fixture_exception_reason`, \
         `generator`, and an entry in `docs/verification/mbt-fixture-exceptions.md`)"
      ));
    }
  }
}

fn emit_warnings(
  replays: &BTreeMap<String, ReplayRecord>,
  current_lock: &BTreeSet<String>,
  exceptions: &BTreeMap<String, ExceptionDecl>,
  lock_loaded: bool,
  violation_count: usize,
) {
  let total_replays = replays.len();
  let qc = replays.values().filter(|rec| rec.mode == "quint-connect").count();
  let exc = exceptions.len();
  let github_actions = env::var("GITHUB_ACTIONS").as_deref() == Ok("true");

  if !current_lock.is_empty() {
    let count = current_lock.len();
    for path in current_lock {
      eprintln!(
        "warning[legacy-fixture-compat]: {path}: frozen legacy mode=\"fixture\" registration remains; migrate to \
         mode=\"quint-connect\""
      );
    }
    eprintln!("warnings by rule: legacy-fixture-compat={count}");
    eprintln!(
      "{total_replays} replays, {violation_count} violations, {count} warnings (quint-connect={qc}, \
       approved-exceptions={exc}, frozen-legacy-compat={count})"
    );
    if github_actions {
      println!(
        "::warning file={LOCK_REL},title=Legacy MBT fixture compat debt::{count} legacy mode=\"fixture\" \
         registration(s) remain frozen in {LOCK_REL}. Backward-compatibility freezes must be burned down to 0 and \
         deleted."
      );
    }
  } else if lock_loaded {
    eprintln!(
      "warning[empty-legacy-compat-lock]: {LOCK_REL}: 0 legacy entries remain; delete this file and retire the legacy \
       freeze mechanism"
    );
    eprintln!("warnings by rule: empty-legacy-compat-lock=1");
    eprintln!(
      "{total_replays} replays, {violation_count} violations, 1 warnings (quint-connect={qc}, \
       approved-exceptions={exc}, frozen-legacy-compat=0)"
    );
    if github_actions {
      println!(
        "::warning file={LOCK_REL},title=Empty legacy compat lock::{LOCK_REL} has 0 entries; delete it and retire the \
         freeze mechanism."
      );
    }
  } else {
    eprintln!("warnings by rule: none");
    eprintln!(
      "{total_replays} replays, {violation_count} violations, 0 warnings (quint-connect={qc}, \
       approved-exceptions={exc}, frozen-legacy-compat=0)"
    );
  }
}

/// Run the full MBT replay policy gate against `root`.
pub fn enforce(root: &Path, explicit_base: Option<&str>, no_base: bool) -> Result<(), String> {
  let base = git_diff::resolve_base(root, explicit_base, no_base)?;
  let has_replays_dir = root.join(REPLAYS_DIR).is_dir();
  let has_lock_file = root.join(LOCK_REL).is_file();
  let base_had_lock = match base.as_deref() {
    | Some(sha) => git_diff::git_show(root, sha, LOCK_REL)?.is_some(),
    | None => false,
  };
  if !has_replays_dir && !has_lock_file && !base_had_lock {
    return Ok(());
  }

  let replays = load_replays(root)?;
  let mut violations = Vec::new();
  let (current_lock, lock_loaded) = load_lock(root, &mut violations);
  let (exceptions, invalid_paths) = collect_exceptions(root, &replays, &mut violations);
  check_lock_membership(&replays, &current_lock, &exceptions, &invalid_paths, &mut violations);

  match load_inventory(root) {
    | Ok(inventory) => check_inventory_sync(&exceptions, &inventory, &mut violations),
    | Err(mut errs) => violations.append(&mut errs),
  }

  if let Some(base_sha) = base.as_deref() {
    git_diff::check_against_base(root, base_sha, &replays, &current_lock, &mut violations)?;
  }

  for violation in &violations {
    eprintln!("{violation}");
  }
  emit_warnings(&replays, &current_lock, &exceptions, lock_loaded, violations.len());
  if violations.is_empty() {
    return Ok(());
  }
  Err(format!("mbt-replay-policy: {} violation(s)", violations.len()))
}

pub fn execute(args: &[String]) -> Result<(), String> {
  let options = parse_args(args)?;
  if options.write_lock {
    return write_lock(&options.root);
  }
  enforce(&options.root, options.base.as_deref(), options.no_base)?;
  println!("ok");
  Ok(())
}
