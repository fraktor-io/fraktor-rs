// SPDX-License-Identifier: Apache-2.0
//! Git diff inspection for non-increasing freeze lock and migrate-on-touch enforcement.
use std::{
  collections::{BTreeMap, BTreeSet},
  env,
  path::{Path, PathBuf},
  process::Command,
};

use serde_json::Value;

use super::registry::{normalize_rel_path, parse_lock_text, parse_replay_value, ReplayRecord, LOCK_REL};

const ZERO_SHA: &str = "0000000000000000000000000000000000000000";

fn git_cmd(root: &Path, args: &[&str]) -> Result<std::process::Output, String> {
  Command::new("git")
    .arg("-C")
    .arg(root)
    .args(args)
    .env_remove("GIT_DIR")
    .env_remove("GIT_WORK_TREE")
    .env_remove("GIT_INDEX_FILE")
    .output()
    .map_err(|err| format!("git {}: {err}", args.join(" ")))
}

fn is_git_root(root: &Path) -> bool {
  let Ok(output) = git_cmd(root, &["rev-parse", "--show-toplevel"]) else {
    return false;
  };
  if !output.status.success() {
    return false;
  }
  let top = PathBuf::from(String::from_utf8_lossy(&output.stdout).trim());
  match (top.canonicalize(), root.canonicalize()) {
    | (Ok(top), Ok(dir)) => top == dir,
    | _ => false,
  }
}

fn verify_commit(root: &Path, reference: &str) -> Option<String> {
  let spec = format!("{reference}^{{commit}}");
  let output = git_cmd(root, &["rev-parse", "--verify", "--quiet", &spec]).ok()?;
  output.status.success().then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

fn first_parent(root: &Path) -> Option<String> {
  let output = git_cmd(root, &["cat-file", "commit", "HEAD"]).ok()?;
  if !output.status.success() {
    return None;
  }
  let text = String::from_utf8_lossy(&output.stdout);
  let header = text.split("\n\n").next().unwrap_or("");
  header.lines().find_map(|line| line.strip_prefix("parent ").map(|sha| sha.trim().to_owned()))
}

fn merge_base(root: &Path, target: &str) -> Option<String> {
  let output = git_cmd(root, &["merge-base", "HEAD", target]).ok()?;
  output.status.success().then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

/// Resolve the git base commit for diff-based checks (non-increasing lock + migrate-on-touch).
pub(super) fn resolve_base(root: &Path, explicit: Option<&str>, no_base: bool) -> Result<Option<String>, String> {
  if no_base {
    return Ok(None);
  }
  if let Some(reference) = explicit {
    return verify_commit(root, reference)
      .map(Some)
      .ok_or_else(|| format!("cannot resolve `--base {reference}` in {}", root.display()));
  }
  if !is_git_root(root) {
    return Ok(None);
  }
  if env::var("GITHUB_EVENT_NAME").as_deref() == Ok("pull_request") {
    if let Some(parent) = first_parent(root).and_then(|sha| verify_commit(root, &sha)) {
      return Ok(Some(parent));
    }
  }
  if let Ok(env_base) = env::var("MBT_BASE_SHA") {
    let trimmed = env_base.trim();
    if !trimmed.is_empty() && trimmed != ZERO_SHA {
      if let Some(sha) = verify_commit(root, trimmed) {
        return Ok(Some(sha));
      }
    }
  }
  for reference in ["refs/remotes/origin/main", "refs/heads/main"] {
    if let Some(sha) = merge_base(root, reference) {
      return Ok(Some(sha));
    }
  }
  Ok(None)
}

/// Read a repository-relative blob at `<base>`, returning `Ok(None)` if absent at `<base>`.
pub(super) fn git_show(root: &Path, base: &str, rel_path: &str) -> Result<Option<String>, String> {
  let spec = format!("{base}:{rel_path}");
  let exists = git_cmd(root, &["cat-file", "-e", &spec])?;
  if !exists.status.success() {
    return Ok(None);
  }
  let output = git_cmd(root, &["show", &spec])?;
  if !output.status.success() {
    return Err(format!("git show {spec}: {}", String::from_utf8_lossy(&output.stderr).trim()));
  }
  String::from_utf8(output.stdout).map(Some).map_err(|err| format!("git show {spec}: non-UTF-8 blob: {err}"))
}

/// Collect all committed, staged, unstaged, and untracked paths modified since `base`.
fn changed_files(root: &Path, base: &str) -> Result<BTreeSet<String>, String> {
  let mut changed = BTreeSet::new();
  for args in [
    &["diff", "--name-only", "-z", "--no-renames", base, "--"][..],
    &["diff", "--name-only", "-z", "--no-renames", "--cached", base, "--"][..],
    &["ls-files", "-z", "--others", "--exclude-standard"][..],
  ] {
    let output = git_cmd(root, args)?;
    if !output.status.success() {
      return Err(format!("git {}: {}", args.join(" "), String::from_utf8_lossy(&output.stderr).trim()));
    }
    let text = String::from_utf8_lossy(&output.stdout);
    for path in text.split('\0').filter(|p| !p.is_empty()) {
      changed.insert(normalize_rel_path(path));
    }
  }
  Ok(changed)
}

fn load_base_replay(root: &Path, base: &str, path: &str) -> Result<Option<ReplayRecord>, String> {
  let Some(raw) = git_show(root, base, path)? else {
    return Ok(None);
  };
  let value: Value = serde_json::from_str(&raw).map_err(|err| format!("parse {base}:{path}: {err}"))?;
  parse_replay_value(path, &value).map(Some)
}

fn semantic_changes(base_rec: &ReplayRecord, head_rec: &ReplayRecord) -> Vec<&'static str> {
  let mut fields = Vec::new();
  if base_rec.spec != head_rec.spec {
    fields.push("spec");
  }
  if base_rec.test != head_rec.test {
    fields.push("test");
  }
  if base_rec.mode != head_rec.mode {
    fields.push("mode");
  }
  if base_rec.fixture_paths != head_rec.fixture_paths {
    fields.push("fixture/fixtures");
  }
  if base_rec.generator != head_rec.generator {
    fields.push("generator");
  }
  fields
}

fn check_lock_non_increasing(
  root: &Path,
  base: &str,
  current_lock: &BTreeSet<String>,
  changed: &BTreeSet<String>,
  violations: &mut Vec<String>,
) -> Result<(), String> {
  if let Some(text) = git_show(root, base, LOCK_REL)? {
    let base_entries = parse_lock_text(&text, &format!("{base}:{LOCK_REL}")).map_err(|errs| errs.join("\n"))?;
    for entry in current_lock {
      if !base_entries.contains(entry) {
        violations.push(format!(
          "[LOCK_GREW] {LOCK_REL}: added `{entry}` relative to `{base}`; `frozen-fixtures.lock` is strictly \
           non-increasing (use `\"mode\": \"quint-connect\"` or record an approved exception)"
        ));
      }
    }
    return Ok(());
  }
  // Bootstrap commit introducing `frozen-fixtures.lock`: unchanged entries are identical to `base`,
  // so only modified/added entries need a `git show` check against `base`.
  for entry in current_lock {
    if !changed.contains(entry) {
      continue;
    }
    let existed_as_fixture = load_base_replay(root, base, entry)?.is_some_and(|base_rec| base_rec.mode == "fixture");
    if !existed_as_fixture {
      violations.push(format!(
        "[LOCK_GREW] {LOCK_REL}: `{entry}` was not an existing `mode: \"fixture\"` registration at `{base}`"
      ));
    }
  }
  Ok(())
}

fn check_migrate_on_touch(
  root: &Path,
  base: &str,
  replays: &BTreeMap<String, ReplayRecord>,
  current_lock: &BTreeSet<String>,
  changed: &BTreeSet<String>,
  violations: &mut Vec<String>,
) -> Result<(), String> {
  for entry in current_lock {
    let Some(head_rec) = replays.get(entry) else {
      continue;
    };
    let entry_changed = changed.contains(entry);
    let base_rec = if entry_changed { load_base_replay(root, base, entry)? } else { None };

    let mut fixture_paths: BTreeSet<&str> = head_rec.fixture_paths.iter().map(String::as_str).collect();
    if let Some(ref previous) = base_rec {
      fixture_paths.extend(previous.fixture_paths.iter().map(String::as_str));
    }
    for fixture_path in fixture_paths {
      if changed.contains(fixture_path) {
        violations.push(format!(
          "[FROZEN_FIXTURE_TOUCHED] {entry}: frozen fixture `{fixture_path}` was modified relative to `{base}`; \
           migrate `{entry}` to `\"mode\": \"quint-connect\"` (and remove it from `{LOCK_REL}`) or declare an \
           approved exception (`fixture_exception_kind`, `fixture_exception_reason`, `generator`, and \
           `docs/verification/mbt-fixture-exceptions.md`)"
        ));
      }
    }
    if let Some(ref previous) = base_rec {
      let modified = semantic_changes(previous, head_rec);
      if !modified.is_empty() {
        violations.push(format!(
          "[FROZEN_REGISTRATION_TOUCHED] {entry}: modified {} on a frozen fixture registration relative to `{base}`; \
           migrate `{entry}` to `\"mode\": \"quint-connect\"` (and remove it from `{LOCK_REL}`) or declare an \
           approved exception (`fixture_exception_kind`, `fixture_exception_reason`, `generator`, and \
           `docs/verification/mbt-fixture-exceptions.md`)",
          modified.join(", ")
        ));
      }
    }
  }
  Ok(())
}

/// Enforce strictly non-increasing `frozen-fixtures.lock` and migrate-on-touch relative to `base`.
pub(super) fn check_against_base(
  root: &Path,
  base: &str,
  replays: &BTreeMap<String, ReplayRecord>,
  current_lock: &BTreeSet<String>,
  violations: &mut Vec<String>,
) -> Result<(), String> {
  let changed = changed_files(root, base)?;
  check_lock_non_increasing(root, base, current_lock, &changed, violations)?;
  check_migrate_on_touch(root, base, replays, current_lock, &changed, violations)
}
