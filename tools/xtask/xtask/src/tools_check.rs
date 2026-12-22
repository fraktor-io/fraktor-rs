// SPDX-License-Identifier: Apache-2.0
//! `xtask check-tools-needed`: thin CLI over `tools_check_domain` (#2075).
//!
//! Prints `true` when `check-tools` must run and `false` when it may be skipped.
//! Fails closed (`true`) on any git diff error, missing base SHA, or non-main target.
use std::{
  collections::BTreeSet,
  fs,
  path::{Path, PathBuf},
  process::Command,
};

use tools_check_domain::{
  classify_path, combine_path, should_run_check_tools, CheckToolsInput, DiffState, EventKind, PathKind,
};

use crate::workspace_crates::{find_crate_for_path, WorkspaceCrate};

const ZERO_SHA: &str = "0000000000000000000000000000000000000000";

/// Reads workspace product crates under `crates/` from `Cargo.toml` manifests without invoking
/// `cargo`, failing closed if any manifest is unreadable/invalid, a package name or directory is
/// duplicated, or zero crates exist under `crates/`.
pub(crate) fn load_crates_from_reader<F>(mut read_file: F) -> Result<Vec<WorkspaceCrate>, String>
where
  F: FnMut(&str) -> Result<String, String>,
{
  let root_text = read_file("Cargo.toml").map_err(|e| format!("cannot read workspace Cargo.toml: {e}"))?;
  let root_doc: toml::Value = toml::from_str(&root_text).map_err(|e| format!("invalid workspace Cargo.toml: {e}"))?;
  let members = root_doc
    .get("workspace")
    .and_then(|w| w.get("members"))
    .and_then(toml::Value::as_array)
    .ok_or_else(|| "workspace Cargo.toml missing [workspace].members".to_owned())?;

  let mut seen_names = BTreeSet::new();
  let mut seen_dirs = BTreeSet::new();
  let mut crates = Vec::new();
  for entry in members {
    let raw = entry.as_str().ok_or_else(|| "workspace member entry is not a string".to_owned())?;
    let mut rel_dir = raw.trim().replace('\\', "/");
    while let Some(rest) = rel_dir.strip_prefix("./") {
      rel_dir = rest.to_owned();
    }
    let rel_dir = rel_dir.trim_end_matches('/').to_owned();
    if rel_dir == "crates" {
      return Err("workspace crate cannot live directly at crates/Cargo.toml".to_owned());
    }
    if !rel_dir.starts_with("crates/") {
      continue;
    }
    if rel_dir.split('/').any(|seg| matches!(seg, "" | "." | "..")) {
      return Err(format!("invalid workspace member path: {raw}"));
    }
    let manifest_path = format!("{rel_dir}/Cargo.toml");
    let pkg_text = read_file(&manifest_path).map_err(|e| format!("cannot read {manifest_path}: {e}"))?;
    let pkg_doc: toml::Value = toml::from_str(&pkg_text).map_err(|e| format!("invalid {manifest_path}: {e}"))?;
    let name = pkg_doc
      .get("package")
      .and_then(|p| p.get("name"))
      .and_then(toml::Value::as_str)
      .filter(|s| !s.is_empty())
      .ok_or_else(|| format!("{manifest_path} missing [package].name"))?
      .to_owned();
    if !seen_names.insert(name.clone()) {
      return Err(format!("duplicate workspace package name: {name}"));
    }
    if !seen_dirs.insert(rel_dir.clone()) {
      return Err(format!("duplicate workspace crate directory: {rel_dir}"));
    }
    crates.push(WorkspaceCrate { name, rel_dir });
  }
  if crates.is_empty() {
    return Err("no workspace crates found under crates/".to_owned());
  }
  crates.sort_by(|a, b| a.rel_dir.cmp(&b.rel_dir).then_with(|| a.name.cmp(&b.name)));
  Ok(crates)
}

pub(crate) fn load_crates_from_fs(root: &Path) -> Result<Vec<WorkspaceCrate>, String> {
  load_crates_from_reader(|rel| fs::read_to_string(root.join(rel)).map_err(|e| e.to_string()))
}

/// Rewrites `<crate_dir>/<rest>` into `crates/<package_name>/<rest>` by longest `/` boundary
/// match. Non-`crates/` paths stay unchanged; unowned `crates/` paths return `None`.
pub(crate) fn normalize_crate_path(raw: &str, crates: Option<&[WorkspaceCrate]>) -> Option<String> {
  if raw != raw.trim() || raw.contains('\\') {
    return None;
  }
  let mut stripped = raw;
  while let Some(rest) = stripped.strip_prefix("./") {
    stripped = rest;
  }
  if !stripped.starts_with("crates/") {
    return Some(raw.to_owned());
  }
  let (krate, rest) = find_crate_for_path(crates?, stripped)?;
  Some(format!("crates/{}/{rest}", krate.name))
}

fn existing_crate_path_kind(crates: Option<&[WorkspaceCrate]>, raw: &str) -> PathKind {
  let Some(normalized) = normalize_crate_path(raw, crates) else {
    return PathKind::Other;
  };
  classify_path(&normalized)
}

fn diff_state_for_root(root: &Path, files: &[String]) -> DiffState {
  let needs_crates = files.iter().any(|p| p.trim_start_matches("./").starts_with("crates/"));
  let loaded = if needs_crates {
    match load_crates_from_fs(root) {
      | Ok(crates) => Some(crates),
      | Err(reason) => {
        eprintln!("warning: {reason}; running check-tools");
        return DiffState::HasNonProductPath;
      },
    }
  } else {
    None
  };
  let mut state = DiffState::Empty;
  for path in files {
    state = combine_path(state, existing_crate_path_kind(loaded.as_deref(), path));
  }
  state
}

fn parse_event(raw: &str) -> EventKind {
  match raw {
    | "pull_request" => EventKind::PullRequest,
    | "merge_group" => EventKind::MergeGroup,
    | "schedule" => EventKind::Schedule,
    | "workflow_dispatch" => EventKind::WorkflowDispatch,
    | _ => EventKind::Other,
  }
}

fn normalize_base_ref(event: EventKind, raw: &str) -> &str {
  let trimmed = raw.trim();
  if matches!(event, EventKind::MergeGroup) {
    trimmed.strip_prefix("refs/heads/").unwrap_or(trimmed)
  } else {
    trimmed
  }
}

fn git_changed_files(root: &PathBuf, base: &str, head: &str) -> Option<Vec<String>> {
  let base = base.trim();
  let head = head.trim();
  if base.is_empty() || base == ZERO_SHA || head.is_empty() {
    return None;
  }
  let output = Command::new("git")
    .arg("-C")
    .arg(root)
    .args(["diff", "-z", "--name-only", "--no-renames", &format!("{base}..{head}")])
    .output()
    .ok()?;
  if !output.status.success() {
    return None;
  }
  let text = String::from_utf8(output.stdout).ok()?;
  Some(text.split('\0').filter(|s| !s.is_empty()).map(str::to_owned).collect())
}

pub fn execute(args: &[String]) -> Result<(), Box<dyn std::error::Error>> {
  let mut event_raw = String::new();
  let mut base_ref = String::from("main");
  let mut base = String::new();
  let mut head = String::from("HEAD");
  let mut root = PathBuf::from(".");
  let mut docs_only = false;
  let mut explicit_files: Option<Vec<String>> = None;

  let mut i = 0;
  while i < args.len() {
    match args[i].as_str() {
      | "--event" => {
        i += 1;
        event_raw = args.get(i).ok_or("missing value for --event")?.clone();
      },
      | "--base-ref" => {
        i += 1;
        base_ref = args.get(i).ok_or("missing value for --base-ref")?.clone();
      },
      | "--base" => {
        i += 1;
        base = args.get(i).ok_or("missing value for --base")?.clone();
      },
      | "--head" => {
        i += 1;
        head = args.get(i).ok_or("missing value for --head")?.clone();
      },
      | "--root" => {
        i += 1;
        root = PathBuf::from(args.get(i).ok_or("missing value for --root")?);
      },
      | "--docs-only" => {
        i += 1;
        let val = args.get(i).ok_or("missing value for --docs-only")?;
        docs_only = match val.as_str() {
          | "true" => true,
          | "false" => false,
          | _ => return Err("expected true or false for --docs-only".into()),
        };
      },
      | "--files" => {
        explicit_files = Some(args[i + 1..].to_vec());
        break;
      },
      | other => return Err(format!("unknown argument: {other}").into()),
    }
    i += 1;
  }

  let event = parse_event(&event_raw);
  let main_target = normalize_base_ref(event, &base_ref) == "main";
  let diff = if !main_target {
    DiffState::Unavailable
  } else if let Some(files) = explicit_files {
    diff_state_for_root(&root, &files)
  } else {
    match git_changed_files(&root, &base, &head) {
      | Some(files) => diff_state_for_root(&root, &files),
      | None => DiffState::Unavailable,
    }
  };
  let run = should_run_check_tools(CheckToolsInput { event, docs_only, diff });
  println!("{run}");
  Ok(())
}
