// SPDX-License-Identifier: Apache-2.0
//! `xtask check-tools-needed`: thin CLI over `tools_check_domain` (#2075).
//!
//! Prints `true` when `check-tools` must run and `false` when it may be skipped.
//! Fails closed (`true`) on any git diff error, missing base SHA, or non-main target.
use std::{path::PathBuf, process::Command};

use tools_check_domain::{
  classify_path, combine_path, should_run_check_tools, CheckToolsInput, DiffState, EventKind, PathKind,
};

const ZERO_SHA: &str = "0000000000000000000000000000000000000000";

fn existing_crate_path_kind(root: &std::path::Path, raw: &str) -> PathKind {
  let kind = classify_path(raw);
  if kind != PathKind::ProductCrateCode {
    return kind;
  }
  let mut path = raw.trim();
  while let Some(rest) = path.strip_prefix("./") {
    path = rest;
  }
  let Some(crate_name) = path.strip_prefix("crates/").and_then(|s| s.split_once('/')).map(|(c, _)| c) else {
    return PathKind::Other;
  };
  if root.join("crates").join(crate_name).join("Cargo.toml").is_file() {
    PathKind::ProductCrateCode
  } else {
    PathKind::Other
  }
}

fn diff_state_for_root(root: &std::path::Path, files: &[String]) -> DiffState {
  let mut state = DiffState::Empty;
  for path in files {
    state = combine_path(state, existing_crate_path_kind(root, path));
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
