// SPDX-License-Identifier: Apache-2.0
//! `xtask lean-layout`: every target in `tools/lean/targets/` lives in the directory of the group
//! its `rust_paths` name, and every Lean file under `tools/lean` belongs to one target (#2224).
//! The decisions are `check_domain::lean_layout`.
use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
};

use check_domain::lean_layout::{file_verdict, judge_target, passes, Directories, FileVerdict, Group, TargetVerdict};

use super::domain_primitives::{
  lean_targets::{load_lean_targets, target_lists_lean_file, target_owns_lean_file, LeanTarget},
  tree,
};

#[cfg(test)]
#[path = "lean_layout_test.rs"]
mod tests;

const LAKEFILE: &str = "tools/lean/lakefile.lean";
const DIRECTORIES: Directories<'static> =
  Directories { product: "product", tooling: "tooling", examples: "examples" };

fn directory(dirs: Directories<'static>, group: Group) -> &'static str {
  match group {
    | Group::Product => dirs.product,
    | Group::Tooling => dirs.tooling,
    | Group::Examples => dirs.examples,
  }
}

fn target_fault(verdict: TargetVerdict, src_dir: &str, dirs: Directories<'static>) -> Option<String> {
  match verdict {
    | TargetVerdict::Placed(_) => None,
    | TargetVerdict::MixedGroups => Some("rust_paths names more than one of crates/, examples/ and tools".into()),
    | TargetVerdict::MissingGroup => {
      Some("rust_paths is empty; declare \"group\": \"product\", \"tooling\" or \"examples\"".into())
    },
    | TargetVerdict::UnknownGroup => Some("group must be \"product\", \"tooling\" or \"examples\"".into()),
    | TargetVerdict::RedundantGroup => Some("rust_paths already decides the group; remove \"group\"".into()),
    | TargetVerdict::WrongDirectory(group) => {
      Some(format!("src_dir {src_dir:?} is outside {:?}, the directory of its group", directory(dirs, group)))
    },
  }
}

fn is_lean_source(path: &str) -> bool {
  path.starts_with("tools/lean/") && path.ends_with(".lean") && path != LAKEFILE
}

/// The root modules of the libraries `lakefile.lean` declares itself. Only `lean_lib «X» {}` and
/// `lean_lib «X» where` with a single `srcDir` line are read. A library in any other form can have
/// its own `roots`, so its files count as files without an owner.
fn library_roots(lakefile: &str) -> BTreeSet<String> {
  let mut roots = BTreeSet::new();
  let is_code = |line: &&str| !line.trim().is_empty() && !line.trim_start().starts_with("--");
  let mut lines = lakefile.lines().filter(is_code).peekable();
  while let Some(line) = lines.next() {
    let Some((name, body)) = line.strip_prefix("lean_lib «").and_then(|rest| rest.split_once("» ")) else { continue };
    let src_dir = match body.trim() {
      | "{}" => Some(String::new()),
      | "where" => lines
        .next()
        .and_then(|field| field.trim().strip_prefix("srcDir := \"")?.strip_suffix('"'))
        .map(|dir| format!("{dir}/")),
      | _ => None,
    };
    // A field can follow a plain block comment. `/-!` starts the next command.
    let another_field = lines.peek().is_some_and(|line| {
      line.starts_with(char::is_whitespace)
        || line.contains(":=")
        || (line.starts_with("/-") && !line.starts_with("/-!"))
    });
    if let (Some(dir), false) = (src_dir, another_field) {
      roots.insert(format!("tools/lean/{dir}{name}.lean"));
    }
  }
  roots
}

/// One line per fault.
fn faults(
  targets: &BTreeMap<String, LeanTarget>,
  files: &BTreeSet<String>,
  lakefile: &str,
  dirs: Directories<'static>,
) -> Vec<String> {
  let mut faults = Vec::new();
  for (name, target) in targets {
    let rust_paths = target.rust_paths.iter().map(String::as_str);
    let verdict = judge_target(rust_paths, target.group.as_deref(), &target.src_dir, dirs);
    if let Some(fault) = target_fault(verdict, &target.src_dir, dirs) {
      faults.push(format!("tools/lean/targets/{name}.json: {fault}"));
    }
  }
  let library_roots = library_roots(lakefile);
  for file in files.iter().filter(|path| is_lean_source(path)) {
    let owners: Vec<_> =
      targets.iter().filter(|(_, target)| target_owns_lean_file(target, file)).map(|(name, _)| name.as_str()).collect();
    let listed = targets.values().any(|target| target_lists_lean_file(target, file));
    match file_verdict(owners.len() as u32, library_roots.contains(file), listed) {
      | FileVerdict::Owned | FileVerdict::Shared => {},
      | FileVerdict::Unlisted => {
        faults.push(format!("{file}: no target lists this shared file in lean_paths, so a change to it selects none"));
      },
      | FileVerdict::NoOwner => faults.push(format!("{file}: no target in tools/lean/targets/ owns this file")),
      | FileVerdict::SeveralOwners => {
        faults.push(format!("{file}: more than one target owns this file: {}", owners.join(", ")))
      },
    }
  }
  faults
}

pub(super) fn run() -> Result<(), String> {
  let files = tree()?;
  let targets = load_lean_targets(&files)?;
  let lakefile = fs::read_to_string(LAKEFILE).map_err(|e| format!("{LAKEFILE}: {e}"))?;
  let faults = faults(&targets, &files, &lakefile, DIRECTORIES);
  let targets = targets.len();
  for fault in &faults {
    eprintln!("{fault}");
  }
  if passes(targets as u32, faults.len() as u32) {
    println!("lean-layout: {targets} targets, 0 faults");
    return Ok(());
  }
  if targets == 0 {
    eprintln!("tools/lean/targets/: no target file found");
  }
  Err(format!("lean-layout: {targets} targets, {} fault(s) (#2224)", faults.len()))
}
