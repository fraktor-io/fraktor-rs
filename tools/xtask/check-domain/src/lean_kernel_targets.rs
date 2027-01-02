// SPDX-License-Identifier: Apache-2.0
//! Decisions of `xtask lean-kernel-targets`: which Rust sources of a Lean target are in
//! `crates/*/kernel`, and whether `scripts/lean-kernel-targets-baseline.json` allows them (#3844,
//! #2164).

use alloc::{
  collections::{BTreeMap, BTreeSet},
  format,
  string::{String, ToString},
  vec::Vec,
};

use crate::lean_targets::path_parts;

/// A part of a path.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PathPart {
  Crates,
  Kernel,
  Other,
}

fn is_kernel_crate(parts: &[PathPart], start: usize) -> bool {
  parts.len() - start > 2 && matches!(parts[start], PathPart::Crates) && matches!(parts[start + 2], PathPart::Kernel)
}

/// Where the first `crates/<group>/kernel` of a path starts.
pub fn kernel_crate(parts: &[PathPart]) -> Option<usize> {
  let mut start = 0;
  while start < parts.len() {
    if is_kernel_crate(parts, start) {
      return Some(start);
    }
    start += 1;
  }
  None
}

/// The two lists of the baseline.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum BaselineList {
  /// Sources that stay in the kernel for the stated reason.
  Exceptions,
  /// Sources that move to a domain crate under the stated issue.
  MigrationDebt,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum SourceFault {
  /// The target names a kernel source that no list has.
  Unapproved,
  /// The list has a source that the target no longer names.
  Stale(BaselineList),
}

/// Judges a kernel source of a target. `listed` is the list that has it.
pub fn source_fault(named: bool, listed: Option<BaselineList>) -> Option<SourceFault> {
  match (named, listed) {
    | (true, None) => Some(SourceFault::Unapproved),
    | (false, Some(list)) => Some(SourceFault::Stale(list)),
    | (true, Some(_)) | (false, None) => None,
  }
}

/// What the same list says at the base commit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AtBase {
  /// There is no base commit, or it has no baseline yet.
  NoBaseline,
  Listed,
  Unlisted,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RowChange {
  Accepted,
  /// A reviewer judges the reason of a new exception.
  NeedsReview,
  /// The debt may only shrink.
  DebtGrowth,
}

/// Judges a listed source against the base commit. `renamed` says that the file of a source that
/// left the debt of this target became this one.
pub fn row_change(list: BaselineList, at_base: AtBase, renamed: bool) -> RowChange {
  match (list, at_base) {
    | (_, AtBase::NoBaseline | AtBase::Listed) => RowChange::Accepted,
    | (BaselineList::Exceptions, AtBase::Unlisted) => RowChange::NeedsReview,
    | (BaselineList::MigrationDebt, AtBase::Unlisted) => {
      if renamed {
        RowChange::Accepted
      } else {
        RowChange::DebtGrowth
      }
    },
  }
}

/// What is at a path in a commit or in the work tree.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Entry {
  Absent,
  File,
  /// A directory, or another entry that is no file.
  Other,
}

/// One path in the base commit and in the work tree.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct History {
  pub base: Entry,
  pub tree: Entry,
}

/// What two paths have in common.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Kinship {
  pub same_content:     bool,
  /// The crate moved, and the path inside it is the same.
  pub moved_with_crate: bool,
}

/// Whether the file at the path `old` became the one at `new`. A copy is no rename.
pub fn is_rename(old: History, new: History, kinship: Kinship) -> bool {
  matches!((old.base, old.tree), (Entry::File, Entry::Absent))
    && matches!((new.base, new.tree), (Entry::Absent, Entry::File))
    && (kinship.same_content || kinship.moved_with_crate)
}

/// What a row of the baseline holds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Row {
  /// The row has the four keys and no other.
  pub exact_keys:       bool,
  pub names_target:     bool,
  pub states_reason:    bool,
  pub names_issue:      bool,
  /// `sources` is a sorted list of one or more distinct paths.
  pub readable_sources: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RowFault {
  Keys,
  Target,
  Reason,
  Issue,
  Sources,
}

/// Names the first reason why a row cannot be used.
pub fn row_fault(row: Row) -> Option<RowFault> {
  if !row.exact_keys {
    Some(RowFault::Keys)
  } else if !row.names_target {
    Some(RowFault::Target)
  } else if !row.states_reason {
    Some(RowFault::Reason)
  } else if !row.names_issue {
    Some(RowFault::Issue)
  } else if !row.readable_sources {
    Some(RowFault::Sources)
  } else {
    None
  }
}

fn classify(part: &&str) -> PathPart {
  match *part {
    | "crates" => PathPart::Crates,
    | "kernel" => PathPart::Kernel,
    | _ => PathPart::Other,
  }
}

fn kernel_crate_of(parts: &[&str]) -> Option<usize> {
  kernel_crate(&parts.iter().map(classify).collect::<Vec<_>>())
}

/// Whether a path from the root of the repository leads into a kernel crate.
pub fn is_kernel_path(path: &str) -> bool {
  kernel_crate_of(&path_parts(path)) == Some(0)
}

/// The kernel crate of a manifest. An absolute path is the one on the machine that runs Charon, so
/// the crate may start at any part.
fn manifest_crate(crate_dir: &str, manifest: &str) -> Option<String> {
  let path = if manifest.starts_with('/') { manifest.to_string() } else { format!("{crate_dir}/{manifest}") };
  let parts = path_parts(&path);
  kernel_crate_of(&parts).map(|start| parts[start..start + 3].join("/"))
}

/// The kernel crate that an argument of Cargo selects as a package: `fraktor-<group>-kernel`, alone
/// or after `-p` or `--package=`, with or without a version.
fn package_crate(argument: &str) -> Option<String> {
  let package = argument.strip_prefix("--package=").or_else(|| argument.strip_prefix("-p")).unwrap_or(argument);
  let name = package.split_once('@').map_or(package, |(name, _)| name);
  let group = name.strip_prefix("fraktor-")?.strip_suffix("-kernel")?;
  let is_group = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-';
  (!group.is_empty() && group.chars().all(is_group)).then(|| format!("crates/{group}/kernel"))
}

/// The kernel crates that the `extract` entry of a target selects, by `crate_dir` or by an argument
/// of Cargo.
pub fn extracted_kernel_crates(crate_dir: &str, cargo_args: &[String]) -> BTreeSet<String> {
  let crate_dir = if crate_dir.is_empty() { "." } else { crate_dir };
  let mut crates = BTreeSet::new();
  if is_kernel_path(crate_dir) {
    crates.insert(path_parts(crate_dir).join("/"));
  }
  let mut args = cargo_args.iter().map(String::as_str).peekable();
  while let Some(argument) = args.next() {
    let manifest = match argument {
      | "--manifest-path" => args.peek().copied(),
      | _ => argument.strip_prefix("--manifest-path="),
    };
    crates.extend(package_crate(argument));
    crates.extend(manifest.and_then(|manifest| manifest_crate(crate_dir, manifest)));
  }
  crates
}

/// Whether the text is `#` with a number, such as `#3844`.
pub fn is_issue(text: &str) -> bool {
  text.strip_prefix('#').is_some_and(|number| {
    !number.starts_with('0') && !number.is_empty() && number.bytes().all(|digit| digit.is_ascii_digit())
  })
}

pub fn is_sorted_and_distinct<T: Ord>(items: &[T]) -> bool {
  items.windows(2).all(|pair| pair[0] < pair[1])
}

/// A path that only one side has in its debt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ListedPath {
  pub path:     String,
  pub history:  History,
  /// The content on the side that has the path in its debt. Empty for anything but a file.
  pub content:  Vec<u8>,
  /// For a path that left the debt: where it is now if its crate moved.
  pub moved_to: Option<String>,
}

/// Maps each old path to the one that its file has now. Every path has one partner at most, so a
/// copy cannot claim a rename twice. A move of the whole crate goes before equal content.
pub fn renames<'a>(left: &'a [ListedPath], came: &'a [ListedPath]) -> BTreeMap<&'a str, &'a str> {
  let mut renames: BTreeMap<&str, &str> = BTreeMap::new();
  for by_crate in [true, false] {
    for new in came {
      if renames.values().any(|path| *path == new.path) {
        continue;
      }
      let old = left.iter().find(|old| {
        let kinship = Kinship {
          same_content:     !by_crate && old.content == new.content,
          moved_with_crate: by_crate && old.moved_to.as_ref() == Some(&new.path),
        };
        !renames.contains_key(old.path.as_str()) && is_rename(old.history, new.history, kinship)
      });
      if let Some(old) = old {
        renames.insert(&old.path, &new.path);
      }
    }
  }
  renames
}
