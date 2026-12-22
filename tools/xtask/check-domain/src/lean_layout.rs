// SPDX-License-Identifier: Apache-2.0
//! Decisions of `xtask lean-layout`: the group each Lean target belongs to, the directory it must
//! live in, and the owner of each Lean file under `tools/lean` (#2224).

/// What a proof is about.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Group {
  /// Rust under `crates/`.
  Product,
  /// CI, `xtask`, the ledger tools, `syn-check` and every other repository tool.
  Tooling,
  /// Rust under `examples/`.
  Examples,
}

/// One fact for each group.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Groups {
  pub product:  bool,
  pub tooling:  bool,
  pub examples: bool,
}

/// The `group` key of a target file.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Declared {
  Absent,
  Unknown,
  Known(Group),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TargetVerdict {
  Placed(Group),
  /// `rust_paths` names more than one group.
  MixedGroups,
  /// `rust_paths` is empty and no `group` is declared.
  MissingGroup,
  UnknownGroup,
  /// `group` is declared although `rust_paths` already decides it.
  RedundantGroup,
  /// `src_dir` is outside the directory of the group.
  WrongDirectory(Group),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FileVerdict {
  Owned,
  /// The root of a library that `lakefile.lean` declares itself, listed by some target.
  Shared,
  /// Such a root that no target lists: a change to it would select no target.
  Unlisted,
  NoOwner,
  SeveralOwners,
}

fn holds(groups: Groups, group: Group) -> bool {
  match group {
    | Group::Product => groups.product,
    | Group::Tooling => groups.tooling,
    | Group::Examples => groups.examples,
  }
}

fn placed(group: Group, inside: Groups) -> TargetVerdict {
  if holds(inside, group) {
    TargetVerdict::Placed(group)
  } else {
    TargetVerdict::WrongDirectory(group)
  }
}

/// Decides one target from the groups its `rust_paths` name, its `group` key, and the group
/// directories its `src_dir` is inside.
pub fn target_verdict(rust: Groups, declared: Declared, inside: Groups) -> TargetVerdict {
  let group = match (rust.product, rust.tooling, rust.examples) {
    | (false, false, false) => {
      return match declared {
        | Declared::Absent => TargetVerdict::MissingGroup,
        | Declared::Unknown => TargetVerdict::UnknownGroup,
        | Declared::Known(group) => placed(group, inside),
      };
    },
    | (true, false, false) => Group::Product,
    | (false, true, false) => Group::Tooling,
    | (false, false, true) => Group::Examples,
    | _ => return TargetVerdict::MixedGroups,
  };
  match declared {
    | Declared::Absent => placed(group, inside),
    | Declared::Unknown | Declared::Known(_) => TargetVerdict::RedundantGroup,
  }
}

/// Decides one Lean file from the number of targets that own it, whether it is the root of a
/// library that `lakefile.lean` declares itself, and whether some target lists it in `lean_paths`.
pub fn file_verdict(owners: u32, library_root: bool, listed: bool) -> FileVerdict {
  if owners == 0 {
    if !library_root {
      FileVerdict::NoOwner
    } else if listed {
      FileVerdict::Shared
    } else {
      FileVerdict::Unlisted
    }
  } else if owners == 1 {
    FileVerdict::Owned
  } else {
    FileVerdict::SeveralOwners
  }
}

/// A tree without any registration was not checked, so it never passes.
pub fn passes(targets: u32, faults: u32) -> bool {
  targets > 0 && faults == 0
}

/// The directory of each group below `tools/lean`. An empty path is `tools/lean` itself.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Directories<'a> {
  pub product:  &'a str,
  pub tooling:  &'a str,
  pub examples: &'a str,
}

fn declared(group: Option<&str>) -> Declared {
  match group {
    | None => Declared::Absent,
    | Some("product") => Declared::Known(Group::Product),
    | Some("tooling") => Declared::Known(Group::Tooling),
    | Some("examples") => Declared::Known(Group::Examples),
    | Some(_) => Declared::Unknown,
  }
}

fn components(path: &str) -> impl Iterator<Item = &str> + '_ {
  path.split('/').filter(|part| !part.is_empty() && *part != ".")
}

fn is_inside(src_dir: &str, dir: &str) -> bool {
  let mut own = components(src_dir);
  !components(src_dir).any(|part| part == "..") && components(dir).all(|part| own.next() == Some(part))
}

/// Reads the facts from the `rust_paths`, `group` and `src_dir` of a target file and decides it.
pub fn judge_target<'a>(
  rust_paths: impl Iterator<Item = &'a str>,
  group: Option<&str>,
  src_dir: &str,
  dirs: Directories<'_>,
) -> TargetVerdict {
  let mut rust = Groups { product: false, tooling: false, examples: false };
  for path in rust_paths {
    match components(path).next() {
      | Some("crates") => rust.product = true,
      | Some("examples") => rust.examples = true,
      | _ => rust.tooling = true,
    }
  }
  let inside = Groups {
    product:  is_inside(src_dir, dirs.product),
    tooling:  is_inside(src_dir, dirs.tooling),
    examples: is_inside(src_dir, dirs.examples),
  };
  target_verdict(rust, declared(group), inside)
}
