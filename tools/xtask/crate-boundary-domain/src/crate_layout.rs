// SPDX-License-Identifier: Apache-2.0
//! The place and the package name of a crate below `crates/`, and the two tables of exceptions of
//! `scripts/check_crate_packaging.py`. Paths and names are bytes, so that the matching itself is
//! translated to Lean.
mod expected_name;
pub use expected_name::ExpectedName;
mod freeze_notice;
pub use freeze_notice::FreezeNotice;
mod layout_verdict;
pub use layout_verdict::LayoutVerdict;
mod pinned_name;
use alloc::vec::Vec;

pub use pinned_name::PinnedName;

const SLASH: u8 = b'/';
const CRATES: [u8; 7] = *b"crates/";
const BUNDLE: [u8; 6] = *b"bundle";
const DOMAIN: [u8; 6] = *b"domain";
const KERNEL: [u8; 6] = *b"kernel";
const PORT: [u8; 4] = *b"port";
const TESTKIT: [u8; 7] = *b"testkit";
const ADAPTOR_PREFIX: [u8; 8] = *b"adaptor-";
const NAME_PREFIX: [u8; 8] = *b"fraktor-";
const HYPHEN: [u8; 1] = *b"-";

/// Decides one crate from its directory, its package name (`None` when the manifest has no text
/// there), and the two tables. A frozen crate may keep its role, but not another name.
pub fn judge_crate<'a>(
  path: &'a [u8],
  name: Option<&[u8]>,
  pinned: &'a [PinnedName],
  frozen: &[Vec<u8>],
) -> LayoutVerdict<'a> {
  let Some((group, role)) = placement(path) else {
    return LayoutVerdict::WrongDepth;
  };
  if !follows_roles(group, role) && !lists(frozen, path) {
    return LayoutVerdict::WrongRole;
  }
  let expected = expected_name(group, role, pinned_name(pinned, path));
  match name {
    | Some(name) if is_named(name, expected) => LayoutVerdict::Accepted,
    | _ => LayoutVerdict::WrongName(expected),
  }
}

/// Whether `path` is one of `rows`. A row of a table that is not among the crates is stale.
pub fn lists(rows: &[Vec<u8>], path: &[u8]) -> bool {
  let mut index = 0;
  while index < rows.len() {
    if equal(&rows[index], path) {
      return true;
    }
    index += 1;
  }
  false
}

/// What a run says about the frozen crates. The table is never silent.
pub fn notice_for(frozen: &[Vec<u8>]) -> FreezeNotice {
  if frozen.is_empty() {
    FreezeNotice::EmptyTable
  } else {
    FreezeNotice::EachCrate
  }
}

/// The group and the role of `crates/<group>/<role>`. Aeneas has no model of `?` on an `Option`.
fn placement(path: &[u8]) -> Option<(&[u8], &[u8])> {
  match strip_prefix(path, &CRATES) {
    | Some(below) => match split_at_slash(below) {
      | Some((group, role)) => {
        if group.is_empty() || role.is_empty() || split_at_slash(role).is_some() {
          None
        } else {
          Some((group, role))
        }
      },
      | None => None,
    },
    | None => None,
  }
}

/// Whether the last directory is a role, and no other part of the path is one: neither the group
/// nor the name of an adaptor may end in a role.
fn follows_roles(group: &[u8], role: &[u8]) -> bool {
  is_role(role) && !ends_in_role(role) && !ends_in_role(group)
}

/// The closed list of roles.
fn is_role(directory: &[u8]) -> bool {
  equal(directory, &DOMAIN)
    || equal(directory, &KERNEL)
    || equal(directory, &PORT)
    || equal(directory, &TESTKIT)
    || equal(directory, &BUNDLE)
    || is_adaptor(directory)
}

fn is_adaptor(directory: &[u8]) -> bool {
  match strip_prefix(directory, &ADAPTOR_PREFIX) {
    | Some(adaptor) => !adaptor.is_empty(),
    | None => false,
  }
}

/// Whether `directory` is `<something>-<role>`.
fn ends_in_role(directory: &[u8]) -> bool {
  let mut index = 0;
  while index < directory.len() {
    let (_, end) = directory.split_at(index);
    if is_role_suffix(end) {
      return true;
    }
    index += 1;
  }
  false
}

/// Whether `text` is `-<role>`.
fn is_role_suffix(text: &[u8]) -> bool {
  match strip_prefix(text, &HYPHEN) {
    | Some(directory) => is_role(directory),
    | None => false,
  }
}

fn expected_name<'a>(group: &'a [u8], role: &'a [u8], pinned: Option<&'a [u8]>) -> ExpectedName<'a> {
  match pinned {
    | Some(name) => ExpectedName::Pinned(name),
    | None if equal(role, &BUNDLE) => ExpectedName::Bundle { group },
    | None => ExpectedName::Role { group, role },
  }
}

fn is_named(name: &[u8], expected: ExpectedName<'_>) -> bool {
  match expected {
    | ExpectedName::Pinned(pinned) => equal(name, pinned),
    | ExpectedName::Bundle { group } => match strip_prefix(name, &NAME_PREFIX) {
      | Some(rest) => equal(rest, group),
      | None => false,
    },
    | ExpectedName::Role { group, role } => match strip_prefix(name, &NAME_PREFIX) {
      | Some(rest) => is_joined(rest, group, role),
      | None => false,
    },
  }
}

/// Whether `text` is `<group>-<role>`.
fn is_joined(text: &[u8], group: &[u8], role: &[u8]) -> bool {
  match strip_prefix(text, group) {
    | Some(rest) => match strip_prefix(rest, &HYPHEN) {
      | Some(rest) => equal(rest, role),
      | None => false,
    },
    | None => false,
  }
}

/// The name of the first row for `path`.
fn pinned_name<'a>(pinned: &'a [PinnedName], path: &[u8]) -> Option<&'a [u8]> {
  let row = first_row(pinned, path);
  if row < pinned.len() {
    Some(&pinned[row].name)
  } else {
    None
  }
}

/// The position of the first row for `path`, or the number of rows.
fn first_row(pinned: &[PinnedName], path: &[u8]) -> usize {
  let mut index = 0;
  while index < pinned.len() {
    if equal(&pinned[index].path, path) {
      return index;
    }
    index += 1;
  }
  index
}

/// What is before and after the first slash.
fn split_at_slash(text: &[u8]) -> Option<(&[u8], &[u8])> {
  let slash = first_slash(text);
  if slash < text.len() {
    let (before, others) = text.split_at(slash);
    let (_, after) = others.split_at(1);
    Some((before, after))
  } else {
    None
  }
}

/// The position of the first slash, or the length.
fn first_slash(text: &[u8]) -> usize {
  let mut index = 0;
  while index < text.len() {
    if text[index] == SLASH {
      return index;
    }
    index += 1;
  }
  index
}

fn strip_prefix<'a>(text: &'a [u8], prefix: &[u8]) -> Option<&'a [u8]> {
  if prefix.len() > text.len() {
    return None;
  }
  let (start, rest) = text.split_at(prefix.len());
  if equal(start, prefix) {
    Some(rest)
  } else {
    None
  }
}

fn equal(left: &[u8], right: &[u8]) -> bool {
  if left.len() != right.len() {
    return false;
  }
  let mut index = 0;
  while index < left.len() {
    if left[index] != right[index] {
      return false;
    }
    index += 1;
  }
  true
}
