// SPDX-License-Identifier: Apache-2.0
#![no_std]

//! Which files a pull request changes that ci.yml's quint job checks on the pull request (Refs
//! #1352): the `crates/*/specs/*.qnt` it adds or modifies. Every spec is checked in the hourly run
//! on main.

/// Facts about one path in `git diff --name-only` between the pull request's base and head.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Change {
  /// The path is `crates/<crate>/specs/<name>.qnt` with `<name>` not starting with `.`: a file the
  /// glob `crates/*/specs/*.qnt` of `scripts/quint-check-specs.sh` matches.
  pub crate_spec: bool,
  /// The file exists at the head: the pull request adds or modifies it rather than deleting it.
  pub present:    bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
  /// `scripts/quint-check-specs.sh` checks the spec on the pull request.
  Check,
  /// Not a file of the glob; nothing to check.
  Outside,
  /// The pull request deletes the spec; nothing to check.
  Deleted,
}

/// Checks exactly the specs of the glob that the pull request leaves in place.
pub fn verdict(change: Change) -> Verdict {
  if !change.crate_spec {
    Verdict::Outside
  } else if !change.present {
    Verdict::Deleted
  } else {
    Verdict::Check
  }
}
