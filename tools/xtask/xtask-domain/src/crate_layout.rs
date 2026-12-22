// SPDX-License-Identifier: Apache-2.0
//! Pure `#![no_std]` decision rules for the `crates/<group>/<role>` layout guard (#2183).

use alloc::{format, string::String};

/// Verdict for one workspace member under `crates/`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MemberVerdict {
  Valid,
  InvalidPackageName,
  WrongDirectory,
}

/// Verdict for one tracked path under `crates/`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TrackedPathVerdict {
  InWorkspaceMember,
  StrayWithReplacement,
  StrayUnknown,
}

/// Verdict for one file's old-path text reference status relative to the allowlist.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RefVerdict {
  Clean,
  Allowed,
  UnlistedReference,
  StaleAllowlistEntry,
  CountMismatch,
}

/// Aggregate verdict of the crate-layout guard.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GuardVerdict {
  Pass,
  Fail,
}

/// Decides whether a workspace member under `crates/` satisfies the Issue #2183 rule.
#[must_use]
pub fn member_verdict(valid_package_name: bool, matches_expected_dir: bool) -> MemberVerdict {
  if !valid_package_name {
    MemberVerdict::InvalidPackageName
  } else if matches_expected_dir {
    MemberVerdict::Valid
  } else {
    MemberVerdict::WrongDirectory
  }
}

/// Decides whether a tracked path under `crates/` belongs to a workspace member or is stray.
#[must_use]
pub fn tracked_path_verdict(in_member: bool, has_known_replacement: bool) -> TrackedPathVerdict {
  if in_member {
    TrackedPathVerdict::InWorkspaceMember
  } else if has_known_replacement {
    TrackedPathVerdict::StrayWithReplacement
  } else {
    TrackedPathVerdict::StrayUnknown
  }
}

/// Decides whether a file's old flat crate-path reference status is clean, allowed, unlisted,
/// stale, or has an unexpected line count. Every allowlist entry records a required line count.
#[must_use]
pub fn ref_verdict(has_old_ref: bool, listed: bool, count_matches: bool) -> RefVerdict {
  match (has_old_ref, listed) {
    | (false, false) => RefVerdict::Clean,
    | (true, false) => RefVerdict::UnlistedReference,
    | (false, true) => RefVerdict::StaleAllowlistEntry,
    | (true, true) => {
      if count_matches {
        RefVerdict::Allowed
      } else {
        RefVerdict::CountMismatch
      }
    },
  }
}

/// Decides the overall guard outcome from the five invariants.
#[must_use]
pub fn guard_verdict(
  all_members_valid: bool,
  no_stray_paths: bool,
  no_unlisted_refs: bool,
  no_stale_allowlist: bool,
  no_count_mismatches: bool,
) -> GuardVerdict {
  if all_members_valid && no_stray_paths && no_unlisted_refs && no_stale_allowlist && no_count_mismatches {
    GuardVerdict::Pass
  } else {
    GuardVerdict::Fail
  }
}

fn is_valid_segment(segment: &str) -> bool {
  let bytes = segment.as_bytes();
  if bytes.is_empty() || bytes[0] == b'-' || bytes[bytes.len() - 1] == b'-' {
    return false;
  }
  bytes.iter().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

/// Maps a `fraktor-*` package name to its expected `crates/<group>/<role>` directory (#2183).
///
/// Rules:
/// - `fraktor-testkit` -> `crates/actor/testkit`
/// - `fraktor-testkit-typed` -> `crates/actor/testkit-typed`
/// - `fraktor-<group>` -> `crates/<group>/bundle`
/// - `fraktor-<group>-<role>` -> `crates/<group>/<role>` (`<role>` must not be `"bundle"`)
#[must_use]
pub fn expected_crate_dir(package_name: &str) -> Option<String> {
  let rest = package_name.strip_prefix("fraktor-")?;
  if rest == "testkit" || rest == "testkit-typed" {
    return Some(format!("crates/actor/{rest}"));
  }
  match rest.split_once('-') {
    | Some((group, role)) => {
      if is_valid_segment(group) && is_valid_segment(role) && role != "bundle" {
        Some(format!("crates/{group}/{role}"))
      } else {
        None
      }
    },
    | None => {
      if is_valid_segment(rest) && rest != "bundle" {
        Some(format!("crates/{rest}/bundle"))
      } else {
        None
      }
    },
  }
}
