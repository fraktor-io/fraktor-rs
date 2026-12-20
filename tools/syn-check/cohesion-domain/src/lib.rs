// SPDX-License-Identifier: Apache-2.0
//! Strict ratchet shared by directory and prefix counts.
#![no_std]

use core::iter;

/// Maximum direct leaves without a directory lock.
pub const FLAT_LIMIT: u32 = 20;
/// Six or more files of one prefix group (its leaves and a joined head) require a lock.
pub const PREFIX_LIMIT: u32 = 5;

/// Everything the ratchet needs to know about one metric of one directory.
///
/// `base_cap` is the row in the lock the checker was built with, `cand_cap` the
/// row in the lock of the scanned checkout. `added_leaf` says whether the scanned
/// directory holds a leaf that the directory of the base checkout did not.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DirFacts {
  pub count: u32,
  pub limit: u32,
  pub base_cap: Option<u32>,
  pub cand_cap: Option<u32>,
  pub added_leaf: bool,
}

/// The one judgement of a metric. Every variant except `Clean` is a violation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
  Clean,
  Overflow,
  Stale,
  Tighten,
  Growth,
  NewRow,
  RaisedRow,
  ClosedDirAddition,
}

/// Rows can only shrink against the base. A row must track the exact excess,
/// and a locked directory accepts no leaf the base directory did not have.
pub fn judge(facts: DirFacts) -> Verdict {
  match facts.cand_cap {
    | None => {
      if facts.count > facts.limit {
        Verdict::Overflow
      } else {
        Verdict::Clean
      }
    },
    | Some(cap) => match facts.base_cap {
      | None => Verdict::NewRow,
      | Some(base) => {
        if cap > base {
          Verdict::RaisedRow
        } else if facts.count <= facts.limit {
          Verdict::Stale
        } else if facts.added_leaf {
          Verdict::ClosedDirAddition
        } else if facts.count > cap {
          Verdict::Growth
        } else if facts.count < cap {
          Verdict::Tighten
        } else {
          Verdict::Clean
        }
      },
    },
  }
}

/// The first and last burn-down issue of #1080 a lock row may name.
pub const FIRST_BURN_DOWN: u32 = 1081;
pub const LAST_BURN_DOWN: u32 = 1084;

/// Whether a lock row names an open burn-down issue. Every variant except `Open` is a violation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tracking {
  Open,
  Missing,
  Outside,
  Closed,
}

/// Judges the issue a lock row names against the burn-down issues `first..=last`.
/// `closed` says whether that issue is closed and is not read for a row naming none.
pub fn track(issue: Option<u32>, first: u32, last: u32, closed: bool) -> Tracking {
  match issue {
    | None => Tracking::Missing,
    | Some(id) => {
      if id < first || id > last {
        Tracking::Outside
      } else if closed {
        Tracking::Closed
      } else {
        Tracking::Open
      }
    },
  }
}

/// Whether a direct Rust file counts. Tests, build output, Cargo target roots,
/// crate roots (`src/lib.rs`, `src/main.rs`, `build.rs` of a package), module roots
/// with a sibling directory, and `mod.rs` do not.
pub fn is_leaf(test_or_output: bool, target_root: bool, crate_root: bool, module_root: bool, mod_file: bool) -> bool {
  !test_or_output && !target_root && !crate_root && !module_root && !mod_file
}

/// Whether `foo.rs` joins the `foo_` group. `candidate` says the file would be a leaf if it
/// had no sibling `foo/` directory, and `members` counts the leaves named `foo_*`. A head
/// joins only a group that has a member.
pub fn head_joins(candidate: bool, members: u32) -> bool {
  candidate && members > 0
}

/// One counted metric of a directory: all its leaves, or the files sharing one filename prefix.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Metric<'a> {
  Flat,
  Prefix(&'a str),
}

/// Metrics contributed by one leaf.
pub fn contributions(stem: &str, leaf: bool) -> impl Iterator<Item = Metric<'_>> {
  let prefixes = stem.match_indices('_').filter(|(end, _)| *end > 0).map(|(end, _)| Metric::Prefix(&stem[..end]));
  iter::once(Metric::Flat).chain(prefixes).filter(move |_| leaf)
}

/// Where a scan reads its package-cohesion lock from (#1077, #1938).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LockSource {
  /// The lock embedded in the checker binary.
  Embedded,
  /// `--cohesion-baseline` for a tree outside a checkout that has its own lock.
  External,
  /// `--cohesion-baseline` on a scanned path inside a checkout with its own lock; refused.
  Refused,
}

/// A checker built at the base commit judges a candidate checkout by the embedded lock, never the candidate's.
pub fn lock_source(explicit: bool, checkout_lock: bool) -> LockSource {
  match (explicit, checkout_lock) {
    | (false, _) => LockSource::Embedded,
    | (true, false) => LockSource::External,
    | (true, true) => LockSource::Refused,
  }
}
