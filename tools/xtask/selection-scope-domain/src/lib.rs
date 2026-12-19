// SPDX-License-Identifier: Apache-2.0
//! Whether the local Rust preflight may skip its stages for a documentation-only change (#1656).
//!
//! The local preflight (`scripts/check_pr.sh`) selects Rust packages with
//! `scripts/select_rust_scope.py`, which checks the owning package before its non-Rust
//! inputs. A Markdown file inside a workspace member outside `crates/`, such as
//! `examples/README.md`, therefore selects the whole workspace even though the CI
//! `docs-only` classification skips every Rust stage for the same change. This crate
//! holds the pure decision the CLI in `xtask` applies before that scope selection.
#![no_std]

/// What the changed paths say about the change (#1656).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Verdict {
  /// Every changed path is a documentation path and at least one path changed.
  pub docs_only: bool,
}

/// The facts the CLI reads from the changed paths: whether there is any change, and
/// whether every changed path is a documentation path. An empty change is not
/// documentation-only (the CLI sets `changed` to false), so it keeps the regular selection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Change {
  pub changed: bool,
  pub docs:    bool,
}

/// Decides whether the changed paths are a documentation-only change (#1656).
pub fn verdict(change: Change) -> Verdict {
  Verdict { docs_only: change.changed && change.docs }
}

impl Verdict {
  /// Stable code printed by the CLI and named by the Quint spec.
  pub fn code(self) -> &'static str {
    if self.docs_only {
      "docs-only"
    } else {
      "regular"
    }
  }
}
