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

/// Whether `merge_group` Stage 2 tests must run the full workspace (fail-closed)
/// or may restrict to affected crates plus their transitive reverse dependents (#2070).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MergeGroupScope {
  FullWorkspace,
  Selected,
}

impl MergeGroupScope {
  /// Stable code printed by `xtask merge-group-scope`.
  pub fn code(self) -> &'static str {
    match self {
      | Self::FullWorkspace => "full",
      | Self::Selected => "selected",
    }
  }
}

/// Summary of the changed paths for a `merge_group` scope decision (#2070).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MergeGroupDiff {
  /// Whether `git diff` and workspace metadata were readable without error.
  pub diff_readable:   bool,
  /// Whether at least one changed file path was reported.
  pub has_changes:     bool,
  /// Whether every changed file path mapped cleanly to a workspace crate under `crates/`.
  pub all_crate_paths: bool,
}

/// Fail-closed scope decision for `merge_group` Stage 2 tests (#2070).
/// Selects affected crates only when the diff is readable, non-empty, and every changed
/// path belongs to a workspace crate under `crates/`; otherwise falls back to `FullWorkspace`.
pub fn merge_group_scope_decision(diff: MergeGroupDiff) -> MergeGroupScope {
  if diff.diff_readable && diff.has_changes && diff.all_crate_paths {
    MergeGroupScope::Selected
  } else {
    MergeGroupScope::FullWorkspace
  }
}

/// One monotone step of transitive reverse-dependency closure (#2070).
/// If a package depends on an already-selected package (`dep_selected`), it becomes
/// selected; an already-selected package (`pkg_selected`) stays selected.
pub fn propagate_reverse_dep(pkg_selected: bool, dep_selected: bool) -> bool {
  pkg_selected || dep_selected
}

/// Whether an edge `(pkg -> dep)` satisfies reverse-dependency closure:
/// whenever `dep` is selected, `pkg` must also be selected (#2070).
pub fn is_reverse_dep_closed(pkg_selected: bool, dep_selected: bool) -> bool {
  !dep_selected || pkg_selected
}

/// Whether a repository-relative path forces a fail-closed `FullWorkspace` test run (#2070).
/// Root manifests, lockfiles, toolchain files, workflows, scripts, tools, and any path
/// outside `crates/` force `FullWorkspace`.
pub fn is_global_scope_trigger(path: &str) -> bool {
  if path.is_empty()
    || matches!(path, "Cargo.toml" | "Cargo.lock" | "Makefile.toml" | "deny.toml")
    || path.starts_with("rust-toolchain")
    || path.starts_with(".github/")
    || path.starts_with("scripts/")
    || path.starts_with("tools/")
  {
    return true;
  }
  !path.starts_with("crates/")
}

impl MergeGroupDiff {
  /// Fail-closed scope decision for `merge_group` Stage 2 tests (#2070).
  /// Delegates to the Aeneas/Lean-verified `merge_group_scope_decision` pure function.
  pub fn scope_decision(self) -> MergeGroupScope {
    merge_group_scope_decision(self)
  }
}
