// SPDX-License-Identifier: Apache-2.0
#![no_std]

//! Content-aware Quint PR spec selection verdict (Refs #1352, #2228).
//!
//! Used by both `quint-pr-specs` (`ci.yml`) and `scripts/quint_pr_changed.py`
//! (`quint-verify-pr.yml`) so both checks share one decision rule.

/// Facts observed for one candidate Quint spec between the PR's base and head.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SpecChange {
  /// The path is a target spec for the current check (a workspace crate `specs/*.qnt`
  /// in `quint-pr-specs`, or a registered spec in `quint-verify-pr`).
  pub target_spec:               bool,
  /// The spec exists at the head (`false` when deleted).
  pub present:                   bool,
  /// The spec file, a transitively imported `.qnt`, or its registration was touched in the diff.
  pub touched:                   bool,
  /// All inputs (base tree, head file, transitive imports, lexing, registration) were readable
  /// and comparable. When `false`, the verdict fails closed to `Verdict::Full`.
  pub comparable:                bool,
  /// The comment-stripped content (modulo resolved import paths) and transitive import closure
  /// match a same-filename spec covered by the same check on the base.
  pub content_matches_base:      bool,
  /// The registration (`quint-verify/*.json`), excluding the `spec` path field, matches that
  /// base spec's registration (or neither is registered).
  pub registration_matches_base: bool,
  /// Whether `ci.yml` typechecks this spec when reduced to `Verdict::Typecheck`
  /// (`true` for workspace crate specs, `false` for specs outside `crates/`).
  /// When `false`, a touched spec is never reduced to `Typecheck` and instead receives `Full`.
  pub typecheck_covered:         bool,
}

/// Check level for one candidate Quint spec on a pull request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
  /// Run the full check (`scripts/quint-check-specs.sh` in `ci.yml`, Apalache in
  /// `quint-verify-pr.yml`).
  Full,
  /// Run `quint typecheck` only (moved or comment-only crate spec; skipped by Apalache).
  Typecheck,
  /// Untouched and unchanged spec; run nothing.
  Skip,
  /// The pull request deletes the spec; run nothing.
  Deleted,
  /// Not a target spec; run nothing.
  Outside,
}

/// Decides the check level for one candidate Quint spec.
///
/// Any present target spec that cannot be compared, whose content or transitive imports differ
/// from every same-filename spec covered by the same check on the base, whose registration
/// differs in any field other than `spec`, or that is touched while not covered by `ci.yml`'s
/// typecheck (`!typecheck_covered`), always receives `Verdict::Full`.
pub fn verdict(change: SpecChange) -> Verdict {
  if !change.target_spec {
    Verdict::Outside
  } else if !change.present {
    Verdict::Deleted
  } else if !change.comparable || !change.content_matches_base || !change.registration_matches_base {
    Verdict::Full
  } else if !change.touched {
    Verdict::Skip
  } else if change.typecheck_covered {
    Verdict::Typecheck
  } else {
    Verdict::Full
  }
}
