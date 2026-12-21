// SPDX-License-Identifier: Apache-2.0
#![no_std]
//! Pure issue classification and reconciliation domain sharing `.github/labeler.yml` rules (#748).

extern crate alloc;

mod classify;
mod explicit_issue_type;
mod glob;
mod glob_token;
mod issue_input;
mod issue_snapshot;
mod label_rule;
mod paths;
mod reconcile;
mod write_decision;

pub use classify::{classify_issue, select_explicit_issue_type, should_emit_label};
pub use explicit_issue_type::ExplicitIssueType;
pub use glob::{matches_glob, next_glob_token, step_double_star, step_double_star_slash, step_literal, step_star};
pub use glob_token::GlobToken;
pub use issue_input::IssueInput;
pub use issue_snapshot::IssueSnapshot;
pub use label_rule::LabelRule;
pub use paths::{extract_candidate_paths, match_rules_for_paths, strip_untrusted_boilerplate};
pub use reconcile::{
  ascii_lower_byte, decide_issue_write, eq_ignore_ascii_case_bytes, missing_labels, plan_issue_write,
  reconcile_after_recheck, should_add_missing_label,
};
pub use write_decision::WriteDecision;
