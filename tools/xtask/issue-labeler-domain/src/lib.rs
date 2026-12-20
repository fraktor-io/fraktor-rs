// SPDX-License-Identifier: Apache-2.0
#![no_std]
//! Pure issue classification and reconciliation domain sharing `.github/labeler.yml` rules (#748).

extern crate alloc;

mod classify;
mod glob;
mod issue_input;
mod issue_snapshot;
mod label_rule;
mod paths;
mod reconcile;

pub use classify::classify_issue;
pub use glob::matches_glob;
pub use issue_input::IssueInput;
pub use issue_snapshot::IssueSnapshot;
pub use label_rule::LabelRule;
pub use paths::{extract_candidate_paths, match_rules_for_paths, strip_untrusted_boilerplate};
pub use reconcile::{missing_labels, plan_issue_write, reconcile_after_recheck};
