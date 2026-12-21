// SPDX-License-Identifier: Apache-2.0
//! Pure `#![no_std]` decision logic for `xtask public-api-coverage` (#1909, #1741).
//!
//! Owns:
//! - Exclusion and evidence profile shape validation.
//! - Inventory vs. ledger entry verdict classification.
//! - Batched MBT trace-read deduplication planning and per-reference verdict aggregation.
//! - Baseline snapshot integrity and overall gate pass/fail verdicts.
#![no_std]

mod axis_verdict;
mod batch_step_action;
mod entry_fact;
mod entry_verdict;
mod exclusion_context;
mod exclusion_error;
mod exclusion_kind;
mod gate_counts;
mod gate_outcome;
mod replay_outcome;
#[cfg(test)]
#[path = "lib_test.rs"]
mod tests;

pub use axis_verdict::AxisVerdict;
pub use batch_step_action::BatchStepAction;
pub use entry_fact::EntryFact;
pub use entry_verdict::EntryVerdict;
pub use exclusion_context::ExclusionContext;
pub use exclusion_error::ExclusionError;
pub use exclusion_kind::ExclusionKind;
pub use gate_counts::GateCounts;
pub use gate_outcome::GateOutcome;
pub use replay_outcome::ReplayOutcome;

/// Validates the shape of an exclusion profile entry.
///
/// Every exclusion requires a non-empty meaningful `reason` and only its permitted JSON keys.
/// `BaselineGap` additionally requires `priority` in `1..=3`.
pub fn validate_exclusion_profile(
  kind: ExclusionKind,
  has_meaningful_reason: bool,
  has_only_allowed_keys: bool,
  priority: u8,
) -> bool {
  if !has_meaningful_reason || !has_only_allowed_keys {
    return false;
  }
  match kind {
    | ExclusionKind::BaselineGap => matches!(priority, 1..=3),
    | ExclusionKind::PureDtoAccessor
    | ExclusionKind::ReexportFacade
    | ExclusionKind::TestHarness
    | ExclusionKind::PendingIssue => true,
  }
}

/// Validates the shape of a verification evidence profile entry.
///
/// Requires at least one verification axis, a meaningful `scope`, no unknown keys,
/// non-empty reference lists on every declared axis, and no duplicate references within an axis.
pub fn validate_evidence_profile(
  axis_count: u32,
  has_meaningful_scope: bool,
  has_only_allowed_keys: bool,
  all_axes_non_empty: bool,
  has_duplicate_refs: bool,
) -> bool {
  axis_count >= 1 && has_meaningful_scope && has_only_allowed_keys && all_axes_non_empty && !has_duplicate_refs
}

/// Checks whether an exclusion kind is permitted for a specific public API signature.
pub fn validate_exclusion_for_api(kind: ExclusionKind, ctx: ExclusionContext) -> Option<ExclusionError> {
  match kind {
    | ExclusionKind::BaselineGap => {
      if ctx.in_legacy_baseline {
        None
      } else {
        Some(ExclusionError::NotInBaseline)
      }
    },
    | ExclusionKind::ReexportFacade => {
      if ctx.is_namespace_or_reexport {
        None
      } else {
        Some(ExclusionError::NotNamespaceOrReexport)
      }
    },
    | ExclusionKind::TestHarness => {
      if ctx.is_testkit_api {
        None
      } else {
        Some(ExclusionError::NotTestkitApi)
      }
    },
    | ExclusionKind::PureDtoAccessor | ExclusionKind::PendingIssue => None,
  }
}

/// Classifies one API signature against the AST inventory, ledger row, and resolved profile.
///
/// Returns `None` when the API is absent from both inventory and ledger.
pub fn classify_entry(fact: EntryFact) -> Option<EntryVerdict> {
  match (fact.in_inventory, fact.in_ledger) {
    | (false, false) => None,
    | (true, false) => Some(EntryVerdict::UnregisteredApi),
    | (false, true) => Some(EntryVerdict::StaleApi),
    | (true, true) => {
      if !fact.profile_known {
        Some(EntryVerdict::UnknownProfile)
      } else if fact.is_excluded {
        if fact.exclusion_valid {
          Some(EntryVerdict::Excluded)
        } else {
          Some(EntryVerdict::InvalidExclusion)
        }
      } else {
        Some(EntryVerdict::Verified)
      }
    },
  }
}

/// Decides whether a replay path needs to be enqueued into the single batched `trace-read` pass
/// or can reuse the cached verdict from an earlier profile reference.
pub fn plan_replay_registration(already_scheduled: bool) -> BatchStepAction {
  if already_scheduled {
    BatchStepAction::ReuseCached
  } else {
    BatchStepAction::Enqueue
  }
}

/// Combines two individual replay outcomes into a single pass/fail outcome.
pub fn combine_outcomes(left: ReplayOutcome, right: ReplayOutcome) -> ReplayOutcome {
  match (left, right) {
    | (ReplayOutcome::Passed, ReplayOutcome::Passed) => ReplayOutcome::Passed,
    | _ => ReplayOutcome::Failed,
  }
}

/// Computes the per-reference MBT axis verdict from the batched `trace-read` outcomes of its
/// positive replay and negative controls.
pub fn batched_ref_verdict(
  schema_valid: bool,
  positive_outcome: ReplayOutcome,
  controls_outcome: ReplayOutcome,
) -> AxisVerdict {
  if !schema_valid {
    return AxisVerdict::BrokenEvidence;
  }
  match combine_outcomes(positive_outcome, controls_outcome) {
    | ReplayOutcome::Passed => AxisVerdict::Passed,
    | ReplayOutcome::Failed => AxisVerdict::BrokenEvidence,
  }
}

/// Computes the per-reference MBT axis verdict in the legacy per-reference model (count of
/// failing negative controls). Proven equivalent to `batched_ref_verdict`.
pub fn per_ref_verdict(schema_valid: bool, positive_passed: bool, failed_controls: u32) -> AxisVerdict {
  if schema_valid && positive_passed && failed_controls == 0 {
    AxisVerdict::Passed
  } else {
    AxisVerdict::BrokenEvidence
  }
}

/// Checks whether the baseline snapshot file is valid: either empty or matching the pinned SHA-256.
pub fn baseline_snapshot_valid(is_empty: bool, matches_pinned_hash: bool) -> bool {
  is_empty || matches_pinned_hash
}

/// Computes the overall gate outcome from all violation counters.
pub fn gate_verdict(counts: GateCounts) -> GateOutcome {
  if counts.unregistered == 0
    && counts.stale == 0
    && counts.unknown_profile == 0
    && counts.invalid_exclusion == 0
    && counts.invalid_profile == 0
    && counts.unused_profile == 0
    && counts.broken_evidence == 0
  {
    GateOutcome::Pass
  } else {
    GateOutcome::Fail
  }
}
