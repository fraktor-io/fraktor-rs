// SPDX-License-Identifier: Apache-2.0
use super::*;

#[test]
fn exclusion_profile_validation_enforces_priority_for_baseline_gap() {
  for priority in 1..=3 {
    assert!(validate_exclusion_profile(ExclusionKind::BaselineGap, true, true, priority));
  }
  for priority in [0, 4, 255] {
    assert!(!validate_exclusion_profile(ExclusionKind::BaselineGap, true, true, priority));
  }
  assert!(!validate_exclusion_profile(ExclusionKind::BaselineGap, false, true, 1));
  assert!(!validate_exclusion_profile(ExclusionKind::BaselineGap, true, false, 1));
  assert!(validate_exclusion_profile(ExclusionKind::PureDtoAccessor, true, true, 0));
  assert!(validate_exclusion_profile(ExclusionKind::PendingIssue, true, true, 0));
}

#[test]
fn evidence_profile_validation_requires_axis_scope_and_unique_refs() {
  assert!(validate_evidence_profile(1, true, true, true, false));
  assert!(!validate_evidence_profile(0, true, true, true, false));
  assert!(!validate_evidence_profile(1, false, true, true, false));
  assert!(!validate_evidence_profile(1, true, false, true, false));
  assert!(!validate_evidence_profile(1, true, true, false, false));
  assert!(!validate_evidence_profile(1, true, true, true, true));
}

#[test]
fn exclusion_for_api_enforces_context_invariants() {
  let empty = ExclusionContext { in_legacy_baseline: false, is_namespace_or_reexport: false, is_testkit_api: false };
  assert_eq!(validate_exclusion_for_api(ExclusionKind::BaselineGap, empty), Some(ExclusionError::NotInBaseline));
  assert_eq!(
    validate_exclusion_for_api(ExclusionKind::ReexportFacade, empty),
    Some(ExclusionError::NotNamespaceOrReexport)
  );
  assert_eq!(validate_exclusion_for_api(ExclusionKind::TestHarness, empty), Some(ExclusionError::NotTestkitApi));
  assert_eq!(validate_exclusion_for_api(ExclusionKind::PureDtoAccessor, empty), None);
  assert_eq!(validate_exclusion_for_api(ExclusionKind::PendingIssue, empty), None);

  let full = ExclusionContext { in_legacy_baseline: true, is_namespace_or_reexport: true, is_testkit_api: true };
  assert_eq!(validate_exclusion_for_api(ExclusionKind::BaselineGap, full), None);
  assert_eq!(validate_exclusion_for_api(ExclusionKind::ReexportFacade, full), None);
  assert_eq!(validate_exclusion_for_api(ExclusionKind::TestHarness, full), None);
}

#[test]
fn entry_classification_covers_all_verdicts() {
  assert_eq!(
    classify_entry(EntryFact {
      in_inventory: false,
      in_ledger: false,
      profile_known: false,
      is_excluded: false,
      exclusion_valid: false,
    }),
    None
  );
  assert_eq!(
    classify_entry(EntryFact {
      in_inventory: true,
      in_ledger: false,
      profile_known: false,
      is_excluded: false,
      exclusion_valid: false,
    }),
    Some(EntryVerdict::UnregisteredApi)
  );
  assert_eq!(
    classify_entry(EntryFact {
      in_inventory: false,
      in_ledger: true,
      profile_known: true,
      is_excluded: false,
      exclusion_valid: true,
    }),
    Some(EntryVerdict::StaleApi)
  );
  assert_eq!(
    classify_entry(EntryFact {
      in_inventory: true,
      in_ledger: true,
      profile_known: false,
      is_excluded: false,
      exclusion_valid: false,
    }),
    Some(EntryVerdict::UnknownProfile)
  );
  assert_eq!(
    classify_entry(EntryFact {
      in_inventory: true,
      in_ledger: true,
      profile_known: true,
      is_excluded: true,
      exclusion_valid: false,
    }),
    Some(EntryVerdict::InvalidExclusion)
  );
  assert_eq!(
    classify_entry(EntryFact {
      in_inventory: true,
      in_ledger: true,
      profile_known: true,
      is_excluded: true,
      exclusion_valid: true,
    }),
    Some(EntryVerdict::Excluded)
  );
  assert_eq!(
    classify_entry(EntryFact {
      in_inventory: true,
      in_ledger: true,
      profile_known: true,
      is_excluded: false,
      exclusion_valid: false,
    }),
    Some(EntryVerdict::Verified)
  );
}

#[test]
fn batched_and_per_ref_verdicts_agree_across_all_cases() {
  assert_eq!(plan_replay_registration(false), BatchStepAction::Enqueue);
  assert_eq!(plan_replay_registration(true), BatchStepAction::ReuseCached);
  for schema in [false, true] {
    for pos in [ReplayOutcome::Passed, ReplayOutcome::Failed] {
      for ctrl in [ReplayOutcome::Passed, ReplayOutcome::Failed] {
        let failed_count = if ctrl == ReplayOutcome::Passed { 0 } else { 2 };
        assert_eq!(
          batched_ref_verdict(schema, pos, ctrl),
          per_ref_verdict(schema, pos == ReplayOutcome::Passed, failed_count)
        );
      }
    }
  }
}

#[test]
fn gate_verdict_requires_zero_violations_and_baseline_check_allows_empty_or_pinned() {
  assert_eq!(gate_verdict(GateCounts::default()), GateOutcome::Pass);
  assert_eq!(gate_verdict(GateCounts { broken_evidence: 1, ..GateCounts::default() }), GateOutcome::Fail);
  assert!(baseline_snapshot_valid(true, false));
  assert!(baseline_snapshot_valid(false, true));
  assert!(!baseline_snapshot_valid(false, false));
}
