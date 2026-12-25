// SPDX-License-Identifier: Apache-2.0

//! Exhaustive unit tests for `ValueKind` and `MergeDecision` (#1011).

use fraktor_config_domain::merge::{MergeDecision, ValueKind};

const KINDS: [ValueKind; 5] =
  [ValueKind::Absent, ValueKind::Scalar, ValueKind::List, ValueKind::Object, ValueKind::ClosedObject];

#[test]
fn merge_decision_table_matches_hocon_rules() {
  use MergeDecision::{CloseWinner, KeepAbsent, KeepWinner, MergeObjects, TakeFallback};
  let expected = [
    [KeepAbsent, TakeFallback, TakeFallback, TakeFallback, TakeFallback],
    [KeepWinner, KeepWinner, KeepWinner, KeepWinner, KeepWinner],
    [KeepWinner, KeepWinner, KeepWinner, KeepWinner, KeepWinner],
    [KeepWinner, CloseWinner, CloseWinner, MergeObjects, MergeObjects],
    [KeepWinner, KeepWinner, KeepWinner, KeepWinner, KeepWinner],
  ];
  for (winner, row) in KINDS.into_iter().zip(expected) {
    for (fallback, decision) in KINDS.into_iter().zip(row) {
      assert_eq!(MergeDecision::decide(winner, fallback), decision, "{winner:?} with fallback {fallback:?}");
    }
  }
}

#[test]
fn fallback_result_kind_is_associative_across_all_triples() {
  let combine = |a, b| MergeDecision::decide(a, b).result_kind(a, b);
  for a in KINDS {
    for b in KINDS {
      for c in KINDS {
        assert_eq!(combine(combine(a, b), c), combine(a, combine(b, c)), "({a:?}, {b:?}, {c:?})");
      }
    }
  }
}

#[test]
fn resolved_non_objects_are_idempotent_and_lists_never_merge() {
  for winner in KINDS {
    for fallback in KINDS {
      let decision = MergeDecision::decide(winner, fallback);
      if matches!(winner, ValueKind::Scalar | ValueKind::List) {
        assert_eq!(decision, MergeDecision::KeepWinner);
        assert_eq!(decision.result_kind(winner, fallback), winner);
      }
      if winner == ValueKind::List || fallback == ValueKind::List {
        assert_ne!(decision, MergeDecision::MergeObjects);
      }
    }
  }
}
