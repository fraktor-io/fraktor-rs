// SPDX-License-Identifier: Apache-2.0

//! Exhaustive tests for value and origin decisions in object merges, and for what a copied object merges with (#3631).

use fraktor_config_domain::merge::{FallbackRule, MergeDecision, OperandJoin, OriginDecision, ValueKind};

const KINDS: [ValueKind; 6] = [
  ValueKind::Absent,
  ValueKind::Scalar,
  ValueKind::List,
  ValueKind::Object,
  ValueKind::ClosedObject,
  ValueKind::Unresolved,
];

#[test]
fn nonempty_objects_supply_origins_with_the_winner_as_default() {
  assert_eq!(OriginDecision::decide(false, false), OriginDecision::Both);
  assert_eq!(OriginDecision::decide(false, true), OriginDecision::Winner);
  assert_eq!(OriginDecision::decide(true, false), OriginDecision::Fallback);
  assert_eq!(OriginDecision::decide(true, true), OriginDecision::Winner);
}

#[test]
fn merge_decision_table_matches_hocon_rules() {
  use MergeDecision::{CloseWinner, DelayMerge, KeepAbsent, KeepWinner, MergeObjects, TakeFallback};
  let expected = [
    [KeepAbsent, TakeFallback, TakeFallback, TakeFallback, TakeFallback, TakeFallback],
    [KeepWinner, KeepWinner, KeepWinner, KeepWinner, KeepWinner, KeepWinner],
    [KeepWinner, KeepWinner, KeepWinner, KeepWinner, KeepWinner, KeepWinner],
    [KeepWinner, CloseWinner, CloseWinner, MergeObjects, MergeObjects, DelayMerge],
    [KeepWinner, KeepWinner, KeepWinner, KeepWinner, KeepWinner, KeepWinner],
    [KeepWinner, DelayMerge, DelayMerge, DelayMerge, DelayMerge, DelayMerge],
  ];
  for (winner, row) in KINDS.into_iter().zip(expected) {
    for (fallback, decision) in KINDS.into_iter().zip(row) {
      assert_eq!(MergeDecision::decide(winner, fallback), decision, "{winner:?} with fallback {fallback:?}");
    }
  }
}

#[test]
fn unresolved_winner_and_open_object_over_unresolved_delay_merge() {
  for fallback in KINDS {
    if fallback == ValueKind::Absent {
      assert_eq!(MergeDecision::decide(ValueKind::Unresolved, fallback), MergeDecision::KeepWinner);
    } else {
      assert_eq!(MergeDecision::decide(ValueKind::Unresolved, fallback), MergeDecision::DelayMerge);
      assert_eq!(MergeDecision::DelayMerge.result_kind(ValueKind::Unresolved, fallback), ValueKind::Unresolved);
    }
  }
  assert_eq!(MergeDecision::decide(ValueKind::Object, ValueKind::Unresolved), MergeDecision::DelayMerge);
  assert_eq!(MergeDecision::decide(ValueKind::ClosedObject, ValueKind::Unresolved), MergeDecision::KeepWinner);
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

#[test]
fn a_copy_merges_with_nothing_below_only_when_its_object_has_replaced_a_value() {
  use FallbackRule::{HiddenFromLookup, Ignore, Merge};
  assert_eq!([false, true].map(FallbackRule::of_definition), [Merge, Ignore]);
  let rules = [Merge, HiddenFromLookup, Ignore];
  let kinds = [ValueKind::Object, ValueKind::ClosedObject, ValueKind::ClosedObject];
  assert_eq!(rules.map(FallbackRule::value_kind), kinds);
  assert_eq!(rules.map(FallbackRule::hide_from_lookup), [HiddenFromLookup, HiddenFromLookup, Ignore]);
  assert_eq!(rules.map(FallbackRule::end_lookup), [Merge, Merge, Ignore]);
  for (index, rule) in rules.into_iter().enumerate() {
    for (below_index, below) in rules.into_iter().enumerate() {
      assert_eq!(rule.merge(below), rules[index.max(below_index)], "{rule:?} above {below:?}");
    }
  }
}

#[test]
fn operands_are_joined_early_only_to_keep_a_replaced_value() {
  let bools = [false, true];
  for are_objects in bools {
    for has_replaced in bools {
      for leads_back in bools {
        let expected = match (are_objects, has_replaced, leads_back) {
          | (true, true, false) => OperandJoin::Now,
          | _ => OperandJoin::Later,
        };
        assert_eq!(OperandJoin::decide(are_objects, has_replaced, leads_back), expected);
      }
    }
  }
}
