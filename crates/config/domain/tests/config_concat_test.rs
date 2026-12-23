// SPDX-License-Identifier: Apache-2.0

//! Unit tests for the value concatenation decisions (#1009).

use fraktor_config_domain::concat::{ConcatDecision, ConcatKind};

const KINDS: [ConcatKind; 3] = [ConcatKind::Simple, ConcatKind::List, ConcatKind::Object];

#[test]
fn concat_decision_joins_equal_kinds_and_rejects_mixed_kinds() {
  let same = [ConcatDecision::JoinStrings, ConcatDecision::AppendLists, ConcatDecision::MergeObjects];
  for (i, left) in KINDS.into_iter().enumerate() {
    for (j, right) in KINDS.into_iter().enumerate() {
      let expected = if i == j { same[i] } else { ConcatDecision::Reject };
      assert_eq!(ConcatDecision::decide(left, right), expected, "{left:?} then {right:?}");
    }
  }
}

#[test]
fn concat_decision_keeps_whitespace_between_simple_values_only() {
  for left in KINDS {
    for right in KINDS {
      let both_simple = left == ConcatKind::Simple && right == ConcatKind::Simple;
      assert_eq!(ConcatDecision::decide(left, right).keeps_whitespace(), both_simple, "{left:?} then {right:?}");
    }
  }
}
