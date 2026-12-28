// SPDX-License-Identifier: Apache-2.0

//! Unit tests for the value concatenation decisions and list index keys (#1009).

use fraktor_config_kernel_domain::concat::{ConcatDecision, ConcatKind, IndexKey};

const KINDS: [ConcatKind; 4] = [ConcatKind::Simple, ConcatKind::List, ConcatKind::Object, ConcatKind::IndexedObject];

#[test]
fn concat_decision_joins_compatible_kinds_and_rejects_the_rest() {
  use ConcatDecision::{AppendLists, JoinStrings, MergeObjects, Reject};
  let expected = [
    [JoinStrings, Reject, Reject, Reject],
    [Reject, AppendLists, Reject, AppendLists],
    [Reject, Reject, MergeObjects, MergeObjects],
    [Reject, AppendLists, MergeObjects, MergeObjects],
  ];
  for (left, row) in KINDS.into_iter().zip(expected) {
    for (right, decision) in KINDS.into_iter().zip(row) {
      assert_eq!(ConcatDecision::decide(left, right), decision, "{left:?} then {right:?}");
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

#[test]
fn index_key_accepts_only_non_negative_decimal_integers() {
  for (key, value) in [("0", 0), ("7", 7), ("10", 10), ("007", 7), ("18446744073709551615", u64::MAX)] {
    assert_eq!(IndexKey::parse(key.as_bytes()).map(IndexKey::value), Some(value), "{key:?}");
  }
  for key in ["", "-1", "+1", "1a", "a1", " 1", "1.0", "１", "18446744073709551616", "99999999999999999999999"] {
    assert_eq!(IndexKey::parse(key.as_bytes()), None, "{key:?}");
  }
}
