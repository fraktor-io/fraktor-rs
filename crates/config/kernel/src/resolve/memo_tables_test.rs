// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use super::MemoTables;
use crate::{
  resolve::{
    evaluation_key::EvaluationKey, layer_stack::LayerStack, node::Node, resolved_slot::ResolvedSlot, retained::Retained,
  },
  value::{ConfigPath, ConfigValue, Origin},
};

const OUTER: EvaluationKey = EvaluationKey::Stack(0);
const MIDDLE: EvaluationKey = EvaluationKey::Stack(1);
const INNER: EvaluationKey = EvaluationKey::Stack(2);

fn slot() -> ResolvedSlot {
  ResolvedSlot::Value(ConfigValue::Int(1, Origin::new("test", 1)))
}

fn head_of(memo: &MemoTables<'_>, key: EvaluationKey) -> Option<usize> {
  memo.pending(key).map(|(head, _)| head)
}

/// Evaluations 0, 1 and 2 are active. 2 waits for 1, and 1 ends with `middle` while it waits for 0.
fn end_middle(middle: Retained<'static>) -> MemoTables<'static> {
  let mut memo = MemoTables::default();
  let mark = memo.mark();
  memo.retain(INNER, Retained::Slot(slot()), false, Some(1), 2, mark);
  assert_eq!(head_of(&memo, INNER), Some(1));
  memo.retain(MIDDLE, middle, false, Some(0), 1, mark);
  memo
}

#[test]
fn results_inside_an_unfinished_evaluation_wait_for_its_head() {
  let mut memo = end_middle(Retained::Slot(slot()));
  assert_eq!(head_of(&memo, MIDDLE), Some(0));
  assert_eq!(head_of(&memo, INNER), Some(0));
  memo.retain(OUTER, Retained::Slot(slot()), false, None, 0, 0);
  assert_eq!(head_of(&memo, INNER), None);
  assert!(memo.completed(INNER).is_some());
}

#[test]
fn results_inside_a_discarded_evaluation_wait_for_its_head() {
  let memo = end_middle(Retained::Node(Node::Omitted));
  assert_eq!(head_of(&memo, MIDDLE), None);
  assert_eq!(head_of(&memo, INNER), Some(0));
}

#[test]
fn only_a_final_value_defines_a_target() {
  let path = ConfigPath::from_segments(["a".into()].to_vec()).expect("path");
  let source = LayerStack { id: 2, path, addressable: true, restricted: true, layers: Vec::new() };
  let mut memo = MemoTables::default();
  memo.retain(INNER, Retained::Slot(slot()), true, Some(0), 1, 0);
  assert!(!memo.define(MIDDLE, &source, slot()));
  assert!(memo.completed(MIDDLE).is_none());
  memo.retain(OUTER, Retained::Slot(slot()), false, None, 0, 0);
  assert!(memo.define(MIDDLE, &source, slot()));
  assert!(memo.completed(MIDDLE).is_some());
}

#[test]
fn withdrawal_drops_only_the_results_since_the_savepoint() {
  let mut memo = MemoTables::default();
  memo.retain(OUTER, Retained::Slot(slot()), false, None, 0, 0);
  let savepoint = memo.savepoint();
  memo.retain(OUTER, Retained::Slot(slot()), false, None, 0, 0);
  memo.retain(MIDDLE, Retained::Slot(slot()), false, None, 0, 0);
  memo.retain(INNER, Retained::Slot(slot()), true, None, 0, 0);
  memo.withdraw(savepoint);
  assert!(memo.completed(OUTER).is_some());
  assert!(memo.completed(MIDDLE).is_none());
  assert!(memo.completed(INNER).is_none());
}
