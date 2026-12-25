// SPDX-License-Identifier: Apache-2.0

//! Unit and property tests for `VisitStack`, `ResolveVerdict`, and `ExpansionBudget` (#1012).

use fraktor_config_domain::resolve::{
  ExpansionBudget, ExpansionError, ResolveVerdict, StackWindow, VisitError, VisitStack,
};

#[test]
fn visit_stack_push_rejects_cycles_and_enforces_capacity() {
  let mut stack = VisitStack::new(3);
  assert!(stack.is_empty());
  assert_eq!(stack.len(), 0);
  assert_eq!(stack.capacity(), 3);
  assert_eq!(stack.as_slice(), &[]);

  assert_eq!(stack.push(10), Ok(()));
  assert_eq!(stack.push(20), Ok(()));
  assert!(stack.contains(10));
  assert!(stack.contains(20));
  assert!(!stack.contains(30));
  assert_eq!(stack.as_slice(), &[10, 20]);

  assert_eq!(stack.push(10), Err(VisitError::Cycle));
  assert_eq!(stack.len(), 2);

  assert_eq!(stack.push(30), Ok(()));
  assert_eq!(stack.len(), 3);

  // At capacity: existing members still report Cycle; fresh nodes report DepthExceeded.
  assert_eq!(stack.push(20), Err(VisitError::Cycle));
  assert_eq!(stack.push(40), Err(VisitError::DepthExceeded));
  assert_eq!(stack.len(), 3);
  assert_eq!(stack.as_slice(), &[10, 20, 30]);
}

#[test]
fn visit_stack_pop_restores_state_after_push() {
  let mut stack = VisitStack::new(4);
  assert_eq!(stack.pop(), None);

  assert_eq!(stack.push(1), Ok(()));
  assert_eq!(stack.push(2), Ok(()));
  let snapshot = stack.clone();

  assert_eq!(stack.push(3), Ok(()));
  assert_eq!(stack.pop(), Some(3));
  assert_eq!(stack, snapshot);

  assert_eq!(stack.pop(), Some(2));
  assert_eq!(stack.pop(), Some(1));
  assert_eq!(stack.pop(), None);
  assert!(stack.is_empty());
}

#[test]
fn visit_stack_clamps_capacity_to_max_capacity() {
  let mut stack = VisitStack::new(VisitStack::MAX_CAPACITY + 100);
  assert_eq!(stack.capacity(), VisitStack::MAX_CAPACITY);

  for id in 0..VisitStack::MAX_CAPACITY {
    assert_eq!(stack.push(id as u32), Ok(()));
  }
  assert_eq!(stack.len(), VisitStack::MAX_CAPACITY);
  assert_eq!(stack.push(VisitStack::MAX_CAPACITY as u32), Err(VisitError::DepthExceeded));
}

#[test]
fn resolve_verdict_table_matches_hocon_rules() {
  for optional in [false, true] {
    for tree_present in [false, true] {
      for use_env_fallback in [false, true] {
        for env_present in [false, true] {
          let verdict = ResolveVerdict::decide(optional, tree_present, use_env_fallback, env_present);
          if tree_present {
            assert_eq!(verdict, ResolveVerdict::UseTreeValue);
            assert!(verdict.yields_value());
            assert!(!verdict.is_error());
          } else if use_env_fallback && env_present {
            assert_eq!(verdict, ResolveVerdict::UseEnvFallback);
            assert!(verdict.yields_value());
            assert!(!verdict.is_error());
          } else if optional {
            assert_eq!(verdict, ResolveVerdict::OmitOptional);
            assert!(!verdict.yields_value());
            assert!(!verdict.is_error());
          } else {
            assert_eq!(verdict, ResolveVerdict::ErrorUnresolved);
            assert!(!verdict.yields_value());
            assert!(verdict.is_error());
          }
        }
      }
    }
  }
}

#[test]
fn expansion_budget_bounds_bytes_and_steps_and_stays_exhausted() {
  let mut budget = ExpansionBudget::new(100, 3);
  assert_eq!(budget.bytes(), 0);
  assert_eq!(budget.max_bytes(), 100);
  assert_eq!(budget.steps(), 0);
  assert_eq!(budget.max_steps(), 3);
  assert!(!budget.is_exhausted());

  assert_eq!(budget.consume(40, 1), Ok(()));
  assert_eq!(budget.consume(60, 1), Ok(()));
  assert_eq!(budget.bytes(), 100);
  assert_eq!(budget.steps(), 2);
  assert!(!budget.is_exhausted());

  assert_eq!(budget.consume(1, 0), Err(ExpansionError::BytesExceeded));
  assert!(budget.is_exhausted());
  assert_eq!(budget.bytes(), 100);
  assert_eq!(budget.steps(), 2);

  // Exhaustion is sticky even for zero-cost calls.
  assert_eq!(budget.consume(0, 0), Err(ExpansionError::Exhausted));
  assert!(budget.is_exhausted());
}

#[test]
fn expansion_budget_rejects_steps_and_u64_max_overflow() {
  let mut step_budget = ExpansionBudget::new(u64::MAX, 2);
  assert_eq!(step_budget.consume(10, 2), Ok(()));
  assert_eq!(step_budget.consume(0, 1), Err(ExpansionError::StepsExceeded));
  assert!(step_budget.is_exhausted());
  assert_eq!(step_budget.consume(0, 0), Err(ExpansionError::Exhausted));

  // Exponential fan-out style doubling cannot wrap u64::MAX.
  let mut wide_budget = ExpansionBudget::new(u64::MAX, u64::MAX);
  assert_eq!(wide_budget.consume(u64::MAX - 10, 1), Ok(()));
  assert_eq!(wide_budget.consume(11, 1), Err(ExpansionError::BytesExceeded));
  assert!(wide_budget.is_exhausted());
}

#[test]
fn stack_window_selects_strictly_below_current_index() {
  let top = StackWindow::below(4, 0);
  assert_eq!(top.start(), 1);
  assert_eq!(top.end(), 4);
  assert_eq!(top.len(), 3);
  assert!(!top.is_empty());
  assert!(!top.contains(0));
  assert!(top.contains(1));
  assert!(top.contains(3));
  assert!(!top.contains(4));

  let mid = StackWindow::below(4, 2);
  assert_eq!(mid.start(), 3);
  assert_eq!(mid.end(), 4);
  assert_eq!(mid.len(), 1);
  assert!(!mid.contains(2));
  assert!(mid.contains(3));

  let bottom = StackWindow::below(4, 3);
  assert!(bottom.is_empty());
  assert_eq!(bottom.len(), 0);
  assert!(!bottom.contains(3));

  let oob = StackWindow::below(4, 10);
  assert!(oob.is_empty());
  assert_eq!(oob.len(), 0);
  assert!(!oob.contains(10));

  let empty = StackWindow::below(0, 0);
  assert!(empty.is_empty());
  assert!(!empty.contains(0));

  let max_edge = StackWindow::below(usize::MAX, usize::MAX);
  assert!(max_edge.is_empty());
  assert!(!max_edge.contains(usize::MAX));
}
