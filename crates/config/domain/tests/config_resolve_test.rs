// SPDX-License-Identifier: Apache-2.0

//! Unit and property tests for `VisitStack`, `ResolveVerdict`, and `ExpansionBudget` (#1012).

use fraktor_config_domain::resolve::{
  CycleVerdict, ExpansionBudget, ExpansionError, LookupRestriction, MemoScope, ResolveVerdict, StackWindow, VisitError,
  VisitStack,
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
fn stack_window_shows_only_the_layers_below_the_current_one() {
  for len in 0..5 {
    for current in 0..7 {
      let window = StackWindow::below(current, len);
      let visible: Vec<usize> = (window.start()..window.end()).collect();
      let below: Vec<usize> = (0..len).filter(|layer| *layer > current).collect();
      assert_eq!(visible, below, "current {current}, length {len}");
      assert_eq!(window.is_empty(), below.is_empty());
    }
  }
  assert!(StackWindow::below(usize::MAX, usize::MAX).is_empty());
}

#[test]
fn lookup_restrictions_only_narrow() {
  let subtree = LookupRestriction::subtree;
  let whole_field = LookupRestriction::whole_field;
  assert!(subtree(1).narrows(subtree(2)));
  assert!(subtree(1).narrows(whole_field(1)));
  assert!(!whole_field(1).narrows(subtree(1)));
  assert!(!subtree(1).narrows(subtree(1)));
  assert!(!subtree(2).narrows(whole_field(1)));
  assert!(subtree(1).covers(0) && subtree(1).covers(3));
  assert!(whole_field(1).covers(0) && !whole_field(1).covers(1));
}

#[test]
fn memo_scope_keeps_restricted_results_out_of_the_document() {
  for has_value in [false, true] {
    assert_eq!(MemoScope::decide(false, None, 2, has_value), MemoScope::Document);
    assert_eq!(MemoScope::decide(false, Some(2), 2, has_value), MemoScope::Document);
    assert_eq!(MemoScope::decide(true, None, 2, has_value), MemoScope::Restricted);
    assert_eq!(MemoScope::decide(true, Some(2), 2, has_value), MemoScope::Restricted);
  }
  for restricted in [false, true] {
    assert_eq!(MemoScope::decide(restricted, Some(1), 2, true), MemoScope::Pending);
    assert_eq!(MemoScope::decide(restricted, Some(1), 2, false), MemoScope::Discard);
  }
}

#[test]
fn cycle_verdict_omits_only_optional_links_of_the_cycle() {
  assert_eq!(CycleVerdict::decide(true, 1, 2), CycleVerdict::Omit);
  assert_eq!(CycleVerdict::decide(true, 2, 2), CycleVerdict::Omit);
  assert_eq!(CycleVerdict::decide(true, 3, 2), CycleVerdict::Fail);
  assert_eq!(CycleVerdict::decide(false, 1, 2), CycleVerdict::Fail);
}
