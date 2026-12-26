// SPDX-License-Identifier: Apache-2.0

//! Unit and property tests for `VisitStack`, `ResolveVerdict`, `ExpansionBudget`, and the windows and
//! retention of self-references (#1012, #1015).

use fraktor_config_domain::resolve::{
  ExpansionBudget, ExpansionError, LayerRetention, LayerWindow, OpenWindow, ReadScope, ResolveVerdict, StackWindow,
  TargetRetention, VisitError, VisitStack, WindowAlias, WindowReads, WindowRelevance,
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

#[test]
fn layer_window_looks_backward_only_from_substitutions_and_concatenations() {
  for (stack_len, index) in [(0, 0), (1, 0), (2, 0), (3, 1), (3, 2), (3, 9), (usize::MAX, usize::MAX)] {
    let below = StackWindow::below(stack_len, index);
    for path_windowed in [false, true] {
      let window = LayerWindow::select(false, path_windowed, below);
      assert_eq!(window, LayerWindow::Below(below));
      assert_eq!(window.reads_layers(), index < stack_len && index + 1 < stack_len);
    }
    assert_eq!(LayerWindow::select(true, false, below), LayerWindow::Unwindowed);
    assert_eq!(LayerWindow::select(true, true, below), LayerWindow::Closed);
  }
  assert!(!LayerWindow::Unwindowed.reads_layers());
  assert!(!LayerWindow::Closed.reads_layers());
}

#[test]
fn restarted_visit_stack_accepts_suspended_nodes_within_the_remaining_depth() {
  let mut stack = VisitStack::new(3);
  assert_eq!(stack.push(1), Ok(()));
  let mut inner = stack.restarted();
  assert!(inner.is_empty());
  assert_eq!(inner.capacity(), 2);
  assert_eq!(inner.push(1), Ok(()));
  assert_eq!(inner.push(2), Ok(()));
  assert_eq!(inner.push(3), Err(VisitError::DepthExceeded));
  assert_eq!(stack.as_slice(), &[1]);

  let mut full = inner.restarted();
  assert_eq!(full.capacity(), 0);
  assert_eq!(full.push(1), Err(VisitError::DepthExceeded));
  assert_eq!(VisitStack::new(usize::MAX).restarted().capacity(), VisitStack::MAX_CAPACITY);
}

#[test]
fn only_an_optional_substitution_on_the_cycle_is_omitted() {
  assert_eq!(ResolveVerdict::decide_cycle(true, true), ResolveVerdict::OmitOptional);
  for (optional, on_cycle) in [(true, false), (false, true), (false, false)] {
    assert_eq!(ResolveVerdict::decide_cycle(optional, on_cycle), ResolveVerdict::ErrorUnresolved);
  }
}

fn reentered(windows: &[(u32, u32)], path: u32, definition: u32) -> Option<usize> {
  let windows: Vec<OpenWindow> = windows.iter().map(|&(path, definition)| OpenWindow::new(path, definition)).collect();
  OpenWindow::reentered(&windows, OpenWindow::new(path, definition))
}

#[test]
fn a_definition_is_reentered_only_while_every_other_field_shows_the_same() {
  assert_eq!(reentered(&[], 1, 10), None);
  assert_eq!(reentered(&[(1, 10)], 1, 10), Some(0));
  // Another definition of the field, and the same number at another field.
  assert_eq!(reentered(&[(1, 10)], 1, 11), None);
  assert_eq!(reentered(&[(1, 10)], 2, 10), None);
  // The innermost of the windows that qualify is reported.
  assert_eq!(reentered(&[(1, 10), (1, 10)], 1, 10), Some(1));
  // Another definition of the field itself in between changes nothing for the other fields.
  assert_eq!(reentered(&[(1, 10), (1, 11)], 1, 10), Some(0));
  // Field 2 had no window yet, or moved on to another definition.
  assert_eq!(reentered(&[(1, 10), (2, 20)], 1, 10), None);
  assert_eq!(reentered(&[(2, 20), (1, 10), (2, 21)], 1, 10), None);
  // Field 2 is back at the definition that it showed before.
  assert_eq!(reentered(&[(2, 20), (1, 10), (2, 20)], 1, 10), Some(1));
  assert_eq!(reentered(&[(2, 20), (1, 10), (2, 21), (2, 20)], 1, 10), Some(1));
  // One field that moved on is enough.
  assert_eq!(reentered(&[(2, 20), (3, 30), (1, 10), (2, 20), (3, 31)], 1, 10), None);
}

#[test]
fn a_target_is_retained_unless_it_is_the_missing_link_or_looked_backward() {
  let unread = WindowReads::unread();
  for (is_missing, cycle_broken) in [(false, false), (false, true), (true, false), (true, true)] {
    let complete = if is_missing && cycle_broken { TargetRetention::Discarded } else { TargetRetention::Retained };
    let decide = |reads, open| TargetRetention::decide(true, is_missing, cycle_broken, reads, open);
    // A masked or unresolved result is never the value of the target.
    assert_eq!(TargetRetention::decide(false, is_missing, cycle_broken, unread, 0), TargetRetention::Discarded);
    assert_eq!(decide(unread, 0), complete);
    assert_eq!(decide(unread, 3), complete);
    for found in [false, true] {
      // Windows that the target opened itself are closed again, also when it opened the first one.
      assert_eq!(decide(unread.with_read(0, found), 0), complete);
      assert_eq!(decide(unread.with_read(3, found), 3), complete);
      assert_eq!(decide(unread.with_read(usize::MAX, found), 3), complete);
    }
    // A value from a window around the target.
    assert_eq!(decide(unread.with_read(0, true), 1), TargetRetention::Discarded);
    assert_eq!(decide(unread.with_read(2, true), 3), TargetRetention::Discarded);
    // A window around the target that had no value makes only a missing target the missing link.
    let link = if is_missing { TargetRetention::Discarded } else { TargetRetention::Retained };
    assert_eq!(decide(unread.with_read(0, false), 1), link);
    assert_eq!(decide(unread.with_read(2, false), 3), link);
    // One value is enough, whichever look comes first and wherever the other window is.
    for (value, nothing) in [(0, 1), (1, 0)] {
      assert_eq!(decide(unread.with_read(value, true).with_read(nothing, false), 2), TargetRetention::Discarded);
      assert_eq!(decide(unread.with_read(nothing, false).with_read(value, true), 2), TargetRetention::Discarded);
    }
  }
}

#[test]
fn fields_of_a_target_are_retained_only_outside_windows_and_masks() {
  for (is_masked, open_windows, expected) in [
    (false, 0, TargetRetention::Retained),
    (false, 1, TargetRetention::Discarded),
    (false, usize::MAX, TargetRetention::Discarded),
    (true, 0, TargetRetention::Discarded),
    (true, 1, TargetRetention::Discarded),
  ] {
    assert_eq!(TargetRetention::decide_fields(is_masked, open_windows), expected);
  }
}

#[test]
fn a_layer_is_retained_when_it_is_whole_and_broke_no_cycle() {
  assert_eq!(LayerRetention::decide(true, false), LayerRetention::Retained);
  for (is_whole, cycle_broken) in [(true, true), (false, false), (false, true)] {
    assert_eq!(LayerRetention::decide(is_whole, cycle_broken), LayerRetention::Discarded);
  }
  // The innermost of three windows, the outermost one, and none of them keeps the result.
  let read = [0, 2, 3].map(|enclosing| LayerRetention::windows_read(3, enclosing));
  assert_eq!(read, [3, 1, 0]);
  assert_eq!(LayerRetention::windows_read(0, usize::MAX), 0);
}

#[test]
fn window_reads_keep_the_outermost_look_of_each_kind() {
  let seen = |reads: WindowReads| [0, 1, 2, 3].map(|open| (reads.found_value_in(open), reads.found_nothing_in(open)));
  let unread = WindowReads::unread();
  assert_eq!(seen(unread), [(false, false); 4]);
  let scope = ReadScope::outside();
  let both = [(false, false), (false, true), (true, true), (true, true)];
  let (value, nothing) = (unread.with_read(1, true), unread.with_read(0, false));
  assert_eq!(seen(value.with_read(0, false)), both);
  assert_eq!(seen(value.with_read(2, true).with_read(2, false).with_read(0, false)), both);
  assert_eq!(seen(value.merged(nothing, scope)), both);
  assert_eq!(seen(nothing.merged(value.with_read(2, false), scope)), both);
  assert_eq!(value.merged(unread, scope), value);
  assert_eq!(unread.merged(value, scope), value);
}

#[test]
fn a_value_read_counts_unless_it_settles_the_reference() {
  let outside = ReadScope::outside();
  let chain = outside.in_window(1, WindowAlias::Alias);
  for (scope, settled) in [
    (outside, [false; 4]),
    // The target is reached from the window at 1 by mere substitutions, also through a later window.
    (chain, [false; 4]),
    (chain.in_target(), [false, true, true, true]),
    (chain.in_target().in_window(2, WindowAlias::Alias).in_target(), [false, true, true, true]),
    // Another definition, a concatenation, or a container ends the chain for a target inside it.
    (outside.in_window(1, WindowAlias::Separate).in_target(), [false; 4]),
    (chain.in_window(2, WindowAlias::Separate).in_target(), [false; 4]),
    (chain.in_target().in_concatenation().in_target(), [false; 4]),
    (chain.in_target().in_container().in_target(), [false; 4]),
    // A chain that starts later does not reach back.
    (chain.in_concatenation().in_window(2, WindowAlias::Alias).in_target(), [false, false, true, true]),
    // A field that merges its earlier definitions changes the values from the windows outside it.
    (outside.in_window(1, WindowAlias::Merged).in_target(), [false, true, true, true]),
    (chain.in_window(2, WindowAlias::Merged).in_target(), [false, false, true, true]),
    // A part of the target itself is settled as the target is, and its containers settle everything.
    (chain.in_target().in_concatenation(), [false, true, true, true]),
    (outside.in_target().in_container(), [true; 4]),
    (outside.in_target().in_container().in_concatenation(), [true; 4]),
  ] {
    let unread = WindowReads::unread();
    assert_eq!([0, 1, 2, 3].map(|index| scope.settles(index)), settled, "scope={scope:?}");
    for (index, is_settled) in settled.into_iter().enumerate() {
      let expected = if is_settled { unread } else { unread.with_read(index, true) };
      assert_eq!(unread.with_value_read(index, scope), expected);
      // The same value, read by a target inside this one.
      assert_eq!(unread.merged(unread.with_read(index, true), scope), expected);
      // Earlier reads and missing references stay.
      let earlier = unread.with_read(1, true).with_read(2, false);
      let both = if is_settled { earlier } else { earlier.with_read(index, true) };
      assert_eq!(earlier.with_value_read(index, scope), both);
      assert!(unread.merged(earlier, scope).found_nothing_in(3));
    }
  }
}

#[test]
fn a_value_from_a_broken_cycle_settles_no_mere_reference() {
  let outside = ReadScope::outside();
  let target = outside.in_window(1, WindowAlias::Alias).in_target();
  for (scope, settled) in [
    // Mere substitutions alone lead from the target to the reference.
    (target, false),
    (target.in_target(), false),
    (target.in_window(2, WindowAlias::Alias), false),
    (target.in_window(2, WindowAlias::Merged), false),
    // A container or a concatenation of the target, or a definition that is no alias, reads the value.
    (target.in_container(), true),
    (target.in_container().in_window(2, WindowAlias::Alias), true),
    (target.in_concatenation(), true),
    (target.in_window(2, WindowAlias::Separate), true),
    // The next target is a mere substitution again.
    (target.in_concatenation().in_window(2, WindowAlias::Alias).in_target(), false),
    (outside, false),
  ] {
    let broken = scope.at_value(true);
    assert_eq!([2, 3].map(|index| broken.settles(index)), [settled; 2], "scope={scope:?}");
    assert_eq!(scope.at_value(false), scope);
    // What a target inside this scope reads is judged as before.
    assert_eq!(broken.in_target(), scope.in_target());
  }
}

#[test]
fn a_window_is_an_alias_only_while_mere_unhidden_substitutions_lead_to_it() {
  let outside = ReadScope::outside();
  let chain = outside.in_window(1, WindowAlias::Alias).in_target();
  for (outer, scope, has_outer_value) in [
    // No later definition of the field is open.
    (None, outside, true),
    (None, chain.in_container(), true),
    // Mere substitutions alone lead here from the later definition, or from a window outside it.
    (Some(1), chain, true),
    (Some(2), chain.in_window(2, WindowAlias::Alias), true),
    // The later definition is no alias, or a container, a concatenation, or a merge is in between.
    (Some(0), chain, false),
    (Some(1), chain.in_window(2, WindowAlias::Separate), false),
    (Some(1), chain.in_container(), false),
    (Some(1), chain.in_concatenation(), false),
    (Some(1), chain.in_window(2, WindowAlias::Merged).in_target(), false),
    // An alias inside the container starts anew, and does not reach back to the later definition.
    (Some(1), chain.in_container().in_window(2, WindowAlias::Alias).in_target(), false),
  ] {
    for (is_substitution, is_hidden) in [(false, false), (false, true), (true, false), (true, true)] {
      let decide = |has_fallback| WindowAlias::decide(is_substitution, is_hidden, has_fallback, outer, scope);
      let is_alias = is_substitution && !is_hidden && has_outer_value;
      let expected = if is_alias { [WindowAlias::Alias, WindowAlias::Merged] } else { [WindowAlias::Separate; 2] };
      assert_eq!([decide(false), decide(true)], expected, "outer={outer:?} scope={scope:?}");
    }
  }
  assert!(WindowAlias::Alias.is_alias());
  assert!(WindowAlias::Merged.is_alias());
  assert!(!WindowAlias::Separate.is_alias());
}

#[test]
fn a_window_is_relevant_only_where_it_can_show_an_earlier_definition() {
  for is_direct in [false, true] {
    let decide = |below, above| WindowRelevance::decide(below, above, is_direct);
    // The window belongs to another path.
    assert_eq!(decide(false, false), WindowRelevance::Irrelevant);
    // It belongs to the path itself, or to a field below it.
    assert_eq!(decide(true, true), WindowRelevance::Relevant);
    assert_eq!(decide(true, false), WindowRelevance::Relevant);
    // It belongs to an object around the path.
    let around = if is_direct { WindowRelevance::Relevant } else { WindowRelevance::Irrelevant };
    assert_eq!(decide(false, true), around);
  }
}
