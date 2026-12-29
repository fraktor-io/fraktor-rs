// SPDX-License-Identifier: Apache-2.0

//! Unit and property tests for the judgments of `resolve` (#1012, #1015, #1021, #3128, #3186, #3512, #3513,
//! #3531, #3541, #3568, #3631, #3632, #3649).

use fraktor_config_domain::resolve::{
  cycle::{BackReference, CopiedEntry, CopiedReading, CycleEnd, ReferenceVisits, WholeReading},
  omission::ValueShape,
  AroundLayer, CopyForm, CycleCut, CycleVerdict, ExpansionBudget, ExpansionError, FieldOutcome, LookupPlace,
  LookupStep, LookupVisibility, NamedField, ObjectCarriers, PathWalk, ReferenceChain, ResolveVerdict, StackExhaustion,
  StackScope, StackWindow, VisitError, VisitStack,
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
fn a_cycle_is_a_missing_value_only_at_an_optional_link_between_its_ends() {
  // The lookup went over 9, 1, 2, 3 and came back to 1, so 9 only leads into the cycle.
  let chain = [1, 2, 3, 1];
  for (target, inside) in [(9, false), (1, false), (2, true), (3, true)] {
    let expected = if inside { CycleVerdict::OmitLink } else { CycleVerdict::ReportCycle };
    assert_eq!(CycleVerdict::decide(true, target, &chain), expected, "target={target}");
    assert_eq!(CycleVerdict::decide(false, target, &chain), CycleVerdict::ReportCycle, "target={target}");
  }
  for short in [&[][..], &[1], &[1, 1]] {
    assert_eq!(CycleVerdict::decide(true, 1, short), CycleVerdict::ReportCycle, "chain={short:?}");
  }
}

#[test]
fn cycle_cut_makes_an_omission_final_only_at_or_below_the_lowest_place() {
  for (cuts, place, is_final) in [
    (&[][..], 0, true),
    (&[2], 3, false),
    (&[2], 2, true),
    (&[2], 1, true),
    (&[1, 2], 2, false),
    (&[2, 1], 2, false),
    (&[0], usize::MAX, false),
    (&[usize::MAX], usize::MAX, true),
  ] {
    let mut cut = CycleCut::new();
    cuts.iter().for_each(|&place| cut.cut(place));
    let before = cut;
    assert_eq!(cut.end_visit(place), is_final, "{cuts:?} at {place}");
    assert_eq!(cut, if is_final { CycleCut::new() } else { before }, "{cuts:?} at {place}");
  }
}

/// A lookup that finds something, or that looks back in no field, leaves an omission final.
#[test]
fn a_look_back_that_finds_nothing_makes_the_omissions_above_it_provisional() {
  for (place, is_found, visit, is_final) in [
    (Some(1), false, 2, false),
    (Some(1), false, 1, true),
    (Some(1), true, 2, true),
    (None, false, 2, true),
    (None, true, 2, true),
    (Some(0), false, usize::MAX, false),
    (Some(usize::MAX), false, usize::MAX, true),
  ] {
    let mut cut = CycleCut::new();
    cut.look_back(place, is_found);
    assert_eq!(cut.end_visit(visit), is_final, "{place:?}, found: {is_found}, at {visit}");
  }
  let mut cut = CycleCut::new();
  cut.look_back(Some(1), false);
  cut.look_back(Some(2), true);
  cut.look_back(None, false);
  assert!(!cut.end_visit(2), "a later lookup does not take the mark away");
}

#[test]
fn field_outcome_remembers_values_without_substitutions_and_final_omissions() {
  for is_final in [false, true] {
    assert!(FieldOutcome::Resolved.is_memoized(is_final));
    assert!(!FieldOutcome::Unresolved.is_memoized(is_final));
    assert_eq!(FieldOutcome::Omitted.is_memoized(is_final), is_final);
  }
}

#[test]
fn stack_window_holds_the_layers_below_the_current_one() {
  let window = |current, len| (StackWindow::below(current, len).start(), StackWindow::below(current, len).end());
  assert_eq!(window(0, 3), (1, 3));
  assert_eq!(window(1, 3), (2, 3));
  assert_eq!(window(usize::MAX - 1, usize::MAX), (usize::MAX, usize::MAX));
}

#[test]
fn stack_window_is_empty_below_the_last_layer_and_past_it() {
  for (current, len) in [(2, 3), (3, 3), (4, 3), (0, 0), (usize::MAX, 0), (usize::MAX, usize::MAX)] {
    let window = StackWindow::below(current, len);
    assert_eq!((window.start(), window.end()), (len, len), "layer {current} of {len}");
  }
}

#[test]
fn an_object_starts_a_new_chain_without_reusing_lower_entries() {
  let mut view = LookupVisibility::new(1);
  view.observe(0, true, false, true);
  assert_eq!(view.looks_back_from(), None);
  assert!(!view.reads_final_value());
  view.observe(1, true, true, true);
  assert_eq!(view.looks_back_from(), Some(1));
  assert_eq!(view.active_layer_inside(), None);
  view.observe(2, true, false, false);
  assert_eq!(view.looks_back_from(), None);
  assert!(!view.reads_final_value());
}

#[test]
fn a_parent_lookup_distinguishes_its_innermost_active_child() {
  let mut view = LookupVisibility::new(0);
  view.observe(0, false, true, true);
  view.observe(1, false, true, true);
  view.observe(2, false, true, false);
  view.observe(3, false, false, true);
  assert_eq!(view.active_layer_inside(), Some(1));
  assert_eq!(view.looks_back_from(), None);
  assert!(view.reads_final_value());
}

#[test]
fn a_parent_lookup_sees_no_active_child_outside_of_its_chain() {
  let mut view = LookupVisibility::new(1);
  view.observe(0, false, true, true);
  assert_eq!(view.active_layer_inside(), None);
  view.observe(1, false, true, true);
  assert_eq!(view.active_layer_inside(), Some(1));
}

#[test]
fn a_list_starts_a_new_chain_only_when_a_reference_led_to_it() {
  let root = ReferenceChain::default();
  assert_eq!((root.start(), root.reentry_start()), (0, 0));
  assert_eq!(root.enter_list().start(), 0, "the list of `a = ${{a}} [${{a}}]`");
  assert_eq!(root.follow(1).start(), 0, "a reference looks back through the one before it");
  assert_eq!(root.follow(1).enter_list().start(), 1, "the list of `a = ${{b}}, b = [${{a}}]`");
  assert_eq!(root.follow(1).enter_list().enter_list().start(), 1);
  assert_eq!(root.follow(1).enter_list().follow(3).start(), 1, "a reference keeps the chain that it stands in");
  assert_eq!(root.follow(1).follow(2).enter_list().start(), 2, "the last reference decides");
}

#[test]
fn an_object_starts_a_new_chain_wherever_it_stands() {
  let inside = ReferenceChain::new().enter_object(2);
  assert_eq!(inside.start(), 2);
  assert_eq!(inside.enter_list().start(), 2, "the layers around the object stay out of sight");
  assert_eq!(inside.follow(3).enter_object(4).start(), 4);
}

#[test]
fn a_field_that_is_entered_again_looks_back_as_the_reference_that_led_to_it() {
  let followed = ReferenceChain::new().follow(1);
  assert_eq!(followed.enter_object(1).reentry_start(), 0, "`${{a}}` of `a.x = ${{a}}` stands outside of a container");
  let from_object = ReferenceChain::new().enter_object(1).follow(1);
  assert_eq!(from_object.enter_object(1).reentry_start(), 1);
  let from_list = ReferenceChain::new().follow(1).enter_list().follow(1);
  assert_eq!(from_list.enter_object(2).enter_list().reentry_start(), 1);
}

#[test]
fn a_walk_leaves_only_its_own_layers_behind() {
  let start = PathWalk::new(2);
  assert!((0..5).all(|place| !start.has_left(place)), "the layers of the field that the walk has reached");
  let child = start.enter_child(4);
  let left: Vec<bool> = (0..6).map(|place| child.has_left(place)).collect();
  assert_eq!(left, [false, false, true, true, false, false]);
  let grandchild = child.enter_child(5);
  let left: Vec<bool> = (0..6).map(|place| grandchild.has_left(place)).collect();
  assert_eq!(left, [false, false, true, true, true, false], "a walk goes on from where it started");
}

#[test]
fn a_child_without_a_merge_stack_on_the_way_leaves_nothing_behind() {
  let child = PathWalk::new(3).enter_child(3);
  assert!((0..6).all(|place| !child.has_left(place)));
}

#[test]
fn a_walk_owns_the_layers_from_its_start_on() {
  let walk = PathWalk::new(2);
  let owned: Vec<bool> = (0..4).map(|place| walk.owns(place)).collect();
  assert_eq!(owned, [false, false, true, true]);
  assert!(walk.enter_child(4).owns(2), "a layer that the walk has left behind is still its own");
}

#[test]
fn an_object_is_carried_by_the_layers_since_the_object_around_it() {
  let carried = |carriers: ObjectCarriers| -> Vec<bool> {
    (0..5).map(|place| carriers.carries_entry(place, true, true, false)).collect()
  };
  let root = ObjectCarriers::new();
  assert_eq!(carried(root), [false; 5], "the root is the value of no field");
  assert_eq!(ObjectCarriers::default(), root);
  let referenced = root.enter(0).enter(2);
  assert_eq!(carried(referenced), [true, true, false, false, false]);
  assert_eq!(carried(referenced.enter(2)), [false; 5], "an object inside it has no layer of its own");
  assert_eq!(carried(referenced.enter(3)), [false, false, true, false, false]);
}

#[test]
fn only_the_current_layer_with_a_reference_carries_an_entry() {
  let carriers = ObjectCarriers::new().enter(1);
  for flags in 0..8_u8 {
    let (looks_back, is_innermost, has_below) = (flags & 1 != 0, flags & 2 != 0, flags & 4 != 0);
    let expected = looks_back && is_innermost && !has_below;
    assert_eq!(carriers.carries_entry(0, looks_back, is_innermost, has_below), expected, "{flags:03b}");
  }
}

#[test]
fn a_joined_mark_holds_the_cuts_of_both_parts() {
  let cut = |places: &[usize]| {
    places.iter().fold(CycleCut::new(), |mut cut, place| {
      cut.cut(*place);
      cut
    })
  };
  for (first, second) in [(&[][..], &[][..]), (&[3], &[]), (&[], &[3]), (&[3, 5], &[1, 4]), (&[1], &[2])] {
    assert_eq!(cut(first).join(cut(second)), cut(&[first, second].concat()), "{first:?} and {second:?}");
  }
}

#[test]
fn a_self_reference_ends_the_merge_stack_it_stands_in_and_no_other() {
  for owner in [0, 1, 2, 3, usize::MAX - 1, usize::MAX] {
    let mark = StackExhaustion::below(owner);
    for place in [0, 1, 2, 3, usize::MAX - 1, usize::MAX] {
      assert_eq!(mark.ends(Some(place)), place == owner, "the mark of {owner} at the stack of {place}");
    }
    assert!(!mark.ends(None), "a concatenation is no merge stack, so the mark of {owner} goes on to the one around it");
  }
}

#[test]
fn a_copied_value_gets_nothing_from_a_layer_outside_of_it() {
  for depth in [0, 1, 3, usize::MAX] {
    for place in [0, 1, 2, 3, 4, usize::MAX] {
      for flags in 0..8_u8 {
        let (is_around, looks_back, has_below) = (flags & 1 != 0, flags & 2 != 0, flags & 4 != 0);
        let layer = StackScope::copied(depth).around(place, is_around, looks_back, has_below);
        let expected = match (place >= depth && is_around, looks_back) {
          | (false, _) => AroundLayer::Skipped,
          | (true, true) => AroundLayer::Ends,
          | (true, false) => AroundLayer::Adds,
        };
        assert_eq!(layer, expected, "a copy at {depth}, the layer {place}, {flags:03b}");
      }
    }
  }
}

#[test]
fn a_walk_gets_a_layer_from_before_it_only_with_nothing_below() {
  let walk = StackScope::copied(1).walk(3);
  let adds = |has_below: bool| [0, 1, 2, 3, 4].map(|place| walk.around(place, true, false, has_below));
  let (skipped, added) = (AroundLayer::Skipped, AroundLayer::Adds);
  assert_eq!(adds(false), [skipped, added, added, added, added], "only the layer from before the copy is left out");
  assert_eq!(adds(true), [skipped, skipped, skipped, added, added]);
  assert_eq!(StackScope::document().around(0, true, true, true), AroundLayer::Ends);
}

#[test]
fn a_value_that_depends_on_its_field_never_leaves_it_without_the_field() {
  let holds = [true, false];
  for named in [NamedField::Nothing, NamedField::Another, NamedField::Itself] {
    assert_eq!(holds.map(|holds| CopyForm::decide(true, named, holds)), [CopyForm::AsFound; 2], "{named:?}");
    let everywhere = if named == NamedField::Another { CopyForm::AsFound } else { CopyForm::Reference };
    let forms = holds.map(|holds| CopyForm::decide(false, named, holds));
    assert_eq!(forms, [everywhere, CopyForm::InItsField], "{named:?}");
  }
  for (is_around, is_inside) in [(true, false), (false, true), (true, true)] {
    assert!(!CopyForm::is_free_reference(is_around, is_inside));
  }
  assert!(CopyForm::is_free_reference(false, false));
}

#[test]
fn an_included_reference_is_looked_up_at_the_include_site_then_at_the_root_then_in_the_environment() {
  let read = |include_keys: usize, at_site: bool, at_root: bool, closes_cycle: bool| {
    let mut place = LookupPlace::first(include_keys);
    let mut skipped = Vec::new();
    loop {
      skipped.push(place.skipped_keys(include_keys));
      let is_found = if place == LookupPlace::IncludeSite { at_site } else { at_root };
      match place.after(is_found, closes_cycle) {
        | LookupStep::Root => place = LookupPlace::Root,
        | end => return (skipped, end),
      }
    }
  };
  assert_eq!(read(2, true, true, false), (vec![0], LookupStep::Value));
  assert_eq!(read(2, false, true, false), (vec![0, 2], LookupStep::Value));
  assert_eq!(read(2, false, false, false), (vec![0, 2], LookupStep::Environment));
  assert_eq!(read(2, false, true, true), (vec![0], LookupStep::Missing), "a cycle has found its field");
  assert_eq!(read(0, false, true, false), (vec![0], LookupStep::Value));
  assert_eq!(read(0, false, false, true), (vec![0], LookupStep::Environment));
  assert_eq!(read(usize::MAX, false, true, false), (vec![0, usize::MAX], LookupStep::Value));
}

/// `b = {x = ${?m}${?m}}, c = ${b}`: `c.x` has no value, and nothing fails (`HOCON.md:630-642`).
#[test]
fn a_reference_to_a_definition_that_may_be_no_value_is_optional() {
  let needs = |link| [false, true].map(|may_be_omitted| CopyForm::needs_optional_reference(link, may_be_omitted));
  assert_eq!([needs(false), needs(true)], [[false, true], [true, true]]);
}

#[test]
fn only_optional_references_without_text_can_leave_a_copy_absent() {
  let empty = ValueShape::Empty.may_be_omitted();
  let optional = ValueShape::Substitution { optional: true }.may_be_omitted();
  let required = ValueShape::Substitution { optional: false }.may_be_omitted();
  let concrete = ValueShape::Concrete.may_be_omitted();
  assert!(empty && optional);
  assert!(!required && !concrete);

  let part = |before, gap_bytes, value| ValueShape::Part { before, gap_bytes, value }.may_be_omitted();
  let layer = |above, value| ValueShape::Layer { above, value }.may_be_omitted();
  let pair = part(part(empty, 0, optional), 0, optional);
  assert!(ValueShape::Copy { value: layer(pair, optional) }.may_be_omitted());
  for gap in [1, 2, usize::MAX] {
    assert!(!part(pair, gap, optional));
  }
  for present in [concrete, required, part(pair, 1, optional)] {
    assert!(!part(present, 0, optional));
    assert!(!part(pair, 0, present));
    assert!(!layer(pair, present));
    assert!(!ValueShape::Copy { value: layer(present, optional) }.may_be_omitted());
  }
}

#[test]
fn a_stack_from_before_the_lookup_completes_what_another_field_took_from_it() {
  for start in [0, 1, 3, usize::MAX] {
    let walk = PathWalk::new(start);
    for place in [0, 1, 2, 3, 4, usize::MAX] {
      let mark = StackExhaustion::below(place);
      assert_eq!(mark.place(), place);
      let completes = [false, true].map(|is_own_share| mark.completes(walk, is_own_share));
      assert_eq!(completes, [place < start, false], "the layer {place}, a lookup from {start}");
      assert_eq!(mark.completes(walk.enter_child(usize::MAX), false), completes[0], "a child changes nothing");
    }
  }
}

#[test]
fn only_a_required_reference_to_a_stack_with_something_missing_fails() {
  for keeps_unresolved in [false, true] {
    for (is_optional, is_apart) in [(true, false), (false, true), (true, true)] {
      let end = CycleEnd::decide(is_optional, keeps_unresolved, is_apart);
      assert_eq!(end, CycleEnd::Omitted, "{is_optional} {keeps_unresolved} {is_apart}");
    }
  }
  assert_eq!(CycleEnd::decide(false, true, false), CycleEnd::StaysWritten);
  assert_eq!(CycleEnd::decide(false, false, false), CycleEnd::Fails);
}

#[test]
fn a_cycle_has_a_reference_on_it() {
  let places = [0, 1, 2, 3, usize::MAX];
  assert_eq!(places.map(|place| ReferenceVisits::new().closes_cycle(place)), [false; 5]);
  assert_eq!(ReferenceVisits::new(), ReferenceVisits::default());
  let closes = places.map(|place| ReferenceVisits::follow(2).closes_cycle(place));
  assert_eq!(closes, [true, true, false, false, false], "the visits 0 and 1 began before the reference");
}

/// `b = {x = ${?c.x}}, c = ${b}`: `${?c.x}` reads the entry `b.x` of the copy, which is a reference and nothing else.
#[test]
fn a_reference_keeps_the_field_that_is_being_evaluated() {
  assert!(CopiedEntry::keeps_its_field(true, true, false, true));
  for [is_reference, is_inside, looks_back, is_visited] in
    [[false, true, false, true], [true, false, false, true], [true, true, true, true], [true, true, false, false]]
  {
    let keeps = CopiedEntry::keeps_its_field(is_reference, is_inside, looks_back, is_visited);
    assert!(!keeps, "{is_reference} {is_inside} {looks_back} {is_visited}");
  }
}

#[test]
fn an_entry_refers_to_itself_only_with_nothing_to_look_back_to() {
  let bools = [false, true];
  for closes_cycle in bools {
    for is_own_layer in bools {
      for has_below in bools {
        let expected = match (closes_cycle, is_own_layer, has_below) {
          | (true, false, false) => CopiedEntry::ClosesCycle,
          | _ => CopiedEntry::Missing,
        };
        let end = CopiedEntry::decide(closes_cycle, is_own_layer, has_below);
        assert_eq!(end, expected, "{closes_cycle} {is_own_layer} {has_below}");
      }
    }
  }
}

#[test]
fn a_copy_answers_as_the_last_reference_that_read_it() {
  let (optional, required) = (CopiedReading::of_reference(true), CopiedReading::of_reference(false));
  assert_eq!([optional, required], [CopiedReading::Optional, CopiedReading::Required]);
  for reading in [CopiedReading::Entry, required, optional] {
    assert_eq!(reading.read_again(CopiedReading::Entry), reading);
    assert_eq!(reading.read_again(optional), optional);
    assert_eq!(reading.read_again(required), required);
    for is_entered in [false, true] {
      assert_eq!(reading.needs_value(is_entered), reading == required && is_entered, "{reading:?}");
      for is_in_cycle in [false, true] {
        let ends = reading.ends_cycle(is_entered, is_in_cycle);
        assert_eq!(ends, reading == optional && is_entered && is_in_cycle, "{reading:?} {is_entered} {is_in_cycle}");
      }
    }
  }
  let texts =
    [CopiedReading::Entry, required, optional].map(|reading| [false, true].map(|v| reading.is_optional_in_text(v)));
  assert_eq!(texts, [[false, true], [false, false], [true, true]]);
}

#[test]
fn an_entry_reuses_a_value_that_was_made_of_the_same_append() {
  let mut lower = LookupVisibility::new(0);
  assert_eq!([(false, false), (true, false), (false, true)].map(|(f, s)| lower.reuses_entry(f, s)), [true; 3]);
  lower.observe(0, true, true, true);
  let reuses = [(false, false), (true, false), (false, true), (true, true)].map(|(f, s)| lower.reuses_entry(f, s));
  assert_eq!(reuses, [false, true, true, true], "another definition below a reference is evaluated for itself");
}

/// `a = {x = 1, z = ${?b.x}}, b = {y = 1} ${?a}`: `${?a}` leads back to the object around `a.z`.
#[test]
fn a_reference_to_an_object_being_resolved_is_missing_or_fails() {
  assert_eq!(BackReference::to_whole_value(true, true, false), BackReference::Missing);
  assert_eq!(BackReference::to_whole_value(false, true, false), BackReference::Fails);
  for is_optional in [false, true] {
    for (is_around, looks_back) in [(false, false), (false, true), (true, true)] {
      let end = BackReference::to_whole_value(is_optional, is_around, looks_back);
      assert_eq!(end, BackReference::Reads, "{is_optional} {is_around} {looks_back}");
    }
  }
}

#[test]
fn a_required_reference_hands_the_cycle_on_only_as_the_value_of_a_field() {
  let ends = [(true, false), (true, true), (false, false), (false, true)].map(|(o, i)| BackReference::behind(o, i));
  assert_eq!(ends, [BackReference::Missing, BackReference::Missing, BackReference::Fails, BackReference::HandsOn]);
  let stays = [(false, false), (false, true), (true, false), (true, true)];
  assert_eq!(stays.map(|(keeps, active)| BackReference::stays_failed(keeps, active)), [true, true, true, false]);
}

/// `0 = ${?b}, a.x = ${?b.y}, b = {y = 1} ${?a}`: the path `b.y` meets the concatenation that waits for it.
#[test]
fn a_path_that_met_its_start_closes_a_cycle_when_nothing_below_has_a_value() {
  assert_eq!(WholeReading::default(), WholeReading::new());
  let (start, met) = (WholeReading::new(), WholeReading::new().meet_start(true));
  assert_eq!([start, met].map(WholeReading::closes_cycle), [false, true]);
  assert_eq!([start.find(false), met.find(true)].map(WholeReading::closes_cycle), [false, false]);
}

/// `b = {y = 1} ${?a}, b = {w = 2}`: the value of `b.w` stands above the concatenation, which is read all the same.
#[test]
fn a_concatenation_below_a_complete_value_is_read_and_can_take_it_back() {
  let complete = WholeReading::new().find(true);
  assert_eq!([complete.reads(false), complete.reads(true)], [false, true]);
  assert_eq!([false, true].map(|is_whole| WholeReading::new().find(false).reads(is_whole)), [true, true]);
  assert!(complete.find(false).is_complete());

  let taken_back = complete.meet_start(true);
  assert!(taken_back.closes_cycle() && taken_back.reads(false) && !taken_back.has_value());
  let kept = complete.meet_start(false);
  assert!(!kept.closes_cycle() && kept.is_complete() && kept.has_value());
}

/// The layers from before a walk belong to the merge stack that the walk has read already.
#[test]
fn a_whole_value_reads_no_layer_from_before_the_walk() {
  let whole = StackScope::copied(1).walk(3).whole();
  assert_eq!(whole, StackScope::copied(3));
  for has_below in [false, true] {
    assert_eq!(whole.around(2, true, false, has_below), AroundLayer::Skipped);
    assert_eq!(whole.around(3, true, false, has_below), AroundLayer::Adds);
  }
}
