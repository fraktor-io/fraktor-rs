// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use alloc::{vec, vec::Vec};

use super::{
  AssignedPort, BidiAtopIdentity, BidiAtopStrategy, IslandChoice, IslandCursor, IslandPhase, KeepKind, KeepPlan,
  MatOpKind, MatStackDelta, PortAssignment, SourceFinder, SourceStageKind, ViaIdentity, ViaStrategy, WireLocality,
};

#[test]
fn materialize_and_not_used_each_push_one_value_and_reject_overflow() {
  for operation in [MatOpKind::MaterializeAtomic, MatOpKind::PushNotUsed] {
    assert_eq!(MatStackDelta::apply_delta(0, operation), Some(1), "{operation:?}");
    assert_eq!(MatStackDelta::apply_delta(u32::MAX - 1, operation), Some(u32::MAX), "{operation:?}");
    assert_eq!(MatStackDelta::apply_delta(u32::MAX, operation), None, "{operation:?}");
  }
}

#[test]
fn pop_and_transform_require_one_value_but_only_pop_decreases_depth() {
  assert_eq!(MatStackDelta::apply_delta(0, MatOpKind::Pop), None);
  assert_eq!(MatStackDelta::apply_delta(1, MatOpKind::Pop), Some(0));
  assert_eq!(MatStackDelta::apply_delta(0, MatOpKind::Transform), None);
  assert_eq!(MatStackDelta::apply_delta(1, MatOpKind::Transform), Some(1));
  assert_eq!(MatStackDelta::apply_delta(u32::MAX, MatOpKind::Transform), Some(u32::MAX));
}

#[test]
fn compose_requires_two_values_and_leaves_one_result() {
  assert_eq!(MatStackDelta::apply_delta(0, MatOpKind::Compose), None);
  assert_eq!(MatStackDelta::apply_delta(1, MatOpKind::Compose), None);
  assert_eq!(MatStackDelta::apply_delta(2, MatOpKind::Compose), Some(1));
}

#[test]
fn every_keep_kind_combines_two_materialized_values_into_one() {
  for keep in [KeepKind::Left, KeepKind::Right, KeepKind::Both, KeepKind::None] {
    assert_eq!(KeepPlan::linear_stack_effect(0, keep), None, "{keep:?}");
    assert_eq!(KeepPlan::linear_stack_effect(1, keep), None, "{keep:?}");
    assert_eq!(KeepPlan::linear_stack_effect(2, keep), Some(1), "{keep:?}");
    assert_eq!(KeepPlan::linear_stack_effect(u32::MAX, keep), Some(u32::MAX - 1), "{keep:?}");
  }
}

#[test]
fn parent_island_slots_skip_the_space_used_by_each_child() {
  let parent = IslandCursor::new(7, 10);
  assert_eq!(parent.local_in_slot(9), None);
  assert_eq!(parent.local_in_slot(10), Some(0));
  assert_eq!(parent.local_in_slot(11), Some(1));

  let parent = parent.exit_to_parent(2).unwrap().exit_to_parent(3).unwrap();
  assert_eq!(parent.island_id, 7);
  assert_eq!(parent.local_in_slot(14), None);
  assert_eq!(parent.local_in_slot(15), Some(0));
  assert_eq!(parent.local_in_slot(16), Some(1));
}

#[test]
fn island_cursor_rejects_child_slot_overflow() {
  let parent = IslandCursor::new(1, 0).exit_to_parent(u32::MAX - 1).unwrap();
  assert_eq!(parent.local_in_slot(u32::MAX), Some(1));
  let full = parent.exit_to_parent(1).unwrap();

  assert_eq!(full.local_in_slot(u32::MAX), Some(0));
  assert_eq!(full.exit_to_parent(0), Some(full));
  assert_eq!(full.exit_to_parent(1), None);
}

#[test]
fn only_the_whole_name_of_the_graph_stage_tag_selects_a_phase() {
  assert_eq!(IslandPhase::of_tag(b"GraphStageTag"), Some(IslandPhase::GraphStage));
  let others: [&[u8]; 7] =
    [b"", b"GraphStageTa", b"GraphStageTags", b"raphStageTag", b"graphStageTag", b"GraphStageTaG", b"TestIsland1"];
  for name in others {
    assert_eq!(IslandPhase::of_tag(name), None, "{name:?}");
  }
}

#[test]
fn the_first_island_tag_stays() {
  assert_eq!(IslandChoice::first(None, "second"), "second");
  assert_eq!(IslandChoice::first(Some("first"), "second"), "first");
}

#[test]
fn only_asynchronous_attributes_ask_for_an_island() {
  assert_eq!(IslandChoice::with_attributes(None, true, "stages"), Some("stages"));
  assert_eq!(IslandChoice::with_attributes(Some("first"), true, "stages"), Some("first"));
  assert_eq!(IslandChoice::with_attributes(None, false, "stages"), None);
  assert_eq!(IslandChoice::with_attributes(Some("first"), false, "stages"), Some("first"));
}

#[test]
fn a_source_stage_is_found_only_alone_and_without_an_asynchronous_boundary() {
  use SourceStageKind::*;
  for (kind, single, presented) in
    [(Empty, false, true), (Single, true, true), (Iterable, false, true), (Failed, false, true), (Other, false, false)]
  {
    let alone = SourceFinder::new(false, true);
    assert_eq!((alone.finds_single(kind), alone.finds_presented(kind)), (single, presented), "{kind:?}");
    for hidden in [SourceFinder::new(true, true), SourceFinder::new(false, false), SourceFinder::new(true, false)] {
      assert!(!hidden.finds_single(kind) && !hidden.finds_presented(kind), "{hidden:?} {kind:?}");
    }
  }
}

#[test]
fn the_number_of_elements_selects_the_source_stage() {
  for (count, kind) in [
    (0, SourceStageKind::Empty),
    (1, SourceStageKind::Single),
    (2, SourceStageKind::Iterable),
    (usize::MAX, SourceStageKind::Iterable),
  ] {
    assert_eq!(SourceStageKind::of_element_count(count), kind, "{count}");
  }
}

#[test]
fn a_wire_requires_a_boundary_only_when_it_crosses_islands() {
  assert_eq!(WireLocality::classify(0, 0), WireLocality::SameIslandFused);
  assert_eq!(WireLocality::classify(u32::MAX, u32::MAX), WireLocality::SameIslandFused);
  assert_eq!(WireLocality::classify(0, u32::MAX), WireLocality::CrossIslandBoundary);
  assert_eq!(WireLocality::classify(u32::MAX, 0), WireLocality::CrossIslandBoundary);
}

#[test]
fn stacking_reuses_the_flow_beside_an_identity_for_every_combiner() {
  use BidiAtopStrategy::*;
  let table = [
    (Some(KeepKind::Left), MapRightToNotUsed, ReturnLeft),
    (Some(KeepKind::Right), ReturnRight, MapLeftToNotUsed),
    (Some(KeepKind::None), MapRightToNotUsed, MapLeftToNotUsed),
    (Some(KeepKind::Both), MapRightWithCombine, MapLeftWithCombine),
    (None, MapRightWithCombine, MapLeftWithCombine),
  ];
  for (keep, beside_left_identity, beside_right_identity) in table {
    assert_eq!(BidiAtopIdentity::decide(true, false, keep), beside_left_identity, "{keep:?}");
    assert_eq!(BidiAtopIdentity::decide(true, true, keep), beside_left_identity, "{keep:?}");
    assert_eq!(BidiAtopIdentity::decide(false, true, keep), beside_right_identity, "{keep:?}");
    assert_eq!(BidiAtopIdentity::decide(false, false, keep), ComposeBoth, "{keep:?}");
  }
}

#[test]
fn a_source_leaves_the_identity_out_for_three_combiners() {
  use ViaStrategy::*;
  let table = [
    (Some(KeepKind::Left), ReturnLeft),
    (Some(KeepKind::Right), MapLeft),
    (Some(KeepKind::None), MapLeft),
    (Some(KeepKind::Both), Compose),
    (None, Compose),
  ];
  for (keep, beside_identity) in table {
    assert_eq!(ViaIdentity::source(true, keep), beside_identity, "{keep:?}");
    assert_eq!(ViaIdentity::source(false, keep), Compose, "{keep:?}");
  }
}

#[test]
fn a_flow_leaves_the_identity_out_for_every_combiner() {
  use ViaStrategy::*;
  let table = [
    (Some(KeepKind::Left), MapRight, ReturnLeft),
    (Some(KeepKind::Right), ReturnRight, MapLeft),
    (Some(KeepKind::None), MapRight, MapLeft),
    (Some(KeepKind::Both), MapRight, MapLeft),
    (None, MapRight, MapLeft),
  ];
  for (keep, beside_left_identity, beside_right_identity) in table {
    assert_eq!(ViaIdentity::flow(true, false, keep), beside_left_identity, "{keep:?}");
    assert_eq!(ViaIdentity::flow(true, true, keep), beside_left_identity, "{keep:?}");
    assert_eq!(ViaIdentity::flow(false, true, keep), beside_right_identity, "{keep:?}");
    assert_eq!(ViaIdentity::flow(false, false, keep), Compose, "{keep:?}");
  }
}

/// Visits `modules`, each the number of its inlets and outlets, with `wires` from an outlet to an inlet.
fn assigned_by_visit(modules: &[(usize, usize)], wires: &[(usize, usize)]) -> Vec<Vec<AssignedPort>> {
  let mut sources = vec![None; modules.iter().map(|module| module.0).sum()];
  let mut targets = vec![None; modules.iter().map(|module| module.1).sum()];
  for &(outlet, inlet) in wires {
    (sources[inlet], targets[outlet]) = (Some(outlet), Some(inlet));
  }
  let mut order = PortAssignment::new();
  let mut visits = Vec::new();
  for &(inlets, outlets) in modules {
    let (next, assigned) = order.visit(inlets, outlets, &sources, &targets);
    order = next;
    visits.push(assigned);
  }
  visits
}

#[test]
fn an_outlet_that_leads_forward_waits_for_its_inlet() {
  use AssignedPort::*;
  // A source, a flow and a sink: Pekko connects the inlet first, and then the outlet that leads to it.
  let visits = assigned_by_visit(&[(0, 1), (1, 1), (1, 0)], &[(0, 0), (1, 1)]);
  assert_eq!(visits, [vec![], vec![Inlet(0), Outlet(0)], vec![Inlet(1), Outlet(1)]]);
}

#[test]
fn each_inlet_is_followed_by_the_outlet_that_leads_to_it() {
  use AssignedPort::*;
  // Two sources whose outlets cross on the way to the two inlets of a junction.
  let visits = assigned_by_visit(&[(0, 1), (0, 1), (2, 0)], &[(0, 1), (1, 0)]);
  assert_eq!(visits, [vec![], vec![], vec![Inlet(0), Outlet(1), Inlet(1), Outlet(0)]]);
}

#[test]
fn an_outlet_that_leads_back_comes_behind_the_inlets_of_its_module() {
  use AssignedPort::*;
  // Module 0 takes from module 1, which leads its second outlet to an inlet of its own.
  let visits = assigned_by_visit(&[(1, 0), (2, 2)], &[(0, 0), (1, 2)]);
  assert_eq!(visits, [vec![Inlet(0)], vec![Inlet(1), Inlet(2), Outlet(0), Outlet(1)]]);
}

#[test]
fn a_port_without_a_wire_waits_forever_if_it_is_an_outlet() {
  use AssignedPort::*;
  assert_eq!(assigned_by_visit(&[], &[]), Vec::<Vec<AssignedPort>>::new());
  assert_eq!(assigned_by_visit(&[(0, 0), (1, 1)], &[]), [vec![], vec![Inlet(0)]]);
}

#[test]
fn a_visit_ends_with_the_ports_of_the_traversal() {
  let (order, assigned) = PortAssignment::new().visit(usize::MAX, usize::MAX, &[None], &[None, Some(0)]);
  assert_eq!(assigned, [AssignedPort::Inlet(0), AssignedPort::Outlet(1)]);
  assert_eq!(order.visit(usize::MAX, usize::MAX, &[None], &[None, Some(0)]), (order, vec![]));
}
