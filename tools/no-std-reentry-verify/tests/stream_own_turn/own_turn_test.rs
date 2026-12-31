// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Which way an event takes that a stage sends to its own island (`ActorGraphInterpreter.scala:695-703,975-984`).

use fraktor_stream_kernel::kernel::materializer::StreamMaterializer;

use crate::hosted_island::{
  Event::{self, Input, Shell},
  HostedIsland, NamedBy,
};

/// Sends `event` from inside an open turn. Returns what ran in that turn, and in the turns after it.
fn send_inside_own_turn(named_by: NamedBy, event: Event) -> (Vec<Event>, Vec<Vec<Event>>) {
  let island = HostedIsland::start(StreamMaterializer::defaults(), named_by);
  island.open_turn();
  // This message waits already, so an event that goes through the mailbox runs behind it.
  island.send_from_another_context(Input);
  island.send_from_own_context(event);
  let inside = island.close_turn();
  let mut later = Vec::new();
  while let Some(ran) = island.run_turn() {
    later.push(ran);
  }
  (inside, later)
}

#[test]
fn an_input_of_the_own_turn_runs_in_it_when_only_the_boundary_names_the_context() {
  assert_eq!(send_inside_own_turn(NamedBy::Boundary, Input), (vec![Input], vec![vec![Input]]));
}

#[test]
fn a_shell_of_the_own_turn_starts_in_it_when_only_the_boundary_names_the_context() {
  assert_eq!(send_inside_own_turn(NamedBy::Boundary, Shell), (vec![Shell], vec![vec![Input]]));
}

#[test]
fn an_event_of_the_own_turn_runs_in_it_when_the_host_names_the_context() {
  assert_eq!(send_inside_own_turn(NamedBy::Host, Input), (vec![Input], vec![vec![Input]]));
  assert_eq!(send_inside_own_turn(NamedBy::Host, Shell), (vec![Shell], vec![vec![Input]]));
}

/// Nothing tells the own turn from a call of another context, whose event must not end up in a buffer that nobody
/// looks into any more.
#[test]
fn an_event_of_the_own_turn_takes_a_turn_of_its_own_when_nothing_names_the_context() {
  assert_eq!(send_inside_own_turn(NamedBy::Nobody, Input), (vec![], vec![vec![Input], vec![Input]]));
  assert_eq!(send_inside_own_turn(NamedBy::Nobody, Shell), (vec![], vec![vec![Input], vec![Shell]]));
}

#[test]
fn an_event_of_another_context_takes_a_turn_of_its_own() {
  for named_by in [NamedBy::Host, NamedBy::Boundary, NamedBy::Nobody] {
    let island = HostedIsland::start(StreamMaterializer::defaults(), named_by);
    island.open_turn();
    island.send_from_another_context(Shell);
    island.send_from_another_context(Input);
    assert_eq!(island.mailed(), 2, "{named_by:?}");
    assert_eq!(island.close_turn(), [], "{named_by:?}");
    assert_eq!((island.run_turn(), island.run_turn()), (Some(vec![Shell]), Some(vec![Input])), "{named_by:?}");
    assert_eq!(island.run_turn(), None, "{named_by:?}");
  }
}

#[test]
fn an_event_between_two_turns_takes_a_turn_of_its_own() {
  for named_by in [NamedBy::Host, NamedBy::Boundary, NamedBy::Nobody] {
    let island = HostedIsland::start(StreamMaterializer::defaults(), named_by);
    island.open_turn();
    assert_eq!(island.close_turn(), [], "{named_by:?}");
    island.send_from_own_context(Input);
    island.send_from_own_context(Shell);
    assert_eq!(island.mailed(), 2, "{named_by:?}");
    assert_eq!((island.run_turn(), island.run_turn()), (Some(vec![Input]), Some(vec![Shell])), "{named_by:?}");
  }
}
