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

use fraktor_distributed_data_kernel_domain::pruning_state::{PruningInitialized, PruningPerformed, PruningState};

use crate::support::{Node, NODE_1, NODE_2, NODE_3, NODE_4};

const NOW: i64 = 1_700_000_000_000;

fn initialized(owner: Node, seen: &[Node]) -> PruningState<Node> {
  let mut state = PruningInitialized::new(owner);
  for node in seen {
    assert!(state.add_seen(node.port));
  }
  PruningState::Initialized(state)
}

const fn performed(obsolete_time: i64) -> PruningState<Node> {
  PruningState::Performed(PruningPerformed::new(obsolete_time))
}

fn merged(mine: &PruningState<Node>, theirs: &PruningState<Node>) -> PruningState<Node> {
  let mut result = mine.clone();
  assert_eq!(result.merge(theirs.clone()), result != *mine);
  result
}

#[test]
fn merge_state_correctly() {
  let p1 = initialized(NODE_1, &[]);
  let p2 = performed(NOW + 3_600_000);
  assert_eq!(merged(&p1, &p2), p2);
  assert_eq!(merged(&p2, &p1), p2);

  let p3 = performed(NOW + 3_600_000 - 1);
  assert_eq!(merged(&p2, &p3), p2);
  assert_eq!(merged(&p3, &p2), p2);
}

#[test]
fn merge_owner_correctly() {
  let p1 = initialized(NODE_1, &[]);
  let p2 = initialized(NODE_2, &[]);
  assert_eq!(merged(&p1, &p2), p1);
  assert_eq!(merged(&p2, &p1), p1);
}

#[test]
fn merge_seen_correctly() {
  let p1 = initialized(NODE_1, &[NODE_2]);
  let p2 = initialized(NODE_1, &[NODE_4]);
  let expected = initialized(NODE_1, &[NODE_2, NODE_4]);
  assert_eq!(merged(&p1, &p2), expected);
  assert_eq!(merged(&p2, &p1), expected);
}

#[test]
fn the_owner_that_loses_takes_along_who_has_seen_it() {
  let p1 = initialized(NODE_1, &[NODE_3]);
  let p2 = initialized(NODE_2, &[NODE_4]);
  assert_eq!(merged(&p1, &p2), p1);
  assert_eq!(merged(&p2, &p1), p1);
}

#[test]
fn each_side_keeps_its_owner_when_two_incarnations_own_the_pruning() {
  let p1 = initialized(NODE_1, &[NODE_3]);
  let p2 = initialized(Node { uid: -1, ..NODE_1 }, &[NODE_4]);
  assert_eq!(merged(&p1, &p2), p1);
  assert_eq!(merged(&p2, &p1), p2);
}

#[test]
fn a_node_is_seen_once_and_the_owner_never() {
  let mut state = PruningInitialized::new(NODE_2);
  assert!(!state.add_seen(NODE_2.port));
  assert!(state.add_seen(NODE_3.port));
  assert!(!state.add_seen(NODE_3.port));
  assert!(state.add_seen(NODE_1.port));
  assert_eq!(state.seen().collect::<Vec<_>>(), [&NODE_1.port, &NODE_3.port]);
  assert!(state.is_seen_by(&NODE_3.port));
  assert!(!state.is_seen_by(&NODE_2.port));
  assert_eq!(*state.owner(), NODE_2);
}

#[test]
fn a_finished_pruning_notes_nobody() {
  let mut finished = performed(NOW);
  assert!(!finished.add_seen(NODE_1.port));
  assert_eq!(finished, performed(NOW));
  let mut started = initialized(NODE_1, &[]);
  assert!(started.add_seen(NODE_2.port));
  assert_eq!(started, initialized(NODE_1, &[NODE_2]));
}

#[test]
fn a_finished_pruning_is_obsolete_from_its_time_on() {
  let state = PruningPerformed::new(NOW);
  assert_eq!(state.obsolete_time(), NOW);
  assert!(!state.is_obsolete(NOW - 1));
  assert!(state.is_obsolete(NOW));
  assert!(state.is_obsolete(i64::MAX));
}
