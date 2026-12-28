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

use fraktor_cluster_sharding_kernel_domain::entity::{AckTargets, EntityState};

type State = EntityState<&'static str>;

const NAMES: [&str; 7] = [
  "NoState",
  "RememberedButNotCreated",
  "RememberingStart",
  "RememberingStop",
  "Active",
  "Passivating",
  "WaitingForRestart",
];

fn state(name: &str) -> State {
  match name {
    | "NoState" => EntityState::NoState,
    | "RememberedButNotCreated" => EntityState::RememberedButNotCreated,
    | "RememberingStart" => EntityState::RememberingStart(AckTargets::new()),
    | "RememberingStop" => EntityState::RememberingStop,
    | "Active" => EntityState::Active("entity"),
    | "Passivating" => EntityState::Passivating("entity"),
    | _ => EntityState::WaitingForRestart,
  }
}

fn name(state: &State) -> &'static str {
  match state {
    | EntityState::NoState => "NoState",
    | EntityState::RememberedButNotCreated => "RememberedButNotCreated",
    | EntityState::RememberingStart(_) => "RememberingStart",
    | EntityState::RememberingStop => "RememberingStop",
    | EntityState::Active(_) => "Active",
    | EntityState::Passivating(_) => "Passivating",
    | EntityState::WaitingForRestart => "WaitingForRestart",
  }
}

/// Takes an entity from `NoState` through all of `path`.
fn assert_path(remember_entities: bool, path: &[&str]) {
  let mut current = State::NoState;
  for next in path {
    current = current.transition(state(next), remember_entities).unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(name(&current), *next);
  }
}

fn start(target: Option<&'static str>) -> State {
  EntityState::RememberingStart(AckTargets::of(target))
}

fn targets_after(from: State, next: State) -> Vec<&'static str> {
  match from.transition(next, true) {
    | Ok(EntityState::RememberingStart(targets)) => targets.as_slice().to_vec(),
    | other => panic!("expected a start that is being remembered, got {other:?}"),
  }
}

/// `EntitiesSpec.scala`, "set already remembered entities to state RememberedButNotStarted".
#[test]
fn set_already_remembered_entities_to_remembered_but_not_created() {
  assert_path(true, &["RememberedButNotCreated"]);
}

/// `EntitiesSpec.scala`, "set state to remembering start".
#[test]
fn set_state_to_remembering_start() {
  assert_path(true, &["RememberingStart", "Active"]);
}

/// `EntitiesSpec.scala`, "set state to remembering stop" and "fully remove an entity".
#[test]
fn remember_the_stop_and_fully_remove_an_entity() {
  assert_path(true, &["RememberingStart", "Active", "Passivating", "RememberingStop", "NoState"]);
}

/// `EntitiesSpec.scala`, "add an entity as active".
#[test]
fn add_an_entity_as_active() {
  assert_path(false, &["Active"]);
}

/// `EntitiesSpec.scala`, "set state to passivating".
#[test]
fn set_state_to_passivating() {
  assert_path(false, &["Active", "Passivating"]);
  let passivating = State::Active("a").transition(State::Passivating("a"), false);
  assert!(matches!(passivating, Ok(EntityState::Passivating("a"))));
}

/// Every arrow of `Shard.scala:198-287`, and no other one.
#[test]
fn only_the_transitions_of_the_table_are_allowed() {
  let always = [
    ("NoState", "RememberingStart"),
    ("RememberedButNotCreated", "Active"),
    ("RememberedButNotCreated", "RememberingStop"),
    ("RememberingStart", "Active"),
    ("RememberingStart", "RememberingStart"),
    ("RememberingStop", "NoState"),
    ("Active", "Passivating"),
    ("Active", "WaitingForRestart"),
    ("Passivating", "RememberingStop"),
    ("WaitingForRestart", "RememberingStart"),
    ("WaitingForRestart", "Active"),
  ];
  let remembering = [("NoState", "RememberedButNotCreated")];
  let forgetting = [("NoState", "Active"), ("Active", "NoState"), ("Passivating", "NoState")];
  for remember_entities in [true, false] {
    let special: &[(&str, &str)] = if remember_entities { &remembering } else { &forgetting };
    for from in NAMES {
      for next in NAMES {
        let allowed = always.contains(&(from, next)) || special.contains(&(from, next));
        match state(from).transition(state(next), remember_entities) {
          | Ok(after) => assert!(allowed && name(&after) == next, "{from} to {next}, {remember_entities}"),
          | Err(error) => {
            assert!(!allowed, "{from} to {next}, {remember_entities}");
            assert_eq!((name(&error.from), name(&error.requested)), (from, next));
            assert_eq!(error.remember_entities, remember_entities);
          },
        }
      }
    }
  }
}

/// `Shard.scala:145-147`: the message that the shard fails with or logs.
#[test]
fn a_forbidden_transition_tells_both_states() {
  let error = State::RememberingStop.transition(State::Active("a"), true).expect_err("the stop is not stored yet");
  assert_eq!(
    error.to_string(),
    "Transition from RememberingStop to Active(\"a\") not allowed, remember entities: true"
  );
}

/// `Shard.scala:235-247`.
#[test]
fn both_starts_wait_for_the_answer_of_the_store() {
  assert_eq!(targets_after(start(None), start(None)), Vec::<&str>::new());
  assert_eq!(targets_after(start(None), start(Some("a"))), ["a"]);
  assert_eq!(targets_after(start(Some("a")), start(None)), ["a"]);
  assert_eq!(targets_after(start(Some("a")), start(Some("a"))), ["a"]);
  assert_eq!(targets_after(start(Some("a")), start(Some("b"))), ["a", "b"]);
}
