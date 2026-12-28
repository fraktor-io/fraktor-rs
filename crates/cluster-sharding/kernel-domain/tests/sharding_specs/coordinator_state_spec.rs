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

use fraktor_cluster_sharding_kernel_domain::coordinator::{
  CoordinatorDomainEvent as Event, CoordinatorState, CoordinatorStateError as Error,
};

type State = CoordinatorState<&'static str, u32>;

fn state(remember_entities: bool, events: &[Event<&'static str, u32>]) -> State {
  let mut state = State::new().with_remember_entities(remember_entities);
  for event in events {
    state.updated(event.clone()).unwrap_or_else(|error| panic!("{event:?}: {error}"));
  }
  state
}

/// Regions with their shards, proxies, and shards without a home.
type View = (Vec<(&'static str, Vec<u32>)>, Vec<&'static str>, Vec<u32>);

fn view(state: &State) -> View {
  let regions = state.regions().iter().map(|entry| (*entry.region(), entry.shards().to_vec())).collect();
  (regions, state.region_proxies().to_vec(), state.unallocated_shards().to_vec())
}

fn allocated(shard: u32, region: &'static str) -> Event<&'static str, u32> {
  Event::ShardHomeAllocated { shard, region }
}

fn two_regions() -> Vec<Event<&'static str, u32>> {
  vec![
    Event::ShardRegionRegistered("a"),
    Event::ShardRegionRegistered("b"),
    Event::ShardRegionProxyRegistered("p"),
    allocated(1, "a"),
    allocated(2, "b"),
    allocated(3, "a"),
  ]
}

#[test]
fn a_new_state_is_empty() {
  let state = State::new();
  assert!(state.is_empty());
  assert!(!state.remember_entities());
  assert_eq!(view(&state), (vec![], vec![], vec![]));
  assert!(!self::state(false, &[Event::ShardRegionRegistered("a")]).is_empty());
  assert!(!self::state(false, &[Event::ShardRegionProxyRegistered("p")]).is_empty());
}

#[test]
fn a_shard_has_the_home_that_it_was_allocated_to() {
  let state = state(true, &two_regions());
  assert_eq!(view(&state), (vec![("a", vec![1, 3]), ("b", vec![2])], vec!["p"], vec![]));
  assert_eq!([1, 2, 3, 4].map(|shard| state.shard_home(&shard).copied()), [Some("a"), Some("b"), Some("a"), None]);
  assert_eq!(state.shards().collect::<Vec<_>>(), [(&1, &"a"), (&3, &"a"), (&2, &"b")]);
}

/// `ShardCoordinator.scala:530-535`.
#[test]
fn the_shards_of_a_terminated_region_lose_their_home() {
  for (remember_entities, unallocated) in [(true, vec![1, 3]), (false, vec![])] {
    let mut state = state(remember_entities, &two_regions());
    assert_eq!(state.updated(Event::ShardRegionTerminated("a")), Ok(()));
    assert_eq!(view(&state), (vec![("b", vec![2])], vec!["p"], unallocated.clone()));
    assert_eq!(state.shard_home(&1), None);
    let all: Vec<u32> = state.all_shards().copied().collect();
    assert_eq!(all, [vec![2], unallocated].concat());
  }
}

/// `ShardCoordinator.scala:548-558`.
#[test]
fn a_deallocated_shard_waits_for_a_home_only_with_remembered_entities() {
  for (remember_entities, unallocated) in [(true, vec![3]), (false, vec![])] {
    let mut state = state(remember_entities, &two_regions());
    assert_eq!(state.updated(Event::ShardHomeDeallocated(3)), Ok(()));
    assert_eq!(view(&state), (vec![("a", vec![1]), ("b", vec![2])], vec!["p"], unallocated));
    assert_eq!(state.updated(allocated(3, "b")), Ok(()));
    assert_eq!(view(&state), (vec![("a", vec![1]), ("b", vec![2, 3])], vec!["p"], vec![]));
  }
}

#[test]
fn a_terminated_proxy_is_forgotten() {
  let mut state = state(false, &two_regions());
  assert_eq!(state.updated(Event::ShardRegionProxyTerminated("p")), Ok(()));
  assert_eq!(view(&state).1, Vec::<&str>::new());
}

/// `ShardCoordinator.scala:559`.
#[test]
fn the_initialized_event_changes_nothing() {
  let mut state = state(true, &two_regions());
  let before = view(&state);
  assert_eq!(state.updated(Event::ShardCoordinatorInitialized), Ok(()));
  assert_eq!(view(&state), before);
}

/// `ShardCoordinator.scala:512-517`.
#[test]
fn turning_remembered_entities_off_forgets_the_shards_without_a_home() {
  let mut state = state(true, &two_regions());
  assert_eq!(state.updated(Event::ShardHomeDeallocated(1)), Ok(()));
  let state = state.with_remember_entities(true);
  assert_eq!(state.unallocated_shards(), [1]);
  let state = state.with_remember_entities(false);
  assert_eq!(state.unallocated_shards(), [0_u32; 0]);
  assert_eq!(state.shard_home(&2), Some(&"b"));
}

/// The `require` calls of `ShardCoordinator.scala:524-560`.
#[test]
fn an_event_that_does_not_fit_is_refused_and_changes_nothing() {
  let cases = [
    (Event::ShardRegionRegistered("a"), Error::RegionAlreadyRegistered("a"), "Region \"a\" already registered"),
    (
      Event::ShardRegionProxyRegistered("p"),
      Error::RegionProxyAlreadyRegistered("p"),
      "Region proxy \"p\" already registered",
    ),
    (Event::ShardRegionTerminated("x"), Error::RegionNotRegistered("x"), "Region \"x\" not registered"),
    (Event::ShardRegionProxyTerminated("x"), Error::RegionProxyNotRegistered("x"), "Region proxy \"x\" not registered"),
    (allocated(9, "x"), Error::RegionNotRegistered("x"), "Region \"x\" not registered"),
    (allocated(1, "x"), Error::RegionNotRegistered("x"), "Region \"x\" not registered"),
    (allocated(1, "b"), Error::ShardAlreadyAllocated(1), "Shard [1] already allocated"),
    (allocated(1, "a"), Error::ShardAlreadyAllocated(1), "Shard [1] already allocated"),
    (Event::ShardHomeDeallocated(9), Error::ShardNotAllocated(9), "Shard [9] not allocated"),
  ];
  for remember_entities in [true, false] {
    let mut events = two_regions();
    events.push(Event::ShardHomeDeallocated(3));
    let mut state = state(remember_entities, &events);
    let before = view(&state);
    for (event, error, text) in &cases {
      assert_eq!(state.updated(event.clone()).as_ref(), Err(error));
      assert_eq!(error.to_string(), *text);
      assert_eq!(view(&state), before);
    }
  }
}
