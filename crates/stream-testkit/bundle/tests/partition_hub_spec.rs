// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `HubSpec.scala:797-1088`: the cases of `PartitionHub`.

extern crate fraktor_actor;

use std::collections::BTreeMap;

use fraktor_stream_kernel::kernel::{
  error::{AbruptTerminationError, StreamError},
  hub::partition::{ConsumerInfo, PartitionHub, PartitionHubSource},
};

use crate::hub_streams::{expect_all, settle, Hub as Streams};

type Hub<T = i32> = Streams<PartitionHubSource<T>, T>;

fn te(message: &str) -> StreamError {
  StreamError::from_message(message)
}

fn hub_with(
  partitioner: impl Fn(i32) -> i32 + Send + Sync + 'static,
  start_after: usize,
  buffer: usize,
) -> PartitionHub<i32> {
  // A negative index drops the element in Pekko.
  PartitionHub::new(move |_, element: &i32| Ok(usize::try_from(partitioner(*element)).ok()), start_after, buffer)
    .expect("a valid buffer size")
}

/// Even elements go to the first of two consumers and odd ones to the second.
fn hub_of_two(start_after: usize, buffer: usize) -> PartitionHub<i32> {
  let by_rest = |size: usize, element: &i32| Ok(usize::try_from(*element).ok().map(|element| element % size));
  PartitionHub::new(by_rest, start_after, buffer).expect("a valid buffer size")
}

fn stateful<T, P>(partitioner: impl Fn() -> P + Send + Sync + 'static, buffer: usize) -> PartitionHub<T>
where
  T: Send + 'static,
  P: FnMut(&ConsumerInfo<'_>, &T) -> Result<Option<u64>, StreamError> + Send + 'static,
{
  PartitionHub::stateful(partitioner, 2, buffer).expect("a valid buffer size")
}

fn by_two(from: i32, to: i32) -> Vec<i32> {
  (from..=to).step_by(2).collect()
}

#[test]
fn work_in_the_happy_case_with_one_stream() {
  let mut hub = Hub::fed(1..=10, &hub_with(|_| 0, 0, 8));
  let mut only = hub.attach().seq();
  expect_all(&mut hub, &mut [(&mut only, (1..=10).collect())]);
}

#[test]
fn work_in_the_happy_case_with_two_streams() {
  let mut hub = Hub::fed(0..10, &hub_of_two(2, 8));
  let mut first = hub.attach().seq();
  settle(&mut hub, &mut [&mut first]);
  assert_eq!((hub.requests, first.received.len()), (0, 0), "the hub started before the second consumer");
  let mut second = hub.attach().seq();
  expect_all(&mut hub, &mut [(&mut first, by_two(0, 8)), (&mut second, by_two(1, 9))]);
}

#[test]
fn be_able_to_use_as_round_robin_router() {
  let round_robin = || {
    let mut n = 0;
    move |consumers: &ConsumerInfo<'_>, _: &i32| {
      n += 1;
      consumers.consumer_id_by_index(n % consumers.size()).map(Some)
    }
  };
  let mut hub = Hub::fed(0..10, &stateful(round_robin, 8));
  let (mut first, mut second) = (hub.attach().seq(), hub.attach().seq());
  expect_all(&mut hub, &mut [(&mut first, by_two(1, 9)), (&mut second, by_two(0, 8))]);
}

#[test]
fn be_able_to_use_as_sticky_session_router() {
  let sticky = || {
    let (mut sessions, mut n) = (BTreeMap::new(), 0);
    move |consumers: &ConsumerInfo<'_>, user: &&'static str| {
      if let Some(&id) = sessions.get(user) {
        if consumers.consumer_ids().any(|known| known == id) {
          return Ok(Some(id));
        }
      }
      n += 1;
      let id = consumers.consumer_id_by_index(n % consumers.size())?;
      sessions.insert(*user, id);
      Ok(Some(id))
    }
  };
  let mut hub = Hub::fed(["usr-1", "usr-2", "usr-1", "usr-3"], &stateful(sticky, 8));
  let (mut first, mut second) = (hub.attach().seq(), hub.attach().seq());
  expect_all(&mut hub, &mut [(&mut first, vec!["usr-2"]), (&mut second, vec!["usr-1", "usr-1", "usr-3"])]);
}

#[test]
fn be_able_to_use_as_fastest_consumer_router() {
  let fastest = || {
    |consumers: &ConsumerInfo<'_>, _: &i32| {
      let sizes = consumers.consumer_ids().map(|id| Ok((consumers.queue_size(id)?, id)));
      Ok(sizes.collect::<Result<Vec<_>, StreamError>>()?.into_iter().min().map(|(_, id)| id))
    }
  };
  let mut hub = Hub::fed(0..1000, &stateful(fastest, 4));
  // The slow one has the lower identifier, so it gets the element when both queues are equal.
  let (mut slow, mut fast) = (hub.attach(), hub.attach().seq());
  while slow.end.is_none() {
    slow.probe.request(1);
    settle(&mut hub, &mut [&mut slow, &mut fast]);
  }
  assert!(fast.received.len() > slow.received.len(), "{} and {}", fast.received.len(), slow.received.len());
  assert_eq!(fast.received.len() + slow.received.len(), 1000);
}

#[test]
fn route_evenly() {
  let mut hub = Hub::manual(&hub_of_two(2, 8));
  let (mut probe0, mut probe1) = (hub.attach(), hub.attach());
  probe0.probe.request(3);
  probe1.probe.request(10);
  hub.items.extend([0, 1]);
  settle(&mut hub, &mut [&mut probe0, &mut probe1]);
  assert_eq!((probe0.received.clone(), probe1.received.clone()), (vec![0], vec![1]));

  hub.items.extend([2, 3, 4]);
  settle(&mut hub, &mut [&mut probe0, &mut probe1]);
  assert_eq!((probe0.received.clone(), probe1.received.clone()), (vec![0, 2, 4], vec![1, 3]));

  hub.items.extend([5, 6, 7]);
  settle(&mut hub, &mut [&mut probe0, &mut probe1]);
  assert_eq!(probe1.received, [1, 3, 5, 7]);
  assert_eq!(probe0.received, [0, 2, 4], "the first consumer has not asked for more");
  probe0.probe.request(10);
  settle(&mut hub, &mut [&mut probe0, &mut probe1]);
  assert_eq!(probe0.received, [0, 2, 4, 6]);

  hub.completes = true;
  expect_all(&mut hub, &mut [(&mut probe0, by_two(0, 6)), (&mut probe1, by_two(1, 7))]);
}

#[test]
fn route_unevenly() {
  let mut hub = Hub::manual(&hub_with(|element| (element % 3) % 2, 2, 8));
  let (mut probe0, mut probe1) = (hub.attach(), hub.attach());
  probe0.probe.request(10);
  probe1.probe.request(10);
  for element in 0..=4 {
    hub.items.push_back(element);
    settle(&mut hub, &mut [&mut probe0, &mut probe1]);
    let chosen = if [1, 4].contains(&element) { &probe1 } else { &probe0 };
    assert_eq!(chosen.received.last(), Some(&element));
  }
  hub.completes = true;
  expect_all(&mut hub, &mut [(&mut probe0, vec![0, 2, 3]), (&mut probe1, vec![1, 4])]);
}

#[test]
fn backpressure() {
  let mut hub = Hub::manual(&hub_with(|_| 0, 2, 4));
  let (mut probe0, mut probe1) = (hub.attach(), hub.attach());
  probe0.probe.request(10);
  probe1.probe.request(10);
  for element in 0..=4 {
    hub.items.push_back(element);
    settle(&mut hub, &mut [&mut probe0, &mut probe1]);
    assert_eq!(probe0.received.last(), Some(&element));
  }
  hub.completes = true;
  expect_all(&mut hub, &mut [(&mut probe0, (0..=4).collect()), (&mut probe1, vec![])]);
}

#[test]
fn ensure_that_from_two_different_speed_consumers_the_slower_controls_the_rate() {
  let mut hub = Hub::held_back(0..20, &hub_of_two(2, 1));
  let (mut slow, mut fast) = (hub.attach(), hub.attach().seq());
  settle(&mut hub, &mut [&mut slow, &mut fast]);
  hub.open = true;
  while slow.end.is_none() {
    slow.probe.request(1);
    settle(&mut hub, &mut [&mut slow, &mut fast]);
    let ahead = fast.received.len() - slow.received.len();
    assert!(ahead <= 1, "the fast consumer is {ahead} elements ahead of a buffer of one");
  }
  expect_all(&mut hub, &mut [(&mut slow, by_two(0, 18)), (&mut fast, by_two(1, 19))]);
}

#[test]
fn properly_signal_error_to_consumers() {
  let mut hub = Hub::manual(&hub_of_two(2, 8));
  let (mut first, mut second) = (hub.attach(), hub.attach());
  first.probe.request(4);
  second.probe.request(8);
  settle(&mut hub, &mut [&mut first, &mut second]);
  hub.items.extend(0..16);
  settle(&mut hub, &mut [&mut first, &mut second]);
  first.probe.request(1);
  settle(&mut hub, &mut [&mut first, &mut second]);
  assert_eq!((first.received.clone(), second.received.clone()), (by_two(0, 8), by_two(1, 15)));
  assert!(first.end.is_none() && second.end.is_none());

  hub.upstream.send_error(te("Failed"));
  settle(&mut hub, &mut [&mut first, &mut second]);
  assert_eq!((first.failure(), second.failure()), (te("Failed").to_string(), te("Failed").to_string()));
  assert_eq!(first.received, by_two(0, 8), "the failure overtakes the elements that wait");
}

#[test]
fn properly_signal_completion_to_consumers_arriving_after_producer_finished() {
  let mut hub = Hub::fed([], &hub_of_two(0, PartitionHub::<i32>::DEFAULT_BUFFER_SIZE));
  settle(&mut hub, &mut []);
  let mut late = hub.attach().seq();
  expect_all(&mut hub, &mut [(&mut late, vec![])]);
}

#[test]
fn remember_completion_for_materialisations_after_completion() {
  let mut hub = Hub::manual(&hub_with(|_| 0, 0, PartitionHub::<i32>::DEFAULT_BUFFER_SIZE));
  let mut first = hub.attach();
  settle(&mut hub, &mut [&mut first]);
  hub.completes = true;
  first.probe.request(1);
  expect_all(&mut hub, &mut [(&mut first, vec![])]);

  let mut second = hub.attach();
  second.probe.request(1);
  expect_all(&mut hub, &mut [(&mut second, vec![])]);
}

#[test]
fn properly_signal_error_to_consumers_arriving_after_producer_finished() {
  let mut hub = Hub::manual(&hub_with(|_| 0, 0, PartitionHub::<i32>::DEFAULT_BUFFER_SIZE));
  hub.upstream.send_error(te("Fail!"));
  settle(&mut hub, &mut []);
  let mut late = hub.attach().seq();
  settle(&mut hub, &mut [&mut late]);
  assert_eq!(late.failure(), te("Fail!").to_string());
}

#[test]
fn drop_elements_with_negative_index() {
  let mut hub = Hub::fed(0..10, &hub_with(|element| if [3, 4].contains(&element) { -1 } else { element % 2 }, 2, 8));
  let (mut first, mut second) = (hub.attach().seq(), hub.attach().seq());
  expect_all(&mut hub, &mut [(&mut first, vec![0, 2, 6, 8]), (&mut second, vec![1, 5, 7, 9])]);
}

#[test]
fn notify_consumers_when_hub_materializer_is_shut_down() {
  let mut hub = Hub::manual(&hub_of_two(1, 8));
  let mut downstream = hub.attach();
  downstream.probe.request(1);
  hub.items.push_back(0);
  settle(&mut hub, &mut [&mut downstream]);
  assert_eq!(downstream.received, [0]);

  hub.upstream.shutdown();
  downstream.turn();
  let error = downstream.end.as_ref().and_then(|end| end.as_ref().err()).expect("the consumer fails");
  assert!(error.downcast_ref::<AbruptTerminationError>().is_some(), "{error:?}");
}
