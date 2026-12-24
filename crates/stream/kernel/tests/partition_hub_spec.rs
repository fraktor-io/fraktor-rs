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

//! `PartitionHub` cases of `HubSpec.scala` on the hub itself, and the rules behind them.

use std::{
  array,
  error::Error,
  fmt::{self, Debug, Display, Formatter},
  iter,
  sync::{mpsc, Arc},
};

// Links the execution host that catches a panic of the partitioner.
use fraktor_actor as _;
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  hub::{HubPeerStatus, HubPoll, PartitionHub, PartitionHubConsumer, PartitionHubSource},
};

/// The partitioner of `PartitionHub.sink`: an index into the consumers, or a negative one to drop.
fn by_index(index: impl Fn(usize, i32) -> i32) -> impl FnMut(&[usize], &i32) -> Option<usize> {
  move |ids, element| usize::try_from(index(ids.len(), *element)).ok().map(|index| ids[index])
}

fn modulo(size: usize, element: i32) -> i32 {
  element % i32::try_from(size).expect("few consumers")
}

fn drain(consumer: &PartitionHubConsumer<i32>) -> Vec<i32> {
  iter::from_fn(|| match consumer.poll() {
    | HubPoll::Element(element) => Some(element),
    | _ => None,
  })
  .collect()
}

fn attach<const N: usize>(hub: &mut PartitionHub<i32>) -> [PartitionHubConsumer<i32>; N] {
  let source = hub.source();
  let consumers = array::from_fn(|_| source.register());
  hub.process_registrations();
  consumers
}

fn offer_all(hub: &mut PartitionHub<i32>, elements: impl IntoIterator<Item = i32>) {
  for element in elements {
    assert_eq!(hub.offer(element), Ok(()));
  }
}

#[test]
fn elements_that_waited_for_a_consumer_go_through_the_partitioner() {
  let mut hub = PartitionHub::new(0, 8, by_index(|size, n| if n < 0 { -1 } else { modulo(size, n) }));
  offer_all(&mut hub, [-1, 0, 1, 2, 3]);
  let [even, odd] = attach(&mut hub);
  assert_eq!((drain(&even), drain(&odd)), (vec![0, 2], vec![1, 3]));
  assert_eq!(hub.buffered(), 0);
}

#[test]
fn an_unknown_consumer_id_stops_the_hub_and_completes_its_consumers() {
  let mut hub = PartitionHub::new(0, 8, |ids: &[usize], n: &i32| if *n < 0 { Some(7) } else { ids.first().copied() });
  let [consumer] = attach(&mut hub);
  offer_all(&mut hub, [1, -1]);
  assert!(hub.is_stopped());
  assert!(hub.failure().expect("a failure").to_string().contains("Invalid stream identifier: 7"));
  // The operator fails with the hub still open, so `postStop` completes the consumers at once.
  assert!(matches!(consumer.poll(), HubPoll::Completed));
  assert!(matches!(hub.source().register().status(), HubPeerStatus::Completed));
  assert_eq!((hub.offer(2), hub.buffered()), (Err(2), 0));
}

#[test]
fn a_waiting_element_for_an_unknown_consumer_stops_the_hub() {
  let mut calls = 0;
  let mut hub = PartitionHub::new(0, 8, move |_, _: &i32| {
    calls += 1;
    assert_eq!(calls, 1, "the partitioner runs after the hub has stopped");
    Some(7)
  });
  offer_all(&mut hub, [1, 2]);
  let [consumer] = attach(&mut hub);
  assert!(hub.failure().expect("a failure").to_string().contains("Invalid stream identifier: 7"));
  assert!(matches!(consumer.status(), HubPeerStatus::Completed));
}

#[test]
fn a_panic_of_the_partitioner_stops_the_hub() {
  let mut hub = PartitionHub::new(0, 8, by_index(|_, _| 5));
  let [consumer] = attach(&mut hub);
  assert_eq!(hub.offer(1), Ok(()));
  assert!(hub.failure().expect("a failure").to_string().contains("index out of bounds"));
  assert!(matches!(consumer.status(), HubPeerStatus::Completed));
}

#[test]
fn work_in_the_happy_case_with_two_streams() {
  let mut hub = PartitionHub::new(2, 8, by_index(modulo));
  assert_eq!(hub.offer(0), Err(0), "no consumer is attached");
  let [first] = attach(&mut hub);
  assert_eq!(hub.offer(0), Err(0), "the second consumer is missing");
  let [second] = attach(&mut hub);
  offer_all(&mut hub, 0..8);
  assert_eq!(hub.offer(8), Err(8), "the buffer is full");
  assert_eq!((drain(&first), drain(&second)), (vec![0, 2, 4, 6], vec![1, 3, 5, 7]));
  hub.complete();
  assert!(matches!((first.poll(), second.poll()), (HubPoll::Completed, HubPoll::Completed)));
  assert!(hub.is_stopped() && hub.failure().is_none());
}

#[test]
fn the_number_of_consumers_counts_only_at_the_start() {
  let mut hub = PartitionHub::new(2, 8, by_index(modulo));
  let [first, second] = attach(&mut hub);
  second.cancel();
  offer_all(&mut hub, [1, 2]);
  assert_eq!(drain(&first), [1, 2]);
  first.cancel();
  offer_all(&mut hub, [3]);
  let [third] = attach(&mut hub);
  assert_eq!(drain(&third), [3]);
}

// Hub.scala:1403-1430: `UnRegister` comes behind the registration, also for a consumer that leaves at once.
#[test]
fn a_consumer_that_left_before_it_was_attached_counts_at_the_start() {
  let mut hub = PartitionHub::new(2, 8, by_index(modulo));
  let source = hub.source();
  let [first, second] = [source.register(), source.register()];
  first.cancel();
  hub.process_registrations();
  assert_eq!(hub.offer(1), Ok(()));
  assert_eq!(drain(&second), [1]);
}

#[test]
fn a_consumer_that_left_before_it_was_attached_takes_its_waiting_elements() {
  let mut hub = PartitionHub::new(0, 8, by_index(modulo));
  offer_all(&mut hub, [0, 1, 2, 3]);
  let source = hub.source();
  let [first, second] = [source.register(), source.register()];
  first.cancel();
  hub.process_registrations();
  assert_eq!(drain(&second), [1, 3]);
  assert_eq!(hub.buffered(), 0);
}

#[test]
fn be_able_to_use_as_round_robin_router() {
  let mut n = 0;
  let mut hub = PartitionHub::new(2, 16, move |ids: &[usize], _: &i32| {
    n += 1;
    Some(ids[n % ids.len()])
  });
  let [first, second] = attach(&mut hub);
  offer_all(&mut hub, 0..10);
  assert_eq!((drain(&first), drain(&second)), (vec![1, 3, 5, 7, 9], vec![0, 2, 4, 6, 8]));
}

#[test]
fn drop_elements_with_negative_index() {
  let mut hub = PartitionHub::new(2, 8, by_index(|size, n| if n == 3 || n == 4 { -1 } else { modulo(size, n) }));
  let [first, second] = attach(&mut hub);
  offer_all(&mut hub, 0..10);
  assert_eq!((drain(&first), drain(&second)), (vec![0, 2, 6, 8], vec![1, 5, 7, 9]));
}

#[test]
fn properly_signal_error_to_consumers() {
  let mut hub = PartitionHub::new(1, 8, by_index(modulo));
  let [consumer] = attach(&mut hub);
  let waiting = hub.source().register();
  offer_all(&mut hub, [1]);
  hub.fail(StreamError::from_message("Failed"));
  let late = hub.source().register();
  for consumer in [consumer, waiting, late] {
    let polled = consumer.poll();
    assert!(matches!(&polled, HubPoll::Failed(error) if error.to_string().contains("Failed")), "{polled:?}");
  }
}

#[test]
fn a_consumer_that_leaves_during_routing_takes_the_element_with_it() {
  let (sender, receiver) = mpsc::channel::<Arc<PartitionHubConsumer<i32>>>();
  let mut hub = PartitionHub::new(0, 1, move |ids: &[usize], _: &i32| {
    receiver.recv().expect("the consumer that leaves").cancel();
    ids.first().copied()
  });
  let consumer = Arc::new(hub.source().register());
  hub.process_registrations();
  sender.send(Arc::clone(&consumer)).expect("the hub runs");
  assert_eq!(hub.offer(1), Ok(()));
  assert_eq!((hub.buffered(), hub.is_stopped()), (0, false));
  assert!(matches!(consumer.status(), HubPeerStatus::Detached));
}

/// Registers with its hub when it is dropped, which never returns while the hub holds its lock.
struct Reentrant(PartitionHubSource<Self>);

impl Drop for Reentrant {
  fn drop(&mut self) {
    drop(self.0.register());
  }
}

impl Debug for Reentrant {
  fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
    formatter.write_str("Reentrant")
  }
}

impl Display for Reentrant {
  fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
    Debug::fmt(self, formatter)
  }
}

impl Error for Reentrant {}

#[test]
fn discarded_elements_are_dropped_off_the_lock() {
  let route = |ids: &[usize], _: &Reentrant| ids.first().copied();
  let mut stopped = PartitionHub::new(0, 4, |_: &[usize], _: &Reentrant| Some(7));
  let waiting = Reentrant(stopped.source());
  assert!(stopped.offer(waiting).is_ok());
  let _consumer = stopped.source().register();
  stopped.process_registrations();
  assert!(stopped.is_stopped());

  let mut hub = PartitionHub::new(0, 4, route);
  let consumer = hub.source().register();
  hub.process_registrations();
  let queued = Reentrant(hub.source());
  assert!(hub.offer(queued).is_ok());
  consumer.cancel();
  let waiting = Reentrant(hub.source());
  assert!(hub.offer(waiting).is_ok());
  hub.complete();
  assert!(hub.is_stopped());
}

#[test]
fn an_ignored_failure_is_dropped_off_the_lock() {
  let mut hub = PartitionHub::new(0, 4, |ids: &[usize], _: &Reentrant| ids.first().copied());
  let consumer = hub.source().register();
  hub.process_registrations();
  hub.complete();
  hub.fail(StreamError::from_error(Reentrant(hub.source())));
  assert!(!hub.is_stopped());
  assert!(matches!(consumer.poll(), HubPoll::Completed));
  assert!(hub.is_stopped());
  hub.fail(StreamError::from_error(Reentrant(hub.source())));
  assert!(hub.failure().is_none());

  let mut failed = PartitionHub::new(0, 4, |ids: &[usize], _: &Reentrant| ids.first().copied());
  failed.fail(StreamError::from_message("first"));
  failed.fail(StreamError::from_error(Reentrant(failed.source())));
  assert_eq!(failed.failure().map(|error| error.to_string()).as_deref(), Some("first"));
}
