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

//! `HubSpec.scala:46-420`: the cases of `MergeHub`.
//!
//! The hub and each producer run in an interpreter of their own, as they do in Pekko, and exchange
//! only messages. The tests run the interpreters in turns, so where Pekko sleeps or waits until a
//! message has probably arrived, these tests know that it has.

extern crate fraktor_actor;

use std::{collections::VecDeque, iter, ops::RangeInclusive};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::{NormalShutdownError, StreamError},
  hub::merge::{DrainingControl, MergeHub, MergeHubSink},
};
use fraktor_stream_testkit::testkit::{LinearStreamProbe, ProbeSignal, UpstreamSignal};

const UNBOUNDED: u64 = u64::MAX / 2;

/// `MergeHub.source(perProducerBufferSize)`.
fn merge_hub(buffer: usize) -> MergeHub<i32> {
  MergeHub::new(buffer).expect("a valid buffer size")
}

/// The hub with its consumer.
struct Hub {
  probe: LinearStreamProbe<(), i32>,
  received: Vec<i32>,
  take: usize,
  completed: bool,
}

impl Hub {
  fn new(hub: &MergeHub<i32>) -> (Self, MergeHubSink<i32>) {
    let (probe, sink) = LinearStreamProbe::from_source_stage(hub, vec![], &Attributes::none());
    (Self::on(probe), sink)
  }

  fn draining(hub: MergeHub<i32>) -> (Self, MergeHubSink<i32>, DrainingControl) {
    let (probe, (sink, control)) =
      LinearStreamProbe::from_source_stage(&hub.with_draining(), vec![], &Attributes::none());
    (Self::on(probe), sink, control)
  }

  fn on(probe: LinearStreamProbe<(), i32>) -> Self {
    Self { probe, received: Vec::new(), take: usize::MAX, completed: false }
  }

  /// `MergeHub.source(..).take(count).toMat(Sink.seq)`.
  fn taking(hub: &MergeHub<i32>, count: usize) -> (Self, MergeHubSink<i32>) {
    let (mut hub, sink) = Self::new(hub);
    hub.take = count;
    hub.probe.request(UNBOUNDED);
    (hub, sink)
  }

  fn turn(&mut self) -> bool {
    let mut busy = self.probe.run_async_inputs() > 0;
    while !self.completed {
      let Some(signal) = self.probe.poll_signal() else { break };
      busy = true;
      match signal {
        | ProbeSignal::Next(element) => self.received.push(element),
        | ProbeSignal::Complete => self.completed = true,
        | ProbeSignal::Error(error) => panic!("a hub never fails: {error}"),
      }
      if self.received.len() == self.take {
        self.probe.cancel(None);
        self.completed = true;
      }
    }
    busy
  }

  fn sorted(&self) -> Vec<i32> {
    let mut sorted = self.received.clone();
    sorted.sort_unstable();
    sorted
  }
}

/// A producer that hands over an element for each request.
struct Producer {
  upstream: LinearStreamProbe<i32, i32>,
  items: VecDeque<i32>,
  completes: bool,
  requests: usize,
  sent: Vec<i32>,
  cancelled: bool,
}

impl Producer {
  /// `Source.fromPublisher(probe).runWith(sink)`: the test ends it itself.
  fn manual(sink: &MergeHubSink<i32>) -> Self {
    let (upstream, _) = LinearStreamProbe::manual_to_sink(vec![], sink, &Attributes::none());
    Self { upstream, items: VecDeque::new(), completes: false, requests: 0, sent: Vec::new(), cancelled: false }
  }

  /// `Source(items).runWith(sink)`.
  fn of(items: RangeInclusive<i32>, sink: &MergeHubSink<i32>) -> Self {
    Self { items: items.collect(), completes: true, ..Self::manual(sink) }
  }

  fn send(&mut self, items: impl IntoIterator<Item = i32>) {
    self.items.extend(items);
  }

  fn turn(&mut self) -> bool {
    let mut busy = self.upstream.run_async_inputs() > 0;
    while let Some(signal) = self.upstream.poll_upstream_signal() {
      busy = true;
      match signal {
        | UpstreamSignal::Request => self.requests += 1,
        | _ => self.cancelled = true,
      }
    }
    if self.cancelled {
      return busy;
    }
    if self.requests > 0 {
      if let Some(item) = self.items.pop_front() {
        self.requests -= 1;
        self.sent.push(item);
        self.upstream.send_next(item);
        busy = true;
      }
    }
    if self.completes && self.items.is_empty() {
      self.completes = false;
      self.upstream.send_complete();
      busy = true;
    }
    busy
  }
}

/// Runs the hub and `producers` until none of them has anything left to do.
fn settle(hub: &mut Hub, producers: &mut [&mut Producer]) {
  loop {
    let mut busy = hub.turn();
    for producer in producers.iter_mut() {
      busy |= producer.turn();
    }
    if !busy {
      return;
    }
  }
}

fn range(items: RangeInclusive<i32>) -> Vec<i32> {
  items.collect()
}

/// Lets two producers send `items` in halves and expects the consumer to get all of them.
fn expect_two_producers(buffer: usize, items: i32) {
  let (mut hub, sink) = Hub::taking(&merge_hub(buffer), items as usize);
  let half = items / 2;
  let (mut first, mut second) = (Producer::of(1..=half, &sink), Producer::of(half + 1..=items, &sink));
  settle(&mut hub, &mut [&mut first, &mut second]);
  assert_eq!(hub.sorted(), range(1..=items));
}

#[test]
fn work_in_the_happy_case() {
  expect_two_producers(16, 20);
}

#[test]
fn notify_new_producers_if_consumer_cancels_before_first_producer() {
  let (mut hub, sink) = Hub::new(&merge_hub(16));
  hub.probe.cancel(None);
  let mut upstream = Producer::manual(&sink);
  settle(&mut hub, &mut [&mut upstream]);
  assert!(upstream.cancelled);
}

#[test]
fn do_not_throw_exceptions_when_upstream_completes_normally() {
  let (mut hub, sink) = Hub::taking(&merge_hub(16), 10);
  let mut shut_down = Producer::manual(&sink);
  shut_down.upstream.send_error(StreamError::from_error(NormalShutdownError));
  let mut producer = Producer::of(1..=10, &sink);
  settle(&mut hub, &mut [&mut shut_down, &mut producer]);
  assert_eq!(hub.sorted(), range(1..=10));
}

#[test]
fn notify_existing_producers_if_consumer_cancels_after_a_few_elements() {
  let (mut hub, sink) = Hub::taking(&merge_hub(16), 5);
  let mut upstream = Producer::manual(&sink);
  upstream.send(1..=5);
  settle(&mut hub, &mut [&mut upstream]);
  assert!(upstream.cancelled);
  assert_eq!(hub.sorted(), range(1..=5));
}

#[test]
fn notify_new_producers_if_consumer_cancels_after_a_few_elements() {
  let (mut hub, sink) = Hub::taking(&merge_hub(16), 5);
  let mut first = Producer::manual(&sink);
  first.send(1..=5);
  settle(&mut hub, &mut [&mut first]);
  assert!(first.cancelled);
  assert_eq!(hub.sorted(), range(1..=5));

  let mut second = Producer::manual(&sink);
  settle(&mut hub, &mut [&mut second]);
  assert!(second.cancelled);
}

#[test]
fn respect_buffer_size() {
  let (mut hub, sink) = Hub::new(&merge_hub(3));
  let mut producer = Producer::of(1..=10, &sink);
  // Each time the consumer has read two elements, the producer may send two more.
  for (requested, sent) in [(1, 3), (2, 5), (3, 5), (4, 7)] {
    hub.probe.request(1);
    settle(&mut hub, &mut [&mut producer]);
    assert_eq!(hub.received, range(1..=requested));
    assert_eq!(producer.sent, range(1..=sent), "after {requested} elements");
  }
}

/// A hub that refuses producers from 3 buffered elements on, whose first producer has sent 4 elements.
/// The consumer has read one of them, and a second producer has been refused.
fn full_hub() -> (Hub, MergeHubSink<i32>, Producer) {
  let (mut hub, sink) = Hub::new(&MergeHub::with_max_total_buffer(4, 3).expect("a valid buffer size"));
  let mut first = Producer::manual(&sink);
  first.send(1..=4);
  settle(&mut hub, &mut [&mut first]);
  hub.probe.request(1);
  settle(&mut hub, &mut [&mut first]);
  assert_eq!((hub.received.as_slice(), first.sent.len()), ([1].as_slice(), 4));

  let mut second = Producer::manual(&sink);
  settle(&mut hub, &mut [&mut first, &mut second]);
  assert!(second.cancelled && !first.cancelled);
  (hub, sink, first)
}

#[test]
fn cancel_new_producers_when_max_total_buffer_size_is_exceeded() {
  let (mut hub, _, mut first) = full_hub();
  hub.probe.cancel(None);
  settle(&mut hub, &mut [&mut first]);
  assert!(first.cancelled);
}

#[test]
fn allow_new_producers_after_elements_are_consumed_from_the_aggregate_buffer() {
  let (mut hub, sink, mut first) = full_hub();
  hub.probe.request(3);
  settle(&mut hub, &mut [&mut first]);
  assert_eq!(hub.received, range(1..=4));

  let mut third = Producer::manual(&sink);
  third.send([5]);
  hub.probe.request(1);
  settle(&mut hub, &mut [&mut first, &mut third]);
  assert_eq!((hub.received.as_slice(), third.cancelled), ([1, 2, 3, 4, 5].as_slice(), false));
}

#[test]
fn allow_already_admitted_producers_to_continue_when_buffer_is_full() {
  let (mut hub, _, mut first) = full_hub();
  hub.probe.request(3);
  settle(&mut hub, &mut [&mut first]);
  first.send([5]);
  hub.probe.request(1);
  settle(&mut hub, &mut [&mut first]);
  assert_eq!(hub.received, range(1..=5));
}

#[test]
fn work_with_long_streams() {
  expect_two_producers(16, 2000);
}

#[test]
fn work_with_long_streams_when_buffer_size_is_1() {
  expect_two_producers(1, 200);
}

#[test]
fn work_with_long_streams_when_consumer_is_slower() {
  let (mut hub, sink) = Hub::new(&merge_hub(16));
  let (mut first, mut second) = (Producer::of(1..=1000, &sink), Producer::of(1001..=2000, &sink));
  for read in 1..=2000 {
    hub.probe.request(1);
    settle(&mut hub, &mut [&mut first, &mut second]);
    assert_eq!(hub.received.len(), read);
  }
  assert_eq!(hub.sorted(), range(1..=2000));
}

#[test]
fn work_with_long_streams_if_one_of_the_producers_is_slower() {
  let (mut hub, sink) = Hub::taking(&merge_hub(16), 2000);
  let (mut slow, mut fast) = (Producer::manual(&sink), Producer::of(1001..=2000, &sink));
  for item in 1..=1000 {
    settle(&mut hub, &mut [&mut fast]);
    slow.send([item]);
    settle(&mut hub, &mut [&mut slow]);
  }
  assert_eq!(hub.sorted(), range(1..=2000));
}

#[test]
fn work_with_different_producers_separated_over_time() {
  let (mut hub, sink) = Hub::new(&merge_hub(16));
  for items in [1..=100, 101..=200] {
    hub.probe.request(100);
    let mut producer = Producer::of(items.clone(), &sink);
    settle(&mut hub, &mut [&mut producer]);
    assert_eq!(hub.received.split_off(0), range(items));
  }
}

#[test]
fn keep_working_even_if_one_of_the_producers_fail() {
  let (mut hub, sink) = Hub::taking(&merge_hub(16), 10);
  let mut failing = Producer::manual(&sink);
  failing.upstream.send_error(StreamError::from_message("failing"));
  let mut producer = Producer::of(1..=10, &sink);
  settle(&mut hub, &mut [&mut failing, &mut producer]);
  assert_eq!(hub.sorted(), range(1..=10));
}

/// Two connected producers, each of which has sent one element, and a hub that has been told to drain.
fn draining_hub() -> (Hub, MergeHubSink<i32>, [Producer; 2]) {
  let (mut hub, sink, control) = Hub::draining(merge_hub(16));
  let mut producers = [Producer::manual(&sink), Producer::manual(&sink)];
  hub.probe.request(2);
  for (producer, item) in iter::zip(&mut producers, [-1, -2]) {
    producer.send([item]);
    settle(&mut hub, &mut [producer]);
  }
  assert_eq!(hub.received.split_off(0), [-1, -2]);
  control.drain_and_complete();
  settle(&mut hub, &mut []);
  (hub, sink, producers)
}

fn finish_draining(mut hub: Hub, [mut first, mut second]: [Producer; 2]) {
  first.send(1..=10);
  second.send(11..=20);
  (first.completes, second.completes) = (true, true);
  hub.probe.request(20);
  settle(&mut hub, &mut [&mut first, &mut second]);
  assert_eq!(hub.sorted(), range(1..=20));
  hub.probe.request(1);
  settle(&mut hub, &mut []);
  assert!(hub.completed);
}

#[test]
fn complete_after_draining_control_is_invoked_and_all_connected_producers_complete() {
  let (hub, _, producers) = draining_hub();
  assert!(!hub.completed);
  finish_draining(hub, producers);
}

#[test]
fn immediately_cancel_new_producers_while_draining() {
  let (mut hub, sink, producers) = draining_hub();
  let mut late = Producer::manual(&sink);
  settle(&mut hub, &mut [&mut late]);
  assert!(late.cancelled && !hub.completed);
  finish_draining(hub, producers);
}

#[test]
fn immediately_complete_if_no_producers_are_registered() {
  let (mut hub, _, control) = Hub::draining(merge_hub(16));
  control.drain_and_complete();
  // Pekko asks for an element first. The completion does not wait for that (`Hub.scala:248-251`).
  settle(&mut hub, &mut []);
  assert!(hub.completed);
}
