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

//! `HubSpec.scala:421-795`: the cases of `BroadcastHub`.
//!
//! The hub and each consumer run in an interpreter of their own, as they do in Pekko, and exchange
//! only messages. The tests run the interpreters in turns, so where Pekko sleeps until the consumers
//! have probably attached, these tests know that they have.

extern crate fraktor_actor;

use std::{collections::VecDeque, iter};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::{AbruptTerminationError, StreamError},
  hub::broadcast::{BroadcastHub, BroadcastHubSource},
};
use fraktor_stream_testkit::testkit::{LinearStreamProbe, ProbeSignal, UpstreamSignal};

const UNBOUNDED: u64 = u64::MAX / 2;

fn te(message: &str) -> StreamError {
  StreamError::from_message(message)
}

fn hub_after(consumers: usize, buffer: usize) -> BroadcastHub<i32> {
  BroadcastHub::starting_after(consumers, buffer).expect("a valid buffer size")
}

fn hub_of(buffer: usize) -> BroadcastHub<i32> {
  BroadcastHub::new(buffer).expect("a valid buffer size")
}

/// A hub behind a producer that gives an element for each request, once it may.
struct Hub {
  upstream: LinearStreamProbe<i32, i32>,
  source: BroadcastHubSource<i32>,
  items: VecDeque<i32>,
  completes: bool,
  open: bool,
  requests: usize,
}

impl Hub {
  /// `TestPublisher.probe().runWith(hub)`: the test sends the elements itself.
  fn manual(hub: &BroadcastHub<i32>) -> Self {
    let (upstream, source) = LinearStreamProbe::manual_to_sink(vec![], hub, &Attributes::none());
    Self { upstream, source, items: VecDeque::new(), completes: false, open: true, requests: 0 }
  }

  /// `Source(items).runWith(hub)`.
  fn fed(items: impl IntoIterator<Item = i32>, hub: &BroadcastHub<i32>) -> Self {
    Self { items: items.into_iter().collect(), completes: true, ..Self::manual(hub) }
  }

  /// `Source.maybe.concat(items).runWith(hub)`: nothing comes before the test opens the source.
  fn held_back(items: impl IntoIterator<Item = i32>, hub: &BroadcastHub<i32>) -> Self {
    Self { open: false, ..Self::fed(items, hub) }
  }

  fn attach(&self) -> Consumer {
    let (probe, _) = LinearStreamProbe::from_source_stage(&self.source, vec![], &Attributes::none());
    Consumer { probe, received: Vec::new(), take: usize::MAX, end: None }
  }

  /// Runs what waits for the hub, and lets the producer answer. Returns whether anything happened.
  fn turn(&mut self) -> bool {
    let mut busy = self.upstream.run_async_inputs() > 0;
    while let Some(signal) = self.upstream.poll_upstream_signal() {
      busy = true;
      assert!(matches!(signal, UpstreamSignal::Request), "the hub cancelled its producer");
      self.requests += 1;
    }
    if self.open && self.requests > 0 {
      if let Some(item) = self.items.pop_front() {
        self.requests -= 1;
        self.upstream.send_next(item);
        busy = true;
      }
    }
    if self.open && self.completes && self.items.is_empty() {
      self.completes = false;
      self.upstream.send_complete();
      busy = true;
    }
    busy
  }
}

/// A consumer and what it has got.
struct Consumer {
  probe: LinearStreamProbe<(), i32>,
  received: Vec<i32>,
  take: usize,
  end: Option<Result<(), StreamError>>,
}

impl Consumer {
  /// `runWith(Sink.seq)`.
  fn seq(mut self) -> Self {
    self.probe.request(UNBOUNDED);
    self
  }

  /// `take(count).runWith(Sink.seq)`.
  fn take(mut self, count: usize) -> Self {
    self.take = count;
    self.probe.request(count as u64);
    self
  }

  fn turn(&mut self) -> bool {
    let mut busy = self.probe.run_async_inputs() > 0;
    while let Some(signal) = self.probe.poll_signal() {
      busy = true;
      match signal {
        | ProbeSignal::Next(element) => self.received.push(element),
        | ProbeSignal::Complete => self.end = Some(Ok(())),
        | ProbeSignal::Error(error) => self.end = Some(Err(error)),
      }
    }
    if self.end.is_none() && self.received.len() == self.take {
      self.probe.cancel(None);
      self.end = Some(Ok(()));
    }
    busy
  }

  fn failure(&self) -> String {
    match &self.end {
      | Some(Err(error)) => error.to_string(),
      | other => panic!("expected a failure, got {other:?}"),
    }
  }
}

/// Runs the hub and `consumers` until none of them has anything left to do.
fn settle(hub: &mut Hub, consumers: &mut [&mut Consumer]) {
  loop {
    let mut busy = hub.turn();
    for consumer in consumers.iter_mut() {
      busy |= consumer.turn();
    }
    if !busy {
      return;
    }
  }
}

/// Runs everything and expects each consumer to have completed with its elements.
fn expect_all(hub: &mut Hub, expected: &mut [(&mut Consumer, Vec<i32>)]) {
  settle(hub, &mut expected.iter_mut().map(|(consumer, _)| &mut **consumer).collect::<Vec<_>>());
  for (index, (consumer, elements)) in expected.iter().enumerate() {
    assert_eq!(&consumer.received, elements, "consumer {index}");
    assert!(matches!(consumer.end, Some(Ok(()))), "consumer {index} did not complete: {:?}", consumer.end);
  }
}

fn range(from: i32, to: i32) -> Vec<i32> {
  (from..=to).collect()
}

#[test]
fn work_in_the_happy_case() {
  let mut hub = Hub::fed(1..=10, &hub_of(8));
  settle(&mut hub, &mut []);
  let mut only = hub.attach().seq();
  expect_all(&mut hub, &mut [(&mut only, range(1, 10))]);
}

#[test]
fn send_the_same_elements_to_consumers_attaching_around_the_same_time() {
  let mut hub = Hub::held_back(1..=10, &hub_of(8));
  let (mut first, mut second) = (hub.attach().seq(), hub.attach().seq());
  settle(&mut hub, &mut [&mut first, &mut second]);
  hub.open = true;
  expect_all(&mut hub, &mut [(&mut first, range(1, 10)), (&mut second, range(1, 10))]);
}

#[test]
fn broadcast_elements_to_downstream_after_at_least_one_subscriber() {
  let mut hub = Hub::fed(1..=10, &hub_after(1, 256));
  settle(&mut hub, &mut []);
  assert_eq!((hub.requests, hub.items.len()), (0, 10), "the hub asked before a consumer came");
  let mut only = hub.attach().seq();
  expect_all(&mut hub, &mut [(&mut only, range(1, 10))]);
}

#[test]
fn broadcast_all_elements_to_all_consumers() {
  let mut hub = Hub::manual(&hub_after(2, 256));
  let mut first = hub.attach().seq();
  hub.items.extend(1..=5);
  settle(&mut hub, &mut [&mut first]);
  assert!(first.received.is_empty(), "nothing happens before the second consumer");
  let mut second = hub.attach().seq();
  hub.items.extend(6..=10);
  settle(&mut hub, &mut [&mut first, &mut second]);
  hub.completes = true;
  expect_all(&mut hub, &mut [(&mut first, range(1, 10)), (&mut second, range(1, 10))]);
}

#[test]
fn broadcast_all_elements_to_all_consumers_with_hot_upstream() {
  let mut hub = Hub::fed(1..=10, &hub_after(2, 256));
  let (mut first, mut second) = (hub.attach().seq(), hub.attach().seq());
  expect_all(&mut hub, &mut [(&mut first, range(1, 10)), (&mut second, range(1, 10))]);
}

#[test]
fn broadcast_all_elements_to_all_consumers_with_hot_upstream_even_some_subscriber_unsubscribe() {
  let mut hub = Hub::fed(1..=10, &hub_after(2, 256));
  let mut leaving = hub.attach();
  leaving.probe.request(1);
  settle(&mut hub, &mut [&mut leaving]);
  leaving.probe.cancel(None);
  settle(&mut hub, &mut []);
  assert_eq!((leaving.received.len(), hub.requests), (0, 0));

  let (mut first, mut second) = (hub.attach().seq(), hub.attach().seq());
  expect_all(&mut hub, &mut [(&mut first, range(1, 10)), (&mut second, range(1, 10))]);
}

#[test]
fn send_the_same_prefix_to_consumers_attaching_around_the_same_time_if_one_cancels_earlier() {
  let mut hub = Hub::held_back(1..=20, &hub_of(8));
  let (mut all, mut ten) = (hub.attach().seq(), hub.attach().take(10));
  settle(&mut hub, &mut [&mut all, &mut ten]);
  hub.open = true;
  expect_all(&mut hub, &mut [(&mut all, range(1, 20)), (&mut ten, range(1, 10))]);
}

#[test]
fn ensure_that_subsequent_consumers_see_subsequent_elements_without_gap() {
  let mut hub = Hub::fed(1..=20, &hub_of(8));
  let mut first = hub.attach().take(10);
  expect_all(&mut hub, &mut [(&mut first, range(1, 10))]);
  let mut second = hub.attach().take(10);
  expect_all(&mut hub, &mut [(&mut second, range(11, 20))]);
}

/// Lets `slow` ask for one element at a time and everyone else for all of them.
fn run_at_two_speeds(hub: &mut Hub, slow: &mut Consumer, fast: &mut Consumer, buffer: usize) {
  while slow.end.is_none() {
    slow.probe.request(1);
    settle(hub, &mut [slow, fast]);
    let ahead = fast.received.len() - slow.received.len();
    assert!(ahead <= buffer, "the fast consumer is {ahead} elements ahead of a buffer of {buffer}");
  }
}

#[test]
fn send_the_same_elements_to_consumers_of_different_speed_attaching_around_the_same_time() {
  let mut hub = Hub::held_back(1..=10, &hub_of(8));
  let (mut slow, mut fast) = (hub.attach(), hub.attach().seq());
  settle(&mut hub, &mut [&mut slow, &mut fast]);
  hub.open = true;
  run_at_two_speeds(&mut hub, &mut slow, &mut fast, 8);
  expect_all(&mut hub, &mut [(&mut slow, range(1, 10)), (&mut fast, range(1, 10))]);
}

#[test]
fn send_the_same_elements_to_consumers_of_attaching_around_the_same_time_if_the_producer_is_slow() {
  let mut hub = Hub::manual(&hub_of(8));
  let (mut first, mut second) = (hub.attach().seq(), hub.attach().seq());
  for element in 1..=10 {
    settle(&mut hub, &mut [&mut first, &mut second]);
    hub.items.push_back(element);
  }
  settle(&mut hub, &mut [&mut first, &mut second]);
  hub.completes = true;
  expect_all(&mut hub, &mut [(&mut first, range(1, 10)), (&mut second, range(1, 10))]);
}

#[test]
fn ensure_that_from_two_different_speed_consumers_the_slower_controls_the_rate() {
  let mut hub = Hub::held_back(1..=20, &hub_of(1));
  let (mut slow, mut fast) = (hub.attach(), hub.attach().seq());
  settle(&mut hub, &mut [&mut slow, &mut fast]);
  hub.open = true;
  run_at_two_speeds(&mut hub, &mut slow, &mut fast, 1);
  expect_all(&mut hub, &mut [(&mut slow, range(1, 20)), (&mut fast, range(1, 20))]);
}

#[test]
fn send_the_same_elements_to_consumers_attaching_around_the_same_time_with_a_buffer_size_of_one() {
  let mut hub = Hub::held_back(1..=10, &hub_of(1));
  let (mut first, mut second) = (hub.attach().seq(), hub.attach().seq());
  settle(&mut hub, &mut [&mut first, &mut second]);
  hub.open = true;
  expect_all(&mut hub, &mut [(&mut first, range(1, 10)), (&mut second, range(1, 10))]);
}

#[test]
fn be_able_to_implement_a_keep_dropping_if_unsubscribed_policy_with_a_simple_sink_ignore() {
  let mut hub = Hub::fed(0..100, &hub_of(8));
  hub.completes = false;
  let mut ignore = hub.attach().seq();
  for _ in 0..30 {
    hub.turn();
    ignore.turn();
  }
  let dropped = ignore.received.len();
  assert!(dropped > 8, "the hub goes on with the ignoring consumer alone");

  let mut downstream = hub.attach();
  downstream.probe.request(1);
  settle(&mut hub, &mut [&mut ignore, &mut downstream]);
  let first = downstream.received[0];
  assert!(first > 0);
  for expected in first + 1..=first + 10 {
    assert_eq!(downstream.received.last(), Some(&(expected - 1)));
    downstream.probe.request(1);
    settle(&mut hub, &mut [&mut ignore, &mut downstream]);
  }
  assert_eq!(downstream.received, range(first, first + 10));
  assert!(!hub.items.is_empty(), "the downstream held the hub back");
  downstream.probe.cancel(None);
  settle(&mut hub, &mut [&mut ignore]);
  assert!(hub.items.is_empty(), "nobody holds the hub back any more");
}

#[test]
fn properly_signal_error_to_consumers() {
  let mut hub = Hub::manual(&hub_of(8));
  let (mut first, mut second) = (hub.attach(), hub.attach());
  first.probe.request(4);
  second.probe.request(8);
  settle(&mut hub, &mut [&mut first, &mut second]);
  hub.items.extend(1..=8);
  settle(&mut hub, &mut [&mut first, &mut second]);
  assert_eq!((first.received.clone(), second.received.clone()), (range(1, 4), range(1, 8)));
  assert!(first.end.is_none() && second.end.is_none());

  hub.upstream.send_error(te("Failed"));
  settle(&mut hub, &mut [&mut first, &mut second]);
  assert_eq!((first.failure(), second.failure()), (te("Failed").to_string(), te("Failed").to_string()));
  assert_eq!(first.received, range(1, 4), "the failure overtakes the elements that wait");
}

#[test]
fn properly_signal_completion_to_consumers_arriving_after_producer_finished() {
  let mut hub = Hub::fed([], &hub_of(8));
  settle(&mut hub, &mut []);
  let mut late = hub.attach().seq();
  expect_all(&mut hub, &mut [(&mut late, vec![])]);
}

#[test]
fn remember_completion_for_materialisations_after_completion() {
  let mut hub = Hub::manual(&BroadcastHub::default());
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
  let mut hub = Hub::manual(&hub_of(8));
  hub.upstream.send_error(te("Fail!"));
  settle(&mut hub, &mut []);
  let mut late = hub.attach().seq();
  settle(&mut hub, &mut [&mut late]);
  assert_eq!(late.failure(), te("Fail!").to_string());
}

#[test]
fn notify_consumers_when_hub_materializer_is_shut_down() {
  let mut hub = Hub::manual(&hub_of(8));
  let mut downstream = hub.attach();
  downstream.probe.request(1);
  hub.items.push_back(1);
  settle(&mut hub, &mut [&mut downstream]);
  assert_eq!(downstream.received, [1]);

  hub.upstream.shutdown();
  downstream.turn();
  let mut late = hub.attach();
  late.turn();
  for consumer in [&downstream, &late] {
    let error = consumer.end.as_ref().and_then(|end| end.as_ref().err()).expect("the consumer fails");
    assert!(error.downcast_ref::<AbruptTerminationError>().is_some(), "{error:?}");
  }
}

#[test]
fn handle_cancelled_sink() {
  let mut hub = Hub::manual(&hub_of(4));
  let mut cancelled = hub.attach();
  cancelled.probe.cancel(None);
  let mut out = hub.attach();
  out.probe.request(10);
  for element in 1..=5 {
    settle(&mut hub, &mut [&mut cancelled, &mut out]);
    hub.items.push_back(element);
  }
  settle(&mut hub, &mut [&mut cancelled, &mut out]);
  hub.completes = true;
  expect_all(&mut hub, &mut [(&mut out, range(1, 5))]);
}

#[test]
fn handle_unregistration_concurrent_with_registration() {
  let mut hub = Hub::manual(&hub_of(2));
  hub.items.push_back(15);
  let mut probe0 = hub.attach();
  probe0.probe.request(1);
  settle(&mut hub, &mut [&mut probe0]);
  assert_eq!(probe0.received, [15]);
  probe0.probe.cancel(None);
  settle(&mut hub, &mut [&mut probe0]);
  hub.items.extend([16, 17, 18]);
  settle(&mut hub, &mut []);

  // The hub attaches the consumer, which is cancelled before it hears of that.
  let mut probe1 = hub.attach();
  assert_eq!(probe1.probe.run_async_inputs(), 1, "the consumer asks to be attached");
  assert_eq!(hub.upstream.run_async_inputs(), 1, "the hub attaches it");
  probe1.probe.cancel(None);
  settle(&mut hub, &mut [&mut probe1]);

  let mut probe2 = hub.attach();
  probe2.probe.request(1);
  settle(&mut hub, &mut [&mut probe2]);
  assert_eq!(probe2.received, [16], "the element was lost with the cancelled consumer");
  hub.completes = true;
  probe2.probe.cancel(None);
  settle(&mut hub, &mut [&mut probe2]);
}

#[test]
fn deliver_all_elements_in_order_to_many_consumers() {
  let mut hub = Hub::fed(0..2000, &hub_after(200, 256));
  let mut consumers: Vec<Consumer> = iter::repeat_with(|| hub.attach().seq()).take(200).collect();
  let mut expected: Vec<_> = consumers.iter_mut().map(|consumer| (consumer, range(0, 1999))).collect();
  expect_all(&mut hub, &mut expected);
}

#[test]
fn handle_many_consumers_when_some_cancel_mid_stream() {
  let mut hub = Hub::fed(0..512, &hub_after(64, 256));
  let mut cancelling: Vec<Consumer> = iter::repeat_with(|| hub.attach().take(64)).take(16).collect();
  let mut remaining: Vec<Consumer> = iter::repeat_with(|| hub.attach().seq()).take(48).collect();
  let mut expected: Vec<_> = cancelling.iter_mut().map(|consumer| (consumer, range(0, 63))).collect();
  expected.extend(remaining.iter_mut().map(|consumer| (consumer, range(0, 511))));
  expect_all(&mut hub, &mut expected);
}

/// `Hub.scala:620-621, 749-754`: the completion needs a slot as an element does, so a full hub also keeps
/// the consumer that has read everything until the slowest one goes on.
#[test]
fn a_full_hub_completes_nobody_before_the_slowest_consumer_goes_on() {
  let mut hub = Hub::fed(1..=2, &hub_after(2, 2));
  let (mut fast, mut slow) = (hub.attach().seq(), hub.attach());
  settle(&mut hub, &mut [&mut fast, &mut slow]);
  assert_eq!(fast.received, [1, 2]);
  assert!(fast.end.is_none(), "the hub was full when its producer completed");

  slow.probe.request(1);
  expect_all(&mut hub, &mut [(&mut fast, range(1, 2))]);
  assert!(slow.end.is_none(), "an element still waits");
  // One request for the element and one that finds the completion behind it.
  slow.probe.request(2);
  expect_all(&mut hub, &mut [(&mut slow, range(1, 2))]);
}

/// `Hub.scala:655-657, 940-960`: a newcomer starts where the hub believes the slowest consumer to be, and
/// the hub hears of half a buffer at a time.
#[test]
fn a_late_consumer_starts_at_the_offset_that_the_hub_was_told_last() {
  let mut hub = Hub::manual(&hub_of(4));
  let mut early = hub.attach();
  settle(&mut hub, &mut [&mut early]);
  hub.items.extend([1, 2]);
  early.probe.request(1);
  settle(&mut hub, &mut [&mut early]);
  assert_eq!(early.received, [1]);

  let mut unreported = hub.attach().seq();
  settle(&mut hub, &mut [&mut early, &mut unreported]);
  assert_eq!(unreported.received, [1, 2], "the hub has not heard of the first element yet");

  early.probe.request(1);
  settle(&mut hub, &mut [&mut early, &mut unreported]);
  assert_eq!(early.received, [1, 2]);
  let mut reported = hub.attach().seq();
  hub.items.push_back(3);
  settle(&mut hub, &mut [&mut early, &mut unreported, &mut reported]);
  assert_eq!(reported.received, [3], "the hub has heard of both elements");
  assert_eq!(unreported.received, [1, 2, 3]);
}
