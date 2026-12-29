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

//! Port of `stream-tests/.../scaladsl/HubSpec.scala`: the cases of `BroadcastHub` (`:421-795`) come first,
//! and those of `MergeHub` (`:46-420`) and `PartitionHub` (`:796-1090`) have a module each.

extern crate fraktor_actor;

use std::iter;

use fraktor_stream_kernel::kernel::{
  error::{AbruptTerminationError, StreamError},
  hub::broadcast::{BroadcastHub, BroadcastHubSource},
};

use crate::hub_streams::{expect_all, settle, Consumer, Hub as Streams};

type Hub = Streams<BroadcastHubSource<i32>>;

fn te(message: &str) -> StreamError {
  StreamError::from_message(message)
}

fn hub_after(consumers: usize, buffer: usize) -> BroadcastHub<i32> {
  BroadcastHub::starting_after(consumers, buffer).expect("a valid buffer size")
}

fn hub_of(buffer: usize) -> BroadcastHub<i32> {
  BroadcastHub::new(buffer).expect("a valid buffer size")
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

mod merge_hub {
  //! `HubSpec.scala:46-420`: the cases of `MergeHub`.
  //!
  //! The hub and each producer run in an interpreter of their own, as they do in Pekko, and exchange
  //! only messages. The tests run the interpreters in turns, so where Pekko sleeps or waits until a
  //! message has probably arrived, these tests know that it has.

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
}

mod partition_hub {
  //! `HubSpec.scala:797-1088`: the cases of `PartitionHub`.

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
}
