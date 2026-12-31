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

//! Destructors that panic while a stage lets go of a single value, or of the values that it
//! collects (#3935).
//!
//! Pekko clears a reference there, and the JVM runs no code of the user for that
//! (`Sinks.scala:249-267`, `GraphStages.scala:95-130`, `Graph.scala:883-970`). In Rust the
//! destructor runs in the handler of the stage. A panic must not take the place of the signal that
//! comes next, and two panics that meet end the process.

use std::{
  collections::{BTreeSet, VecDeque},
  future::Future,
  mem,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Poll},
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  async_map::ScanAsyncStage,
  async_time::{
    throttle::{ThrottleMode, ThrottleStage},
    RetryFlow,
  },
  boundary::{Subscriber, Subscription},
  dsl::{Flow, Sink},
  error::StreamError,
  flow_control::monitor::MonitorFlow,
  graph_ops::{junction::WireTap, GraphFlow},
  operators::{basic_sources_sinks::SinkValue, AccumulateStage, TypedFlowStage},
  supervision::SupervisionDecider,
  traversal::{Keep, NotUsed},
};

use super::{
  brittle_value::{Brittle, Journal, Meeting, Value, VALUES},
  child_process,
  port_user::Act,
  single_value_release_mbt_test::{Holder, Route},
  single_value_stages::{failure, supervised, Signal, Stream},
};

/// A value that nobody watches.
const PLAIN: u32 = 4;

/// Lets a stage of `route` go of its values, with every choice of one brittle value, with none, and
/// with all.
fn lets_go(route: Route, signal: Signal) {
  let held = route.held();
  let choices = held.iter().map(|value| BTreeSet::from([*value])).chain([BTreeSet::new(), held.clone()]);
  for brittle in choices {
    let mut holder = Holder::new(route, &brittle, Meeting::Aborts);
    assert!(holder.stream.journal.record().released.is_empty(), "{route:?} holds its values");
    holder.let_go();
    assert_eq!(holder.signal(), signal, "{route:?} with {brittle:?}");
    let record = holder.stream.journal.record();
    assert_eq!((&record.released, &record.panicked), (&held, &brittle), "{route:?} with {brittle:?}");
  }
}

macro_rules! lets_go_in_a_child_process {
  ($($name:ident: $route:ident, $signal:ident;)*) => {
    $(
      #[test]
      fn $name() {
        child_process::run(module_path!(), stringify!($name), || lets_go(Route::$route, Signal::$signal));
      }
    )*
  };
}

lets_go_in_a_child_process! {
  a_failed_seq_sink_releases_each_value: SeqFails, Failure;
  a_stopped_seq_sink_releases_each_value: SeqStops, AbruptEnd;
  a_seq_sink_releases_each_value_that_nobody_reads: SeqUnread, Unheard;
  a_stateful_map_releases_its_last_element_and_its_failure: TailAndError, Unheard;
  a_detacher_passes_the_failure_on: DetacherFails, Failure;
  a_partition_passes_the_failure_of_its_function_on: PartitionRefuses, Failure;
  a_partition_asks_again_after_a_skipped_value: PartitionSkips, Demand;
  a_partition_asks_again_after_a_value_for_a_closed_outlet: PartitionToClosed, Demand;
  a_partition_asks_again_after_the_outlet_of_its_value_left: PartitionPendingLeaves, Demand;
}

/// A stream whose values all panic. A meeting of two panics is counted.
fn brittle_stream() -> Stream {
  Stream::new(Journal::new(VALUES, Meeting::Counted))
}

fn through<S: TypedFlowStage<In = Brittle>>(stage: S) -> Flow<Brittle, S::Out, NotUsed>
where
  S::Out: Send + 'static,
{
  Flow::from_function(|element| element).via_stage(stage)
}

/// Exactly `values` are released, and no two panics met.
fn assert_released(stream: &Stream, values: &[Value]) {
  let record = stream.journal.record();
  let expected: BTreeSet<_> = values.iter().copied().collect();
  assert_eq!((&record.released, &record.panicked, record.met), (&expected, &expected, 0));
}

/// The first receiver got `count` elements, and its stream goes on.
fn assert_got(stream: &Stream, count: usize) {
  let sight = stream.receivers[0].sight();
  assert_eq!((sight.got, sight.input_end), (count, None), "{:?}", sight.failure);
}

fn assert_completed(stream: &Stream) {
  let sight = stream.receivers[0].sight();
  assert_eq!(sight.input_end, Some("completed"), "{:?}", sight.failure);
}

#[test]
fn a_collection_of_values_goes_one_by_one() {
  let mut stream = brittle_stream();
  let graph = stream.source().to_mat(Sink::<Brittle, SinkValue<Vec<Brittle>>>::collection(), Keep::right);
  let collected = stream.run(&graph);
  for number in [1, 2, 3] {
    stream.send(Act::Give(number));
  }
  stream.send(Act::Fail(failure()));
  assert_eq!(collected.take_value().and_then(Result::err).as_ref().map(Signal::of), Some(Signal::Failure));
  assert_released(&stream, &VALUES);
}

#[test]
fn a_collection_of_another_type_goes_with_one_brittle_value() {
  let mut stream = brittle_stream();
  let graph = stream.source().to_mat(Sink::<Brittle, SinkValue<VecDeque<Brittle>>>::collection(), Keep::right);
  let collected = stream.run(&graph);
  stream.send(Act::Give(1));
  stream.send(Act::Fail(failure()));
  assert_eq!(collected.take_value().and_then(Result::err).as_ref().map(Signal::of), Some(Signal::Failure));
  assert_released(&stream, &[Value::First]);
}

#[test]
fn a_seq_sink_gives_a_read_collection_away_whole() {
  let mut stream = brittle_stream();
  let graph = stream.source().to_mat(Sink::seq(), Keep::right);
  let collected = stream.run(&graph);
  stream.send(Act::Give(PLAIN));
  stream.send(Act::Give(PLAIN));
  stream.send(Act::Complete);
  assert_eq!(collected.take_value().map(|values| values.expect("the values").len()), Some(2));
}

#[test]
fn a_throttle_passes_the_failure_of_its_cost_function_on() {
  for (decider, signal) in
    [(SupervisionDecider::stopping(), Signal::Failure), (SupervisionDecider::resuming(), Signal::Demand)]
  {
    let mut stream = brittle_stream();
    let cost = |_: &Brittle| Err(failure());
    let stage = ThrottleStage::new(1, Duration::from_secs(1), 1, cost, ThrottleMode::Shaping).expect("a rate");
    stream.run_through(through(stage).add_attributes(supervised(decider)));
    stream.receive(0, Act::Ask);
    stream.send(Act::Give(1));
    assert_eq!(stream.signal(0), signal);
    assert_released(&stream, &[Value::First]);
  }
}

#[test]
fn an_enforcing_throttle_fails_with_the_rate() {
  let mut stream = brittle_stream();
  let stage = ThrottleStage::per_element(1, Duration::from_secs(100), 1, ThrottleMode::Enforcing).expect("a rate");
  stream.run_through(through(stage));
  for number in [PLAIN, 1] {
    stream.receive(0, Act::Ask);
    stream.send(Act::Give(number));
  }
  let failure = stream.receivers[0].sight().failure.as_ref().map(ToString::to_string);
  assert_eq!(failure.as_deref(), Some("Maximum throttle throughput exceeded."));
  assert_released(&stream, &[Value::First]);
}

/// A wire tap whose second outlet has not asked for the copy of the first value.
fn tapped() -> Stream {
  let mut stream = brittle_stream();
  stream.run_fan_out(WireTap::new());
  stream.receive(0, Act::Ask);
  stream.send(Act::Give(1));
  assert_released(&stream, &[]);
  stream
}

#[test]
fn a_wire_tap_passes_the_end_on_without_the_copy_of_its_tap() {
  let mut stream = tapped();
  stream.send(Act::Fail(failure()));
  assert_eq!(stream.signal(0), Signal::Failure);
  assert_released(&stream, &[Value::First]);

  let mut stream = tapped();
  stream.send(Act::Complete);
  assert_completed(&stream);
  assert_released(&stream, &[Value::First]);
}

#[test]
fn a_wire_tap_goes_on_when_its_tap_leaves() {
  let mut stream = tapped();
  stream.receive(1, Act::CancelWithoutCause);
  stream.receive(0, Act::Ask);
  assert_eq!(stream.signal(0), Signal::Demand);
  assert_released(&stream, &[Value::First]);
}

#[test]
fn a_count_sink_counts_a_value_whose_destructor_panics() {
  let mut stream = brittle_stream();
  let graph = stream.source().to_mat(Sink::count(), Keep::right);
  let count = stream.run(&graph);
  for number in [1, 2, 3] {
    stream.send(Act::Give(number));
    assert_eq!(stream.signal(0), Signal::Demand);
  }
  stream.send(Act::Complete);
  assert_eq!(count.take_value().map(|count| count.expect("the count")), Some(3));
  assert_released(&stream, &VALUES);
}

#[test]
fn a_monitor_forgets_the_last_value_without_a_failure() {
  let mut stream = brittle_stream();
  let monitor = stream.run_through(
    Flow::from_function(|element| element)
      .via_mat(Flow::from_graph(GraphFlow::from_flow_stage(MonitorFlow::new())), Keep::right),
  );
  for number in [1, PLAIN, 2] {
    stream.receive(0, Act::Ask);
    stream.send(Act::Give(number));
  }
  assert_got(&stream, 3);
  assert_released(&stream, &[Value::First]);
  stream.send(Act::Complete);
  assert_completed(&stream);
  assert_released(&stream, &[Value::First, Value::Second]);
  drop(monitor);
}

#[test]
fn a_stateful_map_passes_the_cancellation_on_without_its_last_element() {
  let mut stream = brittle_stream();
  let journal = stream.journal.clone();
  let close = move |()| Some(journal.value(Value::First));
  stream.run_through(through(AccumulateStage::stateful_map(|| (), |(), element: Brittle| element, close)));
  stream.receive(0, Act::CancelWithoutCause);
  assert_eq!(stream.signal(0), Signal::Cancellation);
  assert_released(&stream, &[Value::First]);
}

#[test]
fn a_restarted_reduce_asks_again_after_its_state() {
  let mut stream = brittle_stream();
  let stage = AccumulateStage::try_reduce(|_: &mut Brittle, _| Err(failure()));
  stream.run_through(through(stage).add_attributes(supervised(SupervisionDecider::restarting())));
  stream.receive(0, Act::Ask);
  stream.send(Act::Give(1));
  stream.send(Act::Give(PLAIN));
  assert_eq!(stream.signal(0), Signal::Demand);
  assert_released(&stream, &[Value::First]);
}

#[test]
fn a_resumed_stateful_map_asks_again_after_the_failure_of_its_function() {
  let mut stream = brittle_stream();
  let journal = stream.journal.clone();
  let refuse = move |(): &mut (), _: Brittle| Err::<Brittle, _>(journal.error(Value::First));
  let stage = AccumulateStage::try_stateful_map(|| Ok(()), refuse, |()| Ok(None));
  stream.run_through(through(stage).add_attributes(supervised(SupervisionDecider::resuming())));
  stream.receive(0, Act::Ask);
  stream.send(Act::Give(PLAIN));
  assert_eq!(stream.signal(0), Signal::Demand);
  assert_released(&stream, &[Value::First]);
}

/// A completed future that keeps a value of the user until it is dropped.
struct Keeps(Option<Brittle>, #[expect(dead_code, reason = "only its destructor matters")] Brittle);

impl Future for Keeps {
  type Output = Result<Option<Brittle>, StreamError>;

  fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
    Poll::Ready(Ok(self.0.take()))
  }
}

#[test]
fn a_scan_passes_the_result_of_a_future_on() {
  let mut stream = brittle_stream();
  let zero = stream.journal.numbered(PLAIN);
  let journal = stream.journal.clone();
  let stage = ScanAsyncStage::new_optional(zero, move |_, element| Ok(Keeps(Some(journal.numbered(PLAIN)), element)));
  stream.run_through(through(stage));
  for asked in 1..=2 {
    stream.receive(0, Act::Ask);
    if asked == 2 {
      stream.send(Act::Give(1));
    }
    assert_got(&stream, asked);
  }
  assert_released(&stream, &[Value::First]);
}

#[test]
fn a_scan_passes_the_next_result_on_without_the_last_one() {
  let mut stream = brittle_stream();
  let zero = stream.journal.numbered(PLAIN);
  let stage = ScanAsyncStage::new(zero, |_, element: Brittle| Ok(async move { Ok(element) }));
  stream.run_through(through(stage));
  stream.receive(0, Act::Ask);
  for number in [1, PLAIN] {
    stream.receive(0, Act::Ask);
    stream.send(Act::Give(number));
  }
  assert_got(&stream, 3);
  assert_released(&stream, &[Value::First]);
}

#[test]
fn a_retry_flow_passes_the_result_of_a_finished_value_on() {
  let mut stream = brittle_stream();
  let (shortest, longest) = (Duration::from_secs(1), Duration::from_secs(1));
  let inner = Flow::from_function(|_: Brittle| 0_u32);
  stream.run_through(RetryFlow::with_backoff(shortest, longest, 0.0, 1, inner, |_, _| None));
  stream.receive(0, Act::Ask);
  stream.send(Act::Give(1));
  assert_got(&stream, 1);
  assert_released(&stream, &[Value::First]);
}

#[test]
fn a_retry_flow_retries_without_the_value_before() {
  let mut stream = brittle_stream();
  let second = Duration::from_secs(1);
  let journal = stream.journal.clone();
  let retried = Arc::new(Mutex::new(false));
  let again = move |_: &Brittle, _: &u32| {
    let mut retried = retried.lock().expect("retried");
    (!mem::replace(&mut *retried, true)).then(|| journal.numbered(PLAIN))
  };
  stream.run_through(RetryFlow::with_backoff(second, second, 0.0, 3, Flow::from_function(|_| 0_u32), again));
  stream.receive(0, Act::Ask);
  stream.send(Act::Give(1));
  assert_released(&stream, &[Value::First]);
  assert_got(&stream, 0);
  stream.system.advance(second + Duration::from_millis(50));
  assert_got(&stream, 1);
}

/// A subscriber of the user, whose subscription the test keeps.
struct Leaving {
  #[expect(dead_code, reason = "only its destructor matters")]
  value: Brittle,
  subscription: Arc<Mutex<Option<Arc<dyn Subscription>>>>,
}

impl Subscriber<Brittle> for Leaving {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    *self.subscription.lock().expect("subscription") = Some(subscription);
    Ok(())
  }

  fn on_next(&self, _: Brittle) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_error(&self, _: StreamError) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    Ok(())
  }
}

#[test]
fn a_publisher_passes_the_cancellation_on_without_its_subscriber() {
  let mut stream = brittle_stream();
  let graph = stream.source().to_mat(Sink::as_publisher(false), Keep::right);
  let publisher = stream.run(&graph);
  let subscription = Arc::new(Mutex::new(None));
  let subscriber = Leaving { value: stream.journal.value(Value::First), subscription: subscription.clone() };
  publisher.subscribe(Arc::new(subscriber)).expect("subscribe");
  stream.system.rest();
  let subscription = subscription.lock().expect("subscription").take().expect("a subscription");
  assert_released(&stream, &[]);
  subscription.cancel().expect("cancel");
  stream.system.rest();
  assert_eq!(stream.signal(0), Signal::Cancellation);
  assert_released(&stream, &[Value::First]);
}

#[test]
fn an_async_boundary_passes_the_end_on_without_its_element() {
  for (receiver_leaves, signal) in [(true, Signal::Cancellation), (false, Signal::Failure)] {
    let mut stream = brittle_stream();
    let graph = stream.source().async_boundary().to(stream.sink(0));
    stream.run(&graph);
    stream.send(Act::Give(1));
    assert_released(&stream, &[]);
    if receiver_leaves {
      stream.receive(0, Act::CancelWithoutCause);
    } else {
      stream.send(Act::Fail(failure()));
    }
    assert_eq!(stream.signal(0), signal);
    assert_released(&stream, &[Value::First]);
  }
}
