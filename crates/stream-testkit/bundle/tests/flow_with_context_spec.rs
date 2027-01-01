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

//! Port of `stream-tests/.../scaladsl/FlowWithContextSpec.scala` (#1893).

extern crate fraktor_actor;

use std::{any::Any, error::Error, fmt, time::Duration};

use fraktor_stream_kernel::kernel::{
  async_time::{FlowWithContext, SourceWithContext},
  dsl::{Flow, Source},
  error::StreamError,
  traversal::Keep,
};
use fraktor_stream_testkit::testkit::{async_time::AsyncTimeProbe, TestSink};

use super::{side_sink::SideSink, stream_system::StreamSystem};

const ONE_DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// An exception of the spec (`FlowWithContextSpec.scala:63-64`).
#[derive(Debug)]
struct TestError(&'static str);

impl fmt::Display for TestError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for TestError {}

#[derive(Debug, Clone, PartialEq)]
struct Message {
  data: String,
  offset: i64,
}

fn message(data: &str, offset: i64) -> Message {
  Message { data: String::from(data), offset }
}

fn messages() -> Vec<Message> {
  vec![message("A", 1), message("B", 2), message("D", 3), message("C", 4)]
}

/// `FlowWithContext.fromTuples(Flow.fromFunction { case (data, offset) => (data.data.toLowerCase, offset) })`.
fn to_lower_case() -> FlowWithContext<(Message, i64), String, i64> {
  FlowWithContext::from_tuples(Flow::from_function(|(m, offset): (Message, i64)| (m.data.to_lowercase(), offset)))
}

/// Runs `messages` through `flow` and expects every element in lower case with its context.
fn expect_all_data(flow: FlowWithContext<(Message, i64), String, i64>) {
  let system = StreamSystem::start();
  let source = SourceWithContext::as_source_with_context(|m: &Message| m.offset).via(flow);
  let probe =
    Source::from_vec(messages()).via(source.as_flow()).run_with(&TestSink::probe(), &system).expect("a running stream");
  let expected = [("a", 1), ("b", 2), ("d", 3), ("c", 4)].map(|(data, offset)| (String::from(data), offset));
  probe.request(4).expect_next_n_elements(expected).expect_complete();
}

fn tuples<O, C>(pairs: Vec<(O, C)>) -> Vec<Result<(O, C), StreamError>> {
  pairs.into_iter().map(Ok).collect()
}

#[test]
fn a_flow_with_context_must_get_created_from_flow_as_flow_with_context() {
  let flow_with_context = FlowWithContext::as_flow_with_context(
    |m: Message| Message { data: m.data + "z", offset: m.offset },
    |m: Message, o: i64| Message { data: m.data, offset: o },
    |m: &Message| m.offset,
  );
  let source = SourceWithContext::as_source_with_context(|m: &Message| m.offset).via(flow_with_context);
  AsyncTimeProbe::<Message, (Message, i64)>::from_elements_via(vec![Ok(message("a", 1))], &source.as_flow())
    .request(1)
    .expect_next((message("az", 1), 1))
    .expect_complete();
}

#[test]
fn a_flow_with_context_must_be_able_to_map_materialized_value_via_flow_with_context_map_materialized_value() {
  let system = StreamSystem::start();
  let map_materialized_value_flow =
    FlowWithContext::<(Message, i64), Message, i64>::identity().map_materialized_value(|_| "MatedValue");
  let source =
    SourceWithContext::as_source_with_context(|m: &Message| m.offset).via_mat(map_materialized_value_flow, Keep::right);
  let (mat_value, probe) = Source::from_vec(vec![message("a", 1)])
    .map_materialized_value(|_| 42)
    .via_mat(source.as_flow(), Keep::both)
    .to_mat(TestSink::probe(), Keep::both)
    .run(&system)
    .expect("a running stream");
  assert_eq!(mat_value, (42, "MatedValue"));
  probe.request(1).expect_next((message("a", 1), 1)).expect_complete();
}

#[test]
fn a_flow_with_context_must_be_able_to_map_error_via_flow_with_context_map_error() {
  let boom = StreamError::from_error(TestError("BOOM!"));
  let mapped = boom.clone();
  let map_error_flow = FlowWithContext::<(Message, i64), Message, i64>::identity()
    .try_map(|m: Message| if m.offset == 3 { Err(StreamError::from_error(TestError("ex"))) } else { Ok(m) })
    .map_error(move |_| mapped.clone());
  let source = SourceWithContext::as_source_with_context(|m: &Message| m.offset).via(map_error_flow);
  let mut probe = AsyncTimeProbe::<Message, (Message, i64)>::from_elements_via(
    (1..=4).map(|offset| Ok(message("a", offset))).collect(),
    &source.as_flow(),
  );
  probe.request(3).expect_next((message("a", 1), 1)).expect_next((message("a", 2), 2));
  let error = probe.expect_error();
  assert!(error.same_instance(&boom), "expected {boom:?}, got {error:?}");
}

#[test]
fn a_flow_with_context_must_pass_through_contexts_using_additional_filtering_operators() {
  type AnyValue = Box<dyn Any + Send>;
  let any_pairs = || -> Vec<(AnyValue, &'static str)> {
    vec![
      (Box::new(1_i32), "one"),
      (Box::new(2_i32), "two"),
      (Box::new("three"), "three"),
      (Box::new(3_i32), "three-int"),
    ]
  };
  let flow = FlowWithContext::<(AnyValue, &'static str), AnyValue, &'static str>::identity()
    .collect(|value: AnyValue| value.downcast::<i32>().ok().map(|boxed| *boxed))
    .collect_while(|value| if value < 3 { Some(value * 10) } else { None });
  AsyncTimeProbe::<(AnyValue, &str), (i32, &str)>::from_elements_via(tuples(any_pairs()), &flow.as_flow())
    .request(3)
    .expect_next_n([(10, "one"), (20, "two")])
    .expect_complete();

  let map_option =
    FlowWithContext::<(i32, &str), i32, &str>::identity()
      .collect(|value| if value == 0 { None } else { Some(value * 10) });
  AsyncTimeProbe::<(i32, &str), (i32, &str)>::from_elements_via(
    tuples(vec![(0, "zero"), (1, "one"), (2, "two"), (3, "three")]),
    &map_option.as_flow(),
  )
  .request(3)
  .expect_next_n([(10, "one"), (20, "two"), (30, "three")])
  .expect_complete();

  let any_three = || -> Vec<(AnyValue, &'static str)> {
    vec![(Box::new(1_i32), "one"), (Box::new(2_i32), "two"), (Box::new(3_i32), "three")]
  };
  let collect_first =
    FlowWithContext::<(AnyValue, &'static str), AnyValue, &'static str>::identity().collect_first(|value: AnyValue| {
      value.downcast::<i32>().ok().map(|boxed| *boxed).filter(|v| *v > 1).map(|v| v * 10)
    });
  AsyncTimeProbe::<(AnyValue, &str), (i32, &str)>::from_elements_via(tuples(any_three()), &collect_first.as_flow())
    .request(1)
    .expect_next((20, "two"))
    .expect_complete();

  let for_comprehension =
    FlowWithContext::<(i32, &str), i32, &str>::identity().filter(|value| value % 2 == 1).map(|value| value * 10);
  AsyncTimeProbe::<(i32, &str), (i32, &str)>::from_elements_via(
    tuples(vec![(1, "one"), (2, "two"), (3, "three")]),
    &for_comprehension.as_flow(),
  )
  .request(2)
  .expect_next_n([(10, "one"), (30, "three")])
  .expect_complete();
}

#[test]
fn a_flow_with_context_must_pass_through_contexts_using_truncating_operators() {
  let flow = FlowWithContext::<(i32, &str), i32, &str>::identity()
    .drop(1)
    .drop_repeated()
    .drop_while(|value| *value < 2)
    .take_until(|value| *value == 3)
    .take_within(ONE_DAY)
    .take(2)
    .limit(2)
    .limit_weighted(2, |_| 1);
  AsyncTimeProbe::<(i32, &str), (i32, &str)>::from_elements_via(
    tuples(vec![(0, "zero"), (1, "one"), (1, "one-duplicate"), (2, "two"), (3, "three"), (4, "four")]),
    &flow.as_flow(),
  )
  .request(2)
  .expect_next_n([(2, "two"), (3, "three")])
  .expect_complete();

  let inclusive = FlowWithContext::<(i32, &str), i32, &str>::identity().take_while(|value| *value < 2, true);
  AsyncTimeProbe::<(i32, &str), (i32, &str)>::from_elements_via(
    tuples(vec![(1, "one"), (2, "two"), (3, "three")]),
    &inclusive.as_flow(),
  )
  .request(2)
  .expect_next_n([(1, "one"), (2, "two")])
  .expect_complete();

  let same_parity = FlowWithContext::<(i32, &str), i32, &str>::identity()
    .drop_repeated_with(|left, right| left % 2 == right % 2)
    .take_while(|value| *value < 3, false);
  AsyncTimeProbe::<(i32, &str), (i32, &str)>::from_elements_via(
    tuples(vec![(1, "one"), (3, "three"), (4, "four")]),
    &same_parity.as_flow(),
  )
  .request(2)
  .expect_next((1, "one"))
  .expect_complete();

  // `Source.single(...).initialDelay(50.millis)`: the element comes 50 ms after the start.
  let windows =
    FlowWithContext::<(i32, &str), i32, &str>::identity().drop_within(Duration::from_millis(10)).take_within(ONE_DAY);
  AsyncTimeProbe::<(i32, &str), (i32, &str)>::manual_via(16, &windows.as_flow())
    .request(1)
    .advance(Duration::from_millis(50))
    .send_next((1, "one"))
    .send_complete()
    .expect_next((1, "one"))
    .expect_complete();
}

#[test]
fn a_flow_with_context_must_pass_through_all_data_when_using_also_to() {
  let received = SideSink::new();
  expect_all_data(to_lower_case().also_to(received.sink()));
  assert_eq!(received.await_received(|all| all.len() == 4), ["a", "b", "d", "c"]);
}

#[test]
fn a_flow_with_context_must_pass_through_all_data_when_using_also_to_context() {
  let received = SideSink::new();
  expect_all_data(to_lower_case().also_to_context(received.sink()));
  assert_eq!(received.await_received(|all| all.len() == 4), [1, 2, 3, 4]);
}

#[test]
fn a_flow_with_context_must_pass_through_all_data_when_using_wire_tap() {
  let received = SideSink::new();
  expect_all_data(to_lower_case().wire_tap(received.sink()));
  let known = |data: &String| ["a", "b", "d", "c"].contains(&data.as_str());
  assert!(received.await_received(|all| all.iter().any(known)).iter().any(known));
}

#[test]
fn a_flow_with_context_must_pass_through_all_data_when_using_wire_tap_context() {
  let received = SideSink::new();
  expect_all_data(to_lower_case().wire_tap_context(received.sink()));
  let known = |offset: &i64| (1..=4).contains(offset);
  assert!(received.await_received(|all| all.iter().any(known)).iter().any(known));
}

#[test]
fn a_flow_with_context_must_keep_the_same_order_for_data_and_context_when_using_unsafe_data_via() {
  let base_flow = FlowWithContext::as_flow_with_context(
    |pair: (String, i32)| pair,
    |s: String, c: i32| (s, c),
    |pair: &(String, i32)| pair.1,
  )
  .map(|pair| pair.0)
  .unsafe_data_via(|s: String| s.parse::<i32>().expect("number"));
  let data = vec![(String::from("1"), 1), (String::from("2"), 2), (String::from("3"), 3), (String::from("4"), 4)];
  AsyncTimeProbe::<(String, i32), (i32, i32)>::from_elements_via(tuples(data), &base_flow.as_flow())
    .request(4)
    .expect_next_n([(1, 1), (2, 2), (3, 3), (4, 4)])
    .expect_complete();
}

#[test]
fn a_flow_with_context_must_apply_a_via_flow_with_optional_elements_using_unsafe_optional_via() {
  for _ in 0..64 {
    let flow = FlowWithContext::as_flow_with_context(
      |pair: (Option<String>, i32)| pair,
      |s: Option<String>, c: i32| (s, c),
      |pair: &(Option<String>, i32)| pair.1,
    )
    .map(|pair| pair.0)
    .unsafe_optional_data_via(|s: String| s.parse::<i32>().expect("number"));
    let data = vec![(Some(String::from("1")), 1), (None, 2), (None, 3), (Some(String::from("4")), 4)];
    AsyncTimeProbe::<(Option<String>, i32), (Option<i32>, i32)>::from_elements_via(tuples(data), &flow.as_flow())
      .request(4)
      .expect_next_n([(Some(1), 1), (None, 2), (None, 3), (Some(4), 4)])
      .expect_complete();
  }
}
