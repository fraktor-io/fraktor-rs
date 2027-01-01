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

//! Port of `stream-tests/.../scaladsl/SourceWithContextSpec.scala` (#1893).
//!
//! Not ported: `add only the requested operators to the Java DSL graph`, which counts the modules of
//! the Java DSL wrapper. There is no Java DSL here.

extern crate fraktor_actor;

use std::{error::Error, fmt, time::Duration};

use fraktor_stream_kernel::kernel::{
  async_time::{FlowWithContext, SourceWithContext},
  dsl::{Sink, Source},
  error::StreamError,
  traversal::Keep,
};
use fraktor_stream_testkit::testkit::{async_time::AsyncTimeProbe, TestSink};

use super::{side_sink::SideSink, stream_system::StreamSystem};

const ONE_DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// An exception of the spec (`SourceWithContextSpec.scala:322-323`).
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

fn messages(pairs: &[(&str, i64)]) -> Vec<Result<Message, StreamError>> {
  pairs.iter().map(|(data, offset)| Ok(message(data, *offset))).collect()
}

fn tuples<O, C>(pairs: Vec<(O, C)>) -> Vec<Result<(O, C), StreamError>> {
  pairs.into_iter().map(Ok).collect()
}

fn with_offset() -> SourceWithContext<Message, Message, i64> {
  SourceWithContext::as_source_with_context(|m: &Message| m.offset)
}

fn four_messages() -> Vec<Message> {
  vec![message("A", 1), message("B", 2), message("D", 3), message("C", 4)]
}

/// Runs [`four_messages`] through `source` and expects every message with its context.
fn expect_all_data(source: SourceWithContext<Message, Message, i64>) {
  let system = StreamSystem::start();
  let probe = Source::from_vec(four_messages())
    .via(source.as_flow())
    .run_with(&TestSink::probe(), &system)
    .expect("a running stream");
  let expected = four_messages().into_iter().map(|m| (m.clone(), m.offset));
  probe.request(4).expect_next_n_elements(expected).expect_complete();
}

#[test]
fn a_source_with_context_must_get_created_from_source_as_source_with_context() {
  AsyncTimeProbe::<Message, (Message, i64)>::from_elements_via(messages(&[("a", 1)]), &with_offset().as_flow())
    .request(1)
    .expect_next((message("a", 1), 1))
    .expect_complete();
}

#[test]
fn a_source_with_context_must_get_created_from_a_source_of_tuple2() {
  let msg = message("a", 1);
  AsyncTimeProbe::<(Message, i64), (Message, i64)>::from_elements_via(
    tuples(vec![(msg.clone(), msg.offset)]),
    &SourceWithContext::<(Message, i64), Message, i64>::identity().as_flow(),
  )
  .request(1)
  .expect_next((msg, 1))
  .expect_complete();
}

#[test]
fn a_source_with_context_must_be_able_to_get_turned_back_into_a_normal_source() {
  let as_source = with_offset().map(|m| m.data);
  let mut probe =
    AsyncTimeProbe::<Message, (String, i64)>::from_elements_via(messages(&[("a", 1)]), &as_source.as_flow());
  probe.request(1);
  let elements: Vec<String> = probe.received_elements().into_iter().map(|(element, _)| element).collect();
  assert_eq!(elements, vec![String::from("a")]);
  probe.expect_complete();
}

#[test]
fn a_source_with_context_must_pass_through_contexts_using_map_and_filter() {
  let flow = with_offset().map(|m| m.data.to_lowercase()).filter(|s| s != "b").filter_not(|s| s == "d");
  AsyncTimeProbe::<Message, (String, i64)>::from_elements_via(
    messages(&[("A", 1), ("B", 2), ("D", 3), ("C", 4)]),
    &flow.as_flow(),
  )
  .request(2)
  .expect_next((String::from("a"), 1))
  .expect_next((String::from("c"), 4))
  .expect_complete();
}

#[test]
fn a_source_with_context_must_pass_through_contexts_using_additional_filtering_operators() {
  let map_option =
    SourceWithContext::<(i32, &str), i32, &str>::identity().collect(
      |value| {
        if value == 0 {
          None
        } else {
          Some(value * 10)
        }
      },
    );
  AsyncTimeProbe::<(i32, &str), (i32, &str)>::from_elements_via(
    tuples(vec![(0, "zero"), (1, "one"), (2, "two"), (3, "three")]),
    &map_option.as_flow(),
  )
  .request(3)
  .expect_next_n([(10, "one"), (20, "two"), (30, "three")])
  .expect_complete();

  let collect_first = SourceWithContext::<(i32, &str), i32, &str>::identity().collect_first(|value| {
    if value > 1 {
      Some(value * 10)
    } else {
      None
    }
  });
  AsyncTimeProbe::<(i32, &str), (i32, &str)>::from_elements_via(
    tuples(vec![(1, "one"), (2, "two"), (3, "three")]),
    &collect_first.as_flow(),
  )
  .request(1)
  .expect_next((20, "two"))
  .expect_complete();

  let collect_while = SourceWithContext::<(i32, &str), i32, &str>::identity().collect_while(|value| {
    if value < 3 {
      Some(value * 10)
    } else {
      None
    }
  });
  AsyncTimeProbe::<(i32, &str), (i32, &str)>::from_elements_via(
    tuples(vec![(1, "one"), (2, "two"), (3, "three")]),
    &collect_while.as_flow(),
  )
  .request(3)
  .expect_next_n([(10, "one"), (20, "two")])
  .expect_complete();

  #[derive(Debug)]
  enum AnyValue {
    Int(i32),
    Text,
  }
  let collect_type = SourceWithContext::<(AnyValue, &str), AnyValue, &str>::identity().collect(|value| match value {
    | AnyValue::Int(value) => Some(value),
    | AnyValue::Text => None,
  });
  AsyncTimeProbe::<(AnyValue, &str), (i32, &str)>::from_elements_via(
    tuples(vec![(AnyValue::Int(1), "one"), (AnyValue::Text, "two"), (AnyValue::Int(3), "three")]),
    &collect_type.as_flow(),
  )
  .request(2)
  .expect_next_n([(1, "one"), (3, "three")])
  .expect_complete();

  let for_comprehension =
    SourceWithContext::<(i32, &str), i32, &str>::identity().filter(|value| value % 2 == 1).map(|value| value * 10);
  AsyncTimeProbe::<(i32, &str), (i32, &str)>::from_elements_via(
    tuples(vec![(1, "one"), (2, "two"), (3, "three")]),
    &for_comprehension.as_flow(),
  )
  .request(2)
  .expect_next_n([(10, "one"), (30, "three")])
  .expect_complete();
}

#[test]
fn a_source_with_context_must_pass_through_contexts_using_truncating_operators() {
  let source = SourceWithContext::<(i32, &str), i32, &str>::identity()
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
    &source.as_flow(),
  )
  .request(2)
  .expect_next_n([(2, "two"), (3, "three")])
  .expect_complete();

  let inclusive = SourceWithContext::<(i32, &str), i32, &str>::identity().take_while(|value| *value < 2, true);
  AsyncTimeProbe::<(i32, &str), (i32, &str)>::from_elements_via(
    tuples(vec![(1, "one"), (2, "two"), (3, "three")]),
    &inclusive.as_flow(),
  )
  .request(2)
  .expect_next_n([(1, "one"), (2, "two")])
  .expect_complete();

  let same_parity = SourceWithContext::<(i32, &str), i32, &str>::identity()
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
    SourceWithContext::<(i32, &str), i32, &str>::identity().drop_within(Duration::from_millis(10)).take_within(ONE_DAY);
  AsyncTimeProbe::<(i32, &str), (i32, &str)>::manual_via(16, &windows.as_flow())
    .request(1)
    .advance(Duration::from_millis(50))
    .send_next((1, "one"))
    .send_complete()
    .expect_next((1, "one"))
    .expect_complete();
}

#[test]
fn a_source_with_context_must_pass_through_all_data_when_using_also_to() {
  let received = SideSink::new();
  expect_all_data(with_offset().also_to(received.sink()));
  assert_eq!(received.await_received(|all| all.len() == 4), four_messages());
}

#[test]
fn a_source_with_context_must_pass_through_all_data_when_using_also_to_context() {
  let received = SideSink::new();
  expect_all_data(with_offset().also_to_context(received.sink()));
  assert_eq!(received.await_received(|all| all.len() == 4), [1, 2, 3, 4]);
}

#[test]
fn a_source_with_context_must_pass_through_all_data_when_using_wire_tap() {
  let received = SideSink::new();
  expect_all_data(with_offset().wire_tap(received.sink()));
  let known = |m: &Message| four_messages().contains(m);
  assert!(received.await_received(|all| all.iter().any(known)).iter().any(known));
}

#[test]
fn a_source_with_context_must_pass_through_all_data_when_using_wire_tap_context() {
  let received = SideSink::new();
  expect_all_data(with_offset().wire_tap_context(received.sink()));
  let known = |offset: &i64| (1..=4).contains(offset);
  assert!(received.await_received(|all| all.iter().any(known)).iter().any(known));
}

#[test]
fn a_source_with_context_must_pass_through_contexts_via_a_flow_with_context() {
  let flow =
    with_offset().map(|m| m.data).via(FlowWithContext::<(String, i64), String, i64>::identity().map(|s| s + "b"));
  AsyncTimeProbe::<Message, (String, i64)>::from_elements_via(messages(&[("a", 1)]), &flow.as_flow())
    .request(1)
    .expect_next((String::from("ab"), 1))
    .expect_complete();
}

#[test]
fn a_source_with_context_must_pass_through_contexts_via_map_concat() {
  let flow = with_offset().map(|m| m.data).map_concat(|s: String| (1..=3).map(move |i| format!("{s}-{i}")));
  AsyncTimeProbe::<Message, (String, i64)>::from_elements_via(messages(&[("a", 1)]), &flow.as_flow())
    .request(3)
    .expect_next_n([(String::from("a-1"), 1), (String::from("a-2"), 1), (String::from("a-3"), 1)])
    .expect_complete();
}

#[test]
fn a_source_with_context_must_pass_through_a_sequence_of_contexts_per_element_via_grouped() {
  let flow = with_offset().map(|m| m.data).map_concat(|s: String| (1..=4).map(move |i| format!("{s}-{i}"))).grouped(2);
  AsyncTimeProbe::<Message, (Vec<String>, Vec<i64>)>::from_elements_via(messages(&[("a", 1)]), &flow.as_flow())
    .request(2)
    .expect_next((vec![String::from("a-1"), String::from("a-2")], vec![1, 1]))
    .expect_next((vec![String::from("a-3"), String::from("a-4")], vec![1, 1]))
    .expect_complete();
}

#[test]
fn a_source_with_context_must_be_able_to_change_materialized_value_via_map_materialized_value() {
  let system = StreamSystem::start();
  let source = with_offset().map_materialized_value(|_| "MatedValue");
  let mat_value = Source::from_vec(Vec::<Message>::new())
    .via_mat(source.as_flow(), Keep::right)
    .to(Sink::ignore())
    .run(&system)
    .expect("a running stream");
  assert_eq!(mat_value, "MatedValue");
}

#[test]
fn a_source_with_context_must_be_able_to_map_error_via_map_error() {
  let mut elements = messages(&[("a", 1), ("a", 2)]);
  elements.push(Err(StreamError::from_error(TestError("ex"))));
  let boom = StreamError::from_error(TestError("BOOM!"));
  let mapped = boom.clone();
  let flow = with_offset().map_error(move |_| mapped.clone());
  let mut probe = AsyncTimeProbe::<Message, (Message, i64)>::from_elements_via(elements, &flow.as_flow());
  probe.request(3).expect_next((message("a", 1), 1)).expect_next((message("a", 2), 2));
  let error = probe.expect_error();
  assert!(error.same_instance(&boom), "expected {boom:?}, got {error:?}");
}

#[test]
fn a_source_with_context_must_keep_the_same_order_for_data_and_context_when_using_unsafe_data_via() {
  let flow = SourceWithContext::<(String, i32), String, i32>::identity()
    .unsafe_data_via(|s: String| s.parse::<i32>().expect("number"));
  let data = vec![(String::from("1"), 1), (String::from("2"), 2), (String::from("3"), 3), (String::from("4"), 4)];
  AsyncTimeProbe::<(String, i32), (i32, i32)>::from_elements_via(tuples(data), &flow.as_flow())
    .request(4)
    .expect_next_n([(1, 1), (2, 2), (3, 3), (4, 4)])
    .expect_complete();
}

#[test]
fn a_source_with_context_must_apply_a_via_flow_with_optional_elements_using_unsafe_optional_via() {
  for _ in 0..64 {
    let flow = SourceWithContext::<(Option<String>, i32), Option<String>, i32>::identity()
      .unsafe_optional_data_via(|s: String| s.parse::<i32>().expect("number"));
    let data = vec![(Some(String::from("1")), 1), (None, 2), (None, 3), (Some(String::from("4")), 4)];
    AsyncTimeProbe::<(Option<String>, i32), (Option<i32>, i32)>::from_elements_via(tuples(data), &flow.as_flow())
      .request(4)
      .expect_next_n([(Some(1), 1), (None, 2), (None, 3), (Some(4), 4)])
      .expect_complete();
  }
}
