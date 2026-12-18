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
//! Not ported yet: the Java DSL module count (no Java DSL), the truncating case
//! (`takeWithin`, `dropWithin`), `alsoTo`, `alsoToContext`, `wireTap` and
//! `wireTapContext` (a side sink graph, `Broadcast`, #1891), and `mapMaterializedValue`.

extern crate fraktor_actor;

use fraktor_stream_kernel::{
  async_time::{FlowWithContext, SourceWithContext, StageTimerRegistry},
  kernel::error::StreamError,
};
use fraktor_stream_testkit::testkit::async_time::{AsyncTimeChain, AsyncTimeProbe};

#[derive(Debug, Clone, PartialEq)]
struct Message {
  data: String,
  offset: i64,
}

fn message(data: &str, offset: i64) -> Message {
  Message { data: String::from(data), offset }
}

fn stage<I: Send + 'static, O: Send + 'static, C: Send + 'static>(
  flow: FlowWithContext<I, O, C>,
) -> impl FnOnce(AsyncTimeChain) -> AsyncTimeChain {
  move |chain| {
    chain.via(move |_id, in_conn, out_conn, _registry: &StageTimerRegistry| flow.build_stage_logic(in_conn, out_conn))
  }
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

#[test]
fn a_source_with_context_must_get_created_from_source_as_source_with_context() {
  AsyncTimeProbe::<Message, (Message, i64)>::from_elements(messages(&[("a", 1)]), stage(with_offset()))
    .request(1)
    .expect_next((message("a", 1), 1))
    .expect_complete();
}

#[test]
fn a_source_with_context_must_get_created_from_a_source_of_tuple2() {
  let msg = message("a", 1);
  AsyncTimeProbe::<(Message, i64), (Message, i64)>::from_elements(
    tuples(vec![(msg.clone(), msg.offset)]),
    stage(SourceWithContext::<(Message, i64), Message, i64>::from_tuples()),
  )
  .request(1)
  .expect_next((msg, 1))
  .expect_complete();
}

#[test]
fn a_source_with_context_must_be_able_to_get_turned_back_into_a_normal_source() {
  let as_source = with_offset().map(|m| m.data);
  let mut probe = AsyncTimeProbe::<Message, (String, i64)>::from_elements(messages(&[("a", 1)]), stage(as_source));
  probe.request(1);
  let elements: Vec<String> = probe.received_elements().into_iter().map(|(element, _)| element).collect();
  assert_eq!(elements, vec![String::from("a")]);
  probe.expect_complete();
}

#[test]
fn a_source_with_context_must_pass_through_contexts_using_map_and_filter() {
  let flow = with_offset().map(|m| m.data.to_lowercase()).filter(|s| s != "b").filter_not(|s| s == "d");
  AsyncTimeProbe::<Message, (String, i64)>::from_elements(
    messages(&[("A", 1), ("B", 2), ("D", 3), ("C", 4)]),
    stage(flow),
  )
  .request(2)
  .expect_next((String::from("a"), 1))
  .expect_next((String::from("c"), 4))
  .expect_complete();
}

#[test]
fn a_source_with_context_must_pass_through_contexts_using_additional_filtering_operators() {
  let map_option = SourceWithContext::<(i32, &str), i32, &str>::from_tuples().collect(|value| {
    if value == 0 {
      None
    } else {
      Some(value * 10)
    }
  });
  AsyncTimeProbe::<(i32, &str), (i32, &str)>::from_elements(
    tuples(vec![(0, "zero"), (1, "one"), (2, "two"), (3, "three")]),
    stage(map_option),
  )
  .request(3)
  .expect_next_n([(10, "one"), (20, "two"), (30, "three")])
  .expect_complete();

  let collect_first = SourceWithContext::<(i32, &str), i32, &str>::from_tuples().collect_first(|value| {
    if value > 1 {
      Some(value * 10)
    } else {
      None
    }
  });
  AsyncTimeProbe::<(i32, &str), (i32, &str)>::from_elements(
    tuples(vec![(1, "one"), (2, "two"), (3, "three")]),
    stage(collect_first),
  )
  .request(1)
  .expect_next((20, "two"))
  .expect_complete();

  let collect_while = SourceWithContext::<(i32, &str), i32, &str>::from_tuples().collect_while(|value| {
    if value < 3 {
      Some(value * 10)
    } else {
      None
    }
  });
  AsyncTimeProbe::<(i32, &str), (i32, &str)>::from_elements(
    tuples(vec![(1, "one"), (2, "two"), (3, "three")]),
    stage(collect_while),
  )
  .request(3)
  .expect_next_n([(10, "one"), (20, "two")])
  .expect_complete();

  #[derive(Debug)]
  enum AnyValue {
    Int(i32),
    Text,
  }
  let collect_type =
    SourceWithContext::<(AnyValue, &str), AnyValue, &str>::from_tuples().collect(|value| match value {
      | AnyValue::Int(value) => Some(value),
      | AnyValue::Text => None,
    });
  AsyncTimeProbe::<(AnyValue, &str), (i32, &str)>::from_elements(
    tuples(vec![(AnyValue::Int(1), "one"), (AnyValue::Text, "two"), (AnyValue::Int(3), "three")]),
    stage(collect_type),
  )
  .request(2)
  .expect_next_n([(1, "one"), (3, "three")])
  .expect_complete();

  let for_comprehension =
    SourceWithContext::<(i32, &str), i32, &str>::from_tuples().filter(|value| value % 2 == 1).map(|value| value * 10);
  AsyncTimeProbe::<(i32, &str), (i32, &str)>::from_elements(
    tuples(vec![(1, "one"), (2, "two"), (3, "three")]),
    stage(for_comprehension),
  )
  .request(2)
  .expect_next_n([(10, "one"), (30, "three")])
  .expect_complete();
}

#[test]
fn a_source_with_context_must_pass_through_contexts_via_a_flow_with_context() {
  let flow =
    with_offset().map(|m| m.data).via(FlowWithContext::<(String, i64), String, i64>::from_tuples().map(|s| s + "b"));
  AsyncTimeProbe::<Message, (String, i64)>::from_elements(messages(&[("a", 1)]), stage(flow))
    .request(1)
    .expect_next((String::from("ab"), 1))
    .expect_complete();
}

#[test]
fn a_source_with_context_must_pass_through_contexts_via_map_concat() {
  let flow = with_offset().map(|m| m.data).map_concat(|s: String| (1..=3).map(move |i| format!("{s}-{i}")));
  AsyncTimeProbe::<Message, (String, i64)>::from_elements(messages(&[("a", 1)]), stage(flow))
    .request(3)
    .expect_next_n([(String::from("a-1"), 1), (String::from("a-2"), 1), (String::from("a-3"), 1)])
    .expect_complete();
}

#[test]
fn a_source_with_context_must_pass_through_a_sequence_of_contexts_per_element_via_grouped() {
  let flow = with_offset().map(|m| m.data).map_concat(|s: String| (1..=4).map(move |i| format!("{s}-{i}"))).grouped(2);
  AsyncTimeProbe::<Message, (Vec<String>, Vec<i64>)>::from_elements(messages(&[("a", 1)]), stage(flow))
    .request(2)
    .expect_next((vec![String::from("a-1"), String::from("a-2")], vec![1, 1]))
    .expect_next((vec![String::from("a-3"), String::from("a-4")], vec![1, 1]))
    .expect_complete();
}

#[test]
fn a_source_with_context_must_be_able_to_map_error_via_map_error() {
  let mut elements = messages(&[("a", 1), ("a", 2)]);
  elements.push(Err(StreamError::from_message("ex")));
  let flow = with_offset().map_error(|_| StreamError::from_message("BOOM!"));
  let mut probe = AsyncTimeProbe::<Message, (Message, i64)>::from_elements(elements, stage(flow));
  probe.request(3).expect_next((message("a", 1), 1)).expect_next((message("a", 2), 2));
  assert_eq!(probe.expect_error().to_string(), "BOOM!");
}

#[test]
fn a_source_with_context_must_keep_the_same_order_for_data_and_context_when_using_unsafe_data_via() {
  let flow = SourceWithContext::<(String, i32), String, i32>::from_tuples()
    .unsafe_data_via(|s: String| s.parse::<i32>().expect("number"));
  let data = vec![(String::from("1"), 1), (String::from("2"), 2), (String::from("3"), 3), (String::from("4"), 4)];
  AsyncTimeProbe::<(String, i32), (i32, i32)>::from_elements(tuples(data), stage(flow))
    .request(4)
    .expect_next_n([(1, 1), (2, 2), (3, 3), (4, 4)])
    .expect_complete();
}

#[test]
fn a_source_with_context_must_apply_a_via_flow_with_optional_elements_using_unsafe_optional_via() {
  for _ in 0..64 {
    let flow = SourceWithContext::<(Option<String>, i32), Option<String>, i32>::from_tuples()
      .unsafe_optional_data_via(|s: String| s.parse::<i32>().expect("number"));
    let data = vec![(Some(String::from("1")), 1), (None, 2), (None, 3), (Some(String::from("4")), 4)];
    AsyncTimeProbe::<(Option<String>, i32), (Option<i32>, i32)>::from_elements(tuples(data), stage(flow))
      .request(4)
      .expect_next_n([(Some(1), 1), (None, 2), (None, 3), (Some(4), 4)])
      .expect_complete();
  }
}
