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
//!
//! `alsoTo`, `alsoToContext`, `wireTap` and `wireTapContext` need a side sink graph
//! (`Broadcast`, #1891), the truncating case needs `takeWithin` and `dropWithin`, and the
//! materialized-value case needs materialized values on the context flow; those cases are
//! not ported yet.

extern crate fraktor_actor;

use std::any::Any;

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
  AsyncTimeProbe::<Message, (Message, i64)>::from_elements(vec![Ok(message("a", 1))], stage(source))
    .request(1)
    .expect_next((message("az", 1), 1))
    .expect_complete();
}

#[test]
fn a_flow_with_context_must_be_able_to_map_error_via_flow_with_context_map_error() {
  let map_error_flow = FlowWithContext::<(Message, i64), Message, i64>::from_tuples()
    .try_map(|m: Message| if m.offset == 3 { Err(StreamError::from_message("ex")) } else { Ok(m) })
    .map_error(|_| StreamError::from_message("BOOM!"));
  let source = SourceWithContext::as_source_with_context(|m: &Message| m.offset).via(map_error_flow);
  let mut probe = AsyncTimeProbe::<Message, (Message, i64)>::from_elements(
    (1..=4).map(|offset| Ok(message("a", offset))).collect(),
    stage(source),
  );
  probe.request(3).expect_next((message("a", 1), 1)).expect_next((message("a", 2), 2));
  assert_eq!(probe.expect_error().to_string(), "BOOM!");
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
  let flow = FlowWithContext::<(AnyValue, &'static str), AnyValue, &'static str>::from_tuples()
    .collect(|value: AnyValue| value.downcast::<i32>().ok().map(|boxed| *boxed))
    .collect_while(|value| if value < 3 { Some(value * 10) } else { None });
  AsyncTimeProbe::<(AnyValue, &str), (i32, &str)>::from_elements(tuples(any_pairs()), stage(flow))
    .request(3)
    .expect_next_n([(10, "one"), (20, "two")])
    .expect_complete();

  let map_option =
    FlowWithContext::<(i32, &str), i32, &str>::from_tuples()
      .collect(|value| if value == 0 { None } else { Some(value * 10) });
  AsyncTimeProbe::<(i32, &str), (i32, &str)>::from_elements(
    tuples(vec![(0, "zero"), (1, "one"), (2, "two"), (3, "three")]),
    stage(map_option),
  )
  .request(3)
  .expect_next_n([(10, "one"), (20, "two"), (30, "three")])
  .expect_complete();

  let any_three = || -> Vec<(AnyValue, &'static str)> {
    vec![(Box::new(1_i32), "one"), (Box::new(2_i32), "two"), (Box::new(3_i32), "three")]
  };
  let collect_first = FlowWithContext::<(AnyValue, &'static str), AnyValue, &'static str>::from_tuples().collect_first(
    |value: AnyValue| value.downcast::<i32>().ok().map(|boxed| *boxed).filter(|v| *v > 1).map(|v| v * 10),
  );
  AsyncTimeProbe::<(AnyValue, &str), (i32, &str)>::from_elements(tuples(any_three()), stage(collect_first))
    .request(1)
    .expect_next((20, "two"))
    .expect_complete();

  let for_comprehension =
    FlowWithContext::<(i32, &str), i32, &str>::from_tuples().filter(|value| value % 2 == 1).map(|value| value * 10);
  AsyncTimeProbe::<(i32, &str), (i32, &str)>::from_elements(
    tuples(vec![(1, "one"), (2, "two"), (3, "three")]),
    stage(for_comprehension),
  )
  .request(2)
  .expect_next_n([(10, "one"), (30, "three")])
  .expect_complete();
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
  AsyncTimeProbe::<(String, i32), (i32, i32)>::from_elements(tuples(data), stage(base_flow))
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
    AsyncTimeProbe::<(Option<String>, i32), (Option<i32>, i32)>::from_elements(tuples(data), stage(flow))
      .request(4)
      .expect_next_n([(Some(1), 1), (None, 2), (None, 3), (Some(4), 4)])
      .expect_complete();
  }
}
