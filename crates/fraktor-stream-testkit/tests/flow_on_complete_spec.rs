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

//! Port of `stream-tests/.../scaladsl/FlowOnCompleteSpec.scala` (#1889).

extern crate fraktor_actor;

use std::{
  error::Error,
  fmt, mem,
  sync::{Arc, Mutex},
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  operators::{
    sink::{ForeachSink, OnCompleteSink},
    FlowStage, MapStage,
  },
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

macro_rules! test_error {
  ($name:ident) => {
    #[derive(Debug)]
    struct $name(&'static str);

    impl fmt::Display for $name {
      fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
      }
    }

    impl Error for $name {}
  };
}

type Messages = Arc<Mutex<Vec<String>>>;

fn on_complete_sink(messages: &Messages) -> OnCompleteSink<i32> {
  let messages = messages.clone();
  OnCompleteSink::<i32>::new(move |result| {
    messages.lock().unwrap().push(format!("{:?}", result.map_err(|e| e.to_string())));
  })
}

fn taken(messages: &Messages) -> Vec<String> {
  mem::take(&mut *messages.lock().unwrap())
}

#[test]
fn invoke_callback_on_normal_completion() {
  let messages: Messages = Arc::new(Mutex::new(Vec::new()));
  let sink = on_complete_sink(&messages);
  let (mut probe, _) = LinearStreamProbe::<i32, i32>::manual_to_sink(Vec::new(), &sink, &Attributes::none());
  probe.expect_request();
  probe.send_next(42);
  assert!(taken(&messages).is_empty());
  probe.send_complete();
  assert_eq!(taken(&messages), vec![String::from("Ok(())")]);
}

#[test]
fn yield_the_first_error() {
  let messages: Messages = Arc::new(Mutex::new(Vec::new()));
  let sink = on_complete_sink(&messages);
  let (mut probe, _) = LinearStreamProbe::<i32, i32>::manual_to_sink(Vec::new(), &sink, &Attributes::none());
  probe.expect_request();
  probe.send_error(StreamError::from_error(TestException("ex")));
  assert_eq!(taken(&messages), vec![String::from("Err(\"ex\")")]);
  probe.shutdown();
  assert!(taken(&messages).is_empty(), "only the first terminal signal is reported");
}

#[test]
fn invoke_callback_for_an_empty_stream() {
  let messages: Messages = Arc::new(Mutex::new(Vec::new()));
  let sink = on_complete_sink(&messages);
  let (mut probe, _) = LinearStreamProbe::<i32, i32>::manual_to_sink(Vec::new(), &sink, &Attributes::none());
  probe.expect_request();
  probe.send_complete();
  assert_eq!(taken(&messages), vec![String::from("Ok(())")]);
  probe.shutdown();
  assert!(taken(&messages).is_empty());
}

#[test]
fn invoke_callback_after_transform_and_foreach_steps() {
  let messages: Messages = Arc::new(Mutex::new(Vec::new()));
  let (map_log, foreach_log) = (messages.clone(), messages.clone());
  let map = MapStage::new(move |x: i32| {
    map_log.lock().unwrap().push(format!("map-{x}"));
    x
  });
  let foreach = ForeachSink::new(move |x: i32| foreach_log.lock().unwrap().push(format!("foreach-{x}")));
  let (mut probe, completion) = LinearStreamProbe::<i32, i32>::manual_to_sink(
    vec![Arc::new(map) as Arc<dyn FlowStage<Mat = NotUsed>>],
    &foreach,
    &Attributes::none(),
  );
  probe.expect_request();
  assert!(completion.value().is_none(), "completion must not fire before upstream completes");
  probe.send_next(42);
  assert!(completion.value().is_none(), "completion must not fire before send_complete");
  probe.send_complete();
  assert_eq!(completion.value().map(|r| r.map_err(|e| e.to_string())), Some(Ok(())));
  assert_eq!(taken(&messages), vec![String::from("map-42"), String::from("foreach-42")]);
}

#[test]
fn yield_error_on_abrupt_termination() {
  let messages: Messages = Arc::new(Mutex::new(Vec::new()));
  let sink = on_complete_sink(&messages);
  let (mut probe, _) = LinearStreamProbe::<i32, i32>::manual_to_sink(Vec::new(), &sink, &Attributes::none());
  probe.expect_request();
  probe.shutdown();
  let reported = taken(&messages);
  assert_eq!(reported.len(), 1);
  assert!(reported[0].starts_with("Err("), "abrupt termination reports a failure: {reported:?}");
}

test_error!(TestException);
