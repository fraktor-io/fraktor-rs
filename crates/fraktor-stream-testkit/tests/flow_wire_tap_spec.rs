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

//! Port of `stream-tests/.../scaladsl/FlowWireTapSpec.scala` (#1889).

extern crate fraktor_actor;

use std::{
  error::Error,
  fmt,
  sync::{Arc, Mutex},
};

use fraktor_stream_kernel::kernel::traversal::NotUsed;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  operators::{sink::OnCompleteSink, FlowStage, WireTapStage},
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

type Outcome = Arc<Mutex<Option<Result<(), String>>>>;

/// `Sink.ignore` with its materialized `Future[Done]` observed as an outcome slot.
fn ignore_sink<T: Send + 'static>() -> (OnCompleteSink<T>, Outcome) {
  let outcome: Outcome = Arc::new(Mutex::new(None));
  let slot = outcome.clone();
  let sink = OnCompleteSink::<T>::new(move |result| {
    *slot.lock().unwrap() = Some(result.map_err(|e| e.to_string()));
  });
  (sink, outcome)
}

fn outcome_of(outcome: &Outcome) -> Option<Result<(), String>> {
  outcome.lock().unwrap().clone()
}

#[test]
fn call_the_procedure_for_each_element() {
  let seen = Arc::new(Mutex::new(Vec::new()));
  let tap_seen = seen.clone();
  let (sink, outcome) = ignore_sink::<i32>();
  let tap = WireTapStage::new(move |x: &i32| tap_seen.lock().unwrap().push(*x));
  let _probe = LinearStreamProbe::<i32, i32>::scripted_to_sink(
    (1..=100).map(Ok).collect(),
    vec![Arc::new(tap) as Arc<dyn FlowStage<Mat = NotUsed>>],
    &sink,
    &Attributes::none(),
  );
  assert_eq!(outcome_of(&outcome), Some(Ok(())));
  assert_eq!(*seen.lock().unwrap(), (1..=100).collect::<Vec<_>>());
}

#[test]
fn complete_the_future_for_an_empty_stream() {
  let (sink, outcome) = ignore_sink::<String>();
  let _probe = LinearStreamProbe::<String, String>::scripted_to_sink(
    Vec::new(),
    vec![Arc::new(WireTapStage::new(|_: &String| {})) as Arc<dyn FlowStage<Mat = NotUsed>>],
    &sink,
    &Attributes::none(),
  );
  assert_eq!(outcome_of(&outcome), Some(Ok(())));
}

#[test]
fn yield_the_first_error() {
  let (sink, outcome) = ignore_sink::<i32>();
  let (mut probe, _) = LinearStreamProbe::<i32, i32>::manual_to_sink(
    vec![Arc::new(WireTapStage::new(|_: &i32| {})) as Arc<dyn FlowStage<Mat = NotUsed>>],
    &sink,
    &Attributes::none(),
  );
  probe.expect_request();
  probe.send_error(StreamError::from_error(TestException("ex")));
  assert_eq!(outcome_of(&outcome), Some(Err(String::from("ex"))));
}

#[test]
fn not_cause_subsequent_stages_to_be_failed_if_throws() {
  let (sink, outcome) = ignore_sink::<i32>();
  let _probe = LinearStreamProbe::<i32, i32>::scripted_to_sink(
    vec![Ok(1)],
    vec![Arc::new(WireTapStage::new(|_: &i32| panic!("Boom!"))) as Arc<dyn FlowStage<Mat = NotUsed>>],
    &sink,
    &Attributes::none(),
  );
  assert_eq!(outcome_of(&outcome), Some(Ok(())));
}

test_error!(TestException);
