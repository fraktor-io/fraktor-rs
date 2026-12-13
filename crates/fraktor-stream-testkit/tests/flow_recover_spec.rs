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

//! Port of `stream-tests/.../scaladsl/FlowRecoverSpec.scala` (#1889).

extern crate fraktor_actor;

use std::{error::Error, fmt};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  operators::{FlowStage, MapStage, RecoverStage},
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

test_error!(TestException);
test_error!(IndexOutOfBoundsException);
test_error!(IllegalStateException);

fn throw_at(at: i32) -> MapStage<i32, i32> {
  MapStage::try_new(move |a: i32| if a == at { Err(TestException("ex")) } else { Ok(a) })
}

fn ops(stages: Vec<Box<dyn FlowStage>>) -> Vec<Box<dyn FlowStage>> {
  stages
}

#[test]
fn recover_when_there_is_a_handler() {
  LinearStreamProbe::<i32, i32>::from_elements(
    (1..=4).collect(),
    ops(vec![Box::new(throw_at(3)), Box::new(RecoverStage::new(|_| Some(0)))]),
  )
  .request_next(1)
  .request_next(2)
  .request_next(0)
  .request(1)
  .expect_complete();
}

#[test]
fn failed_stream_if_handler_is_not_for_such_exception_type() {
  let mut probe = LinearStreamProbe::<i32, i32>::from_elements(
    (1..=3).collect(),
    ops(vec![
      Box::new(throw_at(2)),
      Box::new(RecoverStage::new(|e: &StreamError| e.downcast_ref::<IndexOutOfBoundsException>().map(|_| 0))),
    ]),
  );
  probe.request_next(1).request(1);
  assert!(probe.expect_error().downcast_ref::<TestException>().is_some());
}

#[test]
fn not_influence_stream_when_there_is_no_exceptions() {
  LinearStreamProbe::<i32, i32>::from_elements(
    (1..=3).collect(),
    ops(vec![Box::new(MapStage::new(|a: i32| a)), Box::new(RecoverStage::new(|_| Some(0)))]),
  )
  .request(3)
  .expect_next_n(1..=3)
  .expect_complete();
}

#[test]
fn finish_stream_if_it_is_empty() {
  LinearStreamProbe::<i32, i32>::from_elements(Vec::new(), ops(vec![Box::new(RecoverStage::new(|_| Some(0)))]))
    .request(1)
    .expect_complete();
}

#[test]
fn not_log_error_when_exception_is_thrown_from_recover_block() {
  let recover = RecoverStage::<i32>::new(|e: &StreamError| {
    assert!(e.downcast_ref::<IllegalStateException>().is_none(), "quite intuitive");
    None
  });
  let mut probe = LinearStreamProbe::<i32, i32>::scripted(
    vec![Err(StreamError::from_error(IllegalStateException("expected illegal state")))],
    ops(vec![Box::new(recover)]),
    &Attributes::none(),
  );
  assert_eq!(probe.expect_error().to_string(), "quite intuitive");
}
