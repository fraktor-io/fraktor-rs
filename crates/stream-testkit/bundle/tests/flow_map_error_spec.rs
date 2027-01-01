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

//! Port of `stream-tests/.../scaladsl/FlowMapErrorSpec.scala` (#1889).

extern crate fraktor_actor;

use std::{error::Error, fmt, panic::panic_any, sync::Arc};

use fraktor_stream_kernel::kernel::traversal::NotUsed;
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  operators::{FlowStage, MapErrorStage, MapStage},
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

test_error!(TestError);
test_error!(Boom);
test_error!(IndexOutOfBoundsException);

fn throw_at(at: i32) -> Arc<dyn FlowStage<Mat = NotUsed>> {
  Arc::new(MapStage::try_new(move |a: i32| if a == at { Err(TestError("ex")) } else { Ok(a) }))
}

fn boom() -> StreamError {
  StreamError::from_error(Boom("BOOM!"))
}

#[test]
fn map_error_when_there_is_a_handler() {
  let boom = boom();
  let mapped = boom.clone();
  let mut probe = LinearStreamProbe::<i32, i32>::from_elements(
    (1..=4).collect(),
    vec![throw_at(3), Arc::new(MapErrorStage::<i32>::new(move |_| Some(mapped.clone())))],
  );
  probe.request(3).expect_next(1).expect_next(2);
  let error = probe.expect_error();
  assert!(error.same_instance(&boom), "expected {boom:?}, got {error:?}");
}

#[test]
fn fail_the_stream_with_exception_thrown_in_handler() {
  let boom = boom();
  let thrown = boom.clone();
  let mut probe = LinearStreamProbe::<i32, i32>::from_elements(
    (1..=3).collect(),
    vec![throw_at(2), Arc::new(MapErrorStage::<i32>::new(move |_| panic_any(thrown.clone())))],
  );
  probe.request_next(1).request(1);
  let error = probe.expect_error();
  assert!(error.same_instance(&boom), "expected {boom:?}, got {error:?}");
}

#[test]
fn pass_through_the_original_exception_if_partial_function_does_not_handle_it() {
  let map_error =
    MapErrorStage::<i32>::new(|e: &StreamError| e.downcast_ref::<IndexOutOfBoundsException>().map(|_| boom()));
  let mut probe =
    LinearStreamProbe::<i32, i32>::from_elements((1..=3).collect(), vec![throw_at(2), Arc::new(map_error)]);
  probe.request_next(1).request(1);
  assert!(probe.expect_error().downcast_ref::<TestError>().is_some());
}

#[test]
fn not_influence_stream_when_there_is_no_exceptions() {
  LinearStreamProbe::<i32, i32>::from_elements(
    (1..=3).collect(),
    vec![Arc::new(MapStage::new(|a: i32| a)), Arc::new(MapErrorStage::<i32>::new(|_| Some(boom())))],
  )
  .request(3)
  .expect_next_n(1..=3)
  .expect_complete();
}

#[test]
fn finish_stream_if_it_is_empty() {
  LinearStreamProbe::<i32, i32>::from_elements(Vec::new(), vec![Arc::new(MapErrorStage::<i32>::new(|_| Some(boom())))])
    .request(1)
    .expect_complete();
}
