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

//! Port of `stream-tests/.../scaladsl/FlowOnErrorContinueSpec.scala` (#1889).

extern crate fraktor_actor;

use std::{error::Error, fmt};

use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc,
};

use fraktor_stream_kernel::kernel::traversal::NotUsed;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  operators::{FlowStage, MapStage},
  supervision::SupervisionDecider,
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
test_error!(IllegalArgumentException);
test_error!(TimeoutException);

fn throw_at<E: Error + Send + Sync + 'static>(at: i32, error: fn() -> E) -> MapStage<i32, i32> {
  MapStage::try_new(move |a: i32| if a == at { Err(error()) } else { Ok(a) })
}

fn is<E: Error + 'static>(e: &StreamError) -> bool {
  e.downcast_ref::<E>().is_some()
}

/// `onErrorContinue` installs its decider on the operators upstream of it (`Flow.scala:1021-1059`).
fn on_error_continue(
  map: MapStage<i32, i32>,
  predicate: impl Fn(&StreamError) -> bool + Send + Sync + 'static,
  consumed: &Arc<AtomicUsize>,
) -> Vec<Arc<dyn FlowStage<Mat = NotUsed>>> {
  let consumed = consumed.clone();
  let decider = SupervisionDecider::on_error_continue(predicate, move |_| {
    consumed.fetch_add(1, Ordering::SeqCst);
  });
  vec![Arc::new(map.with_attributes(Attributes::supervision_strategy(decider)))]
}

#[test]
fn can_complete_with_all_exceptions() {
  let consumed = Arc::new(AtomicUsize::new(0));
  LinearStreamProbe::<i32, i32>::from_elements(
    vec![1, 2],
    on_error_continue(throw_at(1, || TestException("ex")), |_| true, &consumed),
  )
  .request(2)
  .expect_next(2)
  .expect_complete();
  assert_eq!(consumed.load(Ordering::SeqCst), 1);
}

#[test]
fn can_complete_with_dedicated_exception_type() {
  let consumed = Arc::new(AtomicUsize::new(0));
  LinearStreamProbe::<i32, i32>::from_elements(
    vec![1, 2],
    on_error_continue(throw_at(2, || IllegalArgumentException("illegal")), is::<IllegalArgumentException>, &consumed),
  )
  .request(2)
  .expect_next(1)
  .expect_complete();
  assert_eq!(consumed.load(Ordering::SeqCst), 1);
}

#[test]
fn can_fail_if_an_unexpected_exception_occur() {
  let consumed = Arc::new(AtomicUsize::new(0));
  let mut probe = LinearStreamProbe::<i32, i32>::from_elements(
    vec![1, 2],
    on_error_continue(throw_at(2, || IllegalArgumentException("illegal")), is::<TimeoutException>, &consumed),
  );
  probe.request(1).expect_next(1).request(1);
  assert!(probe.expect_error().downcast_ref::<IllegalArgumentException>().is_some());
  assert_eq!(consumed.load(Ordering::SeqCst), 0);
}

#[test]
fn can_complete_if_the_pf_is_applied() {
  let consumed = Arc::new(AtomicUsize::new(0));
  LinearStreamProbe::<i32, i32>::from_elements(
    vec![1, 2],
    on_error_continue(throw_at(2, || TimeoutException("timeout")), is::<TimeoutException>, &consumed),
  )
  .request(2)
  .expect_next(1)
  .expect_complete();
  assert_eq!(consumed.load(Ordering::SeqCst), 1);
}

#[test]
fn can_fail_if_the_pf_is_not_applied() {
  let consumed = Arc::new(AtomicUsize::new(0));
  let mut probe = LinearStreamProbe::<i32, i32>::from_elements(
    vec![1, 2],
    on_error_continue(throw_at(2, || TestException("ex")), is::<TimeoutException>, &consumed),
  );
  probe.request(2).expect_next(1);
  assert!(probe.expect_error().downcast_ref::<TestException>().is_some());
  assert_eq!(consumed.load(Ordering::SeqCst), 0);
}
