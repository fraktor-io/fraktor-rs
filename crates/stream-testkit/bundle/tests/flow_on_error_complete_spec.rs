// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/FlowOnErrorCompleteSpec.scala` (#1889).

extern crate fraktor_actor;

use std::{error::Error, fmt, sync::Arc};

use fraktor_stream_kernel::kernel::traversal::NotUsed;
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  operators::{FlowStage, MapStage, OnErrorCompleteStage},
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
test_error!(IllegalArgumentException);
test_error!(TimeoutException);

fn throw_at<E: Error + Send + Sync + 'static>(at: i32, error: fn() -> E) -> Arc<dyn FlowStage<Mat = NotUsed>> {
  Arc::new(MapStage::try_new(move |a: i32| if a == at { Err(error()) } else { Ok(a) }))
}

fn is<E: Error + 'static>(e: &StreamError) -> bool {
  e.downcast_ref::<E>().is_some()
}

#[test]
fn can_complete_with_all_exceptions() {
  LinearStreamProbe::<i32, i32>::from_elements(
    vec![1, 2],
    vec![throw_at(2, || TestError("ex")), Arc::new(OnErrorCompleteStage::<i32>::all())],
  )
  .request(2)
  .expect_next(1)
  .expect_complete();
}

#[test]
fn can_complete_with_dedicated_exception_type() {
  LinearStreamProbe::<i32, i32>::from_elements(
    vec![1, 2],
    vec![
      throw_at(2, || IllegalArgumentException("illegal")),
      Arc::new(OnErrorCompleteStage::<i32>::matching(is::<IllegalArgumentException>)),
    ],
  )
  .request(2)
  .expect_next(1)
  .expect_complete();
}

#[test]
fn can_fail_if_an_unexpected_exception_occur() {
  let mut probe = LinearStreamProbe::<i32, i32>::from_elements(
    vec![1, 2],
    vec![
      throw_at(2, || IllegalArgumentException("illegal")),
      Arc::new(OnErrorCompleteStage::<i32>::matching(is::<TimeoutException>)),
    ],
  );
  probe.request(1).expect_next(1).request(1);
  assert!(probe.expect_error().downcast_ref::<IllegalArgumentException>().is_some());
}

fn timeout_only(e: &StreamError) -> bool {
  // `case _: IllegalArgumentException => false; case _: TimeoutException => true`; other errors do
  // not match the partial function.
  !is::<IllegalArgumentException>(e) && is::<TimeoutException>(e)
}

#[test]
fn can_complete_if_the_pf_is_applied() {
  LinearStreamProbe::<i32, i32>::from_elements(
    vec![1, 2],
    vec![throw_at(2, || TimeoutException("timeout")), Arc::new(OnErrorCompleteStage::<i32>::matching(timeout_only))],
  )
  .request(2)
  .expect_next(1)
  .expect_complete();
}

#[test]
fn can_fail_if_the_pf_is_not_applied() {
  let mut probe = LinearStreamProbe::<i32, i32>::from_elements(
    vec![1, 2],
    vec![throw_at(2, || TestError("ex")), Arc::new(OnErrorCompleteStage::<i32>::matching(timeout_only))],
  );
  probe.request(2).expect_next(1);
  assert!(probe.expect_error().downcast_ref::<TestError>().is_some());
}
