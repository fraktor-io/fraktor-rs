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

//! Port of `stream-tests/.../scaladsl/FlowCollectWhileSpec.scala` (Pekko v2.0.0).

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{attributes::Attributes, dsl::Source, supervision::SupervisionDecider};

use super::flow_collect_first_spec::{buffer_of_one, with_probe};

/// The partial function of the first three cases, which is defined for odd numbers.
fn odd(elem: i32) -> Option<i32> {
  (elem % 2 != 0).then_some(elem)
}

/// `Source(1 to 6)` behind a `collectWhile` that throws for every even number, under `decider`.
fn failing_for_even_numbers(decider: SupervisionDecider) -> Source<i32> {
  Source::from_vec((1..=6).collect())
    .collect_while(|x| {
      assert!(x % 2 != 0, "TE");
      Some(x)
    })
    .with_attributes(Attributes::supervision_strategy(decider))
}

/// A CollectWhile must: collect in happy path (`FlowCollectWhileSpec.scala:32-41`).
#[test]
fn collect_in_happy_path() {
  with_probe(&Source::from_vec(vec![1, 3, 5, 7, 8, 9, 10]).collect_while(odd), |probe| {
    probe.request(7).expect_next_n_elements([1, 3, 5, 7]).expect_complete();
  });
}

/// A CollectWhile must: complete with buffer even no explicit request (`FlowCollectWhileSpec.scala:43-52`).
#[test]
fn complete_with_buffer_even_no_explicit_request() {
  with_probe(&Source::from_vec(vec![2, 3, 5]).collect_while(odd).via(buffer_of_one()), |probe| {
    probe.expect_subscription();
    probe.expect_complete();
  });
}

/// A CollectWhile must: complete with empty Source (`FlowCollectWhileSpec.scala:54-60`).
#[test]
fn complete_with_empty_source() {
  with_probe(&Source::empty().collect_while(odd), |probe| {
    probe.expect_subscription();
    probe.expect_complete();
  });
}

/// A CollectWhile must: restart when pf throws (`FlowCollectWhileSpec.scala:62-75`).
#[test]
fn restart_when_pf_throws() {
  with_probe(&failing_for_even_numbers(SupervisionDecider::restarting()), |probe| {
    probe.request(1).expect_next(1).request(1).expect_next(3).request(1).expect_next(5).request(1).expect_complete();
  });
}

/// A CollectWhile must: resume when pf throws (`FlowCollectWhileSpec.scala:77-90`).
#[test]
fn resume_when_pf_throws() {
  with_probe(&failing_for_even_numbers(SupervisionDecider::resuming()), |probe| {
    probe.request(1).expect_next(1).request(1).expect_next(3).request(1).expect_next(5).request(1).expect_complete();
  });
}
