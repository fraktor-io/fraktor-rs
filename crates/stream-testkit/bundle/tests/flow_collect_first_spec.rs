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

//! Port of `stream-tests/.../scaladsl/FlowCollectFirstSpec.scala` (Pekko v2.0.0).

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, Source},
  graph_ops::GraphFlow,
  operators::{BufferStage, OverflowStrategy},
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestSink, TestSubscriber};

use super::stream_system::StreamSystem;

/// Runs `source.runWith(TestSink())` and then `case`. All stages stop (`StreamSpec.scala:46-73`).
pub(crate) fn with_probe(source: &Source<i32>, case: impl FnOnce(&TestSubscriber<i32>)) {
  let mat = StreamSystem::start();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    case(&source.run_with(&TestSink::probe(), &mat).expect("the stream runs"));
  });
}

/// `buffer(1, OverflowStrategy.backpressure)`, which asks for an element before its downstream does.
pub(crate) fn buffer_of_one() -> Flow<i32, i32, NotUsed> {
  Flow::from_graph(GraphFlow::from_flow_stage(BufferStage::new(1, OverflowStrategy::Backpressure)))
}

/// `Source(1 to 6)` behind a `collectFirst` that throws for every odd number, under `decider`.
fn failing_for_odd_numbers(decider: SupervisionDecider) -> Source<i32> {
  Source::from_vec((1..=6).collect())
    .collect_first(|x| {
      assert!(x % 2 == 0, "TE");
      Some(x)
    })
    .with_attributes(Attributes::supervision_strategy(decider))
}

/// A CollectFirst must: collect in happy path (`FlowCollectFirstSpec.scala:32-41`).
#[test]
fn collect_in_happy_path() {
  let source = Source::from_vec(vec![1, 3, 5, 7, 8, 9, 10]).collect_first(|elem| (elem % 2 == 0).then_some(elem));
  with_probe(&source, |probe| {
    probe.request(7).expect_next(8).expect_complete();
  });
}

/// A CollectFirst must: complete with buffer even no explicit request (`FlowCollectFirstSpec.scala:43-52`).
#[test]
fn complete_with_buffer_even_no_explicit_request() {
  let source =
    Source::from_vec(vec![2, 4, 6]).collect_first(|elem| (elem % 2 != 0).then_some(elem)).via(buffer_of_one());
  with_probe(&source, |probe| {
    probe.expect_subscription();
    probe.expect_complete();
  });
}

/// A CollectFirst must: complete with empty Source (`FlowCollectFirstSpec.scala:54-60`).
#[test]
fn complete_with_empty_source() {
  let source = Source::<i32>::empty().collect_first(|elem| (elem % 2 != 0).then_some(elem));
  with_probe(&source, |probe| {
    probe.expect_subscription();
    probe.expect_complete();
  });
}

/// A CollectFirst must: restart when pf throws (`FlowCollectFirstSpec.scala:62-71`).
#[test]
fn restart_when_pf_throws() {
  with_probe(&failing_for_odd_numbers(SupervisionDecider::restarting()), |probe| {
    probe.request(1).expect_next(2).request(1).expect_complete();
  });
}

/// A CollectFirst must: resume when pf throws (`FlowCollectFirstSpec.scala:73-82`).
#[test]
fn resume_when_pf_throws() {
  with_probe(&failing_for_odd_numbers(SupervisionDecider::resuming()), |probe| {
    probe.request(1).expect_next(2).request(1).expect_complete();
  });
}
