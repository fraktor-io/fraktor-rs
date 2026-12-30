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

//! Port of `stream-tests/.../scaladsl/SourceSinkSpec.scala` (Pekko v2.0.0).
//!
//! [`run`] gives each stream a system of its own and checks that no stage is left over, as `StreamSpec.scala:46-73`
//! does.

extern crate fraktor_actor;

use std::{sync::Arc, thread::sleep, time::Duration};

use fraktor_stream_kernel::kernel::{
  async_time::FlowWithContext,
  attributes::{Attributes, SubscriptionTimeoutAttribute, SubscriptionTimeoutMode},
  dsl::{Flow, Sink, Source},
  error::SubscriptionTimeoutError,
  materializer::StreamMaterializer,
  operators::basic_sources_sinks::{SinkValue, TakeLastSink},
  traversal::Keep,
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestPublisher, TestSink};

use crate::{
  from_materialization_spec::{await_value, sink_of},
  junction_streams::expect_cancellation,
  stream_system::StreamSystem,
  stream_test_kit_spec::dilated,
};

/// Runs `test` on a system of its own with the `initial-input-buffer-size` of `SourceSinkSpec.scala:27-29`. All
/// stages stop.
fn run(test: impl FnOnce(&StreamSystem)) {
  let mat = StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid buffer"));
  StreamTestKit::assert_all_stages_stopped(&mat, || test(&mat));
}

/// `Sink.seq`.
fn seq() -> Sink<i32, SinkValue<Vec<i32>>> {
  sink_of(TakeLastSink::new(usize::MAX))
}

fn range(to: i32) -> Source<i32> {
  Source::from_vec((1..=to).collect())
}

/// `source.runWith(Sink.source).runWith(Sink.seq).futureValue`.
fn elements_through_the_source(source: &Source<i32>, mat: &StreamSystem) -> Vec<i32> {
  let s = source.run_with(&Sink::source(), mat).expect("the stream runs");
  await_value(&s.run_with(&seq(), mat).expect("the source runs")).expect("the elements")
}

/// `TestSource[Int]().toMat(Sink.source)(Keep.both).addAttributes(attributes).run()`.
fn run_probed(attributes: Attributes, mat: &StreamSystem) -> (Arc<TestPublisher<i32>>, Source<i32>) {
  let publisher = TestPublisher::probe();
  let graph = Source::from_publisher(publisher.clone()).to_mat(Sink::source(), Keep::right);
  let source = graph.add_attributes(attributes).run(mat).expect("the stream runs");
  (publisher, source)
}

/// `SourceSinkSpec.scala:31-34`.
#[test]
fn can_be_used_as_a_source_with_run_twice() {
  run(|mat| assert_eq!(elements_through_the_source(&range(6), mat), [1, 2, 3, 4, 5, 6]));
}

/// `SourceSinkSpec.scala:36-39`.
#[test]
fn can_complete_when_upstream_completes_without_elements() {
  run(|mat| assert_eq!(elements_through_the_source(&Source::empty(), mat), [0; 0]));
}

/// `SourceSinkSpec.scala:41-50`.
#[test]
fn can_cancel_when_down_stream_cancel() {
  run(|mat| {
    let (publisher, source) = run_probed(Attributes::none(), mat);
    let sub = source.run_with(&TestSink::probe(), mat).expect("the source runs");
    publisher.expect_subscription();
    sub.expect_subscription().cancel().expect("cancel");
    expect_cancellation(&publisher);
  });
}

/// `SourceSinkSpec.scala:52-68`.
#[test]
fn can_timeout_when_no_subscription() {
  run(|mat| {
    let timeout = u64::try_from(dilated(Duration::from_secs(2)).as_millis()).expect("a short timeout");
    let attribute = SubscriptionTimeoutAttribute::new(SubscriptionTimeoutMode::Cancel, timeout);
    let (publisher, source) = run_probed(Attributes::from_attribute(attribute), mat);
    expect_cancellation(&publisher);
    // "wait a bit"
    sleep(dilated(Duration::from_secs(1)));
    let sub = source.run_with(&TestSink::probe(), mat).expect("the source runs");
    sub.expect_subscription();
    let error = sub.expect_error();
    assert!(error.downcast_ref::<SubscriptionTimeoutError>().is_some(), "unexpected failure: {error}");
  });
}

/// `SourceSinkSpec.scala:70-78`.
///
/// There is no `Source.iterate` yet. An endless iterator, which is read on demand, stands in for it.
#[test]
fn can_backpressure() {
  run(|mat| {
    let numbers = FlowWithContext::as_source_with_context(|_: &i32| ()).map_concat(|seed: i32| seed..);
    let endless = Source::single(1).via(numbers.as_flow()).via(Flow::from_function(|(n, ()): (i32, ())| n));
    let source = endless.run_with(&Sink::source(), mat).expect("the stream runs");
    let sub = source.run_with(&TestSink::probe(), mat).expect("the source runs");
    sub.request(3).expect_next(1).expect_next(2).expect_next(3);
    sub.request(2).expect_next(4).expect_next(5);
    sub.cancel();
  });
}

/// `SourceSinkSpec.scala:80-85`.
#[test]
fn can_use_with_map_materialized_value() {
  run(|mat| {
    let materializer: StreamMaterializer = (**mat).clone();
    let sink = Sink::<i32, Source<i32>>::source()
      .map_materialized_value(move |source| source.run_with(&seq(), &materializer).expect("the source runs"));
    let elements = range(5).run_with(&sink, mat).expect("the stream runs");
    assert_eq!(await_value(&elements).expect("the elements"), [1, 2, 3, 4, 5]);
  });
}
