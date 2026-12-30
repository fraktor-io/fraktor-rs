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

//! Port of `stream-tests/.../scaladsl/FlowAlsoToSpec.scala` (Pekko v2.0.0).
//!
//! `Flow` has no `also_to` method yet, so [`also_to`] wires the production `Broadcast` as `Flow.scala:3918-3964` does.

extern crate fraktor_actor;

use std::{io, sync::Arc};

use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Sink, Source},
  error::StreamError,
  graph_ops::{junction::Broadcast, GraphFlow},
  operators::MapStage,
  shape::FlowShape,
  traversal::{Keep, NotUsed},
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestPublisher, TestSubscriber};

use super::flow_also_to_all_spec::{pre_materialized, stream_system};
use crate::junction_streams::expect_cancellation;

/// `source.alsoTo(that, propagateCancellation)`: a `Broadcast` whose first outlet goes on. Without the propagation,
/// the cancellation of the outlet to `that` does not cancel the stage (`Flow.scala:3920-3926, 3953-3964`).
fn also_to(source: Source<i32>, that: Sink<i32, NotUsed>, propagate_cancellation: bool) -> Source<i32> {
  source.via(Flow::from_graph(GraphFlow::new(move |builder| {
    let broadcast = if propagate_cancellation {
      Broadcast::<i32>::new(2, true)
    } else {
      Broadcast::with_non_eager_cancel_outputs(2, true, &[1])
    };
    let broadcast = builder.add(broadcast.expect("a valid broadcast"));
    let (inlet, value) = that.graph().add_to(builder)?;
    builder.discard(value)?;
    builder.connect(broadcast.outlets()[1], inlet)?;
    Ok((FlowShape::new(broadcast.inlet(), broadcast.outlets()[0]), builder.not_used()))
  })))
}

/// The three probes that every case starts with.
struct Probes {
  main: Arc<TestSubscriber<i32>>,
  side: Arc<TestSubscriber<i32>>,
  publisher: Arc<TestPublisher<i32>>,
}

/// Runs `src.alsoTo(attach(sideSink), propagateCancellation).runWith(mainSink)` and then `case`, and expects that
/// all stages have stopped afterwards (`StreamSpec.scala:46-73`).
fn with_side_sink(
  propagate_cancellation: bool,
  attach: impl FnOnce(Sink<i32, NotUsed>) -> Sink<i32, NotUsed>,
  case: impl FnOnce(&Probes),
) {
  let mat = stream_system();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let (main, main_sink) = pre_materialized();
    let (side, side_sink) = pre_materialized();
    let publisher = TestPublisher::probe();
    also_to(Source::from_publisher(publisher.clone()), attach(side_sink), propagate_cancellation)
      .run_with(&main_sink, &mat)
      .expect("the stream runs");
    case(&Probes { main, side, publisher });
  });
}

/// A case of `alsoTo with propagateCancellation=true (default)`.
fn propagating(case: impl FnOnce(&Probes)) {
  with_side_sink(true, |sink| sink, case);
}

/// A case of `alsoTo with propagateCancellation=false`.
fn not_propagating(case: impl FnOnce(&Probes)) {
  with_side_sink(false, |sink| sink, case);
}

/// The body that `FlowAlsoToSpec.scala:51-71` and `FlowAlsoToSpec.scala:152-172` share.
fn forward_three_elements_to_both(Probes { main, side, publisher }: &Probes) {
  main.request(3);
  side.request(3);

  publisher.send_next(1);
  publisher.send_next(2);
  publisher.send_next(3);

  main.expect_next_n_elements([1, 2, 3]);
  side.expect_next_n_elements([1, 2, 3]);

  publisher.send_complete();
  main.expect_complete();
  side.expect_complete();
}

/// alsoTo with propagateCancellation=true (default) must: cancel the stream when side sink cancels
/// (`FlowAlsoToSpec.scala:33-49`).
#[test]
fn cancel_the_stream_when_side_sink_cancels() {
  propagating(|Probes { main, side, publisher }| {
    main.request(2);
    side.request(2);

    publisher.send_next(1);
    main.expect_next(1);
    side.expect_next(1);

    side.cancel();
    expect_cancellation(publisher);
  });
}

/// alsoTo with propagateCancellation=true (default) must: forward elements to both downstreams
/// (`FlowAlsoToSpec.scala:51-71`).
#[test]
fn forward_elements_to_both_downstreams() {
  propagating(forward_three_elements_to_both);
}

/// alsoTo with propagateCancellation=false must: continue main stream when side sink cancels
/// (`FlowAlsoToSpec.scala:76-104`).
#[test]
fn continue_main_stream_when_side_sink_cancels() {
  not_propagating(|Probes { main, side, publisher }| {
    main.request(4);
    side.request(2);

    publisher.send_next(1);
    main.expect_next(1);
    side.expect_next(1);

    publisher.send_next(2);
    main.expect_next(2);
    side.expect_next(2);

    side.cancel();

    publisher.send_next(3);
    main.expect_next(3);

    publisher.send_next(4);
    main.expect_next(4);

    publisher.send_complete();
    main.expect_complete();
  });
}

/// alsoTo with propagateCancellation=false must: continue main stream when side sink fails
/// (`FlowAlsoToSpec.scala:106-132`).
#[test]
fn continue_main_stream_when_side_sink_fails() {
  let failing = |side_sink| {
    let fail_on_one =
      |element: i32| if element == 1 { Err(io::Error::other("side sink failure")) } else { Ok(element) };
    Flow::from_function(|element: i32| element).via_stage(MapStage::try_new(fail_on_one)).to_mat(side_sink, Keep::left)
  };
  with_side_sink(false, failing, |Probes { main, side, publisher }| {
    main.request(3);
    side.request(3);

    publisher.send_next(1);
    main.expect_next(1);

    publisher.send_next(2);
    main.expect_next(2);

    publisher.send_next(3);
    main.expect_next(3);

    publisher.send_complete();
    main.expect_complete();
  });
}

/// alsoTo with propagateCancellation=false must: cancel side sink when main downstream cancels
/// (`FlowAlsoToSpec.scala:134-150`).
#[test]
fn cancel_side_sink_when_main_downstream_cancels() {
  not_propagating(|Probes { main, side, publisher }| {
    main.request(1);
    side.request(1);

    publisher.send_next(1);
    main.expect_next(1);
    side.expect_next(1);

    main.cancel();
    expect_cancellation(publisher);
  });
}

/// alsoTo with propagateCancellation=false must: forward elements to both downstreams before side cancels
/// (`FlowAlsoToSpec.scala:152-172`).
#[test]
fn forward_elements_to_both_downstreams_before_side_cancels() {
  not_propagating(forward_three_elements_to_both);
}

/// alsoTo with propagateCancellation=false must: complete normally when upstream completes
/// (`FlowAlsoToSpec.scala:174-190`).
#[test]
fn complete_normally_when_upstream_completes() {
  not_propagating(|Probes { main, side, publisher }| {
    main.request(2);
    side.request(2);

    publisher.send_next(1);
    publisher.send_next(2);
    publisher.send_complete();

    main.expect_next_n_elements([1, 2]).expect_complete();
    side.expect_next_n_elements([1, 2]).expect_complete();
  });
}

/// alsoTo with propagateCancellation=false must: handle side sink cancelling before any element is emitted
/// (`FlowAlsoToSpec.scala:192-212`).
#[test]
fn handle_side_sink_cancelling_before_any_element_is_emitted() {
  not_propagating(|Probes { main, side, publisher }| {
    main.request(2);
    side.request(1);

    side.cancel();

    publisher.send_next(1);
    main.expect_next(1);

    publisher.send_next(2);
    main.expect_next(2);

    publisher.send_complete();
    main.expect_complete();
  });
}

/// alsoTo with propagateCancellation=false must: propagate upstream failure to both downstreams
/// (`FlowAlsoToSpec.scala:214-229`).
#[test]
fn propagate_upstream_failure_to_both_downstreams() {
  not_propagating(|Probes { main, side, publisher }| {
    main.request(1);
    side.request(1);

    let ex = StreamError::from_message("upstream boom");
    publisher.send_error(ex.clone());

    let main_error = main.expect_error();
    assert!(main_error.same_instance(&ex), "unexpected error of the main sink: {main_error}");
    let side_error = side.expect_error();
    assert!(side_error.same_instance(&ex), "unexpected error of the side sink: {side_error}");
  });
}

/// alsoTo with propagateCancellation=false must: backpressure when side sink is slow
/// (`FlowAlsoToSpec.scala:231-260`).
#[test]
fn backpressure_when_side_sink_is_slow() {
  not_propagating(|Probes { main, side, publisher }| {
    main.request(3);
    side.request(1);

    publisher.send_next(1);
    main.expect_next(1);
    side.expect_next(1);

    side.request(1);

    publisher.send_next(2);
    main.expect_next(2);
    side.expect_next(2);

    side.request(1);

    publisher.send_next(3);
    main.expect_next(3);
    side.expect_next(3);

    publisher.send_complete();
    main.expect_complete();
    side.expect_complete();
  });
}

/// alsoTo with propagateCancellation=false must: handle side sink cancelling while pending element exists
/// (`FlowAlsoToSpec.scala:262-286`).
#[test]
fn handle_side_sink_cancelling_while_pending_element_exists() {
  not_propagating(|Probes { main, side, publisher }| {
    main.request(3);
    side.request(1);

    publisher.send_next(1);
    main.expect_next(1);
    side.expect_next(1);

    publisher.send_next(2);

    side.cancel();
    main.expect_next(2);

    publisher.send_next(3);
    main.expect_next(3);

    publisher.send_complete();
    main.expect_complete();
  });
}
