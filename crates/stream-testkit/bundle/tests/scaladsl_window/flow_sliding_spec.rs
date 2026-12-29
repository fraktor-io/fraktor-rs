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

//! Port of `stream-tests/.../scaladsl/FlowSlidingSpec.scala`.

extern crate fraktor_actor;

use std::{
  sync::mpsc::{channel, Sender},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
  pattern::pipe_to,
};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, Sink, Source},
  error::StreamError,
  graph_ops::GraphFragment,
  operators::{
    sink::{ForeachSink, SinkCompletion},
    windowing::SlidingStage,
    FlowStage, SinkStage,
  },
  shape::{FlowShape, Inlet, Outlet},
  traversal::NotUsed,
};

use super::choose;
use crate::{
  stage_blueprint::{await_seq, StageBlueprint},
  stream_system::StreamSystem,
  stream_test_kit_spec::dilated,
};

/// The runs of each property. `forAll` asks for 10 successful ones by default (`minSuccessful`).
const SAMPLES: usize = 100;

fn stream_system() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid input buffer"))
}

/// `Flow[Int].sliding(win, step)`.
fn sliding(win: usize, step: usize) -> Flow<i32, Vec<i32>, NotUsed> {
  let stage = SlidingStage::<i32>::new(win, step);
  Flow::from_graph(GraphFragment::from_stage(StageBlueprint::new(
    (1, 1),
    |stage| FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0)),
    move |ins, outs, cx| stage.create_logic_and_materialized_value(ins[0], outs[0], cx),
  )))
}

/// `Iterator.from(0).take(len).sliding(win, step)` of the Scala collections: the windows start `step`
/// elements apart, the last one may be shorter, and none follows a window that reaches the end.
fn collection_sliding(len: usize, win: usize, step: usize) -> Vec<Vec<i32>> {
  let mut windows = Vec::new();
  let mut start = 0;
  while start < len {
    let end = len.min(start + win);
    windows.push((start as i32..end as i32).collect());
    if start + win >= len {
      break;
    }
    start += step;
  }
  windows
}

/// `check(gen)` (`FlowSlidingSpec.scala:42-53`). `step_of` chooses the step for a window.
fn check(step_of: impl Fn(usize) -> usize) {
  let mat = stream_system();
  for _ in 0..SAMPLES {
    let (len, win) = (choose(0, 31), choose(1, 61));
    let step = step_of(win);
    let source = Source::from_vec((0..len as i32).collect()).via(sliding(win, step));
    let expected = collection_sliding(len, win, step);
    assert_eq!(await_seq(&source, &mat), expected, "len={len}, win={win}, step={step}");
  }
}

/// `FlowSlidingSpec.scala:55-61`.
#[test]
fn behave_just_like_collections_sliding_with_step_less_than_window() {
  check(|win| choose(1, (win - 1).max(1)));
}

/// `FlowSlidingSpec.scala:63-69`.
#[test]
fn behave_just_like_collections_sliding_with_step_equal_to_window() {
  check(|win| win);
}

/// `FlowSlidingSpec.scala:71-77`.
#[test]
fn behave_just_like_collections_sliding_with_step_greater_than_window() {
  check(|win| choose(win + 1, 127));
}

#[derive(Debug, PartialEq)]
enum Received {
  Window(Vec<i32>),
  Done,
}

/// The `testActor`, which hands on what it receives.
struct TestActor(Sender<Received>);

impl Actor for TestActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let received = match message.downcast_ref::<Vec<i32>>() {
      | Some(window) => Received::Window(window.clone()),
      | None if message.downcast_ref::<&str>() == Some(&"done") => Received::Done,
      | None => return Err(ActorError::custom(StreamError::from_message("unexpected message"))),
    };
    self.0.send(received).map_err(ActorError::custom)
  }
}

/// `Sink.foreach(f)`.
fn foreach(f: impl Fn(Vec<i32>) + Send + Sync + 'static) -> Sink<Vec<i32>, SinkCompletion> {
  let sink = ForeachSink::new(f);
  Sink::from_graph(GraphFragment::from_stage(StageBlueprint::new(
    (1, 0),
    |stage| Inlet::new(stage, 0),
    move |ins, _, cx| sink.create_logic_and_materialized_value(ins[0], cx),
  )))
}

/// `FlowSlidingSpec.scala:79-82`. The default `step` of `sliding(n)` is 1 (`Flow.scala:1970`).
#[test]
fn work_with_empty_sources() {
  let mut mat = stream_system();
  let (sender, received) = channel();
  let test_actor = mat.actors().actor_of(Props::new(move || TestActor(sender.clone())));
  let recipient = test_actor.clone();
  let each = foreach(move |window| recipient.tell(window, recipient.no_sender()));
  let completion = Source::from_vec(Vec::new()).via(sliding(1, 1)).run_with(&each, &mat).expect("the stream runs");
  let dispatcher = mat.actors().execution_context();
  pipe_to(async { completion.await.map(|()| "done") }, &test_actor, test_actor.no_sender(), dispatcher);
  assert_eq!(received.recv_timeout(dilated(Duration::from_secs(3))), Ok(Received::Done));
}
