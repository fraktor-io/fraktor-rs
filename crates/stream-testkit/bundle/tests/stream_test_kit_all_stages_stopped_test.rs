// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Tests of `StreamTestKit::assert_all_stages_stopped` (`StreamTestKit.scala:38-96`), the check that `StreamSpec`
//! (`StreamSpec.scala:46-73`) runs after every test.

use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::Arc,
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};
use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Source},
  materializer::StreamMaterializer,
  stage_actor::{StreamSupervisorCommand, StreamSupervisorReply},
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestPublisher, TestSink, TestSubscriber};

use super::{stream_system::StreamSystem, stream_test_kit_spec::dilated};

const WAIT: Duration = Duration::from_secs(5);

/// A child of the supervisor that runs no stream.
struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Starts a stream with an actor that runs until `upstream` or the test ends it.
fn start_stream(mat: &StreamMaterializer) -> (Arc<TestPublisher<i32>>, Arc<TestSubscriber<i32>>) {
  let upstream = TestPublisher::<i32>::probe();
  let source = Source::from_publisher(upstream.clone()).via(Flow::from_function(|element: i32| element));
  let probe = source.run_with(&TestSink::probe(), mat).expect("the stream runs");
  probe.request(1);
  upstream.send_next(1);
  probe.expect_next(1);
  (upstream, probe)
}

/// The actors that run the streams of `mat` (`StreamSupervisor.GetChildren`).
fn children(mat: &StreamMaterializer) -> Vec<ActorRef> {
  let supervisor = mat.supervisor().expect("a supervised materializer").actor_ref();
  let asked = supervisor.ask(StreamSupervisorCommand::GetChildren);
  match asked.await_result(dilated(WAIT)).downcast_ref::<StreamSupervisorReply>() {
    | Some(StreamSupervisorReply::Children(children)) => children.clone(),
    | other => panic!("expected Children, got {other:?}"),
  }
}

fn await_terminated(actor: &ActorRef) {
  let start = Instant::now();
  while !actor.is_terminated() {
    assert!(start.elapsed() < dilated(WAIT), "{actor} still runs");
    thread::sleep(dilated(Duration::from_millis(1)));
  }
}

/// The message with which `check` fails.
fn failure_of(check: impl FnOnce()) -> String {
  let failure = catch_unwind(AssertUnwindSafe(check)).expect_err("the assertion must fail");
  failure.downcast_ref::<String>().cloned().expect("an assertion has a message")
}

#[test]
fn accepts_the_maximum_timeout_on_an_empty_materializer() {
  let mat = StreamSystem::start();
  StreamTestKit::assert_all_stages_stopped_within(&mat, Duration::MAX, || ());
}

#[test]
fn returns_the_block_result_when_every_stream_has_stopped() {
  let mat = StreamSystem::start();
  let element = StreamTestKit::assert_all_stages_stopped(&mat, || {
    let probe = Source::single(7).run_with(&TestSink::probe(), &mat).expect("the stream runs");
    let element = probe.request(1).expect_next_pf(|&n| Some(n));
    probe.expect_complete();
    element
  });
  assert_eq!(element, 7);
}

/// `stopAllChildren` before the block (`StreamTestKit.scala:41,59,67-71`). The stream that ran before ends abruptly
/// together with its actor, and the materializer runs new streams in the block and after it (#3886).
#[test]
fn stops_the_streams_that_ran_before_the_block() {
  let mat = StreamSystem::start();
  let (_upstream, before) = start_stream(&mat);
  let actors = children(&mat);
  assert_eq!(actors.len(), 1, "{actors:?}");

  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let probe = Source::single(7).run_with(&TestSink::probe(), &mat).expect("a new stream runs in the block");
    probe.request(1).expect_next(7);
    probe.expect_complete();
  });

  before.expect_error();
  assert!(actors[0].is_terminated(), "{} still runs", actors[0]);
  assert_eq!(mat.retained_count(), 0);
  assert!(!mat.is_shutdown());
  let probe = Source::single(8).run_with(&TestSink::probe(), &mat).expect("a new stream runs after the block");
  probe.request(1).expect_next(8);
  probe.expect_complete();
}

/// `StoppedChildren` answers that the stop is requested, and the supervisor handles `StopChildren` before the block
/// materializes anything (`ActorMaterializerImpl.scala:252-254`). So a stream of the block is never stopped by it.
#[test]
fn leaves_the_streams_of_the_block_alone() {
  let mat = StreamSystem::start();
  for _ in 0..20 {
    let _before = start_stream(&mat);
    StreamTestKit::assert_all_stages_stopped(&mat, || {
      let (upstream, probe) = start_stream(&mat);
      upstream.send_complete();
      probe.expect_complete();
    });
  }
}

#[test]
fn waits_for_a_stream_that_stops_after_the_block() {
  let mat = StreamSystem::start();
  let delay = dilated(Duration::from_millis(50));
  let (completer, probe) = StreamTestKit::assert_all_stages_stopped(&mat, || {
    let (upstream, probe) = start_stream(&mat);
    let completer = thread::spawn(move || {
      thread::sleep(delay);
      upstream.send_complete();
    });
    (completer, probe)
  });
  completer.join().expect("completer thread must not panic");
  probe.expect_complete();
}

/// `assertNoChildren` names the children that are left (`StreamTestKit.scala:84-88`).
#[test]
fn fails_when_a_stream_of_the_block_is_still_running() {
  let mat = StreamSystem::start();
  let mut left = None;
  let message = failure_of(|| {
    StreamTestKit::assert_all_stages_stopped_within(&mat, Duration::from_millis(200), || {
      left = Some(start_stream(&mat));
    });
  });
  let actors = children(&mat);
  assert_eq!(message, format!("expected no StreamSupervisor children, but got [{}]", actors[0]));

  let (upstream, probe) = left.expect("the stream of the block");
  upstream.send_complete();
  probe.expect_complete();
}

/// The assertion reads the children of the supervisor, not the boundaries that the materializer retains.
#[test]
fn fails_when_an_actor_without_a_retained_boundary_is_left() {
  let mat = StreamSystem::start();
  let supervisor = mat.supervisor().expect("a supervised materializer");
  let message = failure_of(|| {
    StreamTestKit::assert_all_stages_stopped_within(&mat, Duration::from_millis(200), || {
      supervisor.actor_of(Props::new(|| Idle), "left-over").expect("a child of the supervisor");
      assert_eq!(mat.retained_count(), 0);
    });
  });
  assert_eq!(message, format!("expected no StreamSupervisor children, but got [{}]", children(&mat)[0]));
}

/// `publisher.subscribe(subscriber)` keeps no actor (`PhasedFusingActorMaterializer.scala:954-960`),
/// so Pekko's supervisor has no child for them.
#[test]
fn passes_over_a_publisher_that_is_connected_with_its_subscriber() {
  let mat = StreamSystem::start();
  let connect = || {
    let upstream = TestPublisher::<i32>::probe();
    let probe = Source::from_publisher(upstream.clone()).run_with(&TestSink::probe(), &mat).expect("the stream runs");
    (upstream, probe)
  };
  let before = connect();
  let within = StreamTestKit::assert_all_stages_stopped(&mat, connect);
  assert_eq!(children(&mat), []);
  for (upstream, probe) in [before, within] {
    probe.request(1);
    upstream.send_next(1);
    probe.expect_next(1);
  }
}

/// A supervisor that has stopped answers neither question, so Pekko's probe runs into its timeout
/// (`TestKit.scala:467-473,578-583`). The actors of the streams have terminated all the same.
#[test]
fn fails_when_the_block_shuts_the_materializer_down() {
  let mat = StreamSystem::start();
  let mut actors = Vec::new();
  let message = failure_of(|| {
    StreamTestKit::assert_all_stages_stopped_within(&mat, Duration::from_millis(200), || {
      let _running = start_stream(&mat);
      actors = children(&mat);
      mat.shutdown();
    });
  });
  assert!(message.starts_with("the stream supervisor did not answer GetChildren"), "{message}");
  assert_eq!(actors.len(), 1, "{actors:?}");
  await_terminated(&actors[0]);

  let message = failure_of(|| StreamTestKit::assert_all_stages_stopped(&mat, || panic!("the block must not run")));
  assert!(message.starts_with("the stream supervisor did not answer StopChildren"), "{message}");
}

/// `case _ => block` (`StreamTestKit.scala:45,63`): no actor runs streams for a materializer without a supervisor.
#[test]
fn only_runs_the_block_without_a_supervisor() {
  let mat = StreamMaterializer::defaults();
  assert_eq!(StreamTestKit::assert_all_stages_stopped(&mat, || 7), 7);
}
