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

//! What a materialized `Traversal` runs, and what a failed one leaves behind.

mod support {
  mod test_system;

  pub(super) use test_system::TestSystem;
}

use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};
use fraktor_stream_kernel::{
  async_time::{ManualClock, SharedClock, StageTimerRegistry, TimerKey},
  kernel::{
    actor_interop::{ActorRefSource, CompletionMatcher, FailureMatcher},
    attributes::Attributes,
    error::StreamError,
    materializer::StreamMaterializer,
    operators::{OverflowStrategy, SourceStage},
    shape::{InletId, OutletId},
    stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
    stage_actor::StageActorReceive,
    traversal::{MatValue, TraversalBuilder},
  },
};
use support::TestSystem;

type Received = Arc<Mutex<Vec<(&'static str, i32)>>>;

struct Single(i32);

impl OutHandler for Single {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.push(OutletId::new(0), self.0).map_err(StreamError::from_protocol)?;
    cx.complete_stage();
    Ok(())
  }
}

struct Collect(&'static str, Received);

impl InHandler for Collect {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<i32>(InletId::new(0))?;
    self.1.lock().unwrap().push((self.0, element));
    Ok(())
  }
}

/// A source of `element` and a sink named `name` that are wired to each other, the sink first.
fn pair(name: &'static str, element: i32, received: &Received) -> TraversalBuilder {
  let received = received.clone();
  let mut builder = TraversalBuilder::new(1);
  builder.push_atomic(1, 1, 0, move |ins, outs, _| {
    let mut logic = StageLogic::new(ins, outs);
    logic.set_in_handler(0, Box::new(Collect(name, received.clone())));
    logic.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    Ok((logic, MatValue::not_used()))
  });
  builder.push_atomic(2, 0, 1, move |ins, outs, _| {
    let mut logic = StageLogic::new(ins, outs);
    logic.set_out_handler(0, Box::new(Single(element)));
    Ok((logic, MatValue::not_used()))
  });
  builder.wire_out(0, 0).unwrap();
  builder.add_keep_none();
  builder
}

#[test]
fn an_imported_traversal_keeps_its_own_wires() {
  let (mut system, supervisor) = TestSystem::start("ImportedTraversal");
  let received = Received::default();
  let mut graph = pair("first", 1, &received);
  graph.import_steps(pair("second", 2, &received));
  graph.add_keep_none();
  graph.complete().unwrap();

  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  materializer.materialize_traversal(&graph.build_traversal().unwrap()).unwrap();
  system.run_until_idle();

  let mut received = received.lock().unwrap().clone();
  received.sort_unstable();
  assert_eq!(received, [("first", 1), ("second", 2)]);
}

#[test]
fn a_factory_that_fails_or_panics_leaves_no_timer_of_the_stages_before_it() {
  type Last = fn(&CreateContext<'_>) -> Result<(StageLogic, MatValue), StreamError>;
  let endings: [(&str, Last); 2] =
    [("fails", |_| Err(StreamError::from_message("the factory fails"))), ("panics", |_| panic!("the factory panics"))];
  for (how, last) in endings {
    let (_system, supervisor) = TestSystem::start("FailingFactory");
    let clock = SharedClock::new(Arc::new(ManualClock::new(Duration::ZERO)));
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor).with_clock(clock);
    let timers: Arc<Mutex<Option<StageTimerRegistry>>> = Arc::default();
    let slot = timers.clone();
    let mut builder = TraversalBuilder::linear();
    builder.push_atomic(1, 0, 0, move |ins, outs, cx| {
      let registry = cx.env().timers().expect("the timers of the island").clone();
      registry.stage_timers(0).schedule_once(TimerKey::STAGE, Duration::from_secs(1));
      assert_eq!(registry.queued(), 1);
      *slot.lock().unwrap() = Some(registry);
      Ok((StageLogic::new(ins, outs), MatValue::not_used()))
    });
    builder.push_atomic(2, 0, 0, move |_, _, cx| last(cx));
    builder.add_keep_none();
    builder.complete().unwrap();
    let traversal = builder.build_traversal().unwrap();

    let result = catch_unwind(AssertUnwindSafe(|| materializer.materialize_traversal(&traversal).map(drop)));

    assert!(!matches!(result, Ok(Ok(()))), "a factory that {how} fails the materialization");
    let timers = timers.lock().unwrap();
    assert_eq!(timers.as_ref().expect("the first stage was created").queued(), 0, "a factory that {how}");
  }
}

struct IdleActor;

impl Actor for IdleActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[test]
fn failed_or_panicking_visit_aborts_created_stages_and_releases_actor_resources() {
  type Ending = fn(&mut TraversalBuilder);
  let cases: [(&str, Ending, &str); 3] = [
    (
      "later factory error",
      |builder| {
        builder.push_atomic(3, 0, 0, |_, _, _| Err(StreamError::from_message("later factory boom")));
        builder.add_keep_none();
      },
      "later factory boom",
    ),
    (
      "later factory panic",
      |builder| {
        builder.push_atomic(3, 0, 0, |_, _, _| panic!("later factory panic"));
        builder.add_keep_none();
      },
      "materialization aborted during unwind",
    ),
    (
      "materialized value transform error",
      |builder| {
        builder.transform_mat(|_| Err(StreamError::from_message("transform boom")));
      },
      "transform boom",
    ),
  ];

  for (label, add_failure, expected_reason) in cases {
    let (mut system, supervisor) = TestSystem::start("VisitCleanup");
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    let source_ref: Arc<Mutex<Option<ActorRef>>> = Arc::default();
    let stage_actor_ref: Arc<Mutex<Option<ActorRef>>> = Arc::default();
    let owned_child_ref: Arc<Mutex<Option<ActorRef>>> = Arc::default();
    let aborted_reasons: Arc<Mutex<Vec<String>>> = Arc::default();
    let post_stop_ran = Arc::new(AtomicBool::new(false));

    let source_slot = source_ref.clone();
    let child_slot = owned_child_ref.clone();
    let abort_one = aborted_reasons.clone();
    let post_stop_flag = post_stop_ran.clone();
    let mut builder = TraversalBuilder::linear();
    builder.push_atomic(1, 0, 1, move |_, outs, cx| {
      let source =
        ActorRefSource::<i32>::new(CompletionMatcher::empty(), FailureMatcher::empty(), 4, OverflowStrategy::DropTail);
      let (mut logic, actor_ref) = source.create_logic_and_materialized_value(outs[0], cx)?;
      let child = cx.env().supervisor().expect("supervisor").actor_of(Props::new(|| IdleActor), "owned-child").unwrap();
      logic.own_actor(child.clone());
      let reasons = abort_one.clone();
      logic.set_boundary_abort(move |err| reasons.lock().unwrap().push(err.to_string()));
      let flag = post_stop_flag.clone();
      logic.set_post_stop(move || flag.store(true, Ordering::SeqCst));
      *source_slot.lock().unwrap() = Some(actor_ref);
      *child_slot.lock().unwrap() = Some(child);
      Ok((logic, MatValue::not_used()))
    });

    let eager_slot = stage_actor_ref.clone();
    let abort_two = aborted_reasons.clone();
    builder.push_atomic(2, 1, 0, move |ins, outs, cx| {
      let mut logic = StageLogic::new(ins, outs);
      let sup = cx.env().supervisor().expect("supervisor");
      let eager = logic.eager_stage_actor(sup, StageActorReceive::new(|_, _, _| Ok(())))?;
      let reasons = abort_two.clone();
      logic.set_boundary_abort(move |err| reasons.lock().unwrap().push(err.to_string()));
      *eager_slot.lock().unwrap() = Some(eager);
      Ok((logic, MatValue::not_used()))
    });
    builder.add_keep_none();
    add_failure(&mut builder);
    builder.complete().unwrap();
    let traversal = builder.build_traversal().unwrap();

    let result = catch_unwind(AssertUnwindSafe(|| materializer.materialize_traversal(&traversal).map(drop)));
    system.run_until_idle();

    assert!(!matches!(result, Ok(Ok(()))), "{label}: materialization must fail");
    assert!(
      source_ref.lock().unwrap().as_ref().expect("source ref").is_terminated(),
      "{label}: ActorRefSource registration must be removed"
    );
    assert!(
      stage_actor_ref.lock().unwrap().as_ref().expect("eager stage actor").is_terminated(),
      "{label}: eager stage actor must be stopped"
    );
    assert!(
      owned_child_ref.lock().unwrap().as_ref().expect("owned child actor").is_terminated(),
      "{label}: owned child actor must be stopped"
    );
    assert_eq!(
      *aborted_reasons.lock().unwrap(),
      vec![expected_reason.to_owned(), expected_reason.to_owned()],
      "{label}: every created stage's boundary_abort hook must run"
    );
    assert!(!post_stop_ran.load(Ordering::SeqCst), "{label}: unstarted stage must not invoke post_stop");
  }
}

#[test]
fn connection_mismatch_aborts_both_earlier_stages_and_the_mismatched_stage() {
  let (mut system, supervisor) = TestSystem::start("ConnectionMismatchCleanup");
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  let child_one: Arc<Mutex<Option<ActorRef>>> = Arc::default();
  let child_two: Arc<Mutex<Option<ActorRef>>> = Arc::default();
  let aborted_count = Arc::new(Mutex::new(Vec::new()));

  let slot_one = child_one.clone();
  let abort_one = aborted_count.clone();
  let mut builder = TraversalBuilder::linear();
  builder.push_atomic(1, 0, 1, move |ins, outs, cx| {
    let mut logic = StageLogic::new(ins, outs);
    let child = cx.env().supervisor().expect("supervisor").actor_of(Props::new(|| IdleActor), "child-one").unwrap();
    logic.own_actor(child.clone());
    let reasons = abort_one.clone();
    logic.set_boundary_abort(move |err| reasons.lock().unwrap().push(err.to_string()));
    *slot_one.lock().unwrap() = Some(child);
    Ok((logic, MatValue::not_used()))
  });

  let slot_two = child_two.clone();
  let abort_two = aborted_count.clone();
  builder.push_atomic(2, 1, 0, move |_, outs, cx| {
    // Deliberately drop the inlet connection to trigger the connection-mismatch check.
    let mut logic = StageLogic::new(Vec::new(), outs);
    let child = cx.env().supervisor().expect("supervisor").actor_of(Props::new(|| IdleActor), "child-two").unwrap();
    logic.own_actor(child.clone());
    let reasons = abort_two.clone();
    logic.set_boundary_abort(move |err| reasons.lock().unwrap().push(err.to_string()));
    *slot_two.lock().unwrap() = Some(child);
    Ok((logic, MatValue::not_used()))
  });
  builder.set_attributes(Attributes::async_boundary());
  builder.add_keep_none();
  builder.complete().unwrap();

  let err = materializer.materialize_traversal(&builder.build_traversal().unwrap()).expect_err("must reject mismatch");
  system.run_until_idle();

  assert!(err.to_string().contains("must keep its connections"), "unexpected error: {err}");
  assert!(child_one.lock().unwrap().as_ref().expect("child one").is_terminated(), "earlier stage's child must stop");
  assert!(
    child_two.lock().unwrap().as_ref().expect("child two").is_terminated(),
    "mismatched stage's child must also stop"
  );
  assert_eq!(aborted_count.lock().unwrap().len(), 2, "both stages must receive boundary_abort");
}
