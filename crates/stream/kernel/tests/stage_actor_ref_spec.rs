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

//! Port of `stream-tests/.../scaladsl/StageActorRefSpec.scala` (#1898).

extern crate fraktor_actor;

#[allow(dead_code, reason = "the actor interop tests share these helpers, and each test uses a part of them")]
mod support {
  mod actor_probe;
  mod actor_stream_probe;
  mod test_system;
  mod test_time;

  pub(super) use actor_probe::ActorProbe;
  pub(super) use actor_stream_probe::ActorStreamProbe;
  pub(super) use test_system::TestSystem;
  pub(super) use test_time::TestTime;
}

use std::{
  any::Any,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    logging::{LogEvent, Warning},
    Kill, PoisonPill,
  },
  event::EventClass,
  message::Message,
};
use fraktor_stream_kernel::kernel::{
  actor_interop::{ActorRefSource, CompletionMatcher, CompletionStrategy, FailureMatcher},
  attributes::Attributes,
  error::StreamError,
  operators::{OverflowStrategy, SinkStage},
  shape::InletId,
  stage::{CreateContext, InHandler, StageContext, StageLogic},
  stage_actor::StageActorReceive,
  traversal::NotUsed,
};
use support::{ActorProbe, ActorStreamProbe, TestSystem, TestTime};

#[derive(Clone, Debug, PartialEq)]
struct Add(i32);
#[derive(Clone, Debug, PartialEq)]
struct AddAndTell(i32);
#[derive(Clone, Debug, PartialEq)]
struct CallInitStageActorRef;
#[derive(Clone, Debug, PartialEq)]
struct BecomeStringEcho;
#[derive(Clone, Debug, PartialEq)]
struct StopNow;
#[derive(Clone, Debug, PartialEq)]
struct ReportStageActorInterpreter;
#[derive(Clone, Debug, PartialEq)]
struct ReportEagerStageActorInterpreter;
#[derive(Clone, Debug, PartialEq)]
struct CompleteNow;
#[derive(Clone, Debug, PartialEq)]
struct StageActorLocation {
  stage_actor_parent: ActorPath,
  supervisor: ActorPath,
}

type Promise = Arc<Mutex<Option<Result<i32, String>>>>;

fn try_success(promise: &Promise, value: i32) {
  promise.lock().expect("promise").get_or_insert(Ok(value));
}

fn future_value(probe: &mut ActorStreamProbe<i32, i32>, promise: &Promise) -> i32 {
  assert!(
    probe.pump_until(Duration::from_secs(3), |_| promise.lock().expect("promise").is_some()),
    "the stage completes its future"
  );
  promise.lock().expect("promise").clone().expect("completed").expect("successful")
}

#[derive(Clone)]
struct SumState {
  sum: Arc<Mutex<i32>>,
  promise: Promise,
}

fn self_ref(cx: &StageContext<'_>) -> ActorRef {
  cx.stage_actor().expect("stage actor").actor_ref()
}

// StageActorRefSpec.scala:270-298 — the SumTestStage behaviour.
fn sum_behavior(state: SumState) -> StageActorReceive {
  StageActorReceive::new(move |cx, sender, message| {
    if let Some(Add(n)) = message.downcast_ref::<Add>() {
      *state.sum.lock().expect("sum") += n;
    } else if message.is::<CallInitStageActorRef>() {
      let reference = cx.get_stage_actor(sum_behavior(state.clone()))?;
      sender.tell(reference, self_ref(cx));
    } else if message.is::<ReportStageActorInterpreter>() {
      let parent = self_ref(cx).path().parent();
      let supervisor = cx.supervisor().expect("supervisor").actor_ref().path();
      sender.tell(StageActorLocation { stage_actor_parent: parent, supervisor }, self_ref(cx));
    } else if message.is::<BecomeStringEcho>() {
      cx.get_stage_actor(StageActorReceive::new(|cx, sender, message| {
        let text =
          message.downcast_ref::<i32>().map_or_else(|| message.payload_type_name().to_string(), ToString::to_string);
        sender.tell(text, self_ref(cx));
        Ok(())
      }))?;
    } else if message.is::<StopNow>() {
      try_success(&state.promise, *state.sum.lock().expect("sum"));
      cx.complete_stage();
    } else if let Some(AddAndTell(n)) = message.downcast_ref::<AddAndTell>() {
      let sum = {
        let mut sum = state.sum.lock().expect("sum");
        *sum += n;
        *sum
      };
      sender.tell(sum, self_ref(cx));
    } else {
      return Err(StreamError::from_message(format!("unexpected: {}", message.payload_type_name())));
    }
    Ok(())
  })
}

struct SumInHandler {
  state: SumState,
}

impl InHandler for SumInHandler {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<i32>(InletId::new(0))?;
    let sum = {
      let mut sum = self.state.sum.lock().expect("sum");
      *sum += element;
      *sum
    };
    try_success(&self.state.promise, sum);
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    try_success(&self.state.promise, *self.state.sum.lock().expect("sum"));
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.state.promise.lock().expect("promise").get_or_insert(Err(error.to_string()));
    cx.fail_stage(error);
    Ok(())
  }
}

// StageActorRefSpec.scala:260-314 — SumTestStage(probe).
struct SumTestStage {
  probe: ActorRef,
  state: SumState,
}

impl SinkStage for SumTestStage {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(vec![in_conn], vec![]);
    let state = self.state.clone();
    let probe = self.probe.clone();
    logic.set_pre_start(move |cx| {
      cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)?;
      let reference = cx.get_stage_actor(sum_behavior(state))?;
      probe.tell(reference, probe.no_sender());
      Ok(())
    });
    logic.set_in_handler(0, Box::new(SumInHandler { state: self.state.clone() }));
    Ok((logic, NotUsed))
  }
}

// StageActorRefSpec.scala:316-358 — EagerLocationStage(probe).
struct EagerLocationStage {
  probe: ActorRef,
  state: SumState,
}

impl SinkStage for EagerLocationStage {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(vec![in_conn], vec![]);
    let probe = self.probe.clone();
    logic.set_pre_start(move |cx| {
      let supervisor_path = cx.supervisor().expect("supervisor").actor_ref().path();
      let stage_ref = cx.get_eager_stage_actor(StageActorReceive::new(move |cx, sender, message| {
        if message.is::<ReportEagerStageActorInterpreter>() {
          let parent = self_ref(cx).path().parent();
          sender
            .tell(StageActorLocation { stage_actor_parent: parent, supervisor: supervisor_path.clone() }, self_ref(cx));
          Ok(())
        } else {
          Err(StreamError::from_message("unexpected message"))
        }
      }))?;
      cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)?;
      probe.tell(stage_ref, probe.no_sender());
      Ok(())
    });
    logic.set_in_handler(0, Box::new(SumInHandler { state: self.state.clone() }));
    Ok((logic, NotUsed))
  }
}

struct Fixture {
  _system: ActorSystem,
  test_actor: ActorProbe,
  source: ActorStreamProbe<i32, i32>,
  promise: Promise,
  stage_ref: ActorRef,
}

fn sum_stage(label: &str) -> Fixture {
  run_stage(label, |probe, state| Box::new(SumTestStage { probe, state }))
}

fn run_stage(label: &str, stage: impl FnOnce(ActorRef, SumState) -> Box<dyn SinkStage<Mat = NotUsed>>) -> Fixture {
  let (mut system, supervisor) = TestSystem::start(label);
  let mut test_actor = ActorProbe::new(&mut system);
  let promise: Promise = Arc::new(Mutex::new(None));
  let state = SumState { sum: Arc::new(Mutex::new(0)), promise: promise.clone() };
  let source =
    ActorStreamProbe::<i32, i32>::sink(&supervisor, stage(test_actor.reference(), state), &Attributes::none());
  let stage_ref = test_actor.expect_msg_type::<ActorRef>();
  Fixture { _system: system, test_actor, source, promise, stage_ref }
}

fn tell(target: &ActorRef, message: impl Any + Send + Sync, sender: &ActorProbe) {
  target.tell(message, sender.reference());
}

#[test]
fn receive_messages() {
  let mut f = sum_stage("StageActorRefSpec-receive");
  tell(&f.stage_ref, Add(1), &f.test_actor);
  tell(&f.stage_ref, Add(2), &f.test_actor);
  tell(&f.stage_ref, Add(3), &f.test_actor);
  tell(&f.stage_ref, StopNow, &f.test_actor);
  assert_eq!(future_value(&mut f.source, &f.promise), 6);
}

#[test]
fn be_able_to_be_replied_to() {
  let mut f = sum_stage("StageActorRefSpec-reply");
  tell(&f.stage_ref, AddAndTell(1), &f.test_actor);
  f.source.pump();
  f.test_actor.expect_msg(1_i32);
  assert_eq!(f.test_actor.last_sender(), f.stage_ref);
  let last_sender = f.test_actor.last_sender();
  tell(&last_sender, AddAndTell(9), &f.test_actor);
  f.source.pump();
  f.test_actor.expect_msg(10_i32);
  tell(&f.stage_ref, StopNow, &f.test_actor);
  assert_eq!(future_value(&mut f.source, &f.promise), 10);
}

#[test]
fn yield_the_same_self_ref_each_time() {
  let mut f = sum_stage("StageActorRefSpec-same-ref");
  tell(&f.stage_ref, CallInitStageActorRef, &f.test_actor);
  f.source.pump();
  let explicitly_obtained = f.test_actor.expect_msg_type::<ActorRef>();
  assert_eq!(f.stage_ref, explicitly_obtained);
  tell(&explicitly_obtained, AddAndTell(1), &f.test_actor);
  f.source.pump();
  f.test_actor.expect_msg(1_i32);
  let last_sender = f.test_actor.last_sender();
  tell(&last_sender, AddAndTell(2), &f.test_actor);
  f.source.pump();
  f.test_actor.expect_msg(3_i32);
  tell(&f.stage_ref, AddAndTell(3), &f.test_actor);
  f.source.pump();
  f.test_actor.expect_msg(6_i32);
  tell(&f.stage_ref, StopNow, &f.test_actor);
  assert_eq!(future_value(&mut f.source, &f.promise), 6);
}

#[test]
fn be_watchable() {
  let mut f = sum_stage("StageActorRefSpec-watchable");
  f.test_actor.watch(&f.stage_ref);
  tell(&f.stage_ref, AddAndTell(1), &f.test_actor);
  f.source.pump();
  f.test_actor.expect_msg(1_i32);
  f.source.expect_request().send_complete();
  assert_eq!(future_value(&mut f.source, &f.promise), 1);
  f.test_actor.expect_terminated(&f.stage_ref);
}

#[test]
fn be_able_to_become() {
  let mut f = sum_stage("StageActorRefSpec-become");
  f.test_actor.watch(&f.stage_ref);
  tell(&f.stage_ref, Add(1), &f.test_actor);
  tell(&f.stage_ref, BecomeStringEcho, &f.test_actor);
  tell(&f.stage_ref, 42_i32, &f.test_actor);
  f.source.pump();
  f.test_actor.expect_msg(String::from("42"));
  f.source.expect_request().send_complete();
  assert_eq!(future_value(&mut f.source, &f.promise), 1);
  f.test_actor.expect_terminated(&f.stage_ref);
}

#[test]
fn reply_terminated_when_terminated_stage_is_watched() {
  let mut f = sum_stage("StageActorRefSpec-watch-after-stop");
  f.test_actor.watch(&f.stage_ref);
  tell(&f.stage_ref, AddAndTell(1), &f.test_actor);
  f.source.pump();
  f.test_actor.expect_msg(1_i32);
  f.source.expect_request().send_complete();
  assert_eq!(future_value(&mut f.source, &f.promise), 1);
  f.test_actor.expect_terminated(&f.stage_ref);
  let mut p = ActorProbe::new(&mut f._system);
  p.watch(&f.stage_ref);
  p.expect_terminated(&f.stage_ref);
}

#[test]
fn be_un_watchable() {
  let mut f = sum_stage("StageActorRefSpec-unwatch");
  f.test_actor.watch(&f.stage_ref);
  f.test_actor.unwatch(&f.stage_ref);
  tell(&f.stage_ref, AddAndTell(1), &f.test_actor);
  f.source.pump();
  f.test_actor.expect_msg(1_i32);
  f.source.expect_request().send_complete();
  assert_eq!(future_value(&mut f.source, &f.promise), 1);
  f.test_actor.expect_no_message(TestTime::dilated(Duration::from_millis(100)));
}

#[test]
fn ignore_and_log_warnings_for_poison_pill_and_kill_messages() {
  let mut f = sum_stage("StageActorRefSpec-poison");
  tell(&f.stage_ref, AddAndTell(40), &f.test_actor);
  f.source.pump();
  f.test_actor.expect_msg(40_i32);
  let mut warnings = ActorProbe::new(&mut f._system);
  f._system.event_stream().subscribe(Some(warnings.reference()), EventClass::of::<Warning>());
  for control in [Message::new(PoisonPill), Message::new(Kill)] {
    let kind = control.payload_type_name().rsplit("::").next().unwrap_or_default().to_string();
    f.stage_ref.tell(control, f.test_actor.reference());
    let warning = warnings.expect_msg_type::<Warning>();
    let expected = format!(
      "{kind} message sent to StageActor({}) will be ignored, since it is not a real Actor.",
      f.stage_ref.path()
    );
    assert!(warning.message().is_some_and(|text| text.starts_with(&expected)), "{:?}", warning.message());
  }
  f.source.expect_request().send_next(2);
  assert_eq!(future_value(&mut f.source, &f.promise), 42);
}

#[test]
fn run_non_eager_stage_actor_messages_in_the_graph_interpreter() {
  let mut f = sum_stage("StageActorRefSpec-location");
  tell(&f.stage_ref, AddAndTell(1), &f.test_actor);
  f._system.run_until_idle();
  f.test_actor.expect_no_message(TestTime::dilated(Duration::from_millis(100)));
  f.source.pump();
  f.test_actor.expect_msg(1_i32);
  tell(&f.stage_ref, ReportStageActorInterpreter, &f.test_actor);
  f.source.pump();
  let location = f.test_actor.expect_msg_type::<StageActorLocation>();
  assert_eq!(location.stage_actor_parent, location.supervisor);
  tell(&f.stage_ref, StopNow, &f.test_actor);
  assert_eq!(future_value(&mut f.source, &f.promise), 1);
}

#[test]
fn keep_eagerly_materialized_stage_actors_usable_before_stream_demand() {
  let (_system, supervisor) = TestSystem::start("StageActorRefSpec-eager-source");
  let completion =
    CompletionMatcher::new(|message: &Message| message.is::<CompleteNow>().then_some(CompletionStrategy::Immediately));
  let source = ActorRefSource::<i32>::new(completion, FailureMatcher::empty(), 8, OverflowStrategy::Fail);
  let mut reference = None;
  let mut probe = ActorStreamProbe::<(), i32>::source(&supervisor, |out| {
    let (logic, actor) = source.try_create_logic(out, &Attributes::none(), &supervisor).expect("register source");
    reference = Some(actor);
    logic
  });
  let actor = reference.expect("materialized ActorRef");
  actor.tell(1_i32, actor.no_sender());
  probe.request(1).expect_next(1);
  actor.tell(CompleteNow, actor.no_sender());
  probe.expect_complete();
}

#[test]
fn keep_eagerly_materialized_stage_actors_attached_to_the_stream_supervisor() {
  let mut f =
    run_stage("StageActorRefSpec-eager-location", |probe, state| Box::new(EagerLocationStage { probe, state }));
  tell(&f.stage_ref, ReportEagerStageActorInterpreter, &f.test_actor);
  f.source.pump();
  let location = f.test_actor.expect_msg_type::<StageActorLocation>();
  assert_eq!(location.stage_actor_parent, location.supervisor);
  f.source.expect_request().send_complete();
  assert_eq!(future_value(&mut f.source, &f.promise), 0);
}
