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

//! Registration of stage references on a live actor cell, raced with the real stop of its owner
//! (#1898).
//!
//! The registration is refused once the owner's termination has begun, through any executor and
//! through an old reference to a name created again, and every reference registered before is
//! ended exactly once.

extern crate fraktor_actor;

#[allow(dead_code, reason = "the actor interop tests share these helpers, and each test uses a part of them")]
mod support {
  mod actor_probe;
  mod test_system;
  mod test_time;
  pub(crate) use actor_probe::ActorProbe;
  pub(crate) use test_system::TestSystem;
  pub(crate) use test_time::TestTime;
}

use std::{
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::{self, Receiver, Sender},
    Arc, Mutex,
  },
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};
use fraktor_stream_kernel::kernel::{
  actor_interop::{ActorRefBackpressureSource, ActorRefSource, CompletionMatcher, FailureMatcher},
  attributes::Attributes,
  error::{MaterializerError, StreamError},
  materializer::StreamMaterializer,
  operators::OverflowStrategy,
  shape::InletId,
  stage::{InHandler, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
  traversal::{MatValue, Traversal, TraversalBuilder},
};

use support::{ActorProbe, TestSystem, TestTime};

fn create_source(
  backpressure: bool,
  outlet: usize,
  attributes: &Attributes,
  supervisor: &StreamSupervisor,
) -> Result<(StageLogic, ActorRef), StreamError> {
  if backpressure {
    ActorRefBackpressureSource::<i32>::new(None, Message::new(42), CompletionMatcher::empty(), FailureMatcher::empty())
      .create_logic(outlet, attributes, supervisor)
  } else {
    ActorRefSource::<i32>::new(CompletionMatcher::empty(), FailureMatcher::empty(), 2, OverflowStrategy::Fail)
      .try_create_logic(outlet, attributes, supervisor)
  }
}

struct Ignore;

impl InHandler for Ignore {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.grab::<i32>(InletId::new(0))?;
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  }
}

/// A traversal whose first module is `source`, wired to a sink, with the materialized value of the source.
fn closed(
  source: impl Fn(usize, &Attributes) -> Result<(StageLogic, ActorRef), StreamError> + Send + Sync + 'static,
) -> Traversal {
  let mut builder = TraversalBuilder::atomic(1, 0, 1, move |_, outs, cx| {
    source(outs[0], cx.inherited()).map(|(logic, reference)| (logic, MatValue::new(reference)))
  });
  builder.push_atomic(2, 1, 0, |ins, outs, _| {
    let mut logic = StageLogic::new(ins, outs);
    logic.set_in_handler(0, Box::new(Ignore));
    logic.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    Ok((logic, MatValue::not_used()))
  });
  builder.wire_out(0, 0).unwrap();
  builder.add_keep_left();
  builder.complete().unwrap();
  builder.build_traversal().unwrap()
}

#[test]
fn stop_first_refuses_registration_for_both_sources() {
  for backpressure in [false, true] {
    let (mut system, supervisor) = TestSystem::start("StopsBeforeRegistration");
    let mut stopped = ActorProbe::new(&mut system);
    let actor = supervisor.actor_ref().clone();
    stopped.watch(&actor);
    system.stop(&actor);
    stopped.expect_terminated(&actor);

    let registered = Arc::new(AtomicUsize::new(0));
    let attempts = Arc::new(AtomicUsize::new(0));
    let records = registered.clone();
    let entered = attempts.clone();
    let traversal = closed(move |outlet, attributes| {
      entered.fetch_add(1, Ordering::SeqCst);
      let result = create_source(backpressure, outlet, attributes, &supervisor)?;
      records.fetch_add(1, Ordering::SeqCst);
      Ok(result)
    });

    // A materializer whose own supervisor runs must still reject through the real registration.
    let (_running, independent) = TestSystem::start("IndependentMaterializer");
    let result = StreamMaterializer::defaults().with_supervisor(&independent).materialize_traversal(&traversal);
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_eq!(registered.load(Ordering::SeqCst), 0);
    let error = result.expect_err("the stopped owner cannot register a stage");
    assert_eq!(error.downcast_ref(), Some(&MaterializerError::ShutDown), "backpressure={backpressure}");
  }
}

#[test]
fn registration_first_reclaims_once_at_supervisor_stop_for_both_sources() {
  for backpressure in [false, true] {
    let (mut system, supervisor) = TestSystem::start("RegisteredBeforeStop");
    let mut stopped = ActorProbe::new(&mut system);
    let actor = supervisor.actor_ref().clone();
    let bound = StreamMaterializer::defaults().with_supervisor(&supervisor);
    let traversal = closed(move |outlet, attributes| create_source(backpressure, outlet, attributes, &supervisor));
    let reference = bound.materialize_traversal(&traversal).unwrap().downcast::<ActorRef>().unwrap();
    stopped.watch(&reference);
    assert!(!reference.is_terminated());
    system.stop(&actor);
    stopped.expect_terminated(&reference);
    assert!(reference.is_terminated());
    stopped.expect_no_message(Duration::ZERO);
  }
}

#[test]
fn real_stop_during_materialize_returns_error_and_reclaims_for_both_sources() {
  for backpressure in [false, true] {
    let (mut system, supervisor) = TestSystem::start("RealStopDuringTraversal");
    let mut ref_stopped = ActorProbe::new(&mut system);
    let watcher = ref_stopped.reference();
    let weak = system.downgrade();
    let supervisor_stopped = ActorProbe::new(&mut system);
    let actor = supervisor.actor_ref().clone();
    supervisor_stopped.watch(&actor);
    let bound = StreamMaterializer::defaults().with_supervisor(&supervisor);
    let system = Mutex::new(system);
    let supervisor_stopped = Mutex::new(supervisor_stopped);
    let observed = Arc::new(Mutex::new(None::<ActorRef>));
    let captured = observed.clone();
    let traversal = closed(move |outlet, attributes| {
      let (logic, reference) = create_source(backpressure, outlet, attributes, &supervisor)?;
      weak.watch(&watcher, &reference);
      *captured.lock().unwrap() = Some(reference.clone());
      system.lock().unwrap().stop(&actor);
      supervisor_stopped.lock().unwrap().expect_terminated(&actor);
      Ok((logic, reference))
    });
    let failure = bound.materialize_traversal(&traversal).expect_err("the supervisor stopped");
    assert_eq!(failure.downcast_ref(), Some(&MaterializerError::ShutDownDuringMaterialization));
    let registered = observed.lock().unwrap().clone().expect("the stage registered");
    ref_stopped.expect_terminated(&registered);
    assert!(registered.is_terminated());
    ref_stopped.expect_no_message(Duration::ZERO);
  }
}

struct PausedPostStop {
  entered: Sender<()>,
  resume: Arc<Mutex<Receiver<()>>>,
}

impl Actor for PausedPostStop {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.entered.send(()).unwrap();
    self.resume.lock().unwrap().recv_timeout(TestTime::dilated(Duration::from_secs(3))).unwrap();
    Ok(())
  }
}

// Pekko's cell takes function references until `finishTerminate` runs `stopFunctionRefs` after
// `postStop` (`FaultHandling.scala:247-260`, `Children.scala:81-95,115-120`): a reference added
// during `postStop` ends with the earlier one, each once, and the closed table refuses later ones.
#[test]
fn real_terminate_accepts_registration_until_function_refs_stop_and_reclaims_each_once() {
  let (mut system, _) = TestSystem::start("ClosesAfterPostStop");
  let (entered, paused) = mpsc::channel();
  let (resume, wait_resume) = mpsc::channel();
  let wait_resume = Arc::new(Mutex::new(wait_resume));
  let parent =
    system.actor_of(Props::new(move || PausedPostStop { entered: entered.clone(), resume: wait_resume.clone() }));
  system.run_until_idle();
  let weak = system.downgrade();
  let registered = weak.try_add_function_ref(&parent, "prior", |_, _| {}).unwrap().as_actor_ref();
  let mut watcher = ActorProbe::new(&mut system);
  watcher.watch(&registered);
  let stopping_parent = parent.clone();
  let stop = thread::spawn(move || {
    system.stop(&stopping_parent);
    system.run_until_idle();
    system
  });
  paused.recv_timeout(TestTime::dilated(Duration::from_secs(3))).unwrap();

  let during = weak.try_add_function_ref(&parent, "during", |_, _| {}).map(|reference| reference.as_actor_ref());
  let ended_in_post_stop = registered.is_terminated() || during.as_ref().is_ok_and(ActorRef::is_terminated);
  resume.send(()).unwrap();
  let _system = stop.join().unwrap();
  let during = during.expect("a cell in postStop still takes a function reference");
  assert!(!ended_in_post_stop, "references end only when the owner stops its function references");
  assert!(during.is_terminated(), "the reference added during postStop ends with the owner");
  watcher.expect_terminated(&registered);
  watcher.expect_no_message(Duration::ZERO);
  assert!(
    weak.try_add_function_ref(&parent, "after", |_, _| {}).is_err(),
    "the closed table refuses a reference, which this port reports instead of leaking it"
  );
}

#[test]
fn caller_executor_cannot_use_an_old_same_named_parent_to_register() {
  let (mut owner, _) = TestSystem::start("OwnerRefRegistration");
  let (mut foreign, _) = TestSystem::start("CallerRefRegistration");
  let mut watch = ActorProbe::new(&mut foreign);
  let caller = foreign.downgrade();
  let old = owner.actor_of_named(Props::empty(), "same").unwrap();
  owner.run_until_idle();
  watch.watch(&old);
  let old_child = caller.try_add_function_ref(&old, "old-ref", |_, _| {}).expect("use the parent's executor");
  let old_ref = old_child.as_actor_ref();
  assert_eq!(owner.resolve_actor_ref(&old_ref.path()), old_ref);
  assert_ne!(foreign.resolve_actor_ref(&old_ref.path()), old_ref);
  watch.watch(&old_ref);
  owner.stop(&old);
  owner.run_until_idle();
  watch.expect_terminated(&old_ref);
  watch.expect_terminated(&old);

  let current = owner.actor_of_named(Props::empty(), "same").unwrap();
  owner.run_until_idle();
  assert_eq!(old.path(), current.path());
  assert_ne!(old, current);
  assert!(caller.try_add_function_ref(&old, "stale", |_, _| {}).is_err());
  let child = caller.try_add_function_ref(&current, "current", |_, _| {}).expect("the replacement is live");
  let reference = child.as_actor_ref();
  watch.watch(&reference);
  caller.remove_function_ref(&current, &child);
  caller.remove_function_ref(&current, &child);
  watch.expect_terminated(&reference);
  watch.expect_no_message(Duration::ZERO);
  assert!(reference.is_terminated());
}

#[test]
fn system_termination_closes_registration_and_reclaims_once() {
  let (mut owner, _) = TestSystem::start("EndsWithSystem");
  let (mut foreign, _) = TestSystem::start("ExternalStopWatch");
  let mut watch = ActorProbe::new(&mut foreign);
  let caller = foreign.downgrade();
  let owner_ref = owner.downgrade();
  let parent = owner.actor_of_named(Props::empty(), "parent").unwrap();
  owner.run_until_idle();
  let registered = caller.try_add_function_ref(&parent, "before", |_, _| {}).unwrap();
  let reference = registered.as_actor_ref();
  watch.watch(&reference);
  owner.run_until_idle();
  let completion = owner.terminate_and_run();
  assert!(owner.is_terminated(), "the owner ended");
  assert!(reference.is_terminated(), "system termination closes the registered reference");
  watch.expect_terminated(&reference);
  assert!(caller.try_add_function_ref(&parent, "ended", |_, _| {}).is_err());
  drop(completion);
  drop(owner);
  assert!(caller.try_add_function_ref(&parent, "gone", |_, _| {}).is_err());
  assert!(owner_ref.try_add_function_ref(&parent, "caller-gone", |_, _| {}).is_err());
  caller.remove_function_ref(&parent, &registered);
  watch.expect_no_message(Duration::ZERO);
}
