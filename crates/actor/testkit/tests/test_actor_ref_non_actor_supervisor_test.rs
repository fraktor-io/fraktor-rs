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

//! Verifies `TestActorRef` behavior when given a supervisor that is not an
//! actor (`TestActorRef.scala:49-53`, `ActorRef.scala:875-883`, #2623).

use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc, Mutex,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    logging::{Error as LogError, LogEvent},
    supervision::ActorError,
    Actor, ActorContext, Props, Terminated,
  },
  event::EventClass,
  message::Message,
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_actor_ref::TestActorRef};

struct CountingFailActor {
  seen: Arc<AtomicUsize>,
}

impl Actor for CountingFailActor {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&str>() == Some(&"fail") {
      return Err(ActorError::message("boom"));
    }
    self.seen.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

#[test]
fn non_actor_supervisor_logs_error_ignores_failure_and_notifies_function_ref_on_stop() {
  let mut spec = FraktorSpec::new("TestActorRefNonActorSupervisor");
  let errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
  let errors_writer = Arc::clone(&errors);
  let log_watcher = spec.system_mut().function_ref("error-log-watcher", move |_: Option<&ActorRef>, msg: Message| {
    if let Some(err) = msg.downcast_ref::<LogError>() {
      if let Some(text) = err.message() {
        errors_writer.lock().expect("errors lock").push(text.to_string());
      }
    }
  });
  assert!(spec.system().event_stream().subscribe(Some(log_watcher), EventClass::of::<LogError>()));

  let terminated: Arc<Mutex<Vec<ActorRef>>> = Arc::new(Mutex::new(Vec::new()));
  let terminated_writer = Arc::clone(&terminated);
  let func_supervisor =
    spec.system_mut().function_ref("non-actor-supervisor", move |_: Option<&ActorRef>, msg: Message| {
      if let Some(t) = msg.downcast_ref::<Terminated>() {
        terminated_writer.lock().expect("terminated lock").push(t.target().clone());
      }
    });

  let seen = Arc::new(AtomicUsize::new(0));
  let seen_for_actor = Arc::clone(&seen);
  let child = TestActorRef::from_props_with_supervisor_and_name(
    spec.system_mut(),
    Props::new(move || CountingFailActor { seen: Arc::clone(&seen_for_actor) }),
    &func_supervisor,
    "child",
  )
  .expect("TestActorRef starts below a non-actor supervisor");

  assert_eq!(child.actor_ref().path(), func_supervisor.path().with_child("child"));
  assert!(
    errors
      .lock()
      .expect("errors lock")
      .iter()
      .any(|text| text.contains("trying to attach child child to unknown type of supervisor")
        && text.contains("this is not going to end well")),
    "expected Pekko error log, got: {:?}",
    *errors.lock().expect("errors lock")
  );

  child.tell("ok", spec.test_actor());
  spec.system_mut().run_until_idle();
  assert_eq!(seen.load(Ordering::SeqCst), 1);

  child.tell("fail", spec.test_actor());
  child.tell("after-fail", spec.test_actor());
  spec.system_mut().run_until_idle();
  assert!(!child.is_terminated(), "non-actor supervisor does not stop the failed child");
  assert_eq!(seen.load(Ordering::SeqCst), 1, "failed child stays suspended and processes no further messages");

  let child_ref = child.actor_ref();
  spec.system_mut().stop(&child_ref);
  spec.system_mut().run_until_idle();
  assert!(child.is_terminated());
  assert_eq!(*terminated.lock().expect("terminated lock"), vec![child_ref]);

  let dead_letters = spec.system().dead_letters();
  let dl_child = TestActorRef::from_props_with_supervisor_and_name(
    spec.system_mut(),
    Props::empty(),
    &dead_letters,
    "under-dead-letters",
  )
  .expect("TestActorRef starts below dead_letters");
  assert_eq!(dl_child.actor_ref().path(), dead_letters.path().with_child("under-dead-letters"));
  spec.system_mut().stop(&dl_child.actor_ref());

  let ended = TestActorRef::from_props(spec.system_mut(), Props::empty());
  let ended_ref = ended.actor_ref();
  spec.system_mut().stop(&ended_ref);
  spec.system_mut().run_until_idle();
  let refused =
    TestActorRef::from_props_with_supervisor_and_name(spec.system_mut(), Props::empty(), &ended_ref, "after-end");
  assert!(refused.is_err(), "an ended actor must still be refused as a supervisor");

  spec.terminate();
}
