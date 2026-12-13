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

//! A child-terminated hook that stops a calling-thread actor runs that
//! actor's end, and its calling-thread parent's own hook, on this thread
//! (#259). The inner hook must not clear what the outer one recorded: a
//! refused child creation in the outer hook still fails it with
//! `handleChildTerminated failed`, as Pekko's `handleChildTerminated`
//! does (`dungeon/FaultHandling.scala:327-351`).

use core::any::Any;
use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, PoisonPill, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const HOOK_FAILED_MESSAGE: &str = "handleChildTerminated failed";

type Slot = Arc<Mutex<Option<ActorRef>>>;

#[derive(Default)]
struct Errors {
  sources: Mutex<Vec<(String, String)>>,
}

impl EventSink for Errors {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error {
      self
        .sources
        .lock()
        .unwrap()
        .push((event.log_source().to_string(), event.message().expect("the event carries a message").to_string()));
    }
  }

  fn into_any(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
    self
  }
}

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// A calling-thread parent with a child-terminated hook of its own, and a
/// calling-thread child.
struct Inner {
  child: Slot,
}

impl Actor for Inner {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let child = context
      .actor_of(Props::new(|| Idle).with_dispatcher(CALLING_THREAD_DISPATCHER_ID), "c")
      .expect("the inner child starts");
    *self.child.lock().unwrap() = Some(child);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::default_strategy().with_child_terminated(|_context, _child, _siblings| {})
  }
}

/// A parent whose hook, while it stops, tries to start a child (refused)
/// and then stops the inner calling-thread child.
struct Outer {
  inner_child: Slot,
}

impl Actor for Outer {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.actor_of(Props::new(|| Idle), "w").expect("the worker starts");
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let inner_child = Arc::clone(&self.inner_child);
    SupervisorStrategy::default_strategy().with_child_terminated(move |context, _child, _siblings| {
      assert!(context.actor_of(Props::new(|| Idle), "late").is_err(), "a stopping parent starts no child");
      if let Some(child) = inner_child.lock().unwrap().clone() {
        child.tell(PoisonPill, context.self_ref());
      }
    })
  }
}

#[test]
fn an_inner_hook_on_this_thread_keeps_the_refusal_of_the_outer_hook() {
  let mut spec = FraktorSpec::new("CallingThreadNestedHookTest");
  let errors = Arc::new(Errors::default());
  spec.system_mut().set_event_sink(Arc::clone(&errors) as Arc<dyn EventSink>);
  let inner_child: Slot = Arc::new(Mutex::new(None));
  spec.system_mut().actor_of(
    Props::new({
      let inner_child = Arc::clone(&inner_child);
      move || Inner { child: Arc::clone(&inner_child) }
    })
    .with_dispatcher(CALLING_THREAD_DISPATCHER_ID),
  );
  let outer = spec.system_mut().actor_of(Props::new({
    let inner_child = Arc::clone(&inner_child);
    move || Outer { inner_child: Arc::clone(&inner_child) }
  }));
  spec.system_mut().run_until_idle();
  assert!(inner_child.lock().unwrap().is_some(), "the inner child started");

  outer.tell(PoisonPill, spec.system().dead_letters());
  spec.system_mut().run_until_idle();

  let outer_path = outer.path().to_string();
  let failed = errors
    .sources
    .lock()
    .unwrap()
    .iter()
    .filter(|(source, message)| *source == outer_path && message == HOOK_FAILED_MESSAGE)
    .count();
  assert_eq!(failed, 1, "the outer hook's refused creation was not reported: {:?}", errors.sources.lock().unwrap());
  spec.terminate();
}
