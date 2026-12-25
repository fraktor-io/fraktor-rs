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

//! A calling-thread child made by a suspended parent inherits its suspends
//! before it handles a message, as Pekko's `makeChild` suspends the child
//! before `actor.start()` (`dungeon/Children.scala:339-349`, #259). The
//! model is `noReceiveUnderAFailedParent` in
//! `crates/actor/kernel/specs/impl/actor_termination_impl.qnt`, negative control
//! `NoSuspendInheritance`.

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;

use fraktor_actor_kernel::kernel::actor::supervision;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
type Log = Arc<Mutex<Vec<&'static str>>>;

/// Tells itself a message as it starts and logs each message it handles.
struct Child {
  log: Log,
}

impl Actor for Child {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.self_ref().tell("hello", context.self_ref());
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.log.lock().unwrap().push("the child handles a message");
    Ok(())
  }
}

/// Fails on its first message and makes a calling-thread child while it
/// restarts.
struct Parent {
  log: Log,
}

impl Actor for Parent {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    panic!("the parent fails on purpose");
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    let log = Arc::clone(&self.log);
    let props = Props::new(move || Child { log: Arc::clone(&log) }).with_dispatcher(CALLING_THREAD_DISPATCHER_ID);
    context.actor_of(props, "child").expect("the child starts");
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.log.lock().unwrap().push("the parent has restarted");
    Ok(())
  }
}

#[test]
fn a_calling_thread_child_of_a_restarting_parent_handles_nothing_before_the_restart_ends() {
  let mut spec = FraktorSpec::new("CallingThreadChildSuspendTest");
  let log: Log = Arc::new(Mutex::new(Vec::new()));
  let parent = spec.system_mut().actor_of(Props::new({
    let log = Arc::clone(&log);
    move || Parent { log: Arc::clone(&log) }
  }));
  spec.system_mut().run_until_idle();

  parent.tell("fail", parent.clone());
  spec.system_mut().run_until_idle();

  let log = log.lock().unwrap().clone();
  assert_eq!(log.first().copied(), Some("the parent has restarted"), "{log:?}");
  spec.terminate();
}
