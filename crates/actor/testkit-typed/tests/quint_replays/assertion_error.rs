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

//! A classic actor that fails with a cause that is not an `Exception`.
//!
//! The kernel raises such a cause where Pekko's `faultRecreate` asserts that
//! the mailbox is suspended (`dungeon/FaultHandling.scala:113`). The actor gets
//! there with two children: it restarts the first one, fails while it handles
//! the end of the second one, and keeps the first one through its own restart.
//! That restart reaches the first child while it is not suspended. The actor
//! escalates the assertion error, as its own `defaultDecider` does not match it
//! (`actor/FaultHandling.scala:218-223`, `:371`).

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    supervision::{ActorError, FailureCause, SupervisorStrategy},
    Actor, ActorContext, Props,
  },
  message::Message,
};
use fraktor_testkit_typed::TestException;

struct Fail;

struct Stop;

/// Fails on `Fail`, and stops `second` once it has restarted.
struct First {
  second: ActorRef,
}

impl Actor for First {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Fail>() {
      return Err(ActorError::from(TestException::new("first")));
    }
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.second.tell(Message::new(Stop), self.second.no_sender());
    Ok(())
  }
}

struct Second;

impl Actor for Second {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Stop>() {
      context.stop(&context.self_ref());
    }
    Ok(())
  }
}

/// Makes its parent fail with an assertion error, if that one restarts it
/// after an exception and escalates what `defaultDecider` does not match.
pub(crate) struct AssertionErrorSource;

impl AssertionErrorSource {
  pub(crate) fn props() -> Props {
    Props::new(|| Self)
  }
}

impl Actor for AssertionErrorSource {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let second = context.actor_of(Props::new(|| Second), "second")?;
    let first = context.actor_of(Props::new(move || First { second: second.clone() }), "first")?;
    first.tell(Message::new(Fail), first.no_sender());
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  /// Keeps the children.
  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::default_strategy().with_child_terminated(|_, child, _| {
      assert!(child.path().name() != "second", "{}", TestException::new("the end of the second child"));
    })
  }
}
