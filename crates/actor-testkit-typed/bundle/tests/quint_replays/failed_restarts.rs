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

//! A Classic actor whose child fails, and then fails at each of its next two restarts (#3944).
//!
//! The cause of the last failure has the value of each restart and the one of the first failure,
//! all of them side by side in one chain, as `PostRestartException.originalCause` nests them
//! (`actor/src/main/scala/org/apache/pekko/actor/Actor.scala:247-252`).

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, Directive, FailureCause, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;

/// The failures of the child: the first one, and one for each restart.
pub(crate) const FAILURES: u32 = 3;

/// A child that fails at each chance.
struct Failing(Arc<dyn Fn() -> ActorError + Send + Sync>);

impl Actor for Failing {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Err((self.0)())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    Err((self.0)())
  }
}

/// The parent of the failing child, which keeps the cause of the last failure in `kept`.
#[derive(Clone)]
pub(crate) struct FailedRestarts {
  child: Props,
  /// What the parent decides after the last failure.
  last: Directive,
  kept: Arc<Mutex<Option<FailureCause>>>,
}

impl FailedRestarts {
  /// Lets a child fail with the errors that `raise` makes.
  pub(crate) fn new(raise: impl Fn() -> ActorError + Send + Sync + 'static, last: Directive) -> Self {
    let raise: Arc<dyn Fn() -> ActorError + Send + Sync> = Arc::new(raise);
    Self { child: Props::new(move || Failing(Arc::clone(&raise))), last, kept: Arc::default() }
  }

  pub(crate) fn props(&self) -> Props {
    let parent = self.clone();
    Props::new(move || parent.clone())
  }

  /// Hands over the cause of the last failure.
  pub(crate) fn take(&self) -> FailureCause {
    self.kept.lock().expect("no panic holds the cause").take().expect("each restart has failed")
  }
}

impl Actor for FailedRestarts {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let child = context.actor_of(self.child.clone(), "failing")?;
    child.tell(Message::new(()), child.no_sender());
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let (last, kept) = (self.last, Arc::clone(&self.kept));
    SupervisorStrategy::one_for_one(FAILURES).with_decider(move |_, cause| {
      let first = cause.original_cause().and_then(|before| before.original_cause());
      if first.is_none() {
        return Directive::Restart;
      }
      kept.lock().expect("no panic holds the cause").replace(cause.clone());
      last
    })
  }
}
