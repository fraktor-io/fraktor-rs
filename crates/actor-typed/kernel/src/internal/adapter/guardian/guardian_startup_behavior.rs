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

//! The behavior of a guardian whose system is starting up.

use alloc::{boxed::Box, collections::VecDeque, sync::Arc};
use core::{any::Any, iter};

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, drop_one_by_one::DropOneByOne};

use crate::{
  behavior::{Behavior, Behaviors, ExtensibleBehavior, Signal},
  context::ActorContext,
  internal::{
    adapter::guardian::{GuardianStart, GuardianStopInterceptor},
    supervision::StashedInput,
  },
  stash::{StashBuffer, StashOverflowError},
};

/// Holds back the messages for the guardian, and the behavior the user gave
/// it, until [`GuardianStart`] says that the system has started.
///
/// Mirrors `GuardianStartupBehavior` (`GuardianStartupBehavior.scala:24-55`).
/// The cell of the guardian runs from the start of the system on. So a guardian
/// whose system fails to start stops like any other actor, and the behavior of
/// the user has seen nothing of it.
pub(crate) struct GuardianStartupBehavior<T: 'static> {
  guardian: Behavior<T>,
  early: StashBuffer<StashedInput<T>>,
}

impl<T: Send + 'static> GuardianStartupBehavior<T> {
  const STASH_CAPACITY: usize = 1000;

  /// Returns the behavior that waits for the start of the system, and then
  /// goes on as `guardian`.
  pub(crate) fn waiting_for_start(guardian: Behavior<T>) -> Behavior<T> {
    let early = StashBuffer::new(Self::STASH_CAPACITY);
    Behavior::from_extensible(Arc::new(Self { guardian, early }))
  }

  fn is_start(message: &T) -> bool {
    let boxed = (message as &dyn Any).downcast_ref::<Box<dyn Any + Send>>();
    boxed.is_some_and(|message| message.is::<GuardianStart>())
  }

  fn hold_back(&self, input: StashedInput<T>) -> Result<Behavior<T>, ActorError> {
    match self.early.try_stash(input) {
      | Ok(()) => Ok(Behaviors::same()),
      | Err(_) => Err(ActorError::from(StashOverflowError::with_message(
        "Guardian Behavior did not receive start and buffer is full.",
      ))),
    }
  }

  fn start(&self, ctx: &mut dyn ActorContext<T>) -> Result<Behavior<T>, ActorError> {
    // The behavior of the user may panic as it starts, with these messages still here.
    let mut early = DropOneByOne(VecDeque::new());
    early.extend(iter::from_fn(|| self.early.take_head()));
    let started = Behaviors::intercept(GuardianStopInterceptor::new, self.guardian.clone()).start(ctx)?;
    StashedInput::unstash_all(ctx, started, &mut early)
  }
}

impl<T: Send + 'static> ExtensibleBehavior<T> for GuardianStartupBehavior<T> {
  fn receive(&self, ctx: &mut dyn ActorContext<T>, message: T) -> Result<Behavior<T>, ActorError> {
    if Self::is_start(&message) {
      self.start(ctx)
    } else {
      self.hold_back(StashedInput::Message(message))
    }
  }

  fn receive_any(
    &self,
    ctx: &mut dyn ActorContext<T>,
    message: Box<dyn Any + Send>,
  ) -> Result<Behavior<T>, ActorError> {
    if message.is::<GuardianStart>() {
      return self.start(ctx);
    }
    self.hold_back(match message.downcast::<T>() {
      | Ok(message) => StashedInput::Message(*message),
      | Err(message) => StashedInput::Bypassed(message),
    })
  }

  fn receive_signal(&self, _ctx: &mut dyn ActorContext<T>, signal: &Signal) -> Result<Behavior<T>, ActorError> {
    match signal {
      | Signal::MessageAdaptionFailure(failure) => Err(failure.exception().clone()),
      | _ => Ok(Behaviors::unhandled()),
    }
  }
}
