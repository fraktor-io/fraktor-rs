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

//! System guardian hook between the end of /user and the end of /system.

use alloc::vec::Vec;

use fraktor_actor_kernel::kernel::{
  actor::{
    supervision::ActorError,
    system_guardian::{TerminationHook, TerminationHookDone},
    Actor, ActorContext, Terminated,
  },
  message::Message,
};

use super::{plugin_registry::Started, CallDrainTracker, DrainAcceptedCalls, DrainAcceptedCallsDone};

pub(super) struct DrainCoordinator {
  started: Started,
  waiting: Vec<CallDrainTracker>,
}

impl DrainCoordinator {
  pub(super) const fn new(started: Started) -> Self {
    Self { started, waiting: Vec::new() }
  }
}

impl Actor for DrainCoordinator {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<TerminationHook>() {
      let Some(started) = self.started.lend().expect("permanent registry").borrow_mut().take() else {
        return Ok(());
      };
      self.waiting = started;
      for tracker in &self.waiting {
        context.watch(&tracker.plugin)?;
        context.tell(&tracker.plugin, DrainAcceptedCalls);
      }
    } else if message.is::<DrainAcceptedCallsDone>() {
      let sender = context.sender();
      context.unwatch(&sender);
      self.waiting.retain(|tracker| tracker.plugin != sender);
    } else if let Some(stopped) = message.downcast_ref::<Terminated>() {
      if let Some(tracker) = self.waiting.iter().find(|tracker| &tracker.plugin == stopped.target()) {
        tracker.drain();
      }
      return Ok(());
    } else {
      context.unhandled(message);
      return Ok(());
    }
    if self.waiting.is_empty() {
      context.tell(&context.parent(), TerminationHookDone);
    }
    Ok(())
  }
}
