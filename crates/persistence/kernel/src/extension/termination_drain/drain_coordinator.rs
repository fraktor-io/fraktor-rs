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
    actor_ref::ActorRef,
    supervision::ActorError,
    system_guardian::{TerminationHook, TerminationHookDone},
    Actor, ActorContext, Terminated,
  },
  message::Message,
  sync::Arc,
};

use super::{plugin_registry::Started, DrainAcceptedCalls, DrainAcceptedCallsDone, PluginStart};

pub(super) struct DrainCoordinator {
  started: Started,
  waiting: Vec<(Arc<PluginStart>, ActorRef)>,
}

impl DrainCoordinator {
  pub(super) const fn new(started: Started) -> Self {
    Self { started, waiting: Vec::new() }
  }

  fn finished(&mut self, context: &mut ActorContext<'_>, actor: &ActorRef) {
    context.unwatch(actor);
    self.waiting.retain(|(slot, _)| &slot.actor != actor);
    self.notify_if_done(context);
  }

  fn notify_if_done(&self, context: &mut ActorContext<'_>) {
    if self.waiting.is_empty() {
      context.tell(&context.parent(), TerminationHookDone);
    }
  }

  fn stopped(&mut self, context: &mut ActorContext<'_>, actor: &ActorRef) {
    let Some((slot, _)) = self.waiting.iter().find(|(slot, _)| &slot.actor == actor) else {
      return;
    };
    // No incarnation is left to claim a failed save, also when the last one never got to `post_stop`.
    slot.failed_saves().stop();
    // A failed start may never bind a tracker. A stopped backend can still
    // have detached storage work that must release its own admission.
    if let Some(tracker) = slot.tracker() {
      tracker.drain();
    } else {
      self.finished(context, actor);
    }
  }

  fn begin(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let Some(started) = self.started.lend().expect("permanent registry").borrow_mut().take() else {
      return Ok(());
    };
    for slot in started {
      context.watch(&slot.actor)?;
      let reply = DrainAcceptedCalls::send(context, &slot);
      self.waiting.push((slot, reply));
    }
    self.notify_if_done(context);
    Ok(())
  }
}

impl Actor for DrainCoordinator {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<TerminationHook>() {
      self.begin(context)?;
    } else if message.is::<DrainAcceptedCalls>() {
      let actor = context.sender();
      if let Some((_, reply)) = self.waiting.iter().find(|(slot, _)| slot.actor == actor) {
        DrainAcceptedCalls::retry(context, &actor, reply)?;
      }
    } else if message.is::<DrainAcceptedCallsDone>() {
      self.finished(context, &context.sender());
    } else if let Some(stopped) = message.downcast_ref::<Terminated>() {
      self.stopped(context, stopped.target());
    } else {
      context.unhandled(message);
    }
    Ok(())
  }
}
