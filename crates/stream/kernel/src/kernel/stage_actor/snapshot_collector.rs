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

//! Collector of the snapshots of the stream actors of one supervisor
//! (`SnapshotCollector`, `ActorMaterializerImpl.scala:262-310`).

use alloc::{format, vec::Vec};
use core::{mem, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext, Terminated},
  message::Message,
  pattern::StatusReply,
};

use super::StreamSupervisorReply;
use crate::kernel::{fusing::SnapshotRequest, materializer::StreamSnapshot};

struct SnapshotTimeout;

/// Asks each stream actor for its snapshot and answers one question of the supervisor with all of
/// them. A stream actor that stops first is left out; one that neither answers nor stops within
/// the timeout fails the question.
pub(crate) struct SnapshotCollector {
  left_to_respond: Vec<ActorRef>,
  collected: Vec<StreamSnapshot>,
  timeout: Duration,
  reply_to: ActorRef,
}

impl SnapshotCollector {
  pub(crate) const fn new(stream_actors: Vec<ActorRef>, timeout: Duration, reply_to: ActorRef) -> Self {
    Self { left_to_respond: stream_actors, collected: Vec::new(), timeout, reply_to }
  }

  fn forget(&mut self, stream_actor: &ActorRef) {
    self.left_to_respond.retain(|left| left != stream_actor);
  }

  fn complete_if_done(&mut self, context: &mut ActorContext<'_>) {
    if self.left_to_respond.is_empty() {
      // The newest answer comes first, as Pekko prepends it (`:292`).
      let mut collected = mem::take(&mut self.collected);
      collected.reverse();
      self.finish(StatusReply::success(Message::new(StreamSupervisorReply::ChildrenSnapshots(collected))), context);
    }
  }

  fn finish(&self, reply: StatusReply, context: &mut ActorContext<'_>) {
    let self_ref = context.self_ref();
    self.reply_to.tell(reply, self_ref.clone());
    context.stop(&self_ref);
  }
}

impl Actor for SnapshotCollector {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if self.left_to_respond.is_empty() {
      self.complete_if_done(context);
      return Ok(());
    }
    let self_ref = context.self_ref();
    for stream_actor in &self.left_to_respond {
      context.watch(stream_actor)?;
      stream_actor.tell(SnapshotRequest, self_ref.clone());
    }
    context.timers().start_single_timer("SnapshotTimeout", Message::new(SnapshotTimeout), self.timeout)?;
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(snapshot) = message.downcast_ref::<StreamSnapshot>() {
      self.collected.push(snapshot.clone());
      self.forget(&context.sender());
      self.complete_if_done(context);
    } else if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.forget(terminated.target());
      self.complete_if_done(context);
    } else if message.downcast_ref::<SnapshotTimeout>().is_some() {
      let millis = self.timeout.as_millis();
      let error = format!("Didn't get replies from all stream actors within the timeout of {millis} ms");
      self.finish(StatusReply::error_message(error), context);
    } else {
      context.unhandled(message);
    }
    Ok(())
  }
}
