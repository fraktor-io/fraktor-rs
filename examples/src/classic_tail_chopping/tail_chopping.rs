// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Two attempts with separate retry and final deadlines.

use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext},
  message::Message,
};

use super::{Deadline, Lookup, Outcome, Reply};

const TIMER: &str = "lookup-deadline";

/// Sends a lookup immediately, then asks a backup if the primary is slow.
pub struct TailChopping {
  primary: ActorRef,
  backup: ActorRef,
  next_request_after: Duration,
  final_timeout: Duration,
  reply_to: ActorRef,
}

impl TailChopping {
  /// The final timeout starts when the backup is asked. Either replica can still win.
  pub fn new(
    primary: ActorRef,
    backup: ActorRef,
    next_request_after: Duration,
    final_timeout: Duration,
    reply_to: ActorRef,
  ) -> Self {
    Self { primary, backup, next_request_after, final_timeout, reply_to }
  }
}

impl Actor for TailChopping {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    ctx.tell(&self.primary, Lookup);
    ctx.timers().start_single_timer(TIMER, Message::new(Deadline::TryBackup), self.next_request_after)?;
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let outcome = match message.downcast_ref::<Deadline>() {
      | Some(Deadline::TryBackup) => {
        ctx.tell(&self.backup, Lookup);
        ctx.timers().start_single_timer(TIMER, Message::new(Deadline::Final), self.final_timeout)?;
        return Ok(());
      },
      | Some(Deadline::Final) => Outcome::TimedOut,
      | None => {
        let Some(Reply(value)) = message.downcast_ref::<Reply>() else { return Ok(()) };
        Outcome::Found(value)
      },
    };
    ctx.tell(&self.reply_to, outcome);
    let lookup = ctx.self_ref();
    ctx.stop(&lookup);
    Ok(())
  }
}
