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

use std::io;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    fsm::{CurrentState, SubscribeTransitionCallBack, Transition},
    supervision::ActorError,
    Actor, ActorContext, Props, Status,
  },
  message::Message,
};

use super::ClientState;
use crate::testconductor::messages::ServerOp;

/// Tells who asks when a client takes part in the test, or that it never will (`Player.scala:38-65`).
pub(in crate::testconductor) struct Waiter {
  waiting: Option<ActorRef>,
}

impl Waiter {
  pub(in crate::testconductor) fn props() -> Props {
    Props::with_context(|_| Self { waiting: None })
  }

  fn answer<M: Send + Sync + 'static>(&mut self, ctx: &mut ActorContext<'_>, message: M) {
    if let Some(waiting) = &self.waiting {
      ctx.tell(waiting, message);
    }
    ctx.stop(&ctx.self_ref());
  }
}

impl Actor for Waiter {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(client) = message.downcast_ref::<ActorRef>() {
      self.waiting = Some(ctx.sender());
      ctx.tell(client, SubscribeTransitionCallBack(ctx.self_ref()));
    } else if let Some(step) = message.downcast_ref::<Transition<ClientState>>() {
      match (step.from, step.to) {
        | (ClientState::Connecting, ClientState::AwaitDone) => {},
        | (ClientState::AwaitDone, ClientState::Connected) => self.answer(ctx, ServerOp::Done),
        | (from, to) => {
          let text = format!("unexpected transition: {from:?} -> {to:?}");
          self.answer(ctx, Status::failure(io::Error::other(text)));
        },
      }
    } else if let Some(current) = message.downcast_ref::<CurrentState<ClientState>>() {
      if current.state == ClientState::Connected {
        self.answer(ctx, ServerOp::Done);
      }
    }
    Ok(())
  }
}
