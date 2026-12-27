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

//! Coordinator that shuts down only after its worker has terminated.

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext, PoisonPill, Props, Terminated},
  message::Message,
};

use super::{Cruncher, Shutdown};

/// Sends each `"job"` to its watched `Cruncher`. On `Shutdown` it stops the worker with a
/// `PoisonPill`, refuses further jobs, and stops itself when the worker's `Terminated` arrives.
///
/// Pekko names this actor `Manager`; the `Manager` suffix is not allowed here, as with
/// `DeviceManager` in `typed_iot_tutorial`.
#[derive(Default)]
pub struct Coordinator {
  worker: Option<ActorRef>,
}

impl Coordinator {
  fn shutting_down(worker: ActorRef) -> impl FnMut(&mut ActorContext<'_>, Message) -> Result<(), ActorError> + Send {
    move |ctx, message| {
      if message.downcast_ref::<&'static str>().is_some_and(|text| *text == "job") {
        let sender = ctx.sender();
        ctx.tell(&sender, "service unavailable, shutting down");
      } else if message.downcast_ref::<Terminated>().is_some_and(|terminated| *terminated.target() == worker) {
        let coordinator = ctx.self_ref();
        ctx.stop(&coordinator);
      }
      Ok(())
    }
  }
}

impl Actor for Coordinator {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let worker = ctx
      .actor_of(Props::new(|| Cruncher), "worker")
      .map_err(|err| ActorError::message(format!("worker creation failed: {err:?}")))?;
    self.worker = Some(ctx.watch(&worker)?);
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(worker) = self.worker.clone() else {
      return Ok(());
    };
    if message.downcast_ref::<&'static str>().is_some_and(|text| *text == "job") {
      ctx.tell(&worker, "crunch");
    } else if message.downcast_ref::<Shutdown>().is_some() {
      ctx.tell(&worker, PoisonPill);
      ctx.change_behavior(Self::shutting_down(worker));
    }
    Ok(())
  }
}
