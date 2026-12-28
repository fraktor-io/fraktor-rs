// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Internal bridge actor forwarding classic stage messages to a typed [`ActorRef<M>`].

use alloc::format;
use core::{
  any::Any,
  sync::atomic::{AtomicUsize, Ordering},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef, supervision::ActorError, Actor, ActorContext, PoisonPill, Props, Terminated,
  },
  message::Message,
};
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  stage::{CreateContext, StageLogic},
};

const DELIVERY_MAILBOX: &str = "pekko.actor.mailbox.unbounded-queue-based";

static DELIVERY_COUNTER: AtomicUsize = AtomicUsize::new(1);

pub(crate) struct TypedDeliveryActor<M> {
  target: ActorRef<M>,
  watch: Option<ClassicActorRef>,
}

impl<M: Any + Clone + Send + Sync + 'static> TypedDeliveryActor<M> {
  /// Spawns a delivery actor for `target` and passes it to `create`; the created stage owns it and
  /// stops it when the stage stops, and a failed `create` stops it at once.
  pub(crate) fn materialize<Mat>(
    cx: &CreateContext<'_>,
    target: ActorRef<M>,
    create: impl FnOnce(ClassicActorRef) -> Result<(StageLogic, Mat), StreamError>,
  ) -> Result<(StageLogic, Mat), StreamError> {
    let delivery = Self::spawn(cx, target)?;
    match create(delivery.clone()) {
      | Ok((mut logic, mat)) => {
        logic.own_actor(delivery);
        Ok((logic, mat))
      },
      | Err(error) => {
        delivery.tell(PoisonPill, delivery.no_sender());
        Err(error)
      },
    }
  }

  fn spawn(cx: &CreateContext<'_>, target: ActorRef<M>) -> Result<ClassicActorRef, StreamError> {
    let supervisor = cx.env().supervisor().ok_or_else(|| {
      StreamError::from_message("Typed actor stage requires a StreamSupervisor in MaterializationEnv")
    })?;
    let watch = target.classic_ref();
    let id = DELIVERY_COUNTER.fetch_add(1, Ordering::Relaxed);
    let name = format!("StreamTypedDelivery-{id}");
    let props =
      Props::new(move || Self { target: target.clone(), watch: watch.clone() }).with_mailbox(DELIVERY_MAILBOX);
    supervisor.system().system_actor_of(props, &name).map_err(StreamError::from_error)
  }

  /// Recovers the `M` the stage sent. `Message::new` returns a `Message` unchanged, so when `M` is
  /// `Message` the payload has the user's type and the received message is itself the `M`.
  fn protocol_message(msg: Message) -> Option<M> {
    msg.try_into_inner::<M>().map_or_else(
      |msg| msg.downcast_ref::<M>().cloned().or_else(|| (&msg as &dyn Any).downcast_ref::<M>().cloned()),
      Some,
    )
  }
}

impl<M: Any + Clone + Send + Sync + 'static> Actor for TypedDeliveryActor<M> {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if let Some(ref watched) = self.watch {
      ctx.watch(watched)?;
    }
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, msg: Message) -> Result<(), ActorError> {
    if self.watch.as_ref().is_some_and(|w| msg.downcast_ref::<Terminated>().is_some_and(|n| n.target() == w)) {
      let me = ctx.self_ref();
      ctx.stop(&me);
    } else if let Some(v) = Self::protocol_message(msg) {
      self.target.tell(v);
    }
    Ok(())
  }
}
