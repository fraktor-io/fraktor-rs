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

//! The behavior of a running pool router.

use alloc::{boxed::Box, format, sync::Arc, vec::Vec};
use core::convert::Infallible;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_port::PanicPayload;
use spin::Mutex;

use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, ExtensibleBehavior, Signal},
  context::ActorContext,
  internal::{
    behavior::ErasedReceiveBehavior,
    routing::{BroadcastPredicate, RoutingLogic, RoutingLogicLoan},
    UserValue,
  },
  props::Props,
};

/// Spawns the routees of a pool, routes each message to them, and stops once
/// the last of them stopped.
///
/// Mirrors `PoolRouterImpl` (`PoolRouterImpl.scala:76-123`). The routing
/// logic runs without the lock held, as a [`RoutingLogicLoan`] takes it out.
/// The routees are all children of the context, as in Pekko, which hands the
/// logic `context.children` cast to `ActorRef[T]` (`PoolRouterImpl.scala:94`).
pub(crate) struct PoolRouterImpl<T> {
  logic: UserValue<Mutex<Option<Box<dyn RoutingLogic<T>>>>>,
  broadcast: UserValue<Option<BroadcastPredicate<T>>>,
}

impl<T: Send + 'static> PoolRouterImpl<T> {
  /// Spawns and watches `pool_size` routees that run `behavior` with
  /// `routee_props`, and returns the pool's behavior routing over them with
  /// `logic`.
  pub(crate) fn start(
    ctx: &mut dyn ActorContext<T>,
    pool_size: usize,
    behavior: &Behavior<T>,
    routee_props: &Props,
    mut logic: Box<dyn RoutingLogic<T>>,
    broadcast: Option<BroadcastPredicate<T>>,
  ) -> Behavior<T> {
    for _ in 0..pool_size {
      let child = ctx.spawn_anonymous_with_props(behavior.clone(), routee_props.clone());
      ctx.watch(&child);
    }
    logic.routees_updated(Self::routees(ctx.children()));
    Behavior::receive(Arc::new(Self {
      logic: UserValue::new(Mutex::new(Some(logic))),
      broadcast: UserValue::new(broadcast),
    }))
  }

  /// The children of the context as routees, as Pekko casts
  /// `context.children` to `ActorRef[T]` (`PoolRouterImpl.scala:94,100`).
  fn routees(children: Vec<ActorRef<Infallible>>) -> Vec<ActorRef<T>> {
    children.iter().map(ActorRef::unsafe_upcast).collect()
  }
}

impl<T: Send + 'static> ExtensibleBehavior<T> for PoolRouterImpl<T> {
  fn receive(&self, ctx: &mut dyn ActorContext<T>, message: T) -> Result<Behavior<T>, ActorError> {
    match &*self.broadcast {
      | Some(broadcast) if broadcast.accepts(&message) => {
        for receiver in &Self::routees(ctx.children()) {
          receiver.tell(broadcast.copy(&message));
        }
      },
      | _ => {
        let routee = RoutingLogicLoan::take(&self.logic).logic().select_routee(&message);
        routee.tell(message);
      },
    }
    Ok(Behavior::same())
  }

  fn receive_signal(&self, ctx: &mut dyn ActorContext<T>, signal: &Signal) -> Result<Behavior<T>, ActorError> {
    let Some(terminated) = signal.terminated() else {
      return Ok(Behavior::unhandled());
    };
    // Several children may stop at once, and the children of the context may
    // already be empty at the `Terminated` of the first of them; the pool then
    // stops without logging each child (`PoolRouterImpl.scala:109-112`).
    let children = ctx.children();
    if children.is_empty() {
      ctx.log().info(&format!("Last pool child stopped, stopping pool [{}]", ctx.self_ref().path()));
      return Ok(Behavior::stopped());
    }
    ctx.log().debug(&format!("Pool child stopped [{}]", terminated.actor_ref().path()));
    RoutingLogicLoan::take(&self.logic).logic().routees_updated(Self::routees(children));
    Ok(Behavior::same())
  }
}

impl<T: Send + 'static> ErasedReceiveBehavior<T> for PoolRouterImpl<T> {
  fn release(self: Arc<Self>, lost: &mut dyn FnMut(PanicPayload)) {
    if let Some(Self { logic, broadcast }) = Arc::into_inner(self) {
      logic.release(lost);
      broadcast.release(lost);
    }
  }
}
