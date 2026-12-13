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

//! Starting behavior of a group router before its first receptionist listing.

use alloc::{boxed::Box, collections::VecDeque, format, sync::Arc};
use core::{
  any::{self, Any, TypeId},
  mem,
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use spin::Mutex;

use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, ExtensibleBehavior, Signal},
  context::ActorContext,
  internal::{
    adapter::CarriedMessage,
    routing::{GroupRouterImpl, RoutingLogic},
  },
  receptionist::{Listing, Receptionist, ServiceKey},
};

const INITIAL_STASH_CAPACITY: usize = 10_000;

/// Subscribes to the receptionist and stashes incoming messages until the
/// first matching [`Listing`] arrives, then transitions to [`GroupRouterImpl`]
/// and replays the stashed messages in order.
///
/// Mirrors `InitialGroupRouterImpl` (`GroupRouterImpl.scala:62-97`). Messages
/// arriving when the stash is full are published as
/// [`Dropped`](crate::eventstream::Dropped) instead of failing the router.
pub(crate) struct InitialGroupRouterImpl<T: 'static> {
  service_key: ServiceKey<T>,
  prefer_local_routees: bool,
  logic: Mutex<Option<Box<dyn RoutingLogic<T>>>>,
  stash: Mutex<VecDeque<T>>,
}

impl<T: Send + 'static> InitialGroupRouterImpl<T> {
  /// Subscribes `ctx.self_ref()` to `service_key` on the system receptionist
  /// and returns the initial group router behavior.
  pub(crate) fn start(
    ctx: &mut dyn ActorContext<T>,
    service_key: ServiceKey<T>,
    prefer_local_routees: bool,
    logic: Box<dyn RoutingLogic<T>>,
  ) -> Behavior<T> {
    let listing_ref: ActorRef<Listing> = ctx.self_ref().unsafe_upcast();
    ctx.system().receptionist().tell(Receptionist::subscribe(&service_key, listing_ref));
    Behavior::from_extensible(Arc::new(Self {
      service_key,
      prefer_local_routees,
      logic: Mutex::new(Some(logic)),
      stash: Mutex::new(VecDeque::new()),
    }))
  }

  fn receive_typed_any(
    &self,
    ctx: &mut dyn ActorContext<T>,
    message: Box<dyn Any + Send>,
  ) -> Result<Behavior<T>, ActorError> {
    let typed = if TypeId::of::<T>() == TypeId::of::<Box<dyn Any + Send>>() {
      let wrapped: Box<dyn Any + Send> = Box::new(message);
      *wrapped.downcast::<T>().expect("T is Box<dyn Any + Send>")
    } else {
      match message.downcast::<T>() {
        | Ok(typed) => *typed,
        | Err(_) => {
          panic!("a typed behavior expecting {} received a message of an incompatible type", any::type_name::<T>())
        },
      }
    };
    self.receive(ctx, typed)
  }
}

impl<T: Send + 'static> ExtensibleBehavior<T> for InitialGroupRouterImpl<T> {
  fn receive(&self, ctx: &mut dyn ActorContext<T>, message: T) -> Result<Behavior<T>, ActorError> {
    let overflow = {
      let mut stash = self.stash.lock();
      if stash.len() < INITIAL_STASH_CAPACITY {
        stash.push_back(message);
        None
      } else {
        Some(message)
      }
    };
    if let Some(dropped) = overflow {
      let reason = format!("Stash is full in group router for [{:?}]", self.service_key);
      ctx.publish_dropped(CarriedMessage::new(dropped).into_message(), &reason);
    }
    Ok(Behavior::same())
  }

  fn receive_any(&self, ctx: &mut dyn ActorContext<T>, message: Box<dyn Any + Send>) -> Result<Behavior<T>, ActorError>
  where
    T: Send + 'static,
  {
    match message.downcast::<Listing>() {
      | Ok(listing) if listing.is_for_key(&self.service_key) => {
        let mut logic = self.logic.lock().take().expect("initial group router handles one listing");
        let routees = GroupRouterImpl::select_routees(&listing, &self.service_key, self.prefer_local_routees, false);
        let routees_empty = routees.is_empty();
        logic.routees_updated(routees);
        let active =
          Arc::new(GroupRouterImpl::new(self.service_key.clone(), self.prefer_local_routees, logic, routees_empty));
        let active_behavior = Behavior::from_extensible(active.clone());
        let stashed = {
          let mut stash = self.stash.lock();
          mem::take(&mut *stash)
        };
        for stashed_message in stashed {
          let kept = ctx.keep_behavior_on_failure(&active_behavior);
          let result = active.receive(ctx, stashed_message);
          if kept {
            ctx.forget_behavior_on_failure();
          }
          result?;
        }
        Ok(active_behavior)
      },
      | Ok(listing) => self.receive_typed_any(ctx, listing as Box<dyn Any + Send>),
      | Err(other) => self.receive_typed_any(ctx, other),
    }
  }

  fn receive_signal(&self, _ctx: &mut dyn ActorContext<T>, _signal: &Signal) -> Result<Behavior<T>, ActorError> {
    Ok(Behavior::unhandled())
  }
}
