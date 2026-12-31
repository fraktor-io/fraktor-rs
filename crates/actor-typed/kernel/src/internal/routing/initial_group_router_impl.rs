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
use core::any::Any;

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, drop_one_by_one::DropOneByOne, UserValue};
use fraktor_actor_port::PanicPayload;
use spin::Mutex;

use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, ExtensibleBehavior, Signal},
  context::ActorContext,
  internal::{
    adapter::{actor::TypeMismatchMessage, carried::CarriedMessage},
    behavior::ErasedReceiveBehavior,
    routing::{GroupRouterImpl, RoutingLogic, RoutingLogicLoan},
    UserDrop,
  },
  receptionist::{Listing, Receptionist, ServiceKey},
  stash::UnstashError,
};

const INITIAL_STASH_CAPACITY: usize = 10_000;

/// Subscribes to the receptionist and stashes incoming messages until the
/// first matching [`Listing`] arrives, then transitions to [`GroupRouterImpl`]
/// and replays the stashed messages in order.
///
/// Mirrors `InitialGroupRouterImpl` (`GroupRouterImpl.scala:62-97`). Messages
/// arriving when the stash is full are published as
/// [`Dropped`](crate::eventstream::Dropped) instead of failing the router.
/// If unstashing fails under `SupervisorStrategy::resume`, the constructed
/// active router and any remaining stashed messages stay intact and resume
/// cleanly on the next input.
pub(crate) struct InitialGroupRouterImpl<T: 'static> {
  service_key: ServiceKey<T>,
  prefer_local_routees: bool,
  logic: UserValue<Mutex<Option<Box<dyn RoutingLogic<T>>>>>,
  active: UserValue<Mutex<Option<Arc<GroupRouterImpl<T>>>>>,
  stash: Mutex<DropOneByOne<VecDeque<T>>>,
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
    Behavior::receive(Arc::new(Self {
      service_key,
      prefer_local_routees,
      logic: UserValue::new(Mutex::new(Some(logic))),
      active: UserValue::new(Mutex::new(None)),
      stash: Mutex::new(DropOneByOne::default()),
    }))
  }

  fn current_active(&self) -> Option<Arc<GroupRouterImpl<T>>> {
    self.active.lock().clone()
  }

  fn drain_stash(
    &self,
    ctx: &mut dyn ActorContext<T>,
    active: &Arc<GroupRouterImpl<T>>,
    active_behavior: &Behavior<T>,
  ) -> Result<(), ActorError> {
    loop {
      let next_message = {
        let mut stash = self.stash.lock();
        stash.pop_front()
      };
      let Some(stashed_message) = next_message else {
        return Ok(());
      };
      let kept = ctx.keep_behavior_on_failure(active_behavior);
      UnstashError::wrapping(ctx, active_behavior, |ctx| active.receive(ctx, stashed_message))?;
      if kept {
        ctx.forget_behavior_on_failure();
      }
    }
  }

  fn handle_listing(&self, ctx: &mut dyn ActorContext<T>, listing: &Listing) -> Result<Behavior<T>, ActorError> {
    if let Some(active) = self.current_active() {
      let active_behavior = Behavior::from_extensible(active.clone());
      self.drain_stash(ctx, &active, &active_behavior)?;
      active.handle_listing(ctx, listing);
      return Ok(active_behavior);
    }

    let routees = GroupRouterImpl::select_routees(listing, &self.service_key, self.prefer_local_routees, false);
    let routees_empty = routees.is_empty();
    RoutingLogicLoan::take(&self.logic).logic().routees_updated(routees);
    let logic = self.logic.lock().take().expect("logic was returned by RoutingLogicLoan");
    let active = Arc::new(GroupRouterImpl::from_initialized(
      self.service_key.clone(),
      self.prefer_local_routees,
      logic,
      routees_empty,
    ));
    let previous = self.active.lock().replace(active.clone());
    drop(previous);
    let active_behavior = Behavior::from_extensible(active.clone());
    self.drain_stash(ctx, &active, &active_behavior)?;
    Ok(active_behavior)
  }

  fn stash_or_forward(&self, ctx: &mut dyn ActorContext<T>, message: T) -> Result<Behavior<T>, ActorError> {
    if let Some(active) = self.current_active() {
      let active_behavior = Behavior::from_extensible(active.clone());
      self.drain_stash(ctx, &active, &active_behavior)?;
      drop(active.receive(ctx, message)?);
      return Ok(active_behavior);
    }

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

  fn receive_typed_any(
    &self,
    ctx: &mut dyn ActorContext<T>,
    message: Box<dyn Any + Send>,
  ) -> Result<Behavior<T>, ActorError> {
    let typed = TypeMismatchMessage::typed_message::<T>(message)?;
    self.stash_or_forward(ctx, typed)
  }
}

impl<T: Send + 'static> ExtensibleBehavior<T> for InitialGroupRouterImpl<T> {
  fn receive(&self, ctx: &mut dyn ActorContext<T>, message: T) -> Result<Behavior<T>, ActorError> {
    match GroupRouterImpl::try_into_matching_listing(message, &self.service_key) {
      | Ok(listing) => self.handle_listing(ctx, &listing),
      | Err(user_message) => self.stash_or_forward(ctx, user_message),
    }
  }

  fn receive_any(&self, ctx: &mut dyn ActorContext<T>, message: Box<dyn Any + Send>) -> Result<Behavior<T>, ActorError>
  where
    T: Send + 'static,
  {
    let message = match message.downcast::<TypeMismatchMessage>() {
      | Ok(mismatch) => {
        if let Some(listing) =
          mismatch.downcast_ref::<Listing>().filter(|listing| listing.is_for_key(&self.service_key))
        {
          return self.handle_listing(ctx, listing);
        }
        return Err(mismatch.into_error());
      },
      | Err(message) => message,
    };
    match message.downcast::<Listing>() {
      | Ok(listing) if listing.is_for_key(&self.service_key) => self.handle_listing(ctx, &listing),
      | Ok(listing) => self.receive_typed_any(ctx, listing as Box<dyn Any + Send>),
      | Err(other) => self.receive_typed_any(ctx, other),
    }
  }

  fn receive_signal(&self, _ctx: &mut dyn ActorContext<T>, _signal: &Signal) -> Result<Behavior<T>, ActorError> {
    Ok(Behavior::unhandled())
  }
}

impl<T: Send + 'static> ErasedReceiveBehavior<T> for InitialGroupRouterImpl<T> {
  fn release(self: Arc<Self>, lost: &mut dyn FnMut(PanicPayload)) {
    if let Some(Self { logic, active, stash, .. }) = Arc::into_inner(self) {
      logic.release(lost);
      active.release(lost);
      for message in stash.into_inner() {
        UserDrop::release(message, lost);
      }
    }
  }
}
