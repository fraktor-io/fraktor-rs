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

//! The behavior of a running group router.

use alloc::{boxed::Box, format, vec::Vec};
use core::{
  any::{self, Any, TypeId},
  sync::atomic::{AtomicBool, Ordering},
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_domain::routing::GroupRouteeSource;
use spin::Mutex;

use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, ExtensibleBehavior, Signal},
  context::ActorContext,
  internal::{
    adapter::{actor::TypeMismatchMessage, carried::CarriedMessage},
    routing::{RoutingLogic, RoutingLogicLoan},
  },
  receptionist::{Listing, ServiceKey},
};

/// Routes messages to the routees most recently advertised by the receptionist
/// for a [`ServiceKey`], and publishes [`Dropped`](crate::eventstream::Dropped)
/// when no routees are available.
///
/// Mirrors `org.apache.pekko.actor.typed.internal.routing.GroupRouterImpl`
/// (`GroupRouterImpl.scala:105-138`). Receptionist listings arrive through
/// [`ActorRef::unsafe_upcast`] (or through typed delivery when `T` is
/// [`Listing`] or `Box<dyn Any + Send>`) and update the routing logic without
/// holding the logic lock during user callbacks.
pub(crate) struct GroupRouterImpl<T: 'static> {
  service_key: ServiceKey<T>,
  prefer_local_routees: bool,
  logic: Mutex<Option<Box<dyn RoutingLogic<T>>>>,
  routees_empty: AtomicBool,
}

impl<T: Send + 'static> GroupRouterImpl<T> {
  /// Creates an active group router state from a `logic` that has already been
  /// updated with the initial routee set whose emptiness is `routees_empty`.
  #[must_use]
  pub(crate) fn from_initialized(
    service_key: ServiceKey<T>,
    prefer_local_routees: bool,
    logic: Box<dyn RoutingLogic<T>>,
    routees_empty: bool,
  ) -> Self {
    Self {
      service_key,
      prefer_local_routees,
      logic: Mutex::new(Some(logic)),
      routees_empty: AtomicBool::new(routees_empty),
    }
  }

  /// Selects the routee set from `listing` according to `prefer_local_routees`
  /// and whether unreachable fallback is enabled.
  pub(crate) fn select_routees(
    listing: &Listing,
    service_key: &ServiceKey<T>,
    prefer_local_routees: bool,
    allow_unreachable_fallback: bool,
  ) -> Vec<ActorRef<T>> {
    let reachable = listing.service_instances(service_key);
    let has_any_reachable = !reachable.is_empty();
    let has_local_reachable = reachable.iter().any(|routee| routee.path().root().address().has_local_scope());
    match GroupRouteeSource::select(
      prefer_local_routees,
      has_local_reachable,
      has_any_reachable,
      allow_unreachable_fallback,
    ) {
      | GroupRouteeSource::LocalReachable => {
        reachable.into_iter().filter(|routee| routee.path().root().address().has_local_scope()).collect()
      },
      | GroupRouteeSource::AllReachable => reachable,
      | GroupRouteeSource::AllInstances => listing.all_service_instances(service_key),
    }
  }

  /// Extracts a matching receptionist [`Listing`] when `T` is `Listing` or
  /// `Box<dyn Any + Send>`; otherwise returns `Err(message)` unchanged.
  pub(crate) fn try_into_matching_listing(message: T, service_key: &ServiceKey<T>) -> Result<Listing, T> {
    if TypeId::of::<T>() == TypeId::of::<Listing>() {
      let boxed: Box<dyn Any> = Box::new(message);
      let listing = *boxed.downcast::<Listing>().expect("T is Listing");
      if listing.is_for_key(service_key) {
        return Ok(listing);
      }
      let back: Box<dyn Any> = Box::new(listing);
      return Err(*back.downcast::<T>().expect("T is Listing"));
    }
    if TypeId::of::<T>() == TypeId::of::<Box<dyn Any + Send>>() {
      let boxed: Box<dyn Any> = Box::new(message);
      let inner = *boxed.downcast::<Box<dyn Any + Send>>().expect("T is Box<dyn Any + Send>");
      return match inner.downcast::<Listing>() {
        | Ok(listing) if listing.is_for_key(service_key) => Ok(*listing),
        | Ok(listing) => {
          let reboxed: Box<dyn Any + Send> = listing;
          let back: Box<dyn Any> = Box::new(reboxed);
          Err(*back.downcast::<T>().expect("T is Box<dyn Any + Send>"))
        },
        | Err(other) => {
          let back: Box<dyn Any> = Box::new(other);
          Err(*back.downcast::<T>().expect("T is Box<dyn Any + Send>"))
        },
      };
    }
    Err(message)
  }

  /// Applies a matching receptionist listing update to this active router.
  pub(crate) fn handle_listing(&self, ctx: &mut dyn ActorContext<T>, listing: &Listing) {
    ctx.log().debug(&format!("Update from receptionist: [{listing:?}]"));
    let routees = Self::select_routees(listing, &self.service_key, self.prefer_local_routees, true);
    let is_empty = routees.is_empty();
    RoutingLogicLoan::take(&self.logic).logic().routees_updated(routees);
    self.routees_empty.store(is_empty, Ordering::Release);
  }

  fn route_message(&self, ctx: &mut dyn ActorContext<T>, message: T) {
    if !self.routees_empty.load(Ordering::Acquire) {
      let routee = RoutingLogicLoan::take(&self.logic).logic().select_routee(&message);
      routee.tell(message);
    } else {
      let reason = format!("No routees in group router for [{:?}]", self.service_key);
      ctx.publish_dropped(CarriedMessage::new(message).into_message(), &reason);
    }
  }

  fn receive_typed_any(&self, ctx: &mut dyn ActorContext<T>, message: Box<dyn Any + Send>) {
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
    self.route_message(ctx, typed);
  }
}

impl<T: Send + 'static> ExtensibleBehavior<T> for GroupRouterImpl<T> {
  fn receive(&self, ctx: &mut dyn ActorContext<T>, message: T) -> Result<Behavior<T>, ActorError> {
    match Self::try_into_matching_listing(message, &self.service_key) {
      | Ok(listing) => self.handle_listing(ctx, &listing),
      | Err(user_message) => self.route_message(ctx, user_message),
    }
    Ok(Behavior::same())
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
          self.handle_listing(ctx, listing);
          return Ok(Behavior::same());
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
    Ok(Behavior::same())
  }

  fn receive_signal(&self, _ctx: &mut dyn ActorContext<T>, _signal: &Signal) -> Result<Behavior<T>, ActorError> {
    Ok(Behavior::unhandled())
  }
}
