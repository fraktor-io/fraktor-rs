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

use alloc::{boxed::Box, format, sync::Arc, vec::Vec};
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
    adapter::CarriedMessage,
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
/// [`ActorRef::unsafe_upcast`] and update the routing logic without holding
/// the logic lock during user callbacks.
pub struct GroupRouterImpl<T: 'static> {
  service_key: ServiceKey<T>,
  prefer_local_routees: bool,
  logic: Mutex<Option<Box<dyn RoutingLogic<T>>>>,
  routees_empty: AtomicBool,
}

impl<T: Send + 'static> GroupRouterImpl<T> {
  /// Creates an active group router state.
  ///
  /// Mirrors `new GroupRouterImpl(ctx, serviceKey, preferLocalRoutees, routingLogic,
  /// routeesInitiallyEmpty)`.
  #[must_use]
  pub fn new(
    service_key: ServiceKey<T>,
    prefer_local_routees: bool,
    logic: Box<dyn RoutingLogic<T>>,
    routees_initially_empty: bool,
  ) -> Self {
    Self {
      service_key,
      prefer_local_routees,
      logic: Mutex::new(Some(logic)),
      routees_empty: AtomicBool::new(routees_initially_empty),
    }
  }

  /// Wraps a newly constructed [`GroupRouterImpl`] as a [`Behavior`].
  #[must_use]
  pub fn behavior(
    service_key: ServiceKey<T>,
    prefer_local_routees: bool,
    logic: Box<dyn RoutingLogic<T>>,
    routees_initially_empty: bool,
  ) -> Behavior<T> {
    Behavior::from_extensible(Arc::new(Self::new(service_key, prefer_local_routees, logic, routees_initially_empty)))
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

impl<T: Send + 'static> ExtensibleBehavior<T> for GroupRouterImpl<T> {
  fn receive(&self, ctx: &mut dyn ActorContext<T>, message: T) -> Result<Behavior<T>, ActorError> {
    if !self.routees_empty.load(Ordering::Acquire) {
      let routee = RoutingLogicLoan::take(&self.logic).logic().select_routee(&message);
      routee.tell(message);
    } else {
      let reason = format!("No routees in group router for [{:?}]", self.service_key);
      ctx.publish_dropped(CarriedMessage::new(message).into_message(), &reason);
    }
    Ok(Behavior::same())
  }

  fn receive_any(&self, ctx: &mut dyn ActorContext<T>, message: Box<dyn Any + Send>) -> Result<Behavior<T>, ActorError>
  where
    T: Send + 'static,
  {
    match message.downcast::<Listing>() {
      | Ok(listing) if listing.is_for_key(&self.service_key) => {
        ctx.log().debug(&format!("Update from receptionist: [{listing:?}]"));
        let routees = Self::select_routees(&listing, &self.service_key, self.prefer_local_routees, true);
        self.routees_empty.store(routees.is_empty(), Ordering::Release);
        RoutingLogicLoan::take(&self.logic).logic().routees_updated(routees);
        Ok(Behavior::same())
      },
      | Ok(listing) => self.receive_typed_any(ctx, listing as Box<dyn Any + Send>),
      | Err(other) => self.receive_typed_any(ctx, other),
    }
  }

  fn receive_signal(&self, _ctx: &mut dyn ActorContext<T>, _signal: &Signal) -> Result<Behavior<T>, ActorError> {
    Ok(Behavior::unhandled())
  }
}
