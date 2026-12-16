// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Interceptor that forwards a copy of every received message to a monitor actor.

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use crate::{
  actor_ref::ActorRef,
  behavior::{AnyBehaviorInterceptor, BehaviorInterceptor, PartialReceive, ReceiveTarget},
  context::ActorContext,
};

/// Forwards a clone of every received message to `monitor` before passing it
/// on to the wrapped behavior.
///
/// Mirrors `Behaviors.monitor` (`Behaviors.scala`).
pub(crate) struct MonitorInterceptor<T: Clone + Send + 'static> {
  monitor: ActorRef<T>,
}

impl<T: Clone + Send + 'static> MonitorInterceptor<T> {
  pub(crate) const fn new(monitor: ActorRef<T>) -> Self {
    Self { monitor }
  }
}

impl<T: Clone + Send + 'static> BehaviorInterceptor<T, T> for MonitorInterceptor<T> {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<T>,
    message: T,
    target: &ReceiveTarget<'_, T>,
  ) -> Result<PartialReceive<T>, ActorError> {
    self.monitor.tell(message.clone());
    target.apply(ctx, message)
  }

  fn is_same(&self, other: &AnyBehaviorInterceptor<'_>) -> bool {
    other.downcast_ref::<Self>().is_some_and(|other| other.monitor == self.monitor)
  }
}
