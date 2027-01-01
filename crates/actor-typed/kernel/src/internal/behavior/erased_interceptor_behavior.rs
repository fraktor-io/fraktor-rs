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

//! Type-erased interface for an intercepted behavior whose inner message type
//! may differ from its outer message type `O`.

use alloc::{boxed::Box, sync::Arc};
use core::{any::Any, fmt};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_port::PanicPayload;

use crate::{
  behavior::{error::BehaviorProtocolError, AnyBehaviorInterceptor, Behavior, PartialReceive, Signal},
  context::ActorContext,
  internal::supervision::SupervisorSignal,
};

/// Object-safe interface implemented by [`InterceptorBehavior`](crate::internal::behavior::InterceptorBehavior)
/// so [`Behavior<O>`] can hold interceptors with arbitrary inner message type `I`.
pub(crate) trait ErasedInterceptorBehavior<O: 'static>: Send + Sync {
  /// Starts the nested behavior if it is deferred, returning `Some(replaced)`
  /// when the nested behavior changed or `None` when it is unchanged.
  fn start_nested(&self, ctx: &mut dyn ActorContext<O>) -> Result<Option<Behavior<O>>, ActorError>;

  /// Delivers the statically typed outer message `O` in `slot` to the
  /// interceptor. A message that the behavior gives back is in `slot` again, and
  /// the answer is `unhandled`.
  fn receive_in_place(&self, ctx: &mut dyn ActorContext<O>, slot: &mut Option<O>) -> Result<Behavior<O>, ActorError>;

  /// Delivers a type-erased message, routing through `around_receive` when it
  /// matches `O` or bypassing directly to the nested behavior otherwise.
  fn receive_any(
    &self,
    ctx: &mut dyn ActorContext<O>,
    message: Box<dyn Any + Send>,
  ) -> Result<PartialReceive<O>, ActorError>;

  /// Delivers a signal through `around_signal`.
  fn receive_signal(&self, ctx: &mut dyn ActorContext<O>, signal: &Signal) -> Result<Behavior<O>, ActorError>;

  /// Delivers the last signal of an actor to the behavior `depth` interceptors below the nested one, past
  /// this interceptor and the ones between.
  fn receive_last_signal_below(
    &self,
    depth: usize,
    ctx: &mut dyn ActorContext<O>,
    signal: &Signal,
  ) -> Result<(), ActorError>;

  /// Delivers an internal supervision signal through `around_supervisor_signal`.
  fn receive_supervisor_signal(
    &self,
    ctx: &mut dyn ActorContext<O>,
    signal: SupervisorSignal,
  ) -> Result<Behavior<O>, ActorError>;

  /// Returns whether `predicate` holds for this interceptor or any interceptor
  /// nested beneath it in the behavior stack.
  fn exists_interceptor_in_stack(
    &self,
    predicate: &dyn Fn(&AnyBehaviorInterceptor<'_>) -> Result<bool, BehaviorProtocolError>,
  ) -> Result<bool, BehaviorProtocolError>;

  /// Returns this stack without the interceptors `predicate` holds for, or
  /// `None` when it has none of them.
  fn without_interceptors(&self, predicate: &dyn Fn(&AnyBehaviorInterceptor<'_>) -> bool) -> Option<Behavior<O>>;

  /// Returns this stack with its innermost behavior replaced, or `None` when the interceptor changes
  /// the message type.
  fn map_innermost(&self, map: &mut dyn FnMut(Behavior<O>) -> Behavior<O>) -> Option<Behavior<O>>;

  /// Returns this stack with the behavior `depth` interceptors below the nested one replaced.
  fn map_nested(&self, depth: usize, map: &mut dyn FnMut(Box<dyn Any>) -> Box<dyn Any>) -> Behavior<O>;

  /// Drops each value of the user by itself, and hands each panic to `lost`. A behavior that another
  /// handle holds too keeps its values.
  fn release(self: Arc<Self>, lost: &mut dyn FnMut(PanicPayload));

  /// Formats this intercepted behavior for `Debug`.
  fn fmt_debug(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result;
}
