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

//! Erase the message and signal handler closures behind one shared behavior.

use alloc::{boxed::Box, sync::Arc};
use core::any::Any;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_port::PanicPayload;

use crate::{
  behavior::{Behavior, ExtensibleBehavior, PartialReceive},
  context::ActorContext,
};

/// Single-allocation erased interface for [`ReceiveBehavior`](super::ReceiveBehavior), and for each
/// other behavior of this crate that owns several values of the user.
pub(crate) trait ErasedReceiveBehavior<T: 'static>: ExtensibleBehavior<T> {
  /// Hands the message in `slot` to the handler. A message that the handler
  /// gives back remains in `slot`, and the answer is `unhandled`.
  fn receive_in_place(&self, ctx: &mut dyn ActorContext<T>, slot: &mut Option<T>) -> Result<Behavior<T>, ActorError> {
    self.receive(ctx, slot.take().expect("a behavior is handed a message"))
  }

  /// Downcasts a type-erased `message` to `T` and hands it to the handler,
  /// returning any declined payload without collapsing it to `unhandled`.
  fn receive_any_partial(
    &self,
    ctx: &mut dyn ActorContext<T>,
    message: Box<dyn Any + Send>,
  ) -> Result<PartialReceive<T>, ActorError>
  where
    T: Send,
  {
    self.receive_any(ctx, message).map(PartialReceive::Handled)
  }

  /// Drops each value of the user by itself, and hands each panic to `lost`. A behavior that another
  /// handle holds too keeps its values.
  fn release(self: Arc<Self>, lost: &mut dyn FnMut(PanicPayload));
}
