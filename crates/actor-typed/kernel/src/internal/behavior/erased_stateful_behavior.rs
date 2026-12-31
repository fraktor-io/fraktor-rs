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

//! Erase the state and both handler types behind one shared behavior.

use alloc::sync::Arc;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_port::PanicPayload;

use crate::{
  behavior::{Behavior, ExtensibleBehavior},
  context::ActorContext,
};

/// Inherits signal dispatch and the standard erased-message downcast.
pub(crate) trait ErasedStatefulBehavior<T: 'static>: ExtensibleBehavior<T> {
  /// Takes the message after claiming the state.
  fn receive_in_place(&self, ctx: &mut dyn ActorContext<T>, slot: &mut Option<T>) -> Result<Behavior<T>, ActorError>;

  /// Drops each value of the user by itself, and hands each panic to `lost`. A behavior that another
  /// handle holds too keeps its values.
  fn release(self: Arc<Self>, lost: &mut dyn FnMut(PanicPayload));
}
