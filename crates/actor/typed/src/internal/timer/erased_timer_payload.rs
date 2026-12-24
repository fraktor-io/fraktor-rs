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

//! A type-erased timer payload shared across outer and inner behavior types.

use alloc::{boxed::Box, sync::Arc};
use core::any::{Any, TypeId};

/// Holds a scheduled timer message with its cloning function so one
/// [`ActorTimers`](crate::internal::timer::actor::ActorTimers) instance can serve
/// both outer and inner message types in a heterogeneous interceptor stack.
#[derive(Clone)]
pub(crate) struct ErasedTimerPayload {
  message: Arc<dyn Any + Send + Sync>,
  clone_message: fn(&(dyn Any + Send + Sync)) -> Box<dyn Any + Send>,
}

impl ErasedTimerPayload {
  pub(crate) fn new(
    message: Arc<dyn Any + Send + Sync>,
    clone_message: fn(&(dyn Any + Send + Sync)) -> Box<dyn Any + Send>,
  ) -> Self {
    Self { message, clone_message }
  }

  /// Returns the inner message type when `value` is a type-erased container
  /// (`Box<dyn Any + Send>`, `Box<dyn Any + Send + Sync>`, or
  /// `Arc<dyn Any + Send + Sync>`), matching `CarriedMessage`'s unwrapping.
  pub(crate) fn unwrapped_type_id(value: &dyn Any) -> TypeId {
    if let Some(boxed) = value.downcast_ref::<Box<dyn Any + Send>>() {
      (**boxed).type_id()
    } else if let Some(boxed) = value.downcast_ref::<Box<dyn Any + Send + Sync>>() {
      (**boxed).type_id()
    } else if let Some(arc) = value.downcast_ref::<Arc<dyn Any + Send + Sync>>() {
      (**arc).type_id()
    } else {
      value.type_id()
    }
  }

  /// Returns the type of the scheduled message, unwrapping any type-erased
  /// container.
  pub(crate) fn message_type_id(&self) -> TypeId {
    Self::unwrapped_type_id(self.message.as_ref())
  }

  /// Produces an owned boxed copy of the scheduled message for delivery.
  pub(crate) fn into_boxed(self) -> Box<dyn Any + Send> {
    (self.clone_message)(self.message.as_ref())
  }
}
