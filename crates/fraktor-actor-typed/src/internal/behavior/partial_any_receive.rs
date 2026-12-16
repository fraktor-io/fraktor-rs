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

//! Outcome of interpreting a type-erased message against a behavior.

use alloc::boxed::Box;
use core::any::Any;

use crate::behavior::Behavior;

/// Outcome of delivering a type-erased message to a behavior.
///
/// Mirrors [`PartialReceive`](crate::behavior::PartialReceive) on the
/// type-erased delivery path: `Handled` carries the next behavior, and
/// `Unhandled` hands back the declined payload so `ActorAdapter` can publish it
/// in `UnhandledMessage`.
pub(crate) enum PartialAnyReceive<T: 'static> {
  /// The behavior took the message and returned the next behavior.
  Handled(Behavior<T>),
  /// The behavior declined the message and gave its erased payload back.
  Unhandled(Box<dyn Any + Send>),
}

impl<T: 'static> PartialAnyReceive<T> {
  /// Erases a declined value once, retaining an already boxed message as-is.
  pub(crate) fn declined(message: T) -> Self
  where
    T: Send,
  {
    let boxed: Box<dyn Any + Send> = Box::new(message);
    Self::Unhandled(match boxed.downcast::<Box<dyn Any + Send>>() {
      | Ok(inner) => *inner,
      | Err(erased) => erased,
    })
  }

  /// Returns the next behavior, dropping any returned payload as `unhandled`.
  #[must_use]
  pub(crate) fn into_behavior(self) -> Behavior<T> {
    match self {
      | Self::Handled(next) => next,
      | Self::Unhandled(_) => Behavior::unhandled(),
    }
  }
}
