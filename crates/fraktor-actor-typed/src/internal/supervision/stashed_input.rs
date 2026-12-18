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

//! Stashed messages and signals held while a supervised actor restarts.

use alloc::boxed::Box;
use core::any::Any;

use fraktor_actor_kernel::kernel::message::Message;

use crate::{behavior::Signal, internal::adapter::carried::CarriedMessage};

/// An input buffered by `RestartSupervisor` while waiting for children to stop
/// or for a backoff delay to elapse.
pub(crate) enum StashedInput<T: 'static> {
  /// A user message to replay once the actor restarts.
  Message(T),
  /// A non-lifecycle signal (`Terminated` / `ChildFailed` of an unrelated actor).
  Signal(Signal),
  /// A message of another type than `T`, which Pekko's supervisor, a
  /// `BehaviorInterceptor[Any, T]`, also stashes.
  Bypassed(Box<dyn Any + Send>),
}

impl<T: Send + 'static> StashedInput<T> {
  /// Wraps the message or signal for a `Dropped` event, the way a typed actor
  /// sends a message through the kernel.
  pub(crate) fn into_dropped_message(self) -> Message {
    match self {
      | Self::Message(message) => CarriedMessage::new(message).into_message(),
      | Self::Signal(signal) => CarriedMessage::new(signal).into_message(),
      | Self::Bypassed(message) => CarriedMessage::new(message).into_message(),
    }
  }
}
