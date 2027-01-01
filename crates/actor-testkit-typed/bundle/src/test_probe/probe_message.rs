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

//! A message that a test probe has received.

use std::{
  any::{type_name, Any, TypeId},
  fmt::{self, Debug},
};

use fraktor_actor_typed_kernel::internal::actor_ref::ErasedMessage;

/// A message in the queue of a test probe for messages of the type `M`.
///
/// The queue of Pekko's `TestProbeImpl` takes every message, as its type is erased. An upcast reference
/// can tell the probe a message of another type, which then waits here for the next check of the test.
pub(crate) enum ProbeMessage<M> {
  /// A message of the probe.
  Typed(M),
  /// A message of another type, with the name of this type.
  Other { payload: Box<dyn Any + Send>, type_name: &'static str },
}

impl<M: Send + 'static> ProbeMessage<M> {
  /// Looks whether `message` is one of the probe.
  pub(crate) fn from_erased(message: ErasedMessage) -> Self {
    let type_name = message.type_name();
    let payload = message.into_payload();
    let payload = if TypeId::of::<M>() == TypeId::of::<Box<dyn Any + Send>>() { Box::new(payload) } else { payload };
    match payload.downcast::<M>() {
      | Ok(message) => Self::Typed(*message),
      | Err(payload) => Self::Other { payload, type_name },
    }
  }

  /// Takes the message out of `received` if it is one of the probe. One of another type stays there.
  pub(crate) fn take_typed(received: &mut Option<Self>) -> Option<M> {
    match received.take() {
      | Some(Self::Typed(message)) => Some(message),
      | other => {
        *received = other;
        None
      },
    }
  }
}

impl<M: Debug> Debug for ProbeMessage<M> {
  /// Shows a message of the probe as it shows itself, and the type of another one. Of the values behind
  /// `dyn Any` only a text can show itself. Its type is known even if it came in a box of its own.
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    let (payload, name) = match self {
      | Self::Typed(message) => return message.fmt(formatter),
      | Self::Other { payload, type_name } => (payload, type_name),
    };
    if let Some(text) = payload.downcast_ref::<String>() {
      write!(formatter, "a message of type {} ({text:?})", type_name::<String>())
    } else if let Some(text) = payload.downcast_ref::<&'static str>() {
      write!(formatter, "a message of type {} ({text:?})", type_name::<&'static str>())
    } else {
      write!(formatter, "a message of type {name}")
    }
  }
}
