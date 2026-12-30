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

//! The envelope a type-erased typed message travels in through the kernel.

use alloc::boxed::Box;
use core::any::{type_name, Any, TypeId};

use fraktor_actor_kernel::kernel::{
  message::{Message, MessageCast, MessageEnvelope, MessageTransport},
  serialization::{SerializationError, SerializationErrorKind},
};

use crate::internal::adapter::carried::{CarriedMessage, LentMessage};

/// A type-erased typed message on its way through the kernel, retaining the
/// concrete message's `TypeId` and Rust type name alongside its lending slot.
///
/// Kept distinct from [`CarriedMessage<T>`] so concrete typed sends carry zero
/// dynamic type metadata (`TypeId` and `&'static str` are compile-time
/// constants for `T`).
pub(crate) struct ErasedCarriedMessage {
  carried: CarriedMessage<Box<dyn Any + Send>>,
  message_type: TypeId,
  message_name: &'static str,
}

impl ErasedCarriedMessage {
  /// Wraps a boxed message with the type name captured before boxing alongside
  /// the concrete type id supplied by `Any`.
  pub(crate) fn erased(message: Box<dyn Any + Send>, message_name: &'static str) -> Self {
    let message_type = (*message).type_id();
    Self { carried: CarriedMessage::new(message), message_type, message_name }
  }

  /// Wraps a [`CarriedMessage<Box<dyn Any + Send>>`] produced through a generic
  /// `CarriedMessage<T>` path.
  pub(crate) fn from_carried(mut carried: CarriedMessage<Box<dyn Any + Send>>) -> Self {
    let message_type = carried.erased_type_id();
    Self { carried, message_type, message_name: type_name::<Box<dyn Any + Send>>() }
  }

  /// Gives the kernel the envelope, which has the markers of its concrete message.
  pub(crate) fn into_message(self) -> Message {
    Message::from_envelope(self)
  }

  /// Whether the concrete boxed message is of type `U`.
  pub(crate) fn carries<U: 'static>(&self) -> bool {
    self.message_type == TypeId::of::<U>()
  }

  /// Borrows the underlying lending envelope.
  pub(crate) const fn as_carried(&self) -> &CarriedMessage<Box<dyn Any + Send>> {
    &self.carried
  }

  /// Lends the message when `U` matches either `Box<dyn Any + Send>` or the
  /// concrete payload type, returning `None` at once without waiting otherwise.
  pub(crate) fn lend_for<U: 'static>(&self) -> Option<LentMessage<'_, Box<dyn Any + Send>>> {
    if TypeId::of::<U>() == TypeId::of::<Box<dyn Any + Send>>() || self.carries::<U>() {
      Some(LentMessage::lend(&self.carried))
    } else {
      None
    }
  }

  /// Takes the boxed message out for good, leaving the envelope empty.
  pub(crate) fn take(&self) -> Option<Box<dyn Any + Send>> {
    self.carried.take()
  }
}

impl MessageEnvelope for ErasedCarriedMessage {
  type Message = Box<dyn Any + Send>;

  fn message_type_id(&self) -> TypeId {
    self.message_type
  }

  fn message_type_name(&self) -> &'static str {
    self.message_name
  }

  fn transport(&self) -> Option<&dyn MessageTransport> {
    Some(self)
  }
}

impl MessageTransport for ErasedCarriedMessage {
  fn share(&self, cast: MessageCast) -> Option<Message> {
    self.carried.share(cast)
  }

  fn rewrap(&self, decoded: Message, cast: MessageCast) -> Result<Message, SerializationError> {
    let message_type = decoded.inspect_payload(Any::type_id);
    let carried = match cast.own(decoded) {
      | Ok(value) => Some(CarriedMessage::new(value)),
      | Err(decoded) => CarriedMessage::<Box<dyn Any + Send>>::shared(decoded, cast),
    }
    .ok_or_else(|| {
      SerializationError::new(SerializationErrorKind::ClassCast, "cannot deliver the decoded typed message")
    })?;
    Ok(Self { carried, message_type, message_name: cast.type_name() }.into_message())
  }
}
