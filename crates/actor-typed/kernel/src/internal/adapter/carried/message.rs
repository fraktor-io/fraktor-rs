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

//! The envelope a typed message travels in through the kernel.

use alloc::boxed::Box;
use core::{
  any::{type_name, Any, TypeId},
  hint, mem, ptr,
};

use fraktor_actor_kernel::kernel::{
  message::{Message, MessageCast, MessageEnvelope, MessageTransport},
  serialization::{SerializationError, SerializationErrorKind},
};
use spin::Mutex;

use crate::internal::adapter::carried::{CarriedSlot, Held, LentMessage, SharedMessage};

#[cfg(test)]
#[path = "message_test.rs"]
mod tests;

/// A typed message on its way through the kernel, taken out once.
///
/// The kernel carries a message as a value that is `Send + Sync` and can be
/// read only by reference, while a typed actor takes its messages by value
/// and asks only `Send` of them. The actor that receives the envelope takes
/// the message out; every other holder of the envelope, such as the dead
/// letters of an actor that has stopped, finds the message still inside.
///
/// A reader takes the message out to read it with no lock held and puts it
/// back, as two threads cannot share `&T` when `T` is only `Send`. Whoever
/// finds the message lent out, a second reader of the same event or the
/// actor taking it, waits with no lock held until it is back, so every reader
/// reads it, as every subscriber of Pekko's `DeadLetter` reads its message.
/// A reader that reads the same envelope again from inside its own reading
/// waits for itself and never returns.
///
/// The check of `serialize-messages` shows the message to a serializer, which may keep it. From then
/// on the envelope and the others hold the message together, until the envelope is the last one.
///
/// The envelope knows the type of its message without lending it, so a
/// reader that asks for another type reads nothing at once, even while the
/// message is lent out.
pub(crate) struct CarriedMessage<T> {
  slot: Mutex<CarriedSlot<T>>,
  message_type: TypeId,
  message_name: &'static str,
}

impl<T: Send + 'static> CarriedMessage<T> {
  /// Gives the kernel the envelope, which has the markers of its message.
  pub(crate) fn into_message(self) -> Message {
    Message::from_envelope(self)
  }
}

impl<T: 'static> CarriedMessage<T> {
  /// Puts `message` in an envelope.
  pub(crate) fn new(message: T) -> Self {
    let message_type = Self::type_of(&message);
    Self { slot: Mutex::new(CarriedSlot::Inside(Held::Owned(message))), message_type, message_name: type_name::<T>() }
  }

  /// Returns an envelope whose message has already been taken.
  ///
  /// A behavior takes its message by value, so once it has answered
  /// `unhandled` the actor no longer holds the message: the
  /// `UnhandledMessage` it publishes carries this envelope.
  pub(crate) fn empty() -> Self {
    Self { slot: Mutex::new(CarriedSlot::Empty), message_type: TypeId::of::<T>(), message_name: type_name::<T>() }
  }

  /// Whether the message is a `U`: the boxed value's type for a boxed
  /// message, `T` otherwise.
  pub(crate) fn carries<U: 'static>(&self) -> bool {
    self.message_type == TypeId::of::<U>()
  }

  fn type_of(message: &T) -> TypeId {
    match (message as &dyn Any).downcast_ref::<Box<dyn Any + Send>>() {
      | Some(boxed) => (**boxed).type_id(),
      | None => TypeId::of::<T>(),
    }
  }
}

impl CarriedMessage<Box<dyn Any + Send>> {
  /// Keeps the name captured before boxing alongside the type id supplied by `Any`.
  pub(crate) fn erased(message: Box<dyn Any + Send>, message_name: &'static str) -> Self {
    Self { message_name, ..Self::new(message) }
  }
}

impl<T: Send + 'static> MessageEnvelope for CarriedMessage<T> {
  type Message = T;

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

impl<T: Send + 'static> MessageTransport for CarriedMessage<T> {
  fn share(&self, cast: MessageCast) -> Option<Message> {
    LentMessage::lend(self).share(cast)
  }

  fn rewrap(&self, decoded: Message, cast: MessageCast) -> Result<Message, SerializationError> {
    let mut message_name = cast.type_name();
    let value = cast.own(decoded).or_else(|decoded| {
      let takes_any = TypeId::of::<T>() == TypeId::of::<Box<dyn Any + Send>>();
      if takes_any {
        message_name = decoded.payload_type_name();
        return decoded.try_into_erased_payload();
      }
      Err(decoded)
    });
    let envelope = match value {
      | Ok(value) => LentMessage::<T>::unerased(value).map(Self::new),
      | Err(decoded) => Self::shared(decoded, cast),
    };
    let envelope = envelope.ok_or_else(|| {
      SerializationError::new(SerializationErrorKind::ClassCast, "cannot deliver the decoded typed message")
    })?;
    Ok(Self { message_name, ..envelope }.into_message())
  }
}

impl<T: 'static> CarriedMessage<T> {
  /// Puts a message in an envelope that others hold too, if `T` can be that message.
  fn shared(message: Message, cast: MessageCast) -> Option<Self> {
    let message_type = message.inspect_payload(Any::type_id);
    if ![message_type, TypeId::of::<Box<dyn Any + Send>>()].contains(&TypeId::of::<T>()) {
      return None;
    }
    let message_name = message.payload_type_name();
    let held = Held::Shared(Box::new(SharedMessage { message, cast }));
    Some(Self { slot: Mutex::new(CarriedSlot::Inside(held)), message_type, message_name })
  }

  /// Takes the message out for good, leaving the envelope empty, once no
  /// reader has it out.
  ///
  /// Returns `None` too while the message [is held](Self::holds_message) by somebody else and cannot
  /// be cloned.
  pub(crate) fn take(&self) -> Option<T> {
    LentMessage::lend(self).into_value()
  }

  /// Returns whether the message is still here after a [`take`](Self::take) that had none.
  pub(crate) fn holds_message(&self) -> bool {
    matches!(*self.slot.lock(), CarriedSlot::Inside(_))
  }

  /// Takes the message out until [`put_back`](Self::put_back), once no
  /// other reader has it out. A message that nobody else holds any more is owned again.
  pub(crate) fn lend_out(&self) -> Option<Held<T>> {
    let held = loop {
      {
        let mut slot = self.slot.lock();
        match mem::replace(&mut *slot, CarriedSlot::Lent) {
          | CarriedSlot::Inside(held) => break held,
          | CarriedSlot::Empty => {
            *slot = CarriedSlot::Empty;
            return None;
          },
          | CarriedSlot::Lent => {},
        }
      }
      hint::spin_loop();
    };
    let Held::Shared(shared) = held else { return Some(held) };
    let SharedMessage { message, cast } = *shared;
    Some(match cast.own(message) {
      | Ok(value) => Held::Owned(LentMessage::unerased(value).expect("a shared message was a `T`")),
      | Err(message) => Held::Shared(Box::new(SharedMessage { message, cast })),
    })
  }
}

impl<T> CarriedMessage<T> {
  /// Puts a message lent out with [`lend_out`](Self::lend_out) back.
  pub(crate) fn put_back(&self, message: Held<T>) {
    self.settle(CarriedSlot::Inside(message));
  }

  /// Leaves the envelope of a lent message empty.
  pub(crate) fn close(&self) {
    self.settle(CarriedSlot::Empty);
  }

  fn settle(&self, settled: CarriedSlot<T>) {
    let mut slot = self.slot.lock();
    debug_assert!(matches!(*slot, CarriedSlot::Lent), "only a lent message goes back into its envelope");
    *slot = settled;
  }
}

/// Two envelopes carry the same message when their messages are equal.
///
/// `watch_with` hands the kernel the message in an envelope, and the kernel
/// compares a second registration with the first one by this equality, as
/// Pekko's `checkWatchingSame` compares the messages with `!=`.
///
/// The messages are lent out of their envelopes, the one at the lower address
/// first, compared with no lock held, and put back when the lent messages are
/// dropped, even if `T::eq` panics, so `T::eq` never runs inside a lock and
/// two threads comparing the same two envelopes the other way round do not
/// wait for each other.
impl<T: PartialEq + 'static> PartialEq for CarriedMessage<T> {
  fn eq(&self, other: &Self) -> bool {
    if ptr::eq(self, other) {
      return true;
    }
    let (mine, theirs) = LentMessage::lend_both(self, other);
    mine.message() == theirs.message()
  }
}
