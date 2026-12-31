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

use crate::internal::adapter::carried::{CarriedSlot, ErasedCarriedMessage, Held, LentMessage, SharedMessage};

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
/// message is lent out. For concrete `T`, the type id and name are compile-time
/// constants, so the envelope stores only the lending slot.
pub(crate) struct CarriedMessage<T> {
  slot: Mutex<CarriedSlot<T>>,
}

impl<T: Send + 'static> CarriedMessage<T> {
  /// Gives the kernel the envelope, which has the markers of its message.
  ///
  /// When `T` is `Box<dyn Any + Send>`, promotes into [`ErasedCarriedMessage`]
  /// so the concrete boxed type id and name are preserved; for every concrete
  /// `T`, LLVM folds this branch away at compile time.
  pub(crate) fn into_message(self) -> Message {
    if TypeId::of::<T>() == TypeId::of::<Box<dyn Any + Send>>() {
      let mut value = Some(self);
      let boxed = (&mut value as &mut dyn Any)
        .downcast_mut::<Option<CarriedMessage<Box<dyn Any + Send>>>>()
        .and_then(Option::take)
        .expect("T is Box<dyn Any + Send>");
      return ErasedCarriedMessage::from_carried(boxed).into_message();
    }
    Message::from_envelope(self)
  }
}

impl<T: 'static> CarriedMessage<T> {
  /// Puts `message` in an envelope.
  pub(crate) fn new(message: T) -> Self {
    Self { slot: Mutex::new(CarriedSlot::Inside(Held::Owned(message))) }
  }

  /// Returns an envelope whose message has already been taken.
  ///
  /// A behavior takes its message by value, so once it has answered
  /// `unhandled` the actor no longer holds the message: the
  /// `UnhandledMessage` it publishes carries this envelope.
  pub(crate) fn empty() -> Self {
    Self { slot: Mutex::new(CarriedSlot::Empty) }
  }

  /// Whether the message is a `U`.
  pub(crate) fn carries<U: 'static>() -> bool {
    TypeId::of::<T>() == TypeId::of::<U>()
  }
}

impl CarriedMessage<Box<dyn Any + Send>> {
  /// Reads the concrete `TypeId` of the boxed payload without acquiring the
  /// spinlock (caller owns `self` uniquely).
  pub(super) fn erased_type_id(&mut self) -> TypeId {
    match self.slot.get_mut() {
      | CarriedSlot::Inside(Held::Owned(boxed)) => (**boxed).type_id(),
      | CarriedSlot::Inside(Held::Shared(shared)) => shared.message.inspect_payload(Any::type_id),
      | CarriedSlot::Empty | CarriedSlot::Lent => TypeId::of::<Box<dyn Any + Send>>(),
    }
  }
}

impl<T: Send + 'static> MessageEnvelope for CarriedMessage<T> {
  type Message = T;

  fn message_type_id(&self) -> TypeId {
    TypeId::of::<T>()
  }

  fn message_type_name(&self) -> &'static str {
    type_name::<T>()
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
    let envelope = match cast.own(decoded) {
      | Ok(value) => LentMessage::<T>::unerased(value).map(Self::new),
      | Err(decoded) => Self::shared(decoded, cast),
    };
    let envelope = envelope.ok_or_else(|| {
      SerializationError::new(SerializationErrorKind::ClassCast, "cannot deliver the decoded typed message")
    })?;
    Ok(envelope.into_message())
  }
}

impl<T: 'static> CarriedMessage<T> {
  /// Puts a message in an envelope that others hold too, if `T` can be that message.
  pub(super) fn shared(message: Message, cast: MessageCast) -> Option<Self> {
    let message_type = message.inspect_payload(Any::type_id);
    if ![message_type, TypeId::of::<Box<dyn Any + Send>>()].contains(&TypeId::of::<T>()) {
      return None;
    }
    let held = Held::Shared(Box::new(SharedMessage { message, cast }));
    Some(Self { slot: Mutex::new(CarriedSlot::Inside(held)) })
  }

  /// Takes the message out without locking when the caller holds the sole
  /// handle to the envelope's `Message`.
  pub(crate) fn take_unique(&mut self) -> Option<T> {
    let slot = self.slot.get_mut();
    match mem::replace(slot, CarriedSlot::Empty) {
      | CarriedSlot::Inside(Held::Owned(value)) => Some(value),
      | CarriedSlot::Inside(Held::Shared(shared)) => {
        let SharedMessage { message, cast } = *shared;
        match cast.own(message) {
          | Ok(value) => Some(LentMessage::unerased(value).expect("a shared message was a `T`")),
          | Err(message) => {
            *slot = CarriedSlot::Inside(Held::Shared(Box::new(SharedMessage { message, cast })));
            self.take()
          },
        }
      },
      | CarriedSlot::Empty => None,
      | CarriedSlot::Lent => {
        debug_assert!(false, "a uniquely owned envelope cannot be lent out");
        None
      },
    }
  }

  /// Puts a message that [`take_unique`](Self::take_unique) took out back, without locking.
  pub(crate) fn put_back_unique(&mut self, message: T) {
    *self.slot.get_mut() = CarriedSlot::Inside(Held::Owned(message));
  }

  /// Takes the message out for good, leaving the envelope empty, once no
  /// reader has it out.
  ///
  /// Returns `None` too while the message [is held](Self::holds_message) by somebody else and cannot
  /// be cloned.
  pub(crate) fn take(&self) -> Option<T> {
    let shared = loop {
      {
        let mut slot = self.slot.lock();
        match mem::replace(&mut *slot, CarriedSlot::Empty) {
          | CarriedSlot::Inside(Held::Owned(value)) => return Some(value),
          | CarriedSlot::Inside(Held::Shared(shared)) => {
            *slot = CarriedSlot::Lent;
            break shared;
          },
          | CarriedSlot::Empty => return None,
          | CarriedSlot::Lent => *slot = CarriedSlot::Lent,
        }
      }
      hint::spin_loop();
    };
    let SharedMessage { message, cast } = *shared;
    let held = match cast.own(message) {
      | Ok(value) => Held::Owned(LentMessage::unerased(value).expect("a shared message was a `T`")),
      | Err(message) => Held::Shared(Box::new(SharedMessage { message, cast })),
    };
    LentMessage::from_lent(self, held).into_value()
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
