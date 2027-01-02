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

//! The passage of a registered type between an owned value and a shared message.

use alloc::boxed::Box;
use core::any::{type_name, Any, TypeId};

use super::Message;

type Share = fn(Box<dyn Any + Send>) -> Result<Message, Box<dyn Any + Send>>;
type Own = fn(Message) -> Result<Box<dyn Any + Send>, Message>;
type Copied = fn(&Message) -> Option<Box<dyn Any + Send>>;

/// How the values of one type become a [`Message`] and leave it again.
///
/// A serializer reads a shared `Message`, and a typed actor takes its message by value. Pekko needs
/// neither step, because both hold a reference to one object.
#[doc(hidden)]
#[derive(Clone, Copy)]
pub struct MessageCast {
  type_name: &'static str,
  share: Share,
  own: Own,
  copy: Option<Copied>,
}

impl MessageCast {
  /// An unregistered decoded value can leave its message once the last other handle is gone.
  /// There is no registered conversion back into a shareable message.
  pub(crate) fn erased(type_name: &'static str) -> Self {
    Self { type_name, share: Err, own: Message::try_into_erased_payload, copy: None }
  }

  pub(crate) fn of<T: Any + Send + Sync>() -> Self {
    Self {
      type_name: type_name::<T>(),
      share: |value| value.downcast::<T>().map(|value| Message::new(*value)),
      own: Self::own_as::<T>,
      copy: None,
    }
  }

  /// The cast of a type whose value can also be had while others hold the message.
  pub(crate) fn copying<T: Any + Clone + Send + Sync>() -> Self {
    let copy: Copied = |message| message.downcast_ref::<T>().cloned().map(|value| Box::new(value) as _);
    Self { copy: Some(copy), ..Self::of::<T>() }
  }

  // `Message::new` returns a message it is given, so a `Message` holds no other one.
  fn own_as<T: Any + Send>(message: Message) -> Result<Box<dyn Any + Send>, Message> {
    if TypeId::of::<T>() == TypeId::of::<Message>() {
      return Ok(Box::new(message));
    }
    message.try_into_inner::<T>().map(|value| Box::new(value) as _)
  }

  /// Returns the Rust name of the type.
  pub const fn type_name(&self) -> &'static str {
    self.type_name
  }

  /// Makes `value` a message, or returns it when it is of another type.
  ///
  /// # Errors
  ///
  /// Returns `value` when it is not of the registered type.
  pub fn share(&self, value: Box<dyn Any + Send>) -> Result<Message, Box<dyn Any + Send>> {
    (self.share)(value)
  }

  /// Takes the value out of `message`. Runs no code of the user.
  ///
  /// # Errors
  ///
  /// Returns `message` when others hold it, or when it is of another type.
  pub fn own(&self, message: Message) -> Result<Box<dyn Any + Send>, Message> {
    (self.own)(message)
  }

  /// Returns whether the type was registered as one that can be cloned.
  pub const fn can_copy(&self) -> bool {
    self.copy.is_some()
  }

  /// Clones the value in `message`, if the type [can be cloned](Self::can_copy).
  ///
  /// This runs the `Clone` of the user, which may panic, and which may read any message again. So the
  /// caller lends no message meanwhile, and keeps every other value of the user in a guard of its own.
  pub fn copy(&self, message: &Message) -> Option<Box<dyn Any + Send>> {
    (self.copy?)(message)
  }
}
