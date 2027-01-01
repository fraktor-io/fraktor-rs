// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The effect of registering a message adapter.

use std::{
  any::{Any, TypeId},
  fmt,
  marker::PhantomData,
  sync::Arc,
};

use fraktor_actor_typed_kernel::context::ErasedMessageAdapter;

use crate::behavior_test_kit::kept_value::KeptValue;

/// A message adapter registered through `ActorContext::message_adapter`.
///
/// Mirrors `Effect.MessageAdapter`.
pub struct MessageAdapter<T: 'static> {
  message_type: TypeId,
  message_type_name: &'static str,
  adapt: ErasedMessageAdapter<Box<dyn Any + Send>>,
  _target: PhantomData<fn() -> T>,
}

impl<T: 'static> MessageAdapter<T> {
  /// Creates a recorded `MessageAdapter` effect whose output is already erased.
  pub(crate) fn new_erased(
    message_type: TypeId,
    message_type_name: &'static str,
    adapt: ErasedMessageAdapter<Box<dyn Any + Send>>,
  ) -> Self {
    Self { message_type, message_type_name, adapt, _target: PhantomData }
  }

  /// Retypes the nominal target message type from `T` to `U` while keeping the
  /// erased adapter intact.
  pub(crate) fn retype<U: 'static>(self) -> MessageAdapter<U> {
    MessageAdapter {
      message_type: self.message_type,
      message_type_name: self.message_type_name,
      adapt: self.adapt,
      _target: PhantomData,
    }
  }

  /// Returns the `TypeId` of the adapted input message type.
  pub fn message_type_id(&self) -> TypeId {
    self.message_type
  }

  /// Returns the Rust type name of the adapted input message type.
  pub fn message_type_name(&self) -> &'static str {
    self.message_type_name
  }

  /// Returns whether this adapter accepts messages of type `U`.
  pub fn is_for<U: 'static>(&self) -> bool {
    self.message_type == TypeId::of::<U>()
  }

  /// Applies the adapter function to `message`.
  ///
  /// # Panics
  ///
  /// Panics if `U` does not match the input type this adapter was registered
  /// for, or if the adapted output is not of type `T`.
  pub fn adapt<U: Send + 'static>(&self, message: U) -> T {
    let erased = self.adapt_erased(message);
    if TypeId::of::<T>() == TypeId::of::<Box<dyn Any + Send>>() {
      let wrapped: Box<dyn Any + Send> = Box::new(erased);
      *wrapped.downcast::<T>().expect("T is Box<dyn Any + Send>")
    } else {
      match erased.downcast::<T>() {
        | Ok(typed) => *typed,
        | Err(other) => {
          let _other = KeptValue::new(other);
          panic!("message adapter produced a message of another type (expected {})", std::any::type_name::<T>())
        },
      }
    }
  }

  /// Applies the adapter function to `message` and returns the adapted output
  /// with its type erased.
  ///
  /// # Panics
  ///
  /// Panics if `U` does not match the input type this adapter was registered
  /// for.
  pub fn adapt_erased<U: Send + 'static>(&self, message: U) -> Box<dyn Any + Send> {
    // The message belongs to the kit until the adapter of the user takes it.
    let message = KeptValue::new(message);
    assert!(
      self.is_for::<U>(),
      "message adapter expects {}, got {}",
      self.message_type_name,
      std::any::type_name::<U>()
    );
    (self.adapt)(Box::new(message.into_inner()))
  }
}

impl<T: 'static> Clone for MessageAdapter<T> {
  fn clone(&self) -> Self {
    Self {
      message_type: self.message_type,
      message_type_name: self.message_type_name,
      adapt: Arc::clone(&self.adapt),
      _target: PhantomData,
    }
  }
}

impl<T: 'static> PartialEq for MessageAdapter<T> {
  fn eq(&self, other: &Self) -> bool {
    self.message_type == other.message_type && Arc::ptr_eq(&self.adapt, &other.adapt)
  }
}

impl<T: 'static> Eq for MessageAdapter<T> {}

impl<T: 'static> fmt::Debug for MessageAdapter<T> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("MessageAdapter").field("message_type_name", &self.message_type_name).finish()
  }
}
