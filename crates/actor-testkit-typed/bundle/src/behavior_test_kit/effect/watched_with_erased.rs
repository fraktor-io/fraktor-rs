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

//! The effect of calling `ActorContext::watch_with` from a heterogeneous nested
//! behavior whose message type differs from the outer test kit's message type.

use std::{
  any::Any,
  convert::Infallible,
  fmt,
  panic::{self, AssertUnwindSafe},
  sync::{Arc, Mutex, PoisonError},
};

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use super::Effect;

/// Compares two erased watch notification messages of the same runtime type.
type MessageEquality = fn(&(dyn Any + Send), &(dyn Any + Send)) -> bool;

/// A `watch_with` effect recorded when a nested behavior inside a heterogeneous
/// interceptor watches an actor with a message whose type differs from the
/// outer [`BehaviorTestKit`](crate::behavior_test_kit::BehaviorTestKit)'s
/// message type.
#[derive(Clone)]
pub struct WatchedWithErased {
  target: ActorRef<Infallible>,
  message: Arc<Mutex<Option<Box<dyn Any + Send>>>>,
  eq_fn: MessageEquality,
}

impl WatchedWithErased {
  /// Creates a recorded `WatchedWithErased` effect.
  pub(crate) fn new(target: ActorRef<Infallible>, message: Box<dyn Any + Send>, eq_fn: MessageEquality) -> Self {
    Self { target, message: Arc::new(Mutex::new(Some(message))), eq_fn }
  }

  /// Compares the messages of a caller that brings no comparison: none equals another one.
  pub(crate) fn never_equal(_: &(dyn Any + Send), _: &(dyn Any + Send)) -> bool {
    false
  }

  /// Returns the effect that the test kit of an actor with the message type `U` shows: a message of this type
  /// becomes typed, and one of another type stays erased.
  pub(crate) fn into_effect<U: Send + 'static>(self) -> Effect<U> {
    let message = self.message.lock().unwrap_or_else(PoisonError::into_inner).take();
    match message.map(|message| message.downcast::<U>()) {
      | Some(Ok(message)) => Effect::WatchedWith(self.target, *message),
      | Some(Err(message)) => Effect::WatchedWithErased(Self::new(self.target, message, self.eq_fn)),
      | None => Effect::WatchedWithErased(self),
    }
  }

  /// Creates an expected `WatchedWithErased` effect for equality assertions.
  pub fn expected<U: PartialEq + Send + 'static>(target: &ActorRef<Infallible>, message: U) -> Self {
    fn eq_typed<U: PartialEq + 'static>(left: &(dyn Any + Send), right: &(dyn Any + Send)) -> bool {
      match (left.downcast_ref::<U>(), right.downcast_ref::<U>()) {
        | (Some(l), Some(r)) => l == r,
        | _ => false,
      }
    }
    Self::new(target.clone(), Box::new(message), eq_typed::<U>)
  }

  /// Returns the watched actor reference.
  pub fn target(&self) -> &ActorRef<Infallible> {
    &self.target
  }

  /// Borrows the recorded watch notification message as `&U` when it has type `U`.
  pub fn with_message<U: 'static, R>(&self, f: impl FnOnce(&U) -> R) -> Option<R> {
    let message = self.message.lock().unwrap_or_else(PoisonError::into_inner).take();
    let result = panic::catch_unwind(AssertUnwindSafe(|| message.as_ref().and_then(|m| m.downcast_ref::<U>()).map(f)));
    if let Some(msg) = message {
      let prev = self.message.lock().unwrap_or_else(PoisonError::into_inner).replace(msg);
      drop(prev);
    }
    match result {
      | Ok(value) => value,
      | Err(payload) => panic::resume_unwind(payload),
    }
  }
}

impl PartialEq for WatchedWithErased {
  fn eq(&self, other: &Self) -> bool {
    if self.target != other.target {
      return false;
    }
    if Arc::ptr_eq(&self.message, &other.message) {
      return true;
    }
    let left = self.message.lock().unwrap_or_else(PoisonError::into_inner).take();
    let right = other.message.lock().unwrap_or_else(PoisonError::into_inner).take();
    let result = panic::catch_unwind(AssertUnwindSafe(|| match (left.as_ref(), right.as_ref()) {
      | (Some(l), Some(r)) => (self.eq_fn)(&**l, &**r),
      | _ => false,
    }));
    if let Some(msg) = left {
      let prev = self.message.lock().unwrap_or_else(PoisonError::into_inner).replace(msg);
      drop(prev);
    }
    if let Some(msg) = right {
      let prev = other.message.lock().unwrap_or_else(PoisonError::into_inner).replace(msg);
      drop(prev);
    }
    match result {
      | Ok(equal) => equal,
      | Err(payload) => panic::resume_unwind(payload),
    }
  }
}

impl Eq for WatchedWithErased {}

impl fmt::Debug for WatchedWithErased {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("WatchedWithErased").field("target", &self.target).finish_non_exhaustive()
  }
}
