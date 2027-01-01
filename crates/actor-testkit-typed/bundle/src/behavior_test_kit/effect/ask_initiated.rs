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

//! The effect of initiating an `ActorContext::ask`.

use std::{
  any::{Any, TypeId},
  convert::Infallible,
  error::Error,
  fmt,
  marker::PhantomData,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{drop_one_by_one::DropOneByOne, routing::TimeoutError};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  context::{AskRequest, ErasedAskResponseMapper},
};

use crate::behavior_test_kit::{kept_value::KeptValue, BehaviorTestKit};
use std::any;

/// An ask initiated by a behavior through `ActorContext::ask`.
///
/// Mirrors `Effect.AskInitiated`. Equality compares `(target, response_timeout,
/// response_type)` only, matching Pekko's first parameter list.
pub struct AskInitiated<T: 'static> {
  target: ActorRef<Infallible>,
  response_timeout: Duration,
  response_type: TypeId,
  response_type_name: &'static str,
  request_type_name: &'static str,
  /// This and the mapper are values of the user. The effect may be the last to hold them, and drops
  /// each by itself, so that two that panic do not end the process.
  ask_message: DropOneByOne<Option<Arc<dyn Any + Send + Sync>>>,
  map_response: DropOneByOne<Option<ErasedAskResponseMapper<Box<dyn Any + Send>>>>,
  completed: Arc<AtomicBool>,
  emitted: bool,
  _target: PhantomData<fn() -> T>,
}

impl<T: 'static> AskInitiated<T> {
  /// Creates an expected `AskInitiated` effect for equality assertions.
  ///
  /// Mirrors `Effects.askInitiated(target, responseTimeout, responseClass)`.
  /// Calling [`Self::respond_with`] or [`Self::timeout`] on an expected
  /// instance panics, as in Pekko.
  pub fn expected<Req: 'static, Res: 'static>(target: &ActorRef<Req>, response_timeout: Duration) -> Self {
    Self {
      target: target.to_nothing(),
      response_timeout,
      response_type: TypeId::of::<Res>(),
      response_type_name: any::type_name::<Res>(),
      request_type_name: any::type_name::<Req>(),
      ask_message: DropOneByOne::default(),
      map_response: DropOneByOne::default(),
      completed: Arc::new(AtomicBool::new(false)),
      emitted: false,
      _target: PhantomData,
    }
  }

  /// Creates a recorded `AskInitiated` effect from a sent [`AskRequest`].
  pub(crate) fn emitted(request: AskRequest<T>, reply_to: ActorRef<Box<dyn Any + Send>>) -> Self
  where
    T: Send,
  {
    let erased = request.map_target(|msg| {
      let boxed: Box<dyn Any + Send> = Box::new(msg);
      match boxed.downcast::<Box<dyn Any + Send>>() {
        | Ok(inner) => *inner,
        | Err(boxed) => boxed,
      }
    });
    Self::emitted_erased(erased, reply_to)
  }

  /// Creates a recorded `AskInitiated` effect from an erased [`AskRequest`].
  pub(crate) fn emitted_erased(
    request: AskRequest<Box<dyn Any + Send>>,
    reply_to: ActorRef<Box<dyn Any + Send>>,
  ) -> Self {
    let sent = request.send(reply_to);
    Self {
      target: sent.target().clone(),
      response_timeout: sent.response_timeout(),
      response_type: sent.response_type(),
      response_type_name: sent.response_type_name(),
      request_type_name: sent.request_type_name(),
      ask_message: DropOneByOne(sent.ask_message().cloned()),
      map_response: DropOneByOne(Some(Arc::clone(sent.map_response()))),
      completed: Arc::new(AtomicBool::new(false)),
      emitted: true,
      _target: PhantomData,
    }
  }

  /// Retypes the nominal target message type from `T` to `U` while keeping the
  /// erased response mapper intact.
  pub(crate) fn retype<U: 'static>(self) -> AskInitiated<U> {
    AskInitiated {
      target: self.target,
      response_timeout: self.response_timeout,
      response_type: self.response_type,
      response_type_name: self.response_type_name,
      request_type_name: self.request_type_name,
      ask_message: self.ask_message,
      map_response: self.map_response,
      completed: self.completed,
      emitted: self.emitted,
      _target: PhantomData,
    }
  }

  /// Returns the target actor reference with its message type erased.
  pub fn target(&self) -> &ActorRef<Infallible> {
    &self.target
  }

  /// Returns the response timeout configured for this ask.
  pub fn response_timeout(&self) -> Duration {
    self.response_timeout
  }

  /// Returns the `TypeId` of the expected response type.
  pub fn response_type_id(&self) -> TypeId {
    self.response_type
  }

  /// Borrows the captured request message as `&Req` when it has type `Req`.
  pub fn with_ask_message<Req: 'static, R>(&self, f: impl FnOnce(&Req) -> R) -> Option<R> {
    self.ask_message.as_ref().and_then(|msg| msg.downcast_ref::<Req>()).map(f)
  }

  /// Returns a cloned copy of the captured request message when it has type
  /// `Req`.
  pub fn ask_message_cloned<Req: Clone + 'static>(&self) -> Option<Req> {
    self.with_ask_message(Clone::clone)
  }

  /// Maps `response` into a behavior message `T` without completing the ask.
  ///
  /// Mirrors `AskInitiated.adaptResponse`.
  ///
  /// # Panics
  ///
  /// Panics if this effect was created with [`Self::expected`] or if `Res`
  /// does not match the ask's response type.
  pub fn adapt_response<Res: Send + 'static>(&self, response: Res) -> T {
    let erased = self.adapt_response_erased(response);
    Self::downcast_target(erased)
  }

  /// Maps `response` into an erased behavior message without completing the ask.
  ///
  /// # Panics
  ///
  /// Panics if this effect was created with [`Self::expected`] or if `Res`
  /// does not match the ask's response type.
  pub fn adapt_response_erased<Res: Send + 'static>(&self, response: Res) -> Box<dyn Any + Send> {
    // The response belongs to the ask until the mapper of the user takes it.
    let response = KeptValue::new(response);
    assert_eq!(
      TypeId::of::<Res>(),
      self.response_type,
      "ask expects response type {}, got {}",
      self.response_type_name,
      std::any::type_name::<Res>()
    );
    let mapper = self.mapper();
    mapper(Ok(Box::new(response.into_inner())))
  }

  /// Maps a default ask timeout into a behavior message `T` without completing
  /// the ask.
  ///
  /// Mirrors `AskInitiated.adaptTimeout()`.
  ///
  /// # Panics
  ///
  /// Panics if this effect was created with [`Self::expected`].
  pub fn adapt_timeout(&self) -> T {
    let message = self.default_timeout_message();
    self.adapt_timeout_with_message(&message)
  }

  /// Maps a timeout with `msg` into a behavior message `T` without completing
  /// the ask.
  ///
  /// Mirrors `AskInitiated.adaptTimeout(msg)`.
  ///
  /// # Panics
  ///
  /// Panics if this effect was created with [`Self::expected`].
  pub fn adapt_timeout_with_message(&self, msg: &str) -> T {
    let erased = self.adapt_timeout_with_message_erased(msg);
    Self::downcast_target(erased)
  }

  /// Maps a timeout with `msg` into an erased behavior message without
  /// completing the ask.
  ///
  /// # Panics
  ///
  /// Panics if this effect was created with [`Self::expected`].
  pub fn adapt_timeout_with_message_erased(&self, msg: &str) -> Box<dyn Any + Send> {
    let mapper = self.mapper();
    let timeout: Box<dyn Error + Send + Sync> = Box::new(TimeoutError::new(msg));
    mapper(Err(Arc::from(timeout)))
  }

  /// Completes this ask with `response` and runs the adapted message on
  /// `testkit`.
  ///
  /// Mirrors `AskInitiated.respondWith`.
  ///
  /// # Panics
  ///
  /// Panics if this effect was created with [`Self::expected`], or if the ask
  /// has already been completed or timed out.
  pub fn respond_with<Res: Send + 'static>(&self, testkit: &mut BehaviorTestKit<T>, response: Res)
  where
    T: Send,
  {
    let response = KeptValue::new(response);
    self.mark_completed();
    let adapted = self.adapt_response_erased(response.into_inner());
    testkit.run_any(adapted);
  }

  /// Completes this ask with a timeout and runs the adapted message on
  /// `testkit`.
  ///
  /// Mirrors `AskInitiated.timeout()`.
  ///
  /// # Panics
  ///
  /// Panics if this effect was created with [`Self::expected`], or if the ask
  /// has already been completed or timed out.
  pub fn timeout(&self, testkit: &mut BehaviorTestKit<T>)
  where
    T: Send,
  {
    self.mark_completed();
    let message = self.default_timeout_message();
    let adapted = self.adapt_timeout_with_message_erased(&message);
    testkit.run_any(adapted);
  }

  fn downcast_target(erased: Box<dyn Any + Send>) -> T {
    if TypeId::of::<T>() == TypeId::of::<Box<dyn Any + Send>>() {
      let wrapped: Box<dyn Any + Send> = Box::new(erased);
      *wrapped.downcast::<T>().expect("T is Box<dyn Any + Send>")
    } else {
      match erased.downcast::<T>() {
        | Ok(typed) => *typed,
        | Err(other) => {
          let _other = KeptValue::new(other);
          panic!("ask produced a message of another type (expected {})", std::any::type_name::<T>())
        },
      }
    }
  }

  fn mapper(&self) -> &ErasedAskResponseMapper<Box<dyn Any + Send>> {
    match &*self.map_response {
      | Some(mapper) => mapper,
      | None => panic!("Can only complete and ask from a BehaviorTestKit-emitted effect"),
    }
  }

  fn mark_completed(&self) {
    assert!(self.emitted, "Can only complete and ask from a BehaviorTestKit-emitted effect");
    assert!(!self.completed.swap(true, Ordering::AcqRel), "Can only complete the ask once");
  }

  fn default_timeout_message(&self) -> String {
    format!(
      "Ask timed out on [{:?}] after [{} ms]. Message of type [{}]. A typical reason for `AskTimeoutException` is \
       that the recipient actor didn't send a reply.",
      self.target,
      self.response_timeout.as_millis(),
      self.request_type_name,
    )
  }
}

impl<T: 'static> Clone for AskInitiated<T> {
  fn clone(&self) -> Self {
    Self {
      target: self.target.clone(),
      response_timeout: self.response_timeout,
      response_type: self.response_type,
      response_type_name: self.response_type_name,
      request_type_name: self.request_type_name,
      ask_message: self.ask_message.clone(),
      map_response: self.map_response.clone(),
      completed: Arc::clone(&self.completed),
      emitted: self.emitted,
      _target: PhantomData,
    }
  }
}

impl<T: 'static> PartialEq for AskInitiated<T> {
  fn eq(&self, other: &Self) -> bool {
    self.target == other.target
      && self.response_timeout == other.response_timeout
      && self.response_type == other.response_type
  }
}

impl<T: 'static> Eq for AskInitiated<T> {}

impl<T: 'static> fmt::Debug for AskInitiated<T> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter
      .debug_struct("AskInitiated")
      .field("target", &self.target)
      .field("response_timeout", &self.response_timeout)
      .field("response_type_name", &self.response_type_name)
      .finish()
  }
}
