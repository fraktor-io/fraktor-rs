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

//! Type-erased request payload for `ActorContext::ask_erased`.

use alloc::{boxed::Box, sync::Arc};
use core::{
  any::{self, Any, TypeId},
  convert::Infallible,
  error::Error,
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  message::Message,
  pattern::{ErrorMessage, StatusReply},
};

use crate::{
  actor_ref::ActorRef,
  context::SentAsk,
  internal::adapter::carried::{CarriedMessage, ErasedCarriedMessage},
};

/// Unwraps a raw `Message` reply into `Result<Res, Arc<dyn Error + Send + Sync>>`
/// without spinning or panicking if an external caller still holds a clone of
/// the payload. Type mismatches still panic so `ActorAdapter` surfaces
/// `Signal::MessageAdaptionFailure` as Pekko does for `ClassCastException`.
fn unwrap_raw_reply<Res: Send + 'static>(msg: Message) -> Result<Res, Arc<dyn Error + Send + Sync>> {
  match msg.try_into_inner::<Res>() {
    | Ok(value) => Ok(value),
    | Err(returned) if returned.downcast_ref::<Res>().is_some() => {
      let err: Box<dyn Error + Send + Sync> =
        Box::new(ErrorMessage::new("ask response payload is still shared and cannot be moved out by value"));
      Err(Arc::from(err))
    },
    | Err(_) => panic!("ask response type mismatch"),
  }
}

/// Extracts a reply carried in [`ErasedCarriedMessage`] (from the
/// original erased reply ref), `CarriedMessage<Res>` (from a resolved
/// `ActorRef<Res>`), or a raw `Res` (from `classic_ref().to_typed::<Res>()`).
fn take_carried_reply<Res: Send + 'static>(message: Message) -> Result<Box<dyn Any + Send>, Message> {
  if let Some(carried) = message.downcast_ref::<ErasedCarriedMessage>() {
    return carried.take().ok_or(message);
  }
  if let Some(carried) = message.downcast_ref::<CarriedMessage<Res>>() {
    return carried.take().map(|value| Box::new(value) as Box<dyn Any + Send>).ok_or(message);
  }
  let message = StatusReply::retyped(TypeId::of::<Res>(), message);
  message.try_into_inner::<Res>().map(|value| Box::new(value) as Box<dyn Any + Send>)
}

/// Extracts a status reply as [`take_carried_reply`] does, and takes a `Res` out of the
/// `StatusReply<Message>` that a classic actor or remoting sends.
fn take_status_reply<Res: Send + 'static>(message: Message) -> Result<Box<dyn Any + Send>, Message> {
  take_carried_reply::<StatusReply<Res>>(message).or_else(|message| {
    StatusReply::<Res>::try_from_message(message).map(|reply| Box::new(reply) as Box<dyn Any + Send>)
  })
}

/// Erased ask response mapper. Its failure is whatever failed the ask, as in
/// the `Try[Res]` of Pekko's `mapResponse` (`ActorContextImpl.scala:230-234`).
pub type ErasedAskResponseMapper<T> =
  Arc<dyn Fn(Result<Box<dyn Any + Send>, Arc<dyn Error + Send + Sync>>) -> T + Send + Sync>;

/// Erased ask request factory.
///
/// Receives an erased `reply_to` reference, makes the request with it, and
/// returns what sends the request. An ask waits for its outcome only once both
/// have run, as `AskPattern.askClassic` makes the request, sends it and then
/// returns the future (`AskPattern.scala:178-183`).
pub type ErasedAskRequestFactory = Box<dyn FnOnce(ActorRef<Box<dyn Any + Send>>) -> ErasedAskRequestSender + Send>;

/// Erased ask request sender.
///
/// Sends the request it was made with to the target, and optionally returns an
/// `Arc` clone of the request message for `Effect::AskInitiated` inspection.
pub type ErasedAskRequestSender = Box<dyn FnOnce() -> Option<Arc<dyn Any + Send + Sync>> + Send>;

/// Type-erased description of an `ActorContext::ask` call.
///
/// Bundles the target, timeout, type metadata, request factory, and response
/// mapper so `ActorContext::ask_erased` remains object-safe.
pub struct AskRequest<T: 'static> {
  target: ActorRef<Infallible>,
  response_timeout: Duration,
  response_type: TypeId,
  response_type_name: &'static str,
  request_type_name: &'static str,
  take_reply: fn(Message) -> Result<Box<dyn Any + Send>, Message>,
  create_request: ErasedAskRequestFactory,
  map_response: ErasedAskResponseMapper<T>,
}

impl<T: 'static> AskRequest<T> {
  /// Erases the request and response types of an `ask` operation.
  ///
  /// # Panics
  ///
  /// Does not panic itself. The mapper that [`map_response`](Self::map_response)
  /// returns panics when the reply it is given is not a `Res`.
  pub fn new<Req: Clone + Send + Sync + 'static, Res: Send + 'static>(
    target: &ActorRef<Req>,
    response_timeout: Duration,
    create_request: impl FnOnce(ActorRef<Res>) -> Req + Send + 'static,
    map_response: impl Fn(Result<Res, Arc<dyn Error + Send + Sync>>) -> T + Send + Sync + 'static,
  ) -> Self {
    let target_ref = target.clone();
    let target_nothing = target.to_nothing();
    let create_request: ErasedAskRequestFactory = Box::new(move |reply_to_erased| {
      let req = create_request(reply_to_erased.typed::<Res>());
      Box::new(move || {
        let copy = req.clone();
        target_ref.tell(req);
        Some(Arc::new(copy) as Arc<dyn Any + Send + Sync>)
      })
    });
    let mapper: ErasedAskResponseMapper<T> = Arc::new(move |res| {
      let typed = res.and_then(|boxed| match boxed.downcast::<Res>() {
        | Ok(value) => Ok(*value),
        | Err(boxed) => match boxed.downcast::<Message>() {
          | Ok(kernel_msg) => unwrap_raw_reply::<Res>(*kernel_msg),
          | Err(_) => panic!("ask response type mismatch"),
        },
      });
      map_response(typed)
    });
    Self {
      target: target_nothing,
      response_timeout,
      response_type: TypeId::of::<Res>(),
      response_type_name: any::type_name::<Res>(),
      request_type_name: any::type_name::<Req>(),
      take_reply: take_carried_reply::<Res>,
      create_request,
      map_response: mapper,
    }
  }

  /// Erases an ask that expects a [`StatusReply<Res>`] and gives `map_response` its value or its error.
  pub(crate) fn with_status<Req: Clone + Send + Sync + 'static, Res: Send + 'static>(
    target: &ActorRef<Req>,
    response_timeout: Duration,
    create_request: impl FnOnce(ActorRef<StatusReply<Res>>) -> Req + Send + 'static,
    map_response: impl Fn(Result<Res, Arc<dyn Error + Send + Sync>>) -> T + Send + Sync + 'static,
  ) -> Self {
    let unwrap = move |reply: Result<StatusReply<Res>, _>| map_response(reply.and_then(StatusReply::into_result));
    Self { take_reply: take_status_reply::<Res>, ..Self::new(target, response_timeout, create_request, unwrap) }
  }

  /// Returns the target actor reference with its message type erased.
  pub fn target(&self) -> &ActorRef<Infallible> {
    &self.target
  }

  /// Returns the timeout configured for this ask.
  pub fn response_timeout(&self) -> Duration {
    self.response_timeout
  }

  /// Returns the `TypeId` of the expected response message.
  pub fn response_type(&self) -> TypeId {
    self.response_type
  }

  /// Returns the type name of the expected response message.
  pub fn response_type_name(&self) -> &'static str {
    self.response_type_name
  }

  /// Returns the type name of the request message.
  pub fn request_type_name(&self) -> &'static str {
    self.request_type_name
  }

  /// Returns the response mapper.
  pub fn map_response(&self) -> &ErasedAskResponseMapper<T> {
    &self.map_response
  }

  /// Returns the extractor that takes the carried reply from a kernel
  /// [`Message`] whether it arrived boxed, carried, or raw.
  pub(crate) fn take_reply(&self) -> fn(Message) -> Result<Box<dyn Any + Send>, Message> {
    self.take_reply
  }

  /// Transforms the mapped target message type from `T` to `U`.
  pub fn map_target<U: 'static>(self, map: impl Fn(T) -> U + Send + Sync + 'static) -> AskRequest<U> {
    let prev = self.map_response;
    let map_response: ErasedAskResponseMapper<U> = Arc::new(move |res| map(prev(res)));
    AskRequest {
      target: self.target,
      response_timeout: self.response_timeout,
      response_type: self.response_type,
      response_type_name: self.response_type_name,
      request_type_name: self.request_type_name,
      take_reply: self.take_reply,
      create_request: self.create_request,
      map_response,
    }
  }

  /// Makes the request with `reply_to` and returns what sends it.
  pub(crate) fn create(self, reply_to: ActorRef<Box<dyn Any + Send>>) -> ErasedAskRequestSender {
    (self.create_request)(reply_to)
  }

  /// Makes the request with `reply_to`, sends it, and returns the sent ask
  /// metadata, captured request message, and response mapper.
  pub fn send(self, reply_to: ActorRef<Box<dyn Any + Send>>) -> SentAsk<T> {
    let ask_message = (self.create_request)(reply_to)();
    SentAsk {
      target: self.target,
      response_timeout: self.response_timeout,
      response_type: self.response_type,
      response_type_name: self.response_type_name,
      request_type_name: self.request_type_name,
      ask_message,
      map_response: self.map_response,
    }
  }
}
