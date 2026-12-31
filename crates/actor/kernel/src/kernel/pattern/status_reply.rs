// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Success and failure envelopes for actor replies.

use alloc::boxed::Box;
use alloc::string::{String, ToString};
use core::error::Error;
use core::fmt;
use core::future::Future;

use crate::kernel::message::Message;
use crate::kernel::pattern::{ErrorMessage, StatusReplyAck};
use crate::kernel::sync::Arc;

use core::any::{self, Any, TypeId};

#[cfg(test)]
#[path = "status_reply_test.rs"]
mod tests;

/// An actor reply carrying either a value of type `T` or a recoverable error.
///
/// Mirrors `org.apache.pekko.pattern.StatusReply[+T]` (`StatusReply.scala:39`),
/// which classic and typed actors share. An error keeps its concrete type so a
/// recipient can downcast it.
///
/// A typed actor answers with the type its protocol names, such as
/// `StatusReply<Cookies>`. A classic actor answers with `StatusReply<Message>`,
/// the default, or with [`StatusReply::ack`]. A classic reference erases the
/// type of what it is told, so
/// [`ActorRef::ask_with_status`](crate::kernel::actor::actor_ref::ActorRef::ask_with_status)
/// and the remote serializer recognize these two types and no other `T`
/// (see [`from_message`](Self::from_message)). The default does not steer type
/// inference, so a classic actor wraps any other value itself:
///
/// ```
/// use fraktor_actor_kernel::kernel::{message::Message, pattern::StatusReply};
///
/// let reply: StatusReply = StatusReply::success(Message::new(42_u32));
/// # assert!(reply.is_success());
/// assert!(StatusReply::from_message(&Message::new(reply)).is_some());
/// assert!(StatusReply::from_message(&Message::new(StatusReply::ack())).is_some());
/// // The type argument is `u32`, not `Message`.
/// assert!(StatusReply::from_message(&Message::new(StatusReply::success(42_u32))).is_none());
/// ```
///
/// Its `Debug` is the reply's rendering: `Success(<value>)`, `Error(<text>)` for
/// a text error, and `Error(<type>: <error's Debug>)` for any other error.
/// Pekko's `toString` renders `Error(<exception>)` and leaves the type to the
/// exception's own `toString`, which on the JVM normally starts with the class
/// name. The port names the type itself, as [`core::any::type_name`] of the
/// error given to [`error`](Self::error), and renders the error only through
/// its own `Debug`, so an error that hides its value from `Debug` stays hidden.
/// The type name is the compiler's rendering and is not a stable string.
#[derive(Clone)]
pub struct StatusReply<T = Message> {
  result: Result<T, Arc<dyn Error + Send + Sync>>,
  // The type name of the error, recorded where its concrete type is known.
  error_type: Option<&'static str>,
}

impl<T> StatusReply<T> {
  /// Creates a successful reply carrying `value`.
  ///
  /// Mirrors `StatusReply.success` (`StatusReply.scala:90`).
  pub const fn success(value: T) -> Self {
    Self { result: Ok(value), error_type: None }
  }

  /// Creates a failed reply whose error is an [ErrorMessage].
  pub fn error_message(message: impl Into<String>) -> Self {
    Self::error(ErrorMessage(message.into()))
  }

  /// Creates a failed reply preserving the original error and its concrete type.
  pub fn error<E: Error + Send + Sync + 'static>(error: E) -> Self {
    let error: Box<dyn Error + Send + Sync> = Box::new(error);
    Self { result: Err(Arc::from(error)), error_type: Some(any::type_name::<E>()) }
  }

  /// Creates a reply from `result`, keeping only the text of an error.
  ///
  /// Mirrors Pekko's `StatusReply.fromTry`: `Ok` becomes a success, and `Err`
  /// becomes an [ErrorMessage] with the error's `Display` text. Pekko uses the
  /// exception's class name when its message is `null`; a Rust error has no
  /// `null` text, so an empty text is replaced with
  /// [`core::any::type_name`] of `E`. That name is the compiler's rendering
  /// and is not a stable string.
  ///
  /// Pekko's Java API `fromCallable` is this function applied to the result
  /// of a closure that returns `Result`.
  pub fn from_result<E: Error>(result: Result<T, E>) -> Self {
    match result {
      | Ok(value) => Self::success(value),
      | Err(error) => {
        let text = error.to_string();
        if text.is_empty() {
          Self::error_message(any::type_name::<E>())
        } else {
          Self::error_message(text)
        }
      },
    }
  }

  /// Creates a reply from `result`, keeping an error and its concrete type.
  ///
  /// Mirrors Pekko's `StatusReply.fromTryKeepException`. Pekko's Java API
  /// `fromCallableKeepException` is this function applied to the result of a
  /// closure that returns `Result`.
  pub fn from_result_keep_error<E: Error + Send + Sync + 'static>(result: Result<T, E>) -> Self {
    match result {
      | Ok(value) => Self::success(value),
      | Err(error) => Self::error(error),
    }
  }

  /// Returns whether this reply carries a successful value.
  pub fn is_success(&self) -> bool {
    self.result.is_ok()
  }

  /// Returns whether this reply carries an error.
  pub fn is_error(&self) -> bool {
    self.result.is_err()
  }

  /// Returns the successful value or the error carried by the reply.
  ///
  /// # Errors
  ///
  /// Returns the error that a failed reply carries.
  pub fn get_value(&self) -> Result<&T, &(dyn Error + Send + Sync + 'static)> {
    self.result.as_ref().map_err(Arc::as_ref)
  }

  /// Returns the carried error, if this is a failed reply.
  pub fn get_error(&self) -> Option<&(dyn Error + Send + Sync + 'static)> {
    self.get_value().err()
  }

  /// Returns the name of the type of the carried error, if this is a failed
  /// reply (Pekko's `getError.getClass.getName`).
  pub const fn error_type(&self) -> Option<&'static str> {
    self.error_type
  }

  /// Returns another handle on the error, if this is a failed reply. The value needs no `Clone`.
  pub fn failed_copy(&self) -> Option<Self> {
    let error = self.result.as_ref().err()?;
    Some(Self { result: Err(Arc::clone(error)), error_type: self.error_type })
  }

  /// Returns the outcome of a present reply. An absent reply matches neither outcome.
  pub fn match_reply(reply: Option<&Self>) -> Option<Result<&T, &(dyn Error + Send + Sync + 'static)>> {
    reply.map(Self::get_value)
  }

  /// Consumes this reply and returns its value or the error it carries.
  ///
  /// # Errors
  ///
  /// Returns the error that a failed reply carries.
  pub fn into_result(self) -> Result<T, Arc<dyn Error + Send + Sync>> {
    self.result
  }

  /// Unwraps a future that delivers a [StatusReply].
  ///
  /// Returns the successful value or propagates the original error from either
  /// the future or the reply.
  ///
  /// # Errors
  ///
  /// Returns the error of `future`, or the error that a failed reply carries.
  pub async fn flatten_status_future(
    future: impl Future<Output = Result<Self, Arc<dyn Error + Send + Sync>>>,
  ) -> Result<T, Arc<dyn Error + Send + Sync>> {
    future.await?.result
  }
}

impl StatusReply {
  /// Returns the status reply that `message` is, with its value as a [`Message`].
  ///
  /// `message` can hold a `StatusReply<Message>` or a `StatusReply<StatusReplyAck>`,
  /// the type of [`StatusReply::ack`]. The JVM erases the type argument, so
  /// Pekko recognizes a `StatusReply[T]` of every `T`. Rust keeps it, so a reply
  /// of any other `T`, such as `StatusReply<u32>`, gives `None`.
  pub fn from_message(message: &Message) -> Option<Self> {
    message.downcast_ref::<Self>().cloned().or_else(|| {
      let StatusReply { result, error_type } = message.downcast_ref::<StatusReply<StatusReplyAck>>()?.clone();
      Some(Self { result: result.map(Message::new), error_type })
    })
  }

  /// Returns `message` with the reply type `target`, if it is the same status reply in the other of
  /// the two types that [`from_message`](Self::from_message) knows.
  ///
  /// The bytes of an acknowledgement do not tell its Rust type, and a classic actor may answer with
  /// either type, but a typed receiver takes no other type than its own. Any other `target`, and a
  /// reply whose value is no acknowledgement, leave `message` as it is.
  pub fn retyped(target: TypeId, message: Message) -> Message {
    if target == message.payload_type_id() {
      message
    } else if target == TypeId::of::<Self>() {
      Self::from_message(&message).map_or(message, Message::new)
    } else if target == TypeId::of::<StatusReply<StatusReplyAck>>() {
      StatusReply::<StatusReplyAck>::typed_from_message(&message).map_or(message, Message::new)
    } else {
      message
    }
  }

  /// Takes the value out of its message with `cast`, or returns this reply when `cast` cannot.
  fn try_cast<T>(self, cast: impl FnOnce(Message) -> Result<T, Message>) -> Result<StatusReply<T>, Self> {
    match self.result {
      | Ok(value) => cast(value).map(StatusReply::success).map_err(Self::success),
      | Err(error) => Ok(StatusReply { result: Err(error), error_type: self.error_type }),
    }
  }
}

impl<T: Clone + 'static> StatusReply<T> {
  /// Returns the status reply that `message` is, for a receiver that knows the type `T` of the value.
  ///
  /// `message` can hold a `StatusReply<T>`, or a reply that [`from_message`](Self::from_message) knows
  /// and that is failed or has a `T` as its value. A classic actor and the remote serializer give the
  /// second one.
  pub fn typed_from_message(message: &Message) -> Option<Self> {
    message.downcast_ref::<Self>().cloned().or_else(|| {
      let clone = |value: Message| value.downcast_ref::<T>().cloned().ok_or(value);
      StatusReply::from_message(message)?.try_cast(|value| into_value(value).or_else(clone)).ok()
    })
  }
}

impl<T: 'static> StatusReply<T> {
  /// Takes the status reply out of `message`, as [`typed_from_message`](Self::typed_from_message)
  /// does, for a value that cannot be cloned. A failed reply has no value, so it is always taken.
  ///
  /// # Errors
  ///
  /// Returns the message when it is no such reply, or when others hold the value too.
  /// [`is_typed_in`](Self::is_typed_in) tells the two apart.
  pub fn try_from_message(message: Message) -> Result<Self, Message> {
    let message = match message.try_into_inner::<Self>() {
      | Ok(reply) => return Ok(reply),
      | Err(message) => message,
    };
    if let Some(failed) = message.downcast_ref::<Self>().and_then(Self::failed_copy) {
      return Ok(failed);
    }
    match message.try_into_inner::<StatusReply>() {
      | Ok(reply) => reply.try_cast(into_value).map_err(Message::new),
      | Err(message) => {
        StatusReply::from_message(&message).and_then(|reply| reply.try_cast(into_value).ok()).ok_or(message)
      },
    }
  }

  /// Returns whether `message` is a status reply for a receiver that knows the type `T` of the value,
  /// also while others hold it.
  ///
  /// [`try_from_message`](Self::try_from_message) refuses such a message only because it is shared.
  pub fn is_typed_in(message: &Message) -> bool {
    let is_value = |value: &Message| value.is::<T>() || TypeId::of::<T>() == TypeId::of::<Message>();
    message.is::<Self>()
      || StatusReply::from_message(message).is_some_and(|reply| reply.get_value().map_or(true, is_value))
  }
}

/// Moves a `T` out of `value`. A `Message` is the value itself, whoever else holds it.
fn into_value<T: 'static>(value: Message) -> Result<T, Message> {
  let mut own: Option<T> = None;
  match (&mut own as &mut dyn Any).downcast_mut::<Option<Message>>() {
    | Some(message) => {
      *message = Some(value.clone());
      own.ok_or(value)
    },
    | None => value.try_into_inner(),
  }
}

impl StatusReply<StatusReplyAck> {
  /// Creates a successful reply carrying the [StatusReplyAck] acknowledgement.
  ///
  /// Mirrors `StatusReply.ack` (`StatusReply.scala:80-85`). Classic and typed
  /// actors answer with it alike: the classic ask and the remote serializer
  /// treat it as `StatusReply::success(Message::new(StatusReplyAck))`.
  pub const fn ack() -> Self {
    Self::success(StatusReplyAck)
  }
}

impl<T: fmt::Debug> fmt::Debug for StatusReply<T> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match &self.result {
      | Ok(value) => write!(formatter, "Success({value:?})"),
      | Err(error) if error.downcast_ref::<ErrorMessage>().is_some() => write!(formatter, "Error({error})"),
      | Err(error) => match self.error_type {
        | Some(error_type) => write!(formatter, "Error({error_type}: {error:?})"),
        | None => write!(formatter, "Error({error:?})"),
      },
    }
  }
}
