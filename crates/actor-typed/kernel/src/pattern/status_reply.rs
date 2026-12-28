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

//! Typed success and failure envelopes for `ask_with_status` replies.

use alloc::{
  boxed::Box,
  string::{String, ToString},
  sync::Arc,
};
use core::{error::Error, fmt};

use fraktor_actor_kernel::kernel::pattern::{ErrorMessage, StatusReplyAck};

use core::any;

#[cfg(test)]
#[path = "status_reply_test.rs"]
mod tests;

/// A typed actor reply carrying either a value `T` or a recoverable error.
///
/// Mirrors `org.apache.pekko.pattern.StatusReply[T]` for typed actors. Textual
/// errors are wrapped in [`ErrorMessage`]; custom errors keep their concrete
/// type so recipients can downcast them.
pub struct StatusReply<T> {
  result: Result<T, Arc<dyn Error + Send + Sync>>,
  error_type: Option<&'static str>,
}

impl<T> StatusReply<T> {
  /// Creates a successful reply carrying `value`.
  pub fn success(value: T) -> Self {
    Self { result: Ok(value), error_type: None }
  }

  /// Creates a failed reply whose error is an [`ErrorMessage`].
  pub fn error_message(message: impl Into<String>) -> Self {
    Self::error(ErrorMessage::new(message))
  }

  /// Creates a failed reply preserving the original error and its concrete type.
  pub fn error<E: Error + Send + Sync + 'static>(error: E) -> Self {
    let boxed: Box<dyn Error + Send + Sync> = Box::new(error);
    Self { result: Err(Arc::from(boxed)), error_type: Some(any::type_name::<E>()) }
  }

  /// Creates a reply from `result`, keeping only the text of an error.
  ///
  /// Mirrors `StatusReply.fromTry`: `Ok` becomes a success, and `Err` becomes
  /// an [`ErrorMessage`] with the error's `Display` text (or `type_name::<E>()`
  /// when empty).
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
  /// Mirrors `StatusReply.fromTryKeepException`.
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

  /// Returns the successful value or the error carried by this reply.
  ///
  /// # Errors
  ///
  /// Returns the carried error when this is a failed reply.
  pub fn get_value(&self) -> Result<&T, &(dyn Error + Send + Sync + 'static)> {
    self.result.as_ref().map_err(Arc::as_ref)
  }

  /// Returns the carried error, if this is a failed reply.
  pub fn get_error(&self) -> Option<&(dyn Error + Send + Sync + 'static)> {
    self.get_value().err()
  }

  /// Consumes this reply and returns its unwrapped `Result`.
  ///
  /// # Errors
  ///
  /// Returns the carried error when this is a failed reply.
  pub fn into_result(self) -> Result<T, Arc<dyn Error + Send + Sync>> {
    self.result
  }
}

impl StatusReply<StatusReplyAck> {
  /// Creates a successful reply carrying the [`StatusReplyAck`] acknowledgement.
  pub fn ack() -> Self {
    Self::success(StatusReplyAck)
  }
}

impl<T: Clone> Clone for StatusReply<T> {
  fn clone(&self) -> Self {
    Self { result: self.result.clone(), error_type: self.error_type }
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
