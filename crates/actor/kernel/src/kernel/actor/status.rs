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

//! The status envelope an actor sends to report a value or a failure.

use alloc::boxed::Box;
use core::any;
use core::any::Any;
use core::error::Error;
use core::fmt;

use crate::kernel::actor::supervision::ActorError;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;

/// A reply that carries either a successful value or a failure.
///
/// Mirrors `org.apache.pekko.actor.Status` (`Actor.scala:311-328`). An actor
/// sends `Status::success(value)` or `Status::failure(cause)` to the sender,
/// and an ordinary actor receives it still wrapped. An `ask` unwraps a
/// `Status::success` by one level and fails with the original cause of a
/// `Status::failure`.
#[derive(Clone)]
pub struct Status {
  repr: StatusRepr,
}

#[derive(Clone)]
enum StatusRepr {
  Success(Message),
  // The type name of the cause is recorded where its concrete type is known.
  Failure(Arc<dyn Error + Send + Sync>, Option<&'static str>),
}

impl Status {
  /// Creates a success carrying `value`.
  pub fn success<M: Any + Send + Sync>(value: M) -> Self {
    Self::success_message(Message::new(value))
  }

  /// Creates a success carrying an already wrapped message.
  pub fn success_message(message: Message) -> Self {
    Self { repr: StatusRepr::Success(message) }
  }

  /// Creates a failure carrying `cause` and its concrete type.
  pub fn failure<E: Error + Send + Sync + 'static>(cause: E) -> Self {
    let cause: Box<dyn Error + Send + Sync> = Box::new(cause);
    Self { repr: StatusRepr::Failure(Arc::from(cause), Some(any::type_name::<E>())) }
  }

  /// Creates a failure from the `failure` of work that panicked or was refused.
  pub(crate) fn failed_with(failure: ActorError) -> Self {
    let cause_type = failure.cause_type();
    Self { repr: StatusRepr::Failure(Arc::from(failure.into_boxed_error()), Some(cause_type)) }
  }

  /// Returns whether this status reports a value.
  pub fn is_success(&self) -> bool {
    matches!(self.repr, StatusRepr::Success(_))
  }

  /// Returns whether this status reports a failure.
  pub fn is_failure(&self) -> bool {
    matches!(self.repr, StatusRepr::Failure(..))
  }

  /// Returns the carried value, if this is a success.
  pub fn value(&self) -> Option<&Message> {
    match &self.repr {
      | StatusRepr::Success(message) => Some(message),
      | StatusRepr::Failure(..) => None,
    }
  }

  /// Returns the carried cause, if this is a failure.
  pub fn cause(&self) -> Option<&(dyn Error + Send + Sync + 'static)> {
    match &self.repr {
      | StatusRepr::Success(_) => None,
      | StatusRepr::Failure(cause, _) => Some(cause.as_ref()),
    }
  }

  /// Returns a shared handle to the carried cause, if this is a failure.
  pub fn failure_cause(&self) -> Option<Arc<dyn Error + Send + Sync>> {
    match &self.repr {
      | StatusRepr::Success(_) => None,
      | StatusRepr::Failure(cause, _) => Some(cause.clone()),
    }
  }

  /// Returns the name of the type of the cause, if this is a failure whose
  /// cause was given with its type (Pekko's `cause.getClass.getName`).
  pub fn cause_type(&self) -> Option<&'static str> {
    match &self.repr {
      | StatusRepr::Success(_) => None,
      | StatusRepr::Failure(_, cause_type) => *cause_type,
    }
  }

  // The adaptor's ask futures, built under the blocking waits, are the only
  // readers. The adaptor is built only with `std`, and on a std target
  // `kernel::sync::Arc` is `alloc::sync::Arc`, so the adaptor passes its own
  // `Arc` to these helpers without a conversion.
  pub(crate) fn result(&self) -> Result<Message, Arc<dyn Error + Send + Sync>> {
    match &self.repr {
      | StatusRepr::Success(message) => Ok(message.clone()),
      | StatusRepr::Failure(cause, _) => Err(cause.clone()),
    }
  }

  pub(crate) fn from_cause_arc(cause: Arc<dyn Error + Send + Sync>) -> Self {
    Self { repr: StatusRepr::Failure(cause, None) }
  }
}

impl fmt::Debug for Status {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match &self.repr {
      | StatusRepr::Success(message) => write!(formatter, "Success({message:?})"),
      | StatusRepr::Failure(cause, _) => write!(formatter, "Failure({cause})"),
    }
  }
}
