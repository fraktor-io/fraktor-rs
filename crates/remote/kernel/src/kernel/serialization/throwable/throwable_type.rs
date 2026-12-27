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

//! A failure type and what Pekko finds of it by reflection.

use alloc::{
  string::{String, ToString},
  vec::Vec,
};
use core::error::Error;

use fraktor_actor_kernel::kernel::{
  actor::{
    supervision::{ActorError, StackTraceElement},
    Status,
  },
  dispatch::{Failure, RestartCause},
  message::Message,
  pattern::StatusReply,
  serialization::SerializableTypes,
};

use super::throwable_class::ThrowableClass;

/// The name of the class of `T`, its parents, its constructors, and the access to its frames.
pub(super) struct ThrowableType<T> {
  pub(super) name: String,
  pub(super) parents: Vec<String>,
  pub(super) from_text: Option<fn(String) -> T>,
  pub(super) from_text_and_cause: Option<fn(String, ActorError) -> T>,
  /// Replaces the cause of a value.
  pub(super) with_cause: Option<fn(T, ActorError) -> T>,
  pub(super) stack_trace: fn(&T) -> &[StackTraceElement],
  pub(super) set_stack_trace: fn(&mut T, Vec<StackTraceElement>),
}

impl<T: Error + Clone + Send + Sync + 'static> ThrowableType<T> {
  /// `ThrowableSupport.scala:112-124`.
  fn filled(&self, mut error: T, stack_trace: Vec<StackTraceElement>) -> Message {
    (self.set_stack_trace)(&mut error, stack_trace);
    Message::new(error)
  }
}

impl<T: Error + Clone + Send + Sync + 'static> ThrowableClass for ThrowableType<T> {
  fn name(&self) -> &str {
    &self.name
  }

  fn register_in(&self, types: &mut SerializableTypes) {
    types.register::<T>(&self.name);
  }

  fn declare_parents_in(&self, types: &mut SerializableTypes) {
    for parent in &self.parents {
      if types.by_name(parent).is_none() {
        types.register_abstract(parent);
      }
      types.declare_subclass(&self.name, parent);
    }
  }

  fn view<'a>(&self, message: &'a Message) -> Option<&'a (dyn Error + 'static)> {
    message.downcast_ref::<T>().map(|error| error as &(dyn Error + 'static))
  }

  fn stack_trace<'a>(&self, message: &'a Message) -> &'a [StackTraceElement] {
    message.downcast_ref::<T>().map(self.stack_trace).unwrap_or_default()
  }

  fn of_error(&self, error: &(dyn Error + 'static)) -> Option<Message> {
    error.downcast_ref::<T>().cloned().map(Message::new)
  }

  fn of_actor_error(&self, error: &ActorError) -> Option<Message> {
    let value = error.downcast_ref::<T>()?.clone();
    Some(match (error.cause(), self.with_cause, self.from_text_and_cause) {
      | (Some(cause), Some(with_cause), _) => Message::new(with_cause(value, cause.clone())),
      | (Some(cause), None, Some(construct)) => {
        let stack_trace = (self.stack_trace)(&value).to_vec();
        self.filled(construct(value.to_string(), cause.clone()), stack_trace)
      },
      | _ => Message::new(value),
    })
  }

  fn of_restart(&self, cause: &RestartCause) -> Option<Message> {
    cause.with_ref(|error: &T| Message::new(error.clone())).ok().flatten()
  }

  fn of_failure(&self, failure: &Failure) -> Option<Message> {
    failure.with_cause_ref(|error: &T| Message::new(error.clone())).ok().flatten()
  }

  fn to_actor_error(&self, message: &Message) -> Option<ActorError> {
    message.downcast_ref::<T>().cloned().map(ActorError::from)
  }

  fn to_status(&self, message: &Message) -> Option<Status> {
    message.downcast_ref::<T>().cloned().map(Status::failure)
  }

  fn to_status_reply(&self, message: &Message) -> Option<StatusReply> {
    message.downcast_ref::<T>().cloned().map(StatusReply::error)
  }

  fn takes_text(&self) -> bool {
    self.from_text.is_some()
  }

  fn takes_cause(&self) -> bool {
    self.from_text_and_cause.is_some()
  }

  fn rebuild(&self, text: &str, stack_trace: Vec<StackTraceElement>) -> Option<Message> {
    self.from_text.map(|construct| self.filled(construct(text.to_string()), stack_trace))
  }

  fn rebuild_with_cause(&self, text: &str, cause: ActorError, stack_trace: Vec<StackTraceElement>) -> Option<Message> {
    self.from_text_and_cause.map(|construct| self.filled(construct(text.to_string(), cause), stack_trace))
  }
}
