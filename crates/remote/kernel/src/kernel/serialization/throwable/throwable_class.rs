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

//! What the serializers ask of a failure type without knowing it.

use alloc::vec::Vec;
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

/// One class that extends Pekko's `Throwable`.
///
/// Each conversion returns `None` for a value of another type.
pub(super) trait ThrowableClass: Send + Sync {
  fn name(&self) -> &str;

  /// Names the type for bindings and manifests.
  fn register_in(&self, types: &mut SerializableTypes);

  /// Declares the superclass and the interfaces. One that no one has named by now is an abstract type.
  fn declare_parents_in(&self, types: &mut SerializableTypes);

  fn view<'a>(&self, message: &'a Message) -> Option<&'a (dyn Error + 'static)>;

  /// Returns the frames of a failure, none for a type that keeps none.
  fn stack_trace<'a>(&self, message: &'a Message) -> &'a [StackTraceElement];

  fn of_error(&self, error: &(dyn Error + 'static)) -> Option<Message>;

  /// Returns the failure with every cause below it, also one that it was given.
  fn of_actor_error(&self, error: &ActorError) -> Option<Message>;

  fn of_restart(&self, cause: &RestartCause) -> Option<Message>;

  fn of_failure(&self, failure: &Failure) -> Option<Message>;

  fn to_actor_error(&self, message: &Message) -> Option<ActorError>;

  fn to_status(&self, message: &Message) -> Option<Status>;

  fn to_status_reply(&self, message: &Message) -> Option<StatusReply>;

  fn takes_text(&self) -> bool;

  fn takes_cause(&self) -> bool;

  /// Calls the constructor that takes the text alone, if there is one, and sets the frames.
  fn rebuild(&self, text: &str, stack_trace: Vec<StackTraceElement>) -> Option<Message>;

  /// Calls the constructor that takes the text and the cause, if there is one, and sets the frames.
  fn rebuild_with_cause(&self, text: &str, cause: ActorError, stack_trace: Vec<StackTraceElement>) -> Option<Message>;
}
