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

use alloc::{string::String, vec::Vec};
use core::{error::Error, fmt};

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::supervision::{ActorError, StackTraceElement, Throwable};
use crate::kernel::pattern::AskMessagePart;
use crate::kernel::sync::Arc;
use alloc::format;
use core::time::Duration;

/// Failure of an ask when its deadline expires or its recipient has already
/// been terminated.
///
/// Mirrors `org.apache.pekko.pattern.AskTimeoutException` with the messages
/// `AskSupport.scala` builds for an ask: the timeout of a `PromiseActorRef`
/// (L712-737) and `recipientTerminatedException` (L311-318), which name the
/// sender of an ask that was made from one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AskTimeoutException {
  /// Shared, so that each read of a timed-out ask copies no text under the
  /// ask's lock.
  message: Arc<String>,
  cause: Option<ActorError>,
  /// The frames of the sender, when the failure came from another system.
  stack_trace: Vec<StackTraceElement>,
}

impl AskTimeoutException {
  /// Creates the error with `message`.
  pub fn new(message: impl Into<String>) -> Self {
    Self { message: Arc::new(message.into()), cause: None, stack_trace: Vec::new() }
  }

  /// Creates the error with `message`, raised for `cause`
  /// (`AskSupport.scala:39-42`).
  pub fn caused(message: impl Into<String>, cause: ActorError) -> Self {
    Self { cause: Some(cause), ..Self::new(message) }
  }

  /// The failure of an ask to `target` with a message of type
  /// `message_type`, asked from `sender` (`None` for no sender), that got no
  /// reply within `timeout`.
  pub(crate) fn timed_out(
    target: &dyn fmt::Display,
    timeout: Duration,
    message_type: &str,
    sender: Option<&ActorRef>,
  ) -> Self {
    Self {
      message: Arc::new(format!(
        "Ask timed out on [{target}] after [{} ms]. {} A typical reason for `AskTimeoutException` is that the recipient actor didn't send a reply.",
        timeout.as_millis(),
        AskMessagePart::new(message_type, sender)
      )),
      cause: None,
      stack_trace: Vec::new(),
    }
  }

  /// The failure of an ask to `target`, which had already been terminated,
  /// asked from `sender` (`None` for no sender).
  pub(crate) fn recipient_terminated(target: &dyn fmt::Display, message_type: &str, sender: Option<&ActorRef>) -> Self {
    Self {
      message: Arc::new(format!(
        "Recipient [{target}] had already been terminated. {}",
        AskMessagePart::new(message_type, sender)
      )),
      cause: None,
      stack_trace: Vec::new(),
    }
  }

  /// Returns the detail of the ask failure.
  pub fn message(&self) -> &str {
    &self.message
  }

  /// Returns the failure that this one was raised for (Pekko's `getCause`).
  pub const fn cause(&self) -> Option<&ActorError> {
    self.cause.as_ref()
  }
}

impl fmt::Display for AskTimeoutException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.message)
  }
}

impl Error for AskTimeoutException {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    self.cause.as_ref()?.as_error().map(|cause| cause as &(dyn Error + 'static))
  }
}

impl Throwable for AskTimeoutException {
  fn stack_trace(&self) -> &[StackTraceElement] {
    &self.stack_trace
  }

  fn set_stack_trace(&mut self, stack_trace: Vec<StackTraceElement>) {
    self.stack_trace = stack_trace;
  }
}
