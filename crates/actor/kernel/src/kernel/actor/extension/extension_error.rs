// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The failure of creating or looking up an extension, kept as a value.

use alloc::{
  boxed::Box,
  format,
  string::{String, ToString},
};
use core::{error, fmt, time::Duration};

use crate::kernel::actor::error::ConfigurationError;

/// The failure of creating or looking up an extension.
///
/// Pekko throws the exception an extension's creation raised and throws it
/// again, unchanged, on every later request for the same extension. The
/// port cannot carry an arbitrary exception as a value, so a failure is
/// kept as the name of its cause and a message: two requests that fail for
/// the same reason return equal values.
///
/// When the failure of an extension ended the start of its system, the failure
/// of the start has the one of the extension as its
/// [`source`](error::Error::source).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExtensionError {
  cause_name: &'static str,
  message: String,
  source: Option<Box<Self>>,
}

impl ExtensionError {
  /// Creates a failure with the name of its cause and a message.
  ///
  /// An extension id reports its own creation failure through this
  /// constructor, naming the exception the original would have thrown
  /// (for example `"TestException"`).
  pub fn new(cause_name: &'static str, message: impl Into<String>) -> Self {
    Self { cause_name, message: message.into(), source: None }
  }

  /// The failure of a request that arrived while the extension is being
  /// created, including a request the creation itself makes for its own
  /// id.
  ///
  /// Returned on re-entry, on overlapping classic and weak registration,
  /// or when the host has no blocking signal for the caller.
  pub(crate) fn in_progress() -> Self {
    Self::new("ExtensionInProgress", "extension is being created")
  }

  pub(crate) fn creation_panicked() -> Self {
    Self::new("ExtensionCreationPanicked", "extension factory panicked")
  }

  pub(crate) fn creation_timed_out(timeout: Duration) -> Self {
    Self::new(
      "ExtensionCreationTimedOut",
      format!("extension initialization took more than {timeout:?}; possible cyclic initialization"),
    )
  }

  /// The failure of looking up an extension that was never registered.
  ///
  /// Mirrors the `IllegalArgumentException` Pekko's `extension` lookup
  /// throws for an unregistered id: `extension` only looks up, and
  /// creating is `register_extension`'s work.
  pub(crate) fn not_registered() -> Self {
    Self::new("ExtensionNotRegistered", "extension is not registered")
  }

  /// The failure of a request that reaches the system through a view that
  /// outlived it.
  pub(crate) fn system_gone() -> Self {
    Self::new("ActorSystemGone", "the actor system is gone, and its extensions with it")
  }

  /// The failure of a system that did not start, so that no extension could be
  /// created in it. It keeps the failure of the extension that ended the start.
  pub(crate) fn system_not_started(failure: &ConfigurationError) -> Self {
    let extension = failure.with_cause_ref(|error: &Self| Box::new(error.clone()));
    Self { source: extension.ok().flatten(), ..Self::new("ConfigurationException", failure.to_string()) }
  }

  /// Returns the name of the cause this failure stands for.
  pub fn cause_name(&self) -> &'static str {
    self.cause_name
  }

  /// Returns the message the failure carries.
  pub fn message(&self) -> &str {
    &self.message
  }
}

impl fmt::Display for ExtensionError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "{}: {}", self.cause_name, self.message)
  }
}

impl error::Error for ExtensionError {
  fn source(&self) -> Option<&(dyn error::Error + 'static)> {
    self.source.as_deref().map(|error| error as &(dyn error::Error + 'static))
  }
}
