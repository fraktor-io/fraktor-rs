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

//! Error returned when the event adapters of a journal cannot be set up
//! (`EventAdapters.scala:86-100`).

use alloc::{
  string::{String, ToString},
  vec::Vec,
};
use core::{error::Error, fmt};

use fraktor_actor_kernel::kernel::actor::extension::ExtensionError;

/// Why [`EventAdapters`](super::EventAdapters) cannot be created from its settings.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EventAdaptersError {
  /// A binding names an adapter that the settings do not define (`EventAdapters.scala:93-96`).
  UndefinedAdapter {
    /// The event type of the binding.
    type_name: String,
    /// The adapter that is not defined.
    adapter: String,
    /// All adapters of the binding.
    bindings: Vec<String>,
    /// The adapters that the settings define.
    known_adapters: Vec<String>,
  },
  /// An adapter, an event type, or the serialization extension is not available.
  Extension(ExtensionError),
}

impl fmt::Display for EventAdaptersError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::UndefinedAdapter { type_name, adapter, bindings, known_adapters } => write!(
        f,
        "requirement failed: {type_name} was bound to undefined event-adapter: {adapter} (bindings: [{}], known \
         adapters: {})",
        bindings.join(", "),
        known_adapters.concat()
      ),
      | Self::Extension(error) => fmt::Display::fmt(error, f),
    }
  }
}

impl Error for EventAdaptersError {}

impl From<ExtensionError> for EventAdaptersError {
  fn from(error: ExtensionError) -> Self {
    Self::Extension(error)
  }
}

/// The extension registry keeps a failure only as an [`ExtensionError`].
impl From<EventAdaptersError> for ExtensionError {
  fn from(error: EventAdaptersError) -> Self {
    match error {
      | EventAdaptersError::Extension(error) => error,
      | undefined @ EventAdaptersError::UndefinedAdapter { .. } => {
        Self::new("EventAdaptersError", undefined.to_string())
      },
    }
  }
}
