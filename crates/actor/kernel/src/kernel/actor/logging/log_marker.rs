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

//! The marker that a log event may carry.

#[cfg(test)]
#[path = "log_marker_test.rs"]
mod tests;

use alloc::string::String;

use crate::kernel::actor::logging::Mdc;

/// A marker attached to a log event: a name and properties.
///
/// Mirrors `org.apache.pekko.event.LogMarker(name, properties)`. Pekko's
/// properties are a `Map[String, Any]`; here they are an [`Mdc`], whose
/// [`MdcValue`](crate::kernel::actor::logging::MdcValue) keeps each value's own
/// type as the diagnostic context does. A logger writes the properties as it
/// writes the diagnostic context (`Slf4jLogger.withMdc` puts each with
/// `String.valueOf`).
///
/// # Examples
///
/// ```
/// use fraktor_actor_kernel::kernel::actor::logging::{LogMarker, Mdc, MdcValue};
///
/// let mut properties = Mdc::new();
/// properties.insert(String::from("p1"), MdcValue::from(1_i32));
/// let marker = LogMarker::with_properties("testMarker", properties);
///
/// assert_eq!(marker.name(), "testMarker");
/// assert_eq!(marker.properties()["p1"], MdcValue::from(1_i32));
/// assert!(LogMarker::new("plain").properties().is_empty());
/// ```
#[derive(Clone, Debug, PartialEq)]
pub struct LogMarker {
  name: String,
  properties: Mdc,
}

impl LogMarker {
  /// Creates a marker named `name` without properties.
  ///
  /// Mirrors `LogMarker(name)`.
  pub fn new(name: &str) -> Self {
    Self { name: String::from(name), properties: Mdc::new() }
  }

  /// Creates a marker named `name` with `properties`.
  ///
  /// Mirrors `LogMarker(name, properties)`.
  pub fn with_properties(name: &str, properties: Mdc) -> Self {
    Self { name: String::from(name), properties }
  }

  /// Returns the marker Pekko publishes as `LogMarker.Security`, named
  /// `SECURITY` and without properties.
  pub fn security() -> Self {
    Self::new("SECURITY")
  }

  /// Returns the name the marker reports.
  ///
  /// Mirrors `LogMarker.name`.
  pub fn name(&self) -> &str {
    &self.name
  }

  /// Returns the properties of the marker.
  ///
  /// Mirrors `LogMarker.properties`.
  pub const fn properties(&self) -> &Mdc {
    &self.properties
  }
}
