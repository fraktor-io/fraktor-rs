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

//! A configured logger entry for `pekko.loggers`.

use alloc::string::String;
use core::fmt;

use crate::kernel::actor::{logging::std_out::DefaultLogger, Actor, Props};

/// One logger entry in `pekko.loggers` (`reference.conf:19`).
///
/// Rust has no class-name reflection, so each configured logger is described
/// as a typed value: either [`DefaultLogger`], [`StandardOutLogger`], or a
/// custom logger actor built from [`Props`] with a simple name used in its
/// `/system/log<N>-<name>` path (`event/Logging.scala:222`).
///
/// [`StandardOutLogger`]: crate::kernel::actor::logging::std_out::StandardOutLogger
use core::any;
#[derive(Clone)]
pub struct LoggerSpec {
  name: String,
  props: Option<Props>,
}

impl LoggerSpec {
  /// Returns the entry for [`DefaultLogger`], mirroring
  /// `"org.apache.pekko.event.Logging$DefaultLogger"` (`reference.conf:19`).
  #[must_use]
  pub fn default_logger() -> Self {
    Self { name: String::from("DefaultLogger"), props: Some(DefaultLogger::props()) }
  }

  /// Returns the entry for
  /// [`StandardOutLogger`](crate::kernel::actor::logging::std_out::StandardOutLogger),
  /// mirroring `"org.apache.pekko.event.Logging$StandardOutLogger"`
  /// (`event/Logging.scala:136,173`): no logger actor is spawned and the
  /// standard out logger stays subscribed after startup.
  #[must_use]
  pub fn standard_out_logger() -> Self {
    Self { name: String::from("StandardOutLogger"), props: None }
  }

  /// Returns a custom logger entry whose actor is built from `props` and
  /// named `/system/log<N>-<name>` (`event/Logging.scala:222`).
  #[must_use]
  pub fn new(name: impl Into<String>, props: Props) -> Self {
    Self { name: name.into(), props: Some(props) }
  }

  /// Returns a custom logger entry whose simple name is taken from the Rust
  /// type name of `A`.
  #[must_use]
  pub fn for_actor<A: Actor>(props: Props) -> Self {
    Self::new(simple_type_name::<A>(), props)
  }

  /// Returns whether this entry names `StandardOutLogger`.
  #[must_use]
  pub const fn is_standard_out_logger(&self) -> bool {
    self.props.is_none()
  }

  /// Returns the simple name used in `/system/log<N>-<name>`.
  #[must_use]
  pub fn name(&self) -> &str {
    &self.name
  }

  /// Returns the [`Props`] used to spawn this logger actor, or `None` when
  /// this entry names `StandardOutLogger`.
  #[must_use]
  pub const fn props(&self) -> Option<&Props> {
    self.props.as_ref()
  }
}

impl fmt::Debug for LoggerSpec {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter
      .debug_struct("LoggerSpec")
      .field("name", &self.name)
      .field("is_standard_out_logger", &self.is_standard_out_logger())
      .finish()
  }
}

/// Extracts the simple type name of `A` without module prefixes or generic
/// arguments, matching the role of `Logging.simpleName(clazz)` in logger
/// actor names (`event/Logging.scala:222`).
fn simple_type_name<A>() -> String {
  let full = any::type_name::<A>();
  let without_generics = full.split('<').next().unwrap_or(full);
  let simple = without_generics.rsplit("::").next().unwrap_or(without_generics);
  String::from(simple)
}
