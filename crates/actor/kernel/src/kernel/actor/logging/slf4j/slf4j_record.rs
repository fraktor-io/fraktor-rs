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

//! One log event as `Slf4jLogger` hands it to SLF4J.

use alloc::collections::BTreeMap;
use alloc::string::String;

use fraktor_actor_domain::event::{LoggerNameSource, MessageSource};

use crate::kernel::actor::logging::slf4j::{Slf4jMdc, Slf4jSystem};
use crate::kernel::actor::logging::{ActorLogClass, LogEvent};

#[cfg(test)]
#[path = "slf4j_record_test.rs"]
mod tests;

/// A log event as `org.apache.pekko.event.slf4j.Slf4jLogger` hands it to SLF4J
/// (`event/slf4j/Slf4jLogger.scala:92-158`).
///
/// Every logger and test kit that stands for `Slf4jLogger` reads an event through
/// this, so that they agree on its name, message and throwable. The context is the
/// one of a classic logger.
#[derive(Clone, Copy)]
pub struct Slf4jRecord<'a> {
  event: &'a dyn LogEvent,
}

impl<'a> Slf4jRecord<'a> {
  /// Reads `event`.
  #[must_use]
  pub const fn new(event: &'a dyn LogEvent) -> Self {
    Self { event }
  }

  /// Returns the name of the logger that logs the event.
  #[must_use]
  pub fn logger_name(&self) -> &'a str {
    Self::name_of(self.event.logger_name(), self.event.actor_log_class(), self.event.log_source())
  }

  /// Returns the name of the logger for an event of `log_source`, which has the
  /// name `logger_name` of its own and a source of the class `log_class`, if any.
  /// [`LoggerNameSource::of`] decides which one it is.
  #[must_use]
  pub fn name_of(logger_name: Option<&'a str>, log_class: Option<ActorLogClass>, log_source: &'a str) -> &'a str {
    let name = match LoggerNameSource::of(logger_name.is_some(), log_class.is_some()) {
      | LoggerNameSource::Explicit => logger_name,
      | LoggerNameSource::LogClass => log_class.map(ActorLogClass::type_name),
      | LoggerNameSource::LogSource => None,
    };
    name.unwrap_or(log_source)
  }

  /// Returns the text that is logged as the message, or `None` when SLF4J gets
  /// `null` as the message. [`MessageSource::of`] decides which one it is.
  #[must_use]
  pub fn message(&self) -> Option<&'a str> {
    let (message, cause_message) = (self.event.message(), self.event.cause_message());
    let kind = self.event.level().event_kind()?;
    match MessageSource::of(kind, self.event.logged_cause(), message.is_some(), cause_message.is_some()) {
      | MessageSource::Event => message,
      | MessageSource::Throwable => cause_message,
      | MessageSource::NullArgument => Some("null"),
      | MessageSource::Missing => None,
    }
  }

  /// Returns the name of the throwable that the event is logged with, or `None`
  /// when it is logged without one. [`LogEvent::has_throwable`] decides.
  #[must_use]
  pub fn cause_name(&self) -> Option<&'a str> {
    self.event.has_throwable().then(|| self.event.cause_name().unwrap_or("Throwable"))
  }

  /// Returns the message of the throwable that the event is logged with.
  #[must_use]
  pub fn cause_message(&self) -> Option<&'a str> {
    self.event.cause_message().filter(|_| self.event.has_throwable())
  }

  /// Returns the MDC that a logger of `system` fills for the event, as
  /// [`Slf4jMdc::entries`] orders it.
  #[must_use]
  pub fn mdc(&self, system: Option<&Slf4jSystem>) -> BTreeMap<String, String> {
    Slf4jMdc {
      marker: self.event.marker(),
      log_source: self.event.log_source(),
      thread_name: self.event.thread_name(),
      timestamp: self.event.timestamp(),
      system,
      context: self.event.mdc(),
    }
    .entries()
  }
}
