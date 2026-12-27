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

//! The receive decorator that logs each message before it is matched.

use alloc::boxed::Box;
use alloc::string::{String, ToString};
use core::any::Any;

use crate::kernel::actor::logging::{empty_mdc, Debug, Error, Info, LogLevel, Warning};
use crate::kernel::actor::{ActorContext, Receive};
use crate::kernel::event::EventLogLevel;
use crate::kernel::executor::ACTOR_LOG_CLASS;
use crate::kernel::message::Message;

/// The log class of an event whose source is a plain string.
///
/// Stands for `DummyClassForStringSources`, the class
/// `LogSource.fromAnyRef` gives a `String` source.
use alloc::format;
const STRING_SOURCE_LOG_CLASS: i32 = 0;

/// A receive that publishes a log event for each message before it is
/// matched, handled or not.
///
/// Mirrors `org.apache.pekko.event.LoggingReceive`. The message reads
/// `received handled message <msg> from <sender>` or `received unhandled
/// message ...`, followed by ` in state <label>` when a label is given. The
/// event is published only while the event stream's log level admits the
/// receive's level: the system's `pekko.loglevel`
/// ([`LoggingSettings`](crate::kernel::actor::actor_system::configuration::LoggingSettings), `INFO` by
/// default), or the level a later
/// [`EventStream::set_log_level`](crate::kernel::event::EventStream::set_log_level)
/// sets. Without a source, the event names the actor: its path,
/// its class, and, for a `DiagnosticActorLogging` actor, the diagnostic
/// context of the message being handled.
pub struct LoggingReceive {
  source: Option<String>,
  receive: Box<dyn Receive>,
  label: Option<String>,
  log_level: EventLogLevel,
}

impl LoggingReceive {
  /// Decorates `receive` at the debug level, naming `source` as the log
  /// source, or the actor when `source` is `None`.
  ///
  /// Mirrors `new LoggingReceive(source, r)`, which decorates whatever the
  /// settings say.
  pub fn new(source: Option<String>, receive: Box<dyn Receive>) -> Self {
    Self { source, receive, label: None, log_level: EventLogLevel::Debug }
  }

  /// Decorates `receive` at the debug level when `pekko.actor.debug.receive`
  /// is on, and returns it unchanged otherwise.
  ///
  /// Mirrors `LoggingReceive.apply(r)`.
  pub fn apply(context: &ActorContext<'_>, receive: Box<dyn Receive>) -> Box<dyn Receive> {
    Self::with_label(context, None, EventLogLevel::Debug, receive)
  }

  /// Decorates `receive` at `log_level` when `pekko.actor.debug.receive` is
  /// on, and returns it unchanged otherwise.
  ///
  /// Mirrors `LoggingReceive.apply(logLevel)(r)`.
  pub fn apply_with_level(
    context: &ActorContext<'_>,
    log_level: EventLogLevel,
    receive: Box<dyn Receive>,
  ) -> Box<dyn Receive> {
    Self::with_label(context, None, log_level, receive)
  }

  /// Decorates `receive` at `log_level`, appending ` in state <label>` to
  /// each line, when `pekko.actor.debug.receive` is on.
  ///
  /// Mirrors `LoggingReceive.withLabel(label, logLevel)(r)`: a receive that
  /// is already a `LoggingReceive` and a receive under settings that do not
  /// ask for the decoration are returned unchanged.
  pub fn with_label(
    context: &ActorContext<'_>,
    label: Option<&str>,
    log_level: EventLogLevel,
    receive: Box<dyn Receive>,
  ) -> Box<dyn Receive> {
    let any: &dyn Any = &*receive;
    let already_logging = any.is::<Self>();
    if already_logging || !context.debug_settings().receive() {
      return receive;
    }
    Box::new(Self { source: None, receive, label: label.map(ToString::to_string), log_level })
  }

  fn publish(&self, context: &ActorContext<'_>, handled: bool, message: &Message) {
    let Some(stream) = context.event_stream() else {
      return;
    };
    if stream.log_level().is_none_or(|level| level < LogLevel::from(self.log_level)) {
      return;
    }
    let text = format!(
      "received {} message {} from {}{}",
      if handled { "handled" } else { "unhandled" },
      message.display_text(),
      context.sender(),
      self.label.as_ref().map_or_else(String::new, |label| alloc::format!(" in state {label}")),
    );
    let (source, log_class, actor_log_class, mdc) = match &self.source {
      | Some(source) => (source.clone(), STRING_SOURCE_LOG_CLASS, None, empty_mdc()),
      | None => (
        context.self_ref().path().to_string(),
        ACTOR_LOG_CLASS,
        context.actor_log_class(),
        context.delivery_mdc().unwrap_or_else(empty_mdc),
      ),
    };
    match self.log_level {
      | EventLogLevel::Error => {
        stream.publish(Error::new(source, log_class, &text).with_diagnostics(mdc, actor_log_class));
      },
      | EventLogLevel::Warning => {
        stream.publish(Warning::new(source, log_class, &text).with_diagnostics(mdc, actor_log_class));
      },
      | EventLogLevel::Info => {
        stream.publish(Info::new(source, log_class, &text).with_diagnostics(mdc, actor_log_class));
      },
      | EventLogLevel::Debug => {
        stream.publish(Debug::new(source, log_class, &text).with_diagnostics(mdc, actor_log_class));
      },
    }
  }
}

impl Receive for LoggingReceive {
  fn is_defined_at(&self, context: &ActorContext<'_>, message: &Message) -> bool {
    let handled = self.receive.is_defined_at(context, message);
    self.publish(context, handled, message);
    handled
  }

  fn apply(&mut self, context: &mut ActorContext<'_>, message: Message) {
    self.receive.apply(context, message);
  }
}
