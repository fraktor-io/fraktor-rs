// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The logger that hands the event stream's log events to `tracing`.

use fraktor_actor_adaptor_std::tracing_callsites;
use fraktor_actor_kernel::kernel::actor::address::AddressDisplay;
use std::{any::type_name, collections::BTreeMap, iter};

use fraktor_actor_kernel::kernel::{
  actor::{
    dispatch_settings::{MailboxRequirement, MailboxSemantics},
    logging::{
      downcast_log_event,
      slf4j::{Slf4jRecord, Slf4jSystem},
      InitializeLogger, LogEvent, LogLevel, LoggerInitialized,
    },
    supervision::ActorError,
    Actor, ActorContext,
  },
  message::Message,
};
use tracing_core::metadata::Level;

/// Hands each log event it receives to the current `tracing` subscriber.
///
/// Mirrors `org.apache.pekko.event.slf4j.Slf4jLogger`. Start it as one of
/// the system's loggers; it answers `InitializeLogger` with
/// `LoggerInitialized`, as Pekko's does. Each `Error`, `Warning`, `Info` and
/// `Debug` becomes one `tracing` event of the level of the same name.
///
/// - The target is the logger name: the type name of the actor that logged, or the log source when
///   the event names no actor type. Pekko names the SLF4J logger after the log class, or after the
///   log source for a string source.
/// - The field `message` carries the message. An event with a marker has the field `marker` with
///   its name, and an event with a cause the field `cause` with the cause's name and message, the
///   parts SLF4J takes as the marker and the `Throwable`. Each failure below the cause follows on a
///   line `Caused by: <name>: <message>`, as a backend such as Logback prints `getCause`.
/// - Each property of the marker is one field, written as a context value is. Pekko puts the
///   properties in the MDC first (`Slf4jLogger.withMdc`), then the logger's names below, then the
///   context, so each name has one value: one of the logger's names replaces a property of its
///   name, and a context entry replaces either. A property named `message`, `marker` or `cause` is
///   a second field of that name, in the fallback event too, since SLF4J keeps the MDC apart from
///   the message, the marker and the cause.
/// - The fields `pekkoSource`, `sourceThread`, `pekkoTimestamp`, `sourceActorSystem`,
///   `pekkoAddress` and `pekkoUid`, and one field for each entry of the event's diagnostic context,
///   carry what Pekko puts in SLF4J's MDC under the same names. `sourceThread` carries
///   [`LogEvent::thread_name`] when the host provides it, and `pekkoTimestamp` formats
///   [`LogEvent::timestamp`] via `current_time_millis_to_utc_string` (`HH:mm:ss.SSSUTC`) when the
///   host has a wall clock. A context entry named like one of these six replaces it, as Pekko puts
///   the context last. A context entry named `message`, `marker` or `cause` is a second field of
///   that name, since SLF4J keeps the MDC apart from the message. Pekko writes each MDC value with
///   `String.valueOf`; its text here is the `Display` of
///   [`MdcValue`](fraktor_actor_kernel::kernel::actor::logging::MdcValue), which `StdOutLogger`
///   writes as well.
/// - The field `pekkoUid` carries the system's uid
///   ([`ActorSystem::uid`](fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem::uid)),
///   as Pekko puts `ActorSystem.uid` in the MDC.
///
/// `tracing` takes the target and the field names only as `&'static str`, so
/// the logger leaks the metadata of each new combination of level, logger
/// name and field names once and reuses it after that. It leaks at most 1024
/// combinations of at most 1024 bytes of names each, so at most 1 MiB of names
/// however many logger names and context keys the application makes. An event
/// of a new combination past the 1024, or with longer names, goes out with the
/// fixed target `fraktor_actor::adaptor::tracing_logger` and the fields
/// `message`, `logger`, the logger name, and `attributes`, the other fields as
/// `name=value` text. A subscriber that filters by target drops these events
/// unless it also allows `fraktor_actor::adaptor::tracing_logger`, since their
/// target is not the logger name.
#[derive(Debug, Default)]
pub struct TracingLogger {
  system: Option<Slf4jSystem>,
}

impl TracingLogger {
  /// Creates a logger. It reads the system's name and address when it starts.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  fn log(&self, event: &dyn LogEvent) {
    let level = match event.level() {
      | LogLevel::Error => Level::ERROR,
      | LogLevel::Warning => Level::WARN,
      | LogLevel::Info => Level::INFO,
      | LogLevel::Debug => Level::DEBUG,
      // A setting, which no event has.
      | LogLevel::Off => return,
    };
    let record = Slf4jRecord::new(event);
    // SLF4J writes a `null` message as the text `null`.
    let mut fields = vec![("message", String::from(record.message().unwrap_or("null")))];
    if let Some(marker) = event.marker_name() {
      fields.push(("marker", String::from(marker)));
    }
    if let Some(cause) = cause(record, event) {
      fields.push(("cause", cause));
    }
    emit(level, record.logger_name(), fields, &record.mdc(self.system.as_ref()));
  }
}

impl Actor for TracingLogger {
  /// Asks for the logger mailbox, as Pekko's logger mixes in
  /// `RequiresMessageQueue[LoggerMessageQueueSemantics]`.
  fn mailbox_requirement() -> Option<MailboxRequirement> {
    Some(MailboxRequirement::Semantics(MailboxSemantics::Logger))
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let path = context.self_ref().path();
    let address = path.root().address();
    let uid = context.system().uid().to_string();
    self.system = Some(Slf4jSystem {
      name: String::from(address.system()),
      address: AddressDisplay::new(address).to_string(),
      uid,
    });
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    // Anything else is unhandled, as Pekko's partial `receive` leaves it.
    if let Some(event) = downcast_log_event(&message) {
      self.log(event);
    } else if message.is::<InitializeLogger>() {
      emit(
        Level::INFO,
        type_name::<Self>(),
        vec![("message", String::from("TracingLogger started"))],
        &BTreeMap::new(),
      );
      context.tell(&context.sender(), LoggerInitialized);
    } else {
      context.unhandled(message);
    }
    Ok(())
  }
}

/// Returns the throwable of `record` as Pekko's SLF4J backends print it without
/// its stack: `<name>: <message>`, or the name alone when it has no message, and a line
/// `Caused by: ` with the same for each failure below it.
fn cause(record: Slf4jRecord<'_>, event: &dyn LogEvent) -> Option<String> {
  let name = record.cause_name()?;
  let mut text = throwable(name, record.cause_message());
  for nested in iter::successors(event.nested_cause(), |nested| nested.cause()) {
    text.push_str("\nCaused by: ");
    text.push_str(&match nested.cause_type() {
      | Some(class) => throwable(class, nested.message()),
      | None => String::from(nested.logged_name()),
    });
  }
  Some(text)
}

fn throwable(name: &str, message: Option<&str>) -> String {
  match message {
    | Some(message) => format!("{name}: {message}"),
    | None => String::from(name),
  }
}

/// Sends one `tracing` event of `level` for `target` with the event's own
/// `fields` first and the `attributes` after them in name order.
fn emit<'a>(level: Level, target: &str, mut fields: Vec<(&'a str, String)>, attributes: &'a BTreeMap<String, String>) {
  fields.extend(attributes.iter().map(|(name, value)| (name.as_str(), value.clone())));
  let names: Vec<&str> = fields.iter().map(|(name, _)| *name).collect();
  if let Some(callsite) = tracing_callsites::callsite(level, target, &names) {
    let values: Vec<&str> = fields.iter().map(|(_, value)| value.as_str()).collect();
    callsite.dispatch(&values);
    return;
  }
  let mut rest = String::new();
  for (name, value) in &fields[1..] {
    if !rest.is_empty() {
      rest.push(' ');
    }
    rest.push_str(&format!("{name}={value}"));
  }
  let values: [&str; tracing_callsites::FALLBACK_FIELDS.len()] = [&fields[0].1, target, &rest];
  tracing_callsites::fallback(level).dispatch(&values);
}
