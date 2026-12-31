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
use std::{any::type_name, collections::BTreeMap};

use fraktor_actor_kernel::kernel::{
  actor::{
    dispatch_settings::{MailboxRequirement, MailboxSemantics},
    logging::{Debug, Error, Info, InitializeLogger, LogEvent, LoggerInitialized, Mdc, Warning},
    supervision::ActorError,
    Actor, ActorContext,
  },
  message::Message,
  text::helpers::current_time_millis_to_utc_string,
};
use tracing_core::metadata::Level;

/// The field that carries the source of the event.
const SOURCE_FIELD: &str = "pekkoSource";
/// The field that carries the thread name of the event.
const THREAD_FIELD: &str = "sourceThread";
/// The field that carries the UTC timestamp of the event.
const TIMESTAMP_FIELD: &str = "pekkoTimestamp";
/// The field that carries the name of the actor system.
const ACTOR_SYSTEM_FIELD: &str = "sourceActorSystem";
/// The field that carries the address of the actor system.
const ADDRESS_FIELD: &str = "pekkoAddress";
/// The field that carries the uid of the actor system.
const UID_FIELD: &str = "pekkoUid";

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
///   parts SLF4J takes as the marker and the `Throwable`.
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
///   `String.valueOf`; a string value (`String`, `&'static str`, or one of them in `Some`) is its
///   text here, the `None` of `Option<String>` or `Option<&'static str>` in place of Pekko's `null`
///   is `null`, and any other value, another `Option` included, its `Debug` text.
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
  system: Option<SystemOrigin>,
}

#[derive(Debug)]
struct SystemOrigin {
  name: String,
  address: String,
  uid: String,
}

impl TracingLogger {
  /// Creates a logger. It reads the system's name and address when it starts.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  fn log(&self, level: Level, event: &dyn LogEvent) {
    let mut attributes = BTreeMap::new();
    if let Some(marker) = event.marker() {
      insert_mdc(&mut attributes, marker.properties());
    }
    attributes.insert(String::from(SOURCE_FIELD), String::from(event.log_source()));
    if let Some(thread_name) = event.thread_name() {
      attributes.insert(String::from(THREAD_FIELD), String::from(thread_name));
    }
    if let Some(timestamp) = event.timestamp() {
      attributes.insert(String::from(TIMESTAMP_FIELD), current_time_millis_to_utc_string(timestamp));
    }
    if let Some(system) = &self.system {
      attributes.insert(String::from(ACTOR_SYSTEM_FIELD), system.name.clone());
      attributes.insert(String::from(ADDRESS_FIELD), system.address.clone());
      attributes.insert(String::from(UID_FIELD), system.uid.clone());
    }
    insert_mdc(&mut attributes, event.mdc());
    let mut fields = vec![("message", String::from(message(event)))];
    if let Some(marker) = event.marker_name() {
      fields.push(("marker", String::from(marker)));
    }
    if let Some(cause) = cause(event) {
      fields.push(("cause", cause));
    }
    let target = event
      .logger_name()
      .unwrap_or_else(|| event.actor_log_class().map_or(event.log_source(), |class| class.type_name()));
    emit(level, target, fields, &attributes);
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
    self.system = Some(SystemOrigin {
      name: String::from(address.system()),
      address: AddressDisplay::new(address).to_string(),
      uid,
    });
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    // Anything else is unhandled, as Pekko's partial `receive` leaves it.
    if let Some(event) = message.downcast_ref::<Error>() {
      self.log(Level::ERROR, event);
    } else if let Some(event) = message.downcast_ref::<Warning>() {
      self.log(Level::WARN, event);
    } else if let Some(event) = message.downcast_ref::<Info>() {
      self.log(Level::INFO, event);
    } else if let Some(event) = message.downcast_ref::<Debug>() {
      self.log(Level::DEBUG, event);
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

/// Returns the text logged as the event's message.
///
/// Mirrors `Slf4jLogger.receive` (Slf4jLogger.scala:94-128): a missing
/// message of an event that is logged with its cause is replaced by the
/// cause's message, and a message that is still missing is logged as `null`.
/// [`LogEvent::has_throwable`] tells which events are logged with their cause.
fn message(event: &dyn LogEvent) -> &str {
  event.message().or_else(|| event.cause_message().filter(|_| event.has_throwable())).unwrap_or("null")
}

/// Returns the cause of `event` as Pekko's SLF4J backends print a
/// `Throwable` without its stack: `<name>: <message>`, or the name alone
/// when the event does not carry the cause's message.
///
/// Mirrors which events `Slf4jLogger.receive` logs with a `Throwable`
/// (Slf4jLogger.scala:94-128), as [`LogEvent::has_throwable`] tells. An error
/// leaves out `Error.NoCause`, and no cause that is only called `NoCause`.
fn cause(event: &dyn LogEvent) -> Option<String> {
  if !event.has_throwable() {
    return None;
  }
  let name = event.cause_name().unwrap_or("Throwable");
  Some(match event.cause_message() {
    | Some(message) => format!("{name}: {message}"),
    | None => String::from(name),
  })
}

fn insert_mdc(attributes: &mut BTreeMap<String, String>, mdc: &Mdc) {
  for (key, value) in mdc {
    let text = if let Some(text) = value.downcast_ref::<String>() {
      text.clone()
    } else if let Some(text) = value.downcast_ref::<&'static str>() {
      String::from(*text)
    } else if let Some(text) = value.downcast_ref::<Option<String>>() {
      text.clone().unwrap_or_else(|| String::from("null"))
    } else if let Some(text) = value.downcast_ref::<Option<&'static str>>() {
      String::from(text.unwrap_or("null"))
    } else {
      format!("{value:?}")
    };
    attributes.insert(key.clone(), text);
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
