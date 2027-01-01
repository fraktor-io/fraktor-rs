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

//! The diagnostic context that `Slf4jLogger` fills for an event.

use alloc::collections::BTreeMap;
use alloc::string::{String, ToString};

use fraktor_actor_domain::event::MdcKeys;

use crate::kernel::actor::logging::slf4j::Slf4jSystem;
use crate::kernel::actor::logging::{LogMarker, Mdc, MdcValue};
use crate::kernel::text::helpers::current_time_millis_to_utc_string;

/// The parts of a log event that `Slf4jLogger.withMdc` puts in the MDC
/// (`event/slf4j/Slf4jLogger.scala:135-158`).
#[derive(Clone, Copy, Debug)]
pub struct Slf4jMdc<'a> {
  /// The marker of the event, whose properties are entries.
  pub marker: Option<&'a LogMarker>,
  /// The source of the event.
  pub log_source: &'a str,
  /// The name of the thread that made the event, when the host can name it.
  pub thread_name: Option<&'a str>,
  /// The milliseconds since the Unix epoch, when the host has a wall clock.
  pub timestamp: Option<i64>,
  /// The system of the logger, when the logger knows it.
  pub system: Option<&'a Slf4jSystem>,
  /// The diagnostic context of the event itself.
  pub context: &'a Mdc,
}

impl Slf4jMdc<'_> {
  /// Returns the entries of the MDC, each value as its text.
  ///
  /// Pekko puts the properties of the marker first, then the facts of the event
  /// and the system under the names of [`MdcKeys`], then the context of the event
  /// (`Slf4jLogger.scala:136-153`). An entry replaces an earlier one of its name.
  #[must_use]
  pub fn entries(&self) -> BTreeMap<String, String> {
    let mut entries = BTreeMap::new();
    if let Some(marker) = self.marker {
      put_all(&mut entries, marker.properties());
    }
    entries.insert(String::from(MdcKeys::SOURCE), String::from(self.log_source));
    if let Some(thread_name) = self.thread_name {
      entries.insert(String::from(MdcKeys::THREAD), String::from(thread_name));
    }
    if let Some(timestamp) = self.timestamp {
      entries.insert(String::from(MdcKeys::TIMESTAMP), current_time_millis_to_utc_string(timestamp));
    }
    if let Some(system) = self.system {
      entries.insert(String::from(MdcKeys::ACTOR_SYSTEM), system.name.clone());
      entries.insert(String::from(MdcKeys::ADDRESS), system.address.clone());
      entries.insert(String::from(MdcKeys::UID), system.uid.clone());
    }
    put_all(&mut entries, self.context);
    entries
  }

  /// Returns the context that a logger of `log_source` gives to each of its events:
  /// the source, and the name and the address of its system.
  ///
  /// A typed logger starts from these entries
  /// (`actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorMdc.scala:33-38`).
  #[must_use]
  pub fn of_source(log_source: &str, system_name: &str, address: String) -> Mdc {
    let mut context = Mdc::new();
    context.insert(String::from(MdcKeys::SOURCE), MdcValue::from(String::from(log_source)));
    context.insert(String::from(MdcKeys::ACTOR_SYSTEM), MdcValue::from(String::from(system_name)));
    context.insert(String::from(MdcKeys::ADDRESS), MdcValue::from(address));
    context
  }

  /// Puts the name of the thread of an event in `context`.
  pub fn put_thread(context: &mut Mdc, thread_name: String) {
    context.insert(String::from(MdcKeys::THREAD), MdcValue::from(thread_name));
  }

  /// Returns the source of an event among the `entries` of its MDC.
  #[must_use]
  pub fn source_of(entries: &BTreeMap<String, String>) -> Option<&str> {
    entries.get(MdcKeys::SOURCE).map(String::as_str)
  }
}

/// Puts each value of `mdc` as Pekko's `String.valueOf` writes it.
fn put_all(entries: &mut BTreeMap<String, String>, mdc: &Mdc) {
  entries.extend(mdc.iter().map(|(key, value)| (key.clone(), value.to_string())));
}
