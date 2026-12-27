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

//! When the sizes of the messages of a connection are logged.

use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::{
  logging::{
    filter::{LoggingFilter, LoggingFilterSetup},
    ActorLogClass, LogLevel,
  },
  setup::ActorSystemSetup,
};

use super::{LoggedConnection, Number, Text};
use crate::support::start_system_with;

const NOTHING: [String; 0] = [];

/// The length of `(1 to last).mkString("")`.
fn joined_numbers(last: usize) -> usize {
  (1..=last).map(|number| number.to_string().len()).sum()
}

// `MessageLoggingSpec.scala:87-102`.
#[test]
fn log_increasing_message_sizes() {
  let mut connection = LoggedConnection::in_default_system(Some(10_000));
  let [first, more, within, above] = [10_000, 11_000, 11_100, 13_000].map(|last| joined_numbers(last) + 100);
  assert_eq!(connection.send(Text, first), [connection.first::<Text>(first)]);
  assert_eq!(connection.send(Text, more), [connection.new_maximum::<Text>(more)]);
  assert_eq!(connection.send(Text, within), NOTHING);
  assert_eq!(connection.send(Text, above), [connection.new_maximum::<Text>(above)]);
}

// `RemoteInstrument.scala:135`.
#[test]
fn only_messages_that_reach_the_threshold_are_logged() {
  let mut connection = LoggedConnection::in_default_system(Some(1000));
  assert_eq!(connection.send(Text, 999), NOTHING);
  assert_eq!(connection.send(Text, 1000), [connection.first::<Text>(1000)]);
}

// `RemoteInstrument.scala:142,150`.
#[test]
fn a_message_that_meets_the_maximum_is_not_logged() {
  let mut connection = LoggedConnection::in_default_system(Some(1000));
  connection.send(Text, 1000);
  assert_eq!(connection.send(Text, 1100), NOTHING);
  assert_eq!(connection.send(Text, 1101), [connection.new_maximum::<Text>(1101)]);
  assert_eq!(connection.send(Text, 1211), NOTHING);
  assert_eq!(connection.send(Text, 1212), [connection.new_maximum::<Text>(1212)]);
}

// `RemoteInstrument.scala:122`.
#[test]
fn each_class_has_a_maximum_of_its_own() {
  let mut connection = LoggedConnection::in_default_system(Some(1000));
  assert_eq!(connection.send(Text, 5000), [connection.first::<Text>(5000)]);
  assert_eq!(connection.send(Number, 1000), [connection.first::<Number>(1000)]);
  assert_eq!(connection.send(Number, 1200), [connection.new_maximum::<Number>(1200)]);
  assert_eq!(connection.send(Text, 1200), NOTHING);
}

// `RemoteInstrument.scala:147-151`: the maximum is replaced before the adapter asks for the level.
#[test]
fn a_size_counts_even_when_the_log_level_hides_it() {
  let mut connection = LoggedConnection::in_default_system(Some(1000));
  let stream = connection.system.event_stream();
  stream.set_log_level(LogLevel::Warning);
  assert_eq!(connection.send(Text, 1000), NOTHING);
  stream.set_log_level(LogLevel::Info);
  assert_eq!(connection.send(Text, 1000), NOTHING);
  assert_eq!(connection.send(Text, 1200), [connection.new_maximum::<Text>(1200)]);
}

/// Refuses the instrument and nothing else.
struct WithoutInstrument;

impl LoggingFilter for WithoutInstrument {
  fn is_error_enabled(&self, _: Option<ActorLogClass>, _: &str) -> bool {
    true
  }

  fn is_warning_enabled(&self, _: Option<ActorLogClass>, _: &str) -> bool {
    true
  }

  fn is_info_enabled(&self, _: Option<ActorLogClass>, source: &str) -> bool {
    !source.starts_with("LoggingRemoteInstrument(")
  }

  fn is_debug_enabled(&self, _: Option<ActorLogClass>, _: &str) -> bool {
    true
  }
}

// `Logging.scala:583-586`: the adapter of a system asks the filter of the system.
#[test]
fn the_logging_filter_of_the_system_is_asked() {
  let setup = ActorSystemSetup::empty().with_setup(LoggingFilterSetup::new(|_| Arc::new(WithoutInstrument)));
  let mut connection = LoggedConnection::new(start_system_with(setup), Some(1000));
  assert_eq!(connection.send(Text, 1000), NOTHING);
}
