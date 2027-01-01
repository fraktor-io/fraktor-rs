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

//! The events an actor logs, mirroring `org.apache.pekko.event.Logging`.

use alloc::collections::BTreeMap;
use alloc::string::String;

use crate::kernel::message::Message;

/// Mapped Diagnostic Context map carried by log events, mirroring
/// `org.apache.pekko.event.Logging.MDC`, which is `Map[String, Any]`.
///
/// Each value is an [`MdcValue`] that keeps its own type, so a context can
/// carry the integer `1`, the string `"1"`, and a type of the caller's own.
pub type Mdc = BTreeMap<String, MdcValue>;

mod actor_log_class;
mod debug;
mod error;
pub mod event_origin;
mod event_sink;
pub mod filter;
mod info;
mod initialize_logger;
mod log_class;
mod log_event;
mod log_level;
mod log_marker;
mod log_publisher;
mod logger_initialization_error;
mod logger_initialized;
mod logger_spec;
mod loggers_setup;
mod logging_receive;
pub mod marker;
mod mdc_value;
mod no_logging;
pub mod slf4j;
pub mod std_out;
mod warning;

pub use actor_log_class::ActorLogClass;
pub use debug::Debug;
pub use error::Error;
pub use event_sink::EventSink;
pub use info::Info;
pub use initialize_logger::InitializeLogger;
pub use log_class::LogClass;
pub use log_event::LogEvent;
pub use log_level::LogLevel;
pub use log_marker::LogMarker;
pub use log_publisher::LogPublisher;
pub use logger_initialization_error::LoggerInitializationError;
pub use logger_initialized::LoggerInitialized;
pub use logger_spec::LoggerSpec;
pub use loggers_setup::LoggersSetup;
pub use logging_receive::LoggingReceive;
pub use mdc_value::MdcValue;
pub use no_logging::NoLogging;
pub use warning::Warning;

/// Returns the empty diagnostic context that an event without one carries.
///
/// Mirrors `org.apache.pekko.event.Logging.emptyMDC`.
pub fn empty_mdc() -> Mdc {
  Mdc::new()
}

/// Returns the log event that `message` carries, or `None` for any other message.
///
/// Stands for the type test `case event: LogEvent` of Pekko's loggers
/// (`event/Logging.scala:1155-1160`), since the four kinds of the kernel are
/// types of their own here.
pub fn downcast_log_event(message: &Message) -> Option<&dyn LogEvent> {
  if let Some(event) = message.downcast_ref::<Error>() {
    return Some(event);
  }
  if let Some(event) = message.downcast_ref::<Warning>() {
    return Some(event);
  }
  if let Some(event) = message.downcast_ref::<Info>() {
    return Some(event);
  }
  message.downcast_ref::<Debug>().map(|event| event as &dyn LogEvent)
}
