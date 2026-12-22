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

//! The logger that prints log events to the host's standard output.

use alloc::boxed::Box;
use core::any::Any;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::{next_actor_ref, ActorRef};
use crate::kernel::actor::logging::{std_out::StdOutLogger, Debug, Error, EventSink, Info, LogEvent, Warning};
use crate::kernel::execution_host;
use crate::kernel::executor::{FunctionBoundary, ShardBoundary};
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;

/// The path of the logger's reference, which belongs to no system
/// (`Logging.scala`: `RootActorPath(Address("pekko", "all-systems"), "/StandardOutLogger")`,
/// adapted to the default `fraktor://` scheme).
const PATH: &str = "fraktor://all-systems/StandardOutLogger";

/// The one reference of the logger, shared by every event stream.
static REFERENCE: spin::Once<ActorRef> = spin::Once::new();

/// Prints each log event it is given to the host's standard output.
///
/// Mirrors `org.apache.pekko.event.Logging.StandardOutLogger`, the logger
/// without a mailbox that prints before the configured loggers start and
/// what must not be handed to an actor. It prints in the format of
/// [`StdOutLogger`], through the execution host's `write_standard_out`, which
/// writes nothing on a host without a standard output. As an [`EventSink`] it
/// can be the system's sink.
#[derive(Clone, Copy, Debug, Default)]
pub struct StandardOutLogger;

impl StdOutLogger for StandardOutLogger {
  fn println(&self, line: &str) {
    execution_host::write_standard_out(line);
  }
}

impl EventSink for StandardOutLogger {
  fn publish(&self, event: &dyn LogEvent) {
    self.print(event);
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

impl StandardOutLogger {
  /// Returns the logger's reference, which an event stream subscribes while
  /// the system starts and while its default loggers stop.
  ///
  /// Mirrors `StandardOutLogger` as the `MinimalActorRef` it is in Pekko:
  /// outside every system, it prints each log event it is told on the spot,
  /// has no mailbox, and drops its system messages, so the unsubscriber that
  /// watches it never takes it off.
  pub(crate) fn actor_ref() -> ActorRef {
    REFERENCE
      .call_once(|| {
        let path = ActorPath::from_string(PATH).expect("the path of the standard out logger is valid");
        let boundary =
          FunctionBoundary::new(Arc::from(Box::new(receive) as Box<dyn Fn(&ActorRef, Message) + Send + Sync>));
        next_actor_ref(path, Arc::from(Box::new(boundary) as Box<dyn ShardBoundary>)).minimal()
      })
      .clone()
  }
}

/// Prints the log event `message` carries; other messages are dropped, as
/// `StandardOutLogger.!` prints only a `LogEvent`.
fn receive(_sender: &ActorRef, message: Message) {
  let event: Option<&dyn LogEvent> = if let Some(event) = message.downcast_ref::<Error>() {
    Some(event)
  } else if let Some(event) = message.downcast_ref::<Warning>() {
    Some(event)
  } else if let Some(event) = message.downcast_ref::<Info>() {
    Some(event)
  } else {
    message.downcast_ref::<Debug>().map(|event| event as &dyn LogEvent)
  };
  if let Some(event) = event {
    StandardOutLogger.print(event);
  }
}
