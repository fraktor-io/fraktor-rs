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

//! A classic actor that logs through its own `LogPublisher`.

use fraktor_actor_kernel::kernel::{
  actor::{
    logging::{LogLevel, LogPublisher},
    supervision::ActorError,
    Actor, ActorContext, DiagnosticActorLogging,
  },
  message::Message,
};

/// Logs `Starting` at DEBUG when it starts, `Received test` at INFO for the
/// text `"test"`, and `Received unknown message: <text>` at WARNING for any
/// other text. Messages that are not `&'static str` are unhandled.
pub struct LoggingActor {
  log: LogPublisher,
}

impl LoggingActor {
  /// Creates the actor around the log that `Props::diagnostic` hands over.
  #[must_use]
  pub const fn new(log: LogPublisher) -> Self {
    Self { log }
  }
}

impl Actor for LoggingActor {
  fn pre_start(&mut self, _ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.log.log::<&str>(LogLevel::Debug, "Starting", &[]);
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<&'static str>() {
      | Some(&"test") => self.log.log::<&str>(LogLevel::Info, "Received test", &[]),
      | Some(&text) => self.log.log(LogLevel::Warning, "Received unknown message: {}", &[text]),
      | None => ctx.unhandled(message),
    }
    Ok(())
  }
}

impl DiagnosticActorLogging for LoggingActor {
  fn log(&mut self) -> &mut LogPublisher {
    &mut self.log
  }
}
