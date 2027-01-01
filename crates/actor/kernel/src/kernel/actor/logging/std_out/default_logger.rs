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

//! The default logger actor started by an actor system.

use crate::kernel::{
  actor::{
    dispatch_settings::{MailboxRequirement, MailboxSemantics},
    logging::{downcast_log_event, std_out::StdOutLogger, InitializeLogger, LoggerInitialized},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  execution_host,
  message::Message,
};

/// The default logger actor that prints log events to standard output.
///
/// Mirrors `org.apache.pekko.event.Logging.DefaultLogger`
/// (`event/Logging.scala:1155-1160`): it requires the logger mailbox
/// (`RequiresMessageQueue[LoggerMessageQueueSemantics]`), answers
/// [`InitializeLogger`] with [`LoggerInitialized`], and prints each
/// [`LogEvent`](crate::kernel::actor::logging::LogEvent) through [`StdOutLogger`].
#[derive(Clone, Copy, Debug, Default)]
pub struct DefaultLogger;

impl DefaultLogger {
  /// Returns the [`Props`] that constructs a [`DefaultLogger`].
  #[must_use]
  pub fn props() -> Props {
    Props::new(|| Self)
  }
}

impl StdOutLogger for DefaultLogger {
  fn println(&self, line: &str) {
    execution_host::write_standard_out(line);
  }
}

impl Actor for DefaultLogger {
  fn mailbox_requirement() -> Option<MailboxRequirement> {
    Some(MailboxRequirement::Semantics(MailboxSemantics::Logger))
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<InitializeLogger>() {
      context.tell(&context.sender(), LoggerInitialized);
      return Ok(());
    }
    if let Some(event) = downcast_log_event(&message) {
      self.print(event);
    } else {
      context.unhandled(message);
    }
    Ok(())
  }
}
