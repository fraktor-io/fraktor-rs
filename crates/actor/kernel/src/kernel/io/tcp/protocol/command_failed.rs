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

//! The answer to a command that failed.

use core::fmt;

use fraktor_actor_port::io::errors::IoError;

use crate::kernel::message::Message;

/// The answer to a command that failed. Mirrors `Tcp.CommandFailed`.
#[derive(Clone, Debug)]
pub struct CommandFailed {
  command: Message,
  cause: Option<IoError>,
}

impl CommandFailed {
  /// `command` failed because of `cause`.
  ///
  /// The manager and the connections make one. An actor that stands for them, as a test probe does, can too.
  #[must_use]
  pub const fn new(command: Message, cause: Option<IoError>) -> Self {
    Self { command, cause }
  }

  /// The command that failed. It is [the message](Message::is_same_object) that the commander sent.
  #[must_use]
  pub const fn command(&self) -> &Message {
    &self.command
  }

  /// Why it failed. A command that found no free channel has no cause.
  #[must_use]
  pub const fn cause(&self) -> Option<&IoError> {
    self.cause.as_ref()
  }
}

impl fmt::Display for CommandFailed {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "CommandFailed({})", self.command.display_text())?;
    match &self.cause {
      | Some(cause) => write!(formatter, " because of {cause}"),
      | None => Ok(()),
    }
  }
}
