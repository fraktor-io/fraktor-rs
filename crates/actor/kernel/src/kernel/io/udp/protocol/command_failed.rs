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

use crate::kernel::message::Message;

/// The answer to a command that failed.
///
/// Mirrors `Udp.CommandFailed`, which has no reason. The log has it.
#[derive(Clone, Debug)]
pub struct CommandFailed {
  command: Message,
}

impl CommandFailed {
  pub(in super::super) const fn new(command: Message) -> Self {
    Self { command }
  }

  /// The command that failed. It is [the message](Message::is_same_object) that the commander sent.
  ///
  /// A [`Send`](super::Send) to a name that DNS knew has the address in place of the name, when the host took
  /// the datagram at neither try.
  #[must_use]
  pub const fn command(&self) -> &Message {
    &self.command
  }
}

impl fmt::Display for CommandFailed {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "CommandFailed({})", self.command.display_text())
  }
}
