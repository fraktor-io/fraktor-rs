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

//! A command as its commander sent it.

use core::fmt;

use fraktor_actor_port::io::errors::IoError;

use crate::kernel::io::selection_handler::HasFailureMessage;
use crate::kernel::io::tcp::protocol::{CommandFailed, TcpCommand, TcpEvent};
use crate::kernel::message::Message;

/// A command as its commander sent it, so that an answer has the same object.
#[derive(Clone)]
pub(super) struct OriginalCommand(pub(super) Message);

impl OriginalCommand {
  pub(super) fn failed(&self, cause: Option<IoError>) -> Message {
    Message::new(TcpEvent::CommandFailed(CommandFailed::new(self.0.clone(), cause)))
  }
}

impl HasFailureMessage for OriginalCommand {
  fn failure_message(&self) -> Message {
    self.failed(None)
  }
}

impl fmt::Debug for OriginalCommand {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self.0.downcast_ref::<TcpCommand>() {
      | Some(command) => fmt::Debug::fmt(command, formatter),
      | None => fmt::Debug::fmt(&self.0, formatter),
    }
  }
}
