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

//! The command to start the connection of an accepted socket.

use super::accepted_socket::AcceptedSocket;
use super::failed_register_incoming::FailedRegisterIncoming;
use crate::kernel::io::selection_handler::HasFailureMessage;
use crate::kernel::message::Message;

/// The command to start the connection of an accepted socket. Mirrors `TcpListener.RegisterIncoming`.
#[derive(Debug)]
pub(super) struct RegisterIncoming(pub(super) AcceptedSocket);

impl HasFailureMessage for RegisterIncoming {
  fn failure_message(&self) -> Message {
    Message::new(FailedRegisterIncoming(self.0.clone()))
  }
}
