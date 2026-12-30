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

//! A listening socket for its actor.

use std::sync::Arc;

use fraktor_actor_port::io::errors::{IoError, IoPhase};
use fraktor_actor_port::io::ids::{ChannelKey, OperationId};
use fraktor_actor_port::io::requests::AcceptMode;
use fraktor_actor_port::io::TcpListenerChannel;

use crate::io::selector::{Command, SelectorCore};

/// A listening socket for its actor. The thread of the selector accepts.
pub struct StdListenerChannel {
  key: ChannelKey,
  core: Arc<SelectorCore>,
}

impl StdListenerChannel {
  /// The listener `key` at the selector of `core`.
  pub const fn new(key: ChannelKey, core: Arc<SelectorCore>) -> Self {
    Self { key, core }
  }
}

impl TcpListenerChannel for StdListenerChannel {
  fn accept(&self, op: OperationId, mode: AcceptMode) -> Result<(), IoError> {
    self.core.request(self.key, IoPhase::Accept, Command::Accept(self.key, op, mode))
  }

  fn cancel_accept(&self, op: OperationId) {
    // The close of a listener that is closed already has cancelled the accept.
    drop(self.core.request(self.key, IoPhase::Accept, Command::CancelAccept(self.key, op)));
  }
}
