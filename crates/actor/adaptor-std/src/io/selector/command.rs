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

//! What a selector asks its thread to do.

use fraktor_actor_port::io::ids::{ChannelKey, OperationId};
use fraktor_actor_port::io::requests::{AcceptMode, CloseMode, Interest};

use super::Registration;

/// What a selector asks its thread to do. Mirrors the tasks of `ChannelRegistryImpl`.
pub enum Command {
  Register(ChannelKey, Box<Registration>),
  FinishConnect(ChannelKey, OperationId),
  SetInterest(ChannelKey, Interest, Option<OperationId>),
  Accept(ChannelKey, OperationId, AcceptMode),
  CancelAccept(ChannelKey, OperationId),
  Close(ChannelKey, CloseMode),
}

impl Command {
  /// The socket that it is about.
  pub const fn key(&self) -> ChannelKey {
    match self {
      | Self::Register(key, _)
      | Self::FinishConnect(key, _)
      | Self::SetInterest(key, ..)
      | Self::Accept(key, ..)
      | Self::CancelAccept(key, _)
      | Self::Close(key, _) => *key,
    }
  }
}
