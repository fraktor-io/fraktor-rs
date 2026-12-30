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

//! What a writer hears when its bytes are written.

use crate::kernel::message::Message;

/// What a writer hears when its bytes are written, which is when the operating system has them.
///
/// Mirrors the `ack` of `Tcp.Write`.
#[derive(Clone, Debug)]
pub enum WriteAck {
  /// The writer gets this message.
  Ack(Message),
  /// The writer gets nothing. Mirrors `Tcp.NoAck`, whose token tells a refused write from others.
  NoAck(Option<Message>),
}
