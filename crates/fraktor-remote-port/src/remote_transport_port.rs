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

//! The byte stream of one outbound or inbound connection.

/// Writes bytes to one connection of one Artery stream and closes it.
pub trait RemoteTransportPort {
  /// Queues `bytes` for the connection, in order.
  fn write(&mut self, bytes: &[u8]);

  /// Closes the connection; further writes are dropped.
  fn close(&mut self);
}
