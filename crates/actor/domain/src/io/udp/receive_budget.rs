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

//! How often one batch reads.

#[cfg(test)]
#[path = "receive_budget_test.rs"]
mod tests;

/// How often one batch reads. A batch always begins with a read.
///
/// Mirrors the parameter `readsLeft` of `UdpListener.doReceive` and `UdpConnection.doRead`. Only the
/// listener compares it, so a connection reads until nothing is there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReceiveBudget {
  /// A listener or an unconnected socket.
  Listener {
    /// How many reads may follow. None does when it is not positive.
    reads_left: i32,
  },
  /// A connected socket.
  Connection,
}

impl ReceiveBudget {
  /// After a read got a datagram, answers whether the batch reads again, and counts that read.
  pub const fn read_again(&mut self) -> bool {
    match self {
      | Self::Listener { reads_left } => {
        if *reads_left > 0 {
          *reads_left -= 1;
          true
        } else {
          false
        }
      },
      | Self::Connection => true,
    }
  }
}
