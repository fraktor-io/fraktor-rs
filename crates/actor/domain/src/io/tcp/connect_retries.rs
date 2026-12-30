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

//! How often a connection asks again whether its connect is finished.

#[cfg(test)]
#[path = "connect_retries_test.rs"]
mod tests;

/// How often a connection asks again whether its connect is finished.
///
/// Mirrors `remainingFinishConnectRetries` of `TcpOutgoingConnection`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConnectRetries(u32);

impl ConnectRetries {
  /// Allows `retries` further questions, as `finish-connect-retries` says.
  #[must_use]
  pub const fn new(retries: u32) -> Self {
    Self(retries)
  }

  /// Uses one retry. `false` when none is left, and the attempt has failed.
  pub const fn retry(&mut self) -> bool {
    if self.0 == 0 {
      return false;
    }
    self.0 -= 1;
    true
  }
}
