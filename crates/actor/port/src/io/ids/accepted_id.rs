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

//! The name of an accepted socket that nobody has taken yet.

use super::ChannelKey;

/// The name of an accepted socket that its selector keeps until
/// [`take_accepted`](crate::io::IoSelector::take_accepted) hands it out.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AcceptedId {
  listener: ChannelKey,
  number: u64,
}

impl AcceptedId {
  /// Names the socket `number` that `listener` accepted.
  #[must_use]
  pub const fn new(listener: ChannelKey, number: u64) -> Self {
    Self { listener, number }
  }

  /// The listener that accepted the socket.
  #[must_use]
  pub const fn listener(self) -> ChannelKey {
    self.listener
  }

  /// The number of the socket. No other socket of the same listener has it.
  #[must_use]
  pub const fn number(self) -> u64 {
    self.number
  }
}
