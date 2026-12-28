// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The failures of a behavior that waits for `PostStop`.

use alloc::string::String;
use core::{error::Error, fmt};

/// Why [`ComposedStoppingBehavior`](super::composed_stopping_behavior::ComposedStoppingBehavior) fails.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ComposedStoppingError {
  /// A message arrived while the actor stops (`ActorAdapter.scala:350-351`).
  MessageWhileStopping,
  /// A signal other than `PostStop` arrived (`ActorAdapter.scala:353-355`).
  UnexpectedSignal {
    /// The signal that arrived.
    signal: String,
  },
}

impl fmt::Display for ComposedStoppingError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::MessageWhileStopping => f.write_str("Stopping, should never receive a message"),
      | Self::UnexpectedSignal { signal } => {
        write!(f, "The ComposedStoppingBehavior should only ever receive a PostStop signal, but received {signal}")
      },
    }
  }
}

impl Error for ComposedStoppingError {}
