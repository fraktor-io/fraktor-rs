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

//! Distinguishes ordinary messages from Artery `ControlMessage` values.

/// A message flowing through an inbound or outbound control junction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JunctionMessage<M> {
  /// An ordinary data message carried on the main stream.
  Ordinary(M),
  /// A control message routed through the side channel (`ControlMessage`).
  Control(M),
}

impl<M> JunctionMessage<M> {
  /// Returns `true` when this message is a control message.
  #[must_use]
  pub const fn is_control(&self) -> bool {
    matches!(self, Self::Control(_))
  }

  /// Extracts the inner payload regardless of message kind.
  #[must_use]
  pub fn into_inner(self) -> M {
    match self {
      | Self::Ordinary(msg) | Self::Control(msg) => msg,
    }
  }
}
