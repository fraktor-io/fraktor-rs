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

//! The messages that the dispatcher tells apart.

/// What the match on a message for a local actor asks for (`MessageDispatcher.scala:80-104`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageClass {
  /// An `ActorSelectionMessage` (`:81-84`).
  ActorSelection {
    /// Whether the selected path is one of `trusted-selection-paths`.
    path_trusted: bool,
    /// Whether the message inside is `PossiblyHarmful`.
    inner_harmful: bool,
  },
  /// A system message, which is `PossiblyHarmful` too (`:102`, `SystemMessage.scala:202`).
  SystemMessage,
  /// Any other `PossiblyHarmful` message (`:94`).
  PossiblyHarmful,
  /// Any other message (`:103`).
  Ordinary,
}
