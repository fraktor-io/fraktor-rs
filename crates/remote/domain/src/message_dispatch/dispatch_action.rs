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

//! What the dispatcher does with a message.

/// The one thing that happens to a message (`MessageDispatcher.scala:64-121`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DispatchAction {
  /// The remote daemon is told the message, without a sender (`:74`).
  TellDaemon,
  /// Untrusted mode keeps the message from the remote daemon (`:66-67`).
  DropDaemonMessage,
  /// The selection goes on from the recipient (`:93`).
  DeliverSelection,
  /// Untrusted mode does not allow the selection (`:85-90`).
  DropSelection,
  /// Untrusted mode does not allow the message (`:95-101`).
  DropHarmful,
  /// The recipient gets a system message (`:102`).
  SendSystemMessage,
  /// The recipient is told the message (`:103, 114`).
  Tell,
  /// Nobody gets the message, and the log has an error (`:117-121`).
  DropUnknownRecipient,
}
