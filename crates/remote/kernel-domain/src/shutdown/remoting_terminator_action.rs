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

//! What the actor that shuts remoting down does (`RemoteActorRefProvider.scala:75-106`).

/// What the `RemotingTerminator` does about one
/// [`RemotingTerminatorEvent`](super::RemotingTerminatorEvent).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemotingTerminatorAction {
  /// Register with the system guardian as a termination hook.
  RegisterHook,
  /// Ask the remote daemon to stop its children.
  NotifyDaemon,
  /// Shut the transport down.
  ShutDownTransport,
  /// Tell the system guardian that the hook is done, and stop.
  CompleteHook {
    /// Whether the transport reported an error, which is logged first.
    failed: bool,
  },
  /// Leave the message to the default of the state machine, which warns and stays.
  Unhandled,
}
