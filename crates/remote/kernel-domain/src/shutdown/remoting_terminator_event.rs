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

//! What reaches the actor that shuts remoting down (`RemoteActorRefProvider.scala:75-106`).

/// A message that the `RemotingTerminator` tells apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemotingTerminatorEvent {
  /// The provider has handed over the transport and the remote daemon (`Internals`).
  InternalsReceived,
  /// The system guardian asks its hooks to finish (`TerminationHook`).
  TerminationRequested,
  /// The remote daemon has stopped its children (`TerminationHookDone`).
  DaemonDone,
  /// The transport has shut down (`Done`).
  TransportDone,
  /// The transport has shut down with an error (`Status.Failure`).
  TransportFailed,
  /// Any other message.
  Other,
}
