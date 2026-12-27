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

//! How far the shutdown of remoting has come (`RemoteActorRefProvider.scala:60-65`).

use core::fmt;

use super::{RemotingTerminatorAction, RemotingTerminatorEvent};

#[cfg(test)]
#[path = "remoting_terminator_phase_test.rs"]
mod tests;

/// A state of the `RemotingTerminator` (`TerminatorState`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemotingTerminatorPhase {
  /// The transport and the remote daemon are not known yet.
  Uninitialized,
  /// The system guardian knows the hook, and the system runs.
  Idle,
  /// The remote daemon stops its children.
  WaitDaemonShutdown,
  /// The transport flushes and shuts down.
  WaitTransportShutdown,
  /// The hook is done, and the actor stops.
  Finished,
}

impl RemotingTerminatorPhase {
  /// The phase after `event`, and what the actor does about it
  /// (`RemoteActorRefProvider.scala:75-106`).
  #[must_use]
  pub const fn transition(self, event: RemotingTerminatorEvent) -> (Self, RemotingTerminatorAction) {
    match (self, event) {
      | (Self::Uninitialized, RemotingTerminatorEvent::InternalsReceived) => {
        (Self::Idle, RemotingTerminatorAction::RegisterHook)
      },
      | (Self::Idle, RemotingTerminatorEvent::TerminationRequested) => {
        (Self::WaitDaemonShutdown, RemotingTerminatorAction::NotifyDaemon)
      },
      | (Self::WaitDaemonShutdown, RemotingTerminatorEvent::DaemonDone) => {
        (Self::WaitTransportShutdown, RemotingTerminatorAction::ShutDownTransport)
      },
      | (Self::WaitTransportShutdown, RemotingTerminatorEvent::TransportDone) => {
        (Self::Finished, RemotingTerminatorAction::CompleteHook { failed: false })
      },
      | (Self::WaitTransportShutdown, RemotingTerminatorEvent::TransportFailed) => {
        (Self::Finished, RemotingTerminatorAction::CompleteHook { failed: true })
      },
      | _ => (self, RemotingTerminatorAction::Unhandled),
    }
  }
}

impl fmt::Display for RemotingTerminatorPhase {
  /// Writes the name of the state, as Pekko prints its case objects.
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      | Self::Uninitialized => "Uninitialized",
      | Self::Idle => "Idle",
      | Self::WaitDaemonShutdown => "WaitDaemonShutdown",
      | Self::WaitTransportShutdown => "WaitTransportShutdown",
      | Self::Finished => "Finished",
    })
  }
}
