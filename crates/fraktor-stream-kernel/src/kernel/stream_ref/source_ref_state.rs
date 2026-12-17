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

//! The termination exchange of the `SourceRef` stage after its partner is known
//! (`SourceRefImpl.scala:284-348,396-481`).

#[cfg(test)]
#[path = "source_ref_state_test.rs"]
mod tests;

use alloc::{vec, vec::Vec};

use super::{StreamRefCommand, StreamRefMessage, StreamRefTimer};

/// Where the `SourceRef` stage stands with its `SinkRef` partner.
///
/// Each event returns the commands the stage carries out. A stopped stage
/// receives nothing, so every event leaves [`Self::Stopped`] unchanged and
/// returns no command.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceRefState {
  /// Subscribed and receiving elements, watching the partner.
  Running,
  /// The partner completed; the buffered elements still go downstream.
  UpstreamCompleted,
  /// The partner terminated without a final signal; the termination deadline
  /// runs.
  UpstreamTerminated,
  /// Downstream cancelled; the partner was told and its `Ack` is awaited.
  WaitingForCancelAck,
  /// The stage completed, cancelled or failed.
  Stopped,
}

impl SourceRefState {
  /// Downstream cancelled without failure (`onDownstreamFinish`).
  /// `expecting_seq_nr` goes into the `RemoteStreamCompleted` of the
  /// cancellation exchange; `buffered` counts the elements not yet pushed.
  pub fn on_downstream_cancel(&mut self, expecting_seq_nr: u64, buffered: usize) -> Vec<StreamRefCommand> {
    match self {
      | Self::Running => {
        *self = Self::WaitingForCancelAck;
        vec![
          StreamRefCommand::UnwatchPartner,
          StreamRefCommand::SendToPartner(StreamRefMessage::RemoteStreamCompleted { seq_nr: expecting_seq_nr }),
          StreamRefCommand::Schedule(StreamRefTimer::CancellationDeadline),
        ]
      },
      | Self::UpstreamCompleted => self.stop(StreamRefCommand::CompleteStage),
      | Self::UpstreamTerminated if buffered > 0 => Vec::new(),
      | Self::UpstreamTerminated | Self::WaitingForCancelAck => self.stop(StreamRefCommand::FailStage),
      | Self::Stopped => Vec::new(),
    }
  }

  /// The partner sent `RemoteStreamCompleted`. With `buffered` elements
  /// left the stage keeps emitting them; with none it completes.
  pub fn on_remote_stream_completed(&mut self, buffered: usize) -> Vec<StreamRefCommand> {
    match self {
      | Self::Running if buffered > 0 => {
        *self = Self::UpstreamCompleted;
        vec![StreamRefCommand::UnwatchPartner]
      },
      | Self::Running => {
        *self = Self::Stopped;
        vec![StreamRefCommand::UnwatchPartner, StreamRefCommand::CompleteStage]
      },
      // The partner completed while the cancellation crossed it on the wire:
      // only the Ack or the cancellation deadline moves the stage on.
      | Self::WaitingForCancelAck | Self::Stopped => Vec::new(),
      | Self::UpstreamCompleted | Self::UpstreamTerminated => self.stop(StreamRefCommand::FailStage),
    }
  }

  /// The partner acknowledged the cancellation.
  pub fn on_ack(&mut self) -> Vec<StreamRefCommand> {
    match self {
      | Self::WaitingForCancelAck => self.stop(StreamRefCommand::CancelStage),
      | Self::Stopped => Vec::new(),
      | _ => self.stop(StreamRefCommand::FailStage),
    }
  }

  /// The watched partner terminated (`Terminated(partner)`).
  pub fn on_partner_terminated(&mut self) -> Vec<StreamRefCommand> {
    match self {
      | Self::Running | Self::UpstreamCompleted | Self::WaitingForCancelAck => {
        *self = Self::UpstreamTerminated;
        vec![StreamRefCommand::Schedule(StreamRefTimer::TerminationDeadline)]
      },
      | Self::UpstreamTerminated => self.stop(StreamRefCommand::FailStage),
      | Self::Stopped => Vec::new(),
    }
  }

  /// A scheduled deadline fired.
  pub fn on_timer(&mut self, timer: StreamRefTimer) -> Vec<StreamRefCommand> {
    match (*self, timer) {
      | (Self::WaitingForCancelAck, StreamRefTimer::CancellationDeadline) => self.stop(StreamRefCommand::CancelStage),
      | (Self::Stopped, _) => Vec::new(),
      | _ => self.stop(StreamRefCommand::FailStage),
    }
  }

  fn stop(&mut self, command: StreamRefCommand) -> Vec<StreamRefCommand> {
    *self = Self::Stopped;
    vec![command]
  }
}
