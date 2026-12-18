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

//! The termination exchange of the `SinkRef` stage after its partner is known
//! (`SinkRefImpl.scala:166-227,255-303`).

use alloc::{vec, vec::Vec};

use super::{StreamRefCommand, StreamRefMessage, StreamRefTimer, UpstreamFinish};

/// Where the `SinkRef` stage stands with its `SourceRef` partner.
///
/// Each event returns the commands the stage carries out. A stopped stage
/// receives nothing, so every event leaves [`Self::Stopped`] unchanged and
/// returns no command.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SinkRefState {
  /// Sending elements to the partner, watching it.
  Running,
  /// Upstream finished and the partner was told; its `Terminated` is the
  /// acknowledgement (`finishedWithAwaitingPartnerTermination`).
  AwaitingPartnerTermination(UpstreamFinish),
  /// The partner terminated before its final signal arrived; the
  /// termination deadline runs.
  WaitingForFinalSignal,
  /// The stage completed, cancelled or failed.
  Stopped,
}

impl SinkRefState {
  /// Upstream finished (`onUpstreamFinish` or `onUpstreamFailure`) after
  /// `seq_nr` elements went to the partner.
  pub fn on_upstream_finish(&mut self, seq_nr: u64, finish: UpstreamFinish) -> Vec<StreamRefCommand> {
    match self {
      | Self::Running | Self::WaitingForFinalSignal => {
        *self = Self::AwaitingPartnerTermination(finish);
        let message = match finish {
          | UpstreamFinish::Completed => StreamRefMessage::RemoteStreamCompleted { seq_nr },
          | UpstreamFinish::Failed => StreamRefMessage::RemoteStreamFailure,
        };
        vec![StreamRefCommand::SendToPartner(message)]
      },
      | Self::AwaitingPartnerTermination(_) | Self::Stopped => Vec::new(),
    }
  }

  /// The partner cancelled with `RemoteStreamCompleted` or
  /// `RemoteStreamFailure`. A stage that already finished towards the partner
  /// ignores it and waits for `Terminated`.
  pub fn on_remote_stream_completed(&mut self) -> Vec<StreamRefCommand> {
    match self {
      | Self::Running | Self::WaitingForFinalSignal => {
        *self = Self::Stopped;
        vec![
          StreamRefCommand::UnwatchPartner,
          StreamRefCommand::CancelStage,
          StreamRefCommand::SendToPartner(StreamRefMessage::Ack),
        ]
      },
      | Self::AwaitingPartnerTermination(_) | Self::Stopped => Vec::new(),
    }
  }

  /// The watched partner terminated (`Terminated(partner)`).
  pub fn on_partner_terminated(&mut self) -> Vec<StreamRefCommand> {
    match self {
      | Self::AwaitingPartnerTermination(finish) => {
        let command = match finish {
          | UpstreamFinish::Completed => StreamRefCommand::CompleteStage,
          | UpstreamFinish::Failed => StreamRefCommand::FailStage,
        };
        *self = Self::Stopped;
        vec![command]
      },
      // Terminated can overtake the partner's final signal, so wait for it
      // until the deadline.
      | Self::Running | Self::WaitingForFinalSignal => {
        *self = Self::WaitingForFinalSignal;
        vec![StreamRefCommand::Schedule(StreamRefTimer::TerminationDeadline)]
      },
      | Self::Stopped => Vec::new(),
    }
  }

  /// A scheduled deadline fired: no final signal arrived in time.
  pub fn on_timer(&mut self, _timer: StreamRefTimer) -> Vec<StreamRefCommand> {
    match self {
      | Self::Stopped => Vec::new(),
      | _ => {
        *self = Self::Stopped;
        vec![StreamRefCommand::FailStage]
      },
    }
  }
}
