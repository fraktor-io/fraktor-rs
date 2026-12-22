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

//! The states of the `SourceRef` stage and its termination exchange with the
//! `SinkRef` partner (`SourceRefImpl.scala:87-103,284-481`).

#[cfg(test)]
#[path = "source_ref_state_test.rs"]
mod tests;

use alloc::{vec, vec::Vec};

use super::{DownstreamFinish, StreamRefCommand, StreamRefMessage, StreamRefTimer};

/// Where the `SourceRef` stage stands with its `SinkRef` partner.
///
/// Each event returns the commands the stage carries out. A stopped stage
/// receives nothing, so every event leaves [`Self::Stopped`] unchanged and
/// returns no command.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceRefState {
  /// The origin side: the partner is not known until its handshake.
  AwaitingPartner,
  /// The remote side: the partner is known and watched, its first message
  /// is awaited.
  AwaitingSubscription,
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
  /// Downstream finished (`onDownstreamFinish`). `expecting_seq_nr` goes into
  /// the `RemoteStreamCompleted` of the cancellation exchange; `buffered`
  /// counts the elements not yet pushed.
  pub fn on_downstream_finish(
    &mut self,
    expecting_seq_nr: u64,
    buffered: usize,
    finish: DownstreamFinish,
  ) -> Vec<StreamRefCommand> {
    match self {
      | Self::Running | Self::AwaitingSubscription => {
        *self = Self::WaitingForCancelAck;
        let message = match finish {
          | DownstreamFinish::Cancelled => StreamRefMessage::RemoteStreamCompleted { seq_nr: expecting_seq_nr },
          | DownstreamFinish::Failed => StreamRefMessage::RemoteStreamFailure,
        };
        vec![
          StreamRefCommand::UnwatchPartner,
          StreamRefCommand::SendToPartner(message),
          StreamRefCommand::Schedule(StreamRefTimer::CancellationDeadline),
        ]
      },
      // Without setKeepGoing the interpreter finalizes the stage as soon as its
      // only outlet closes (GraphInterpreter.scala:663-673).
      | Self::AwaitingPartner => self.stop(StreamRefCommand::CancelStage),
      | Self::UpstreamCompleted => self.stop(match finish {
        | DownstreamFinish::Cancelled => StreamRefCommand::CompleteStage,
        | DownstreamFinish::Failed => StreamRefCommand::FailStage,
      }),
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
      | Self::AwaitingPartner | Self::AwaitingSubscription | Self::UpstreamCompleted | Self::UpstreamTerminated => {
        self.stop(StreamRefCommand::FailStage)
      },
    }
  }

  /// The partner acknowledged the cancellation.
  pub fn on_ack(&mut self) -> Vec<StreamRefCommand> {
    match self {
      | Self::WaitingForCancelAck => {
        *self = Self::Stopped;
        vec![StreamRefCommand::CancelTimer(StreamRefTimer::CancellationDeadline), StreamRefCommand::CancelStage]
      },
      | Self::Stopped => Vec::new(),
      | _ => self.stop(StreamRefCommand::FailStage),
    }
  }

  /// The watched partner terminated (`Terminated(partner)`).
  pub fn on_partner_terminated(&mut self) -> Vec<StreamRefCommand> {
    match self {
      | Self::AwaitingSubscription | Self::Running | Self::UpstreamCompleted | Self::WaitingForCancelAck => {
        *self = Self::UpstreamTerminated;
        vec![StreamRefCommand::Schedule(StreamRefTimer::TerminationDeadline)]
      },
      | Self::AwaitingPartner | Self::UpstreamTerminated => self.stop(StreamRefCommand::FailStage),
      | Self::Stopped => Vec::new(),
    }
  }

  /// A scheduled timer fired. The subscription timeout fails only a stage
  /// that is not yet subscribed; the demand redelivery is the stage's own.
  pub fn on_timer(&mut self, timer: StreamRefTimer) -> Vec<StreamRefCommand> {
    match (*self, timer) {
      | (Self::Stopped, _) | (_, StreamRefTimer::DemandRedelivery) => Vec::new(),
      | (Self::AwaitingPartner | Self::AwaitingSubscription, StreamRefTimer::SubscriptionTimeout) => {
        *self = Self::Stopped;
        vec![StreamRefCommand::FailStage]
      },
      | (_, StreamRefTimer::SubscriptionTimeout) => Vec::new(),
      | (Self::WaitingForCancelAck, StreamRefTimer::CancellationDeadline) => self.stop(StreamRefCommand::CancelStage),
      | _ => self.stop(StreamRefCommand::FailStage),
    }
  }

  /// The partner failed (`RemoteStreamFailure`), or a message broke the
  /// protocol: a sequence gap, an unexpected sender or a message the state
  /// does not allow.
  pub fn fail(&mut self) -> Vec<StreamRefCommand> {
    match self {
      | Self::Stopped => Vec::new(),
      | _ => self.stop(StreamRefCommand::FailStage),
    }
  }

  // A stage that stops before it is subscribed no longer waits for the
  // subscription timeout.
  fn stop(&mut self, command: StreamRefCommand) -> Vec<StreamRefCommand> {
    let subscribed = !matches!(self, Self::AwaitingPartner | Self::AwaitingSubscription);
    *self = Self::Stopped;
    if subscribed {
      vec![command]
    } else {
      vec![StreamRefCommand::CancelTimer(StreamRefTimer::SubscriptionTimeout), command]
    }
  }
}
