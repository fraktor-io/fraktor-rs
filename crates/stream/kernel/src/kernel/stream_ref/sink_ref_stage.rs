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

//! The `SinkRef` sending stage: partner discovery, cumulative demand,
//! sequenced sends and the termination exchange
//! (`SinkRefImpl.scala:138-337`).

#[cfg(test)]
#[path = "sink_ref_stage_test.rs"]
mod tests;

use alloc::{vec, vec::Vec};
use core::num::NonZeroU64;

use super::{SinkRefState, StreamRefCommand, StreamRefMessage, StreamRefTimer, UpstreamFinish};

/// The decisions of a `SinkRef` stage, from `preStart` to its stop.
///
/// Each event returns the commands the stage carries out. The interpreter
/// pushes an element only after a [`StreamRefCommand::PullUpstream`] and
/// finishes upstream at most once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SinkRefStage {
  partner_known: bool,
  completed_before_connect: Option<UpstreamFinish>,
  demand_received: u64,
  demand_consumed: u64,
  pulled: bool,
  upstream_closed: bool,
  termination: SinkRefState,
}

impl SinkRefStage {
  /// Starts the stage (`preStart`). With an initial partner the stage sends
  /// the handshake and watches it; otherwise the subscription timeout runs
  /// until the first partner message arrives.
  #[must_use]
  pub fn start(initial_partner: bool) -> (Self, Vec<StreamRefCommand>) {
    let mut stage = Self {
      partner_known: false,
      completed_before_connect: None,
      demand_received: 0,
      demand_consumed: 0,
      pulled: false,
      upstream_closed: false,
      termination: SinkRefState::Running,
    };
    let commands = if initial_partner {
      stage.connect()
    } else {
      vec![StreamRefCommand::Schedule(StreamRefTimer::SubscriptionTimeout)]
    };
    (stage, commands)
  }

  /// The partner sent `CumulativeDemand(seqNr)`. A re-delivered or late
  /// demand never lowers the demand already received, and a stopped stage
  /// drops it.
  pub fn on_cumulative_demand(&mut self, demand: NonZeroU64) -> Vec<StreamRefCommand> {
    if self.termination == SinkRefState::Stopped {
      return Vec::new();
    }
    let mut commands = self.connect();
    self.demand_received = self.demand_received.max(demand.get());
    commands.extend(self.try_pull());
    commands
  }

  /// Upstream pushed an element (`onPush`). The sequence number advances
  /// before the send and before the pull that may push again.
  pub fn on_push(&mut self) -> Vec<StreamRefCommand> {
    let seq_nr = self.demand_consumed;
    self.demand_consumed += 1;
    self.pulled = false;
    let mut commands = vec![StreamRefCommand::SendToPartner(StreamRefMessage::SequencedOnNext { seq_nr })];
    commands.extend(self.try_pull());
    commands
  }

  /// Upstream completed or failed. Before a partner connected, the outcome
  /// waits for it.
  pub fn on_upstream_finish(&mut self, finish: UpstreamFinish) -> Vec<StreamRefCommand> {
    self.upstream_closed = true;
    self.pulled = false;
    if self.partner_known {
      self.termination.on_upstream_finish(self.demand_consumed, finish)
    } else {
      self.completed_before_connect = Some(finish);
      Vec::new()
    }
  }

  /// The partner cancelled (`RemoteStreamCompleted` or `RemoteStreamFailure`).
  pub fn on_remote_stream_completed(&mut self) -> Vec<StreamRefCommand> {
    self.termination.on_remote_stream_completed()
  }

  /// The watched partner terminated (`Terminated(partner)`).
  pub fn on_partner_terminated(&mut self) -> Vec<StreamRefCommand> {
    self.termination.on_partner_terminated()
  }

  /// A scheduled timer fired: the subscription timeout or the termination
  /// deadline fails a running stage.
  pub fn on_timer(&mut self, timer: StreamRefTimer) -> Vec<StreamRefCommand> {
    self.termination.on_timer(timer)
  }

  // observeAndValidateSender: the first partner message connects the stage
  // and replays an outcome that arrived before it.
  fn connect(&mut self) -> Vec<StreamRefCommand> {
    if self.partner_known {
      return Vec::new();
    }
    self.partner_known = true;
    let mut commands = vec![
      StreamRefCommand::SendToPartner(StreamRefMessage::OnSubscribeHandshake),
      StreamRefCommand::CancelTimer(StreamRefTimer::SubscriptionTimeout),
      StreamRefCommand::WatchPartner,
    ];
    if let Some(finish) = self.completed_before_connect {
      commands.extend(self.termination.on_upstream_finish(self.demand_consumed, finish));
    }
    commands
  }

  fn try_pull(&mut self) -> Option<StreamRefCommand> {
    let pull = self.demand_consumed < self.demand_received && !self.pulled && !self.upstream_closed;
    self.pulled |= pull;
    pull.then_some(StreamRefCommand::PullUpstream)
  }
}
