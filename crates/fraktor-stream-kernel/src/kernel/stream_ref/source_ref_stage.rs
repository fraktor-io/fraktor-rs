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

//! The `SourceRef` receiving stage: partner discovery, sequence validation,
//! the receive buffer, watermark demand and the termination exchange
//! (`SourceRefImpl.scala:47-559`).

#[cfg(test)]
#[path = "source_ref_stage_test.rs"]
mod tests;

use alloc::{vec, vec::Vec};
use core::num::NonZeroUsize;

use super::{DownstreamFinish, SourceRefState, StreamRefCommand, StreamRefMessage, StreamRefTimer};

/// The decisions of the `SourceRef` stage (`SourceRefStageImpl`).
///
/// The stage counts the elements of its receive buffer; the caller holds
/// them, appends the received element on [`StreamRefCommand::BufferElement`]
/// and pushes the oldest one on [`StreamRefCommand::PushDownstream`]. Demand
/// follows the watermark strategy over the buffer capacity: the high
/// watermark is the capacity and the low one is half of it, at least 1.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SourceRefStage {
  state: SourceRefState,
  expecting_seq_nr: u64,
  cumulative_demand: u64,
  remaining_requested: i64,
  buffered: usize,
  capacity: usize,
  out_available: bool,
}

impl SourceRefStage {
  /// Starts the stage (`preStart`). With an initial partner the stage is the
  /// remote side and watches it; otherwise it is the origin and waits for the
  /// partner's handshake. Both run the subscription timeout.
  #[must_use]
  pub fn start(initial_partner: bool, buffer_capacity: NonZeroUsize) -> (Self, Vec<StreamRefCommand>) {
    let state = if initial_partner { SourceRefState::AwaitingSubscription } else { SourceRefState::AwaitingPartner };
    let stage = Self {
      state,
      expecting_seq_nr: 0,
      cumulative_demand: 0,
      remaining_requested: 0,
      buffered: 0,
      capacity: buffer_capacity.get(),
      out_available: false,
    };
    let mut commands = Vec::new();
    if initial_partner {
      commands.push(StreamRefCommand::WatchPartner);
    }
    commands.push(StreamRefCommand::Schedule(StreamRefTimer::SubscriptionTimeout));
    (stage, commands)
  }

  /// Downstream pulled (`onPull`).
  pub fn on_pull(&mut self) -> Vec<StreamRefCommand> {
    if self.state == SourceRefState::Stopped {
      return Vec::new();
    }
    self.out_available = true;
    let mut commands = self.try_push();
    commands.extend(self.trigger_demand());
    commands
  }

  /// Downstream cancelled or failed (`onDownstreamFinish`). After the partner
  /// completed, the buffered elements are dropped.
  pub fn on_downstream_finish(&mut self, finish: DownstreamFinish) -> Vec<StreamRefCommand> {
    if self.state == SourceRefState::Stopped {
      return Vec::new();
    }
    self.out_available = false;
    let upstream_completed = self.state == SourceRefState::UpstreamCompleted;
    let commands = self.state.on_downstream_finish(self.expecting_seq_nr, self.buffered, finish);
    if upstream_completed {
      self.buffered = 0;
    }
    commands
  }

  /// The partner sent `OnSubscribeHandshake`.
  pub fn on_subscribe_handshake(&mut self) -> Vec<StreamRefCommand> {
    let mut commands = match self.state {
      | SourceRefState::AwaitingPartner => {
        vec![StreamRefCommand::CancelTimer(StreamRefTimer::SubscriptionTimeout), StreamRefCommand::WatchPartner]
      },
      | SourceRefState::AwaitingSubscription => {
        vec![StreamRefCommand::CancelTimer(StreamRefTimer::SubscriptionTimeout)]
      },
      | _ => return self.state.fail(),
    };
    self.state = SourceRefState::Running;
    commands.extend(self.trigger_demand());
    commands
  }

  /// The partner sent `SequencedOnNext(seqNr)`.
  pub fn on_sequenced_on_next(&mut self, seq_nr: u64) -> Vec<StreamRefCommand> {
    match self.accept_element(seq_nr) {
      | Ok(()) => self.receive_element(),
      | Err(commands) => commands,
    }
  }

  /// The partner sent `RemoteStreamCompleted(seqNr)`.
  pub fn on_remote_stream_completed(&mut self, seq_nr: u64) -> Vec<StreamRefCommand> {
    if let Err(commands) = self.observe_seq_nr(seq_nr) {
      return commands;
    }
    let mut commands = self.state.on_remote_stream_completed(self.buffered);
    if self.state == SourceRefState::UpstreamCompleted {
      commands.extend(self.try_push());
    }
    commands
  }

  /// The partner sent `RemoteStreamFailure`.
  pub fn on_remote_stream_failure(&mut self) -> Vec<StreamRefCommand> {
    self.state.fail()
  }

  /// A message came from a sender other than the partner
  /// (`InvalidPartnerActorException`).
  pub fn on_unexpected_sender(&mut self) -> Vec<StreamRefCommand> {
    self.state.fail()
  }

  /// The partner acknowledged the cancellation.
  pub fn on_ack(&mut self) -> Vec<StreamRefCommand> {
    self.state.on_ack()
  }

  /// The watched partner terminated (`Terminated(partner)`).
  pub fn on_partner_terminated(&mut self) -> Vec<StreamRefCommand> {
    self.state.on_partner_terminated()
  }

  /// A scheduled timer fired. While running, the demand redelivery resends
  /// the same cumulative demand and schedules itself again.
  pub fn on_timer(&mut self, timer: StreamRefTimer) -> Vec<StreamRefCommand> {
    if timer == StreamRefTimer::DemandRedelivery && self.state == SourceRefState::Running {
      return self.send_demand();
    }
    self.state.on_timer(timer)
  }

  // The sequence number and the sender are checked before the state
  // (observeAndValidateSequenceNr); the first element subscribes the remote
  // side.
  fn accept_element(&mut self, seq_nr: u64) -> Result<(), Vec<StreamRefCommand>> {
    self.observe_seq_nr(seq_nr)?;
    match self.state {
      | SourceRefState::AwaitingSubscription => {
        self.state = SourceRefState::Running;
        Ok(())
      },
      | SourceRefState::Running | SourceRefState::WaitingForCancelAck | SourceRefState::UpstreamTerminated => Ok(()),
      | _ => Err(self.state.fail()),
    }
  }

  // Only the states accept_element lets through reach here; while waiting
  // for the cancellation Ack the element is dropped.
  fn receive_element(&mut self) -> Vec<StreamRefCommand> {
    match self.state {
      | SourceRefState::Running => {
        let mut commands = self.buffer_or_push();
        commands.extend(self.trigger_demand());
        commands
      },
      | SourceRefState::UpstreamTerminated => self.buffer_or_push(),
      | _ => Vec::new(),
    }
  }

  fn observe_seq_nr(&mut self, seq_nr: u64) -> Result<(), Vec<StreamRefCommand>> {
    if self.state == SourceRefState::Stopped {
      return Err(Vec::new());
    }
    if seq_nr != self.expecting_seq_nr {
      return Err(self.state.fail());
    }
    self.expecting_seq_nr += 1;
    Ok(())
  }

  // onReceiveElement: an overflowing element fails the stage. A partner that
  // sends beyond the demand drives the outstanding count below zero, as in
  // Pekko.
  fn buffer_or_push(&mut self) -> Vec<StreamRefCommand> {
    self.remaining_requested -= 1;
    if self.buffered == 0 && self.out_available {
      self.out_available = false;
      vec![StreamRefCommand::BufferElement, StreamRefCommand::PushDownstream]
    } else if self.buffered == self.capacity {
      self.state.fail()
    } else {
      self.buffered += 1;
      vec![StreamRefCommand::BufferElement]
    }
  }

  fn try_push(&mut self) -> Vec<StreamRefCommand> {
    if self.buffered > 0 && self.out_available {
      self.buffered -= 1;
      self.out_available = false;
      vec![StreamRefCommand::PushDownstream]
    } else if self.buffered == 0 && self.state == SourceRefState::UpstreamCompleted {
      self.state = SourceRefState::Stopped;
      vec![StreamRefCommand::CompleteStage]
    } else {
      Vec::new()
    }
  }

  // triggerCumulativeDemand: demand grows only while the buffer has room
  // beyond the elements already requested, and goes out only once the
  // partner is known.
  fn trigger_demand(&mut self) -> Vec<StreamRefCommand> {
    let capacity = self.capacity as i64;
    let buffered = self.buffered as i64;
    let sends_demand = matches!(self.state, SourceRefState::AwaitingSubscription | SourceRefState::Running);
    if capacity - buffered <= self.remaining_requested || !sends_demand {
      return Vec::new();
    }
    let outstanding = buffered + self.remaining_requested;
    let low_watermark = (capacity / 2).max(1);
    if outstanding >= low_watermark {
      return Vec::new();
    }
    let added = capacity - outstanding;
    self.cumulative_demand += added as u64;
    self.remaining_requested += added;
    self.send_demand()
  }

  fn send_demand(&self) -> Vec<StreamRefCommand> {
    vec![
      StreamRefCommand::SendToPartner(StreamRefMessage::CumulativeDemand { seq_nr: self.cumulative_demand }),
      StreamRefCommand::Schedule(StreamRefTimer::DemandRedelivery),
    ]
  }
}
