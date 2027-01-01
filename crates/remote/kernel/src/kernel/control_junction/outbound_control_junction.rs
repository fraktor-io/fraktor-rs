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

//! Sans-IO outbound control junction (`Control.scala:195-258`).

use alloc::{collections::VecDeque, vec::Vec};

use super::{JunctionMessage, OutboundControlAction};
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

/// Injects side-channel control messages into the outbound stream with bounded control buffering.
#[derive(Debug)]
pub struct OutboundControlJunction<M> {
  max_control_buffer_size: usize,
  buffer: DropOneByOne<VecDeque<JunctionMessage<M>>>,
  demand: usize,
  upstream_pulled: bool,
  stopped: bool,
  dropped_control_count: u64,
}

impl<M> OutboundControlJunction<M> {
  /// Creates a new outbound control junction with control buffer cap `max_control_buffer_size`.
  #[must_use]
  pub const fn new(max_control_buffer_size: usize) -> Self {
    Self {
      max_control_buffer_size,
      buffer: DropOneByOne(VecDeque::new()),
      demand: 0,
      upstream_pulled: false,
      stopped: false,
      dropped_control_count: 0,
    }
  }

  /// Injects a control message via the side channel, dropping it when the buffer is at cap (`Control.scala:235-244`).
  pub fn send_control_message(&mut self, message: M) -> OutboundControlAction<M> {
    if self.stopped {
      return OutboundControlAction::Dropped(JunctionMessage::Control(message));
    }
    if self.buffer.is_empty() && self.demand > 0 {
      self.demand -= 1;
      return OutboundControlAction::Emit(JunctionMessage::Control(message));
    }
    if self.buffer.len() < self.max_control_buffer_size {
      self.buffer.push_back(JunctionMessage::Control(message));
      return OutboundControlAction::Buffered;
    }
    self.dropped_control_count = self.dropped_control_count.saturating_add(1);
    OutboundControlAction::Dropped(JunctionMessage::Control(message))
  }

  /// Handles an ordinary upstream message without dropping (`Control.scala:220-225`).
  pub fn on_push(&mut self, message: M) -> OutboundControlAction<M> {
    if self.stopped {
      return OutboundControlAction::Dropped(JunctionMessage::Ordinary(message));
    }
    self.upstream_pulled = false;
    if self.buffer.is_empty() && self.demand > 0 {
      self.demand -= 1;
      return OutboundControlAction::Emit(JunctionMessage::Ordinary(message));
    }
    self.buffer.push_back(JunctionMessage::Ordinary(message));
    OutboundControlAction::Buffered
  }

  /// Adds downstream demand, draining buffered items in FIFO order and pulling upstream when idle.
  pub fn request(&mut self, count: usize) -> Vec<JunctionMessage<M>> {
    if self.stopped || count == 0 {
      return Vec::new();
    }
    self.demand = self.demand.saturating_add(count);
    let mut emitted = Vec::new();
    while self.demand > 0 {
      let Some(next) = self.buffer.pop_front() else {
        break;
      };
      self.demand -= 1;
      emitted.push(next);
    }
    if self.buffer.is_empty() && self.demand > 0 && !self.upstream_pulled {
      self.upstream_pulled = true;
    }
    emitted
  }

  /// Stops the junction and drains any undelivered buffered messages.
  pub fn stop(&mut self) -> Vec<JunctionMessage<M>> {
    (self.stopped, self.demand, self.upstream_pulled) = (true, 0, false);
    self.buffer.drain(..).collect()
  }

  /// Returns the number of currently buffered messages.
  #[must_use]
  pub fn buffered_len(&self) -> usize {
    self.buffer.len()
  }

  /// Returns outstanding downstream demand.
  #[must_use]
  pub const fn demand(&self) -> usize {
    self.demand
  }

  /// Returns the count of control messages dropped due to a full buffer.
  #[must_use]
  pub const fn dropped_control_count(&self) -> u64 {
    self.dropped_control_count
  }

  /// Returns `true` after [`Self::stop`] has been called.
  #[must_use]
  pub const fn is_stopped(&self) -> bool {
    self.stopped
  }
}
