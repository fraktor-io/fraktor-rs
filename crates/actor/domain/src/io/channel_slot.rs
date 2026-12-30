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

//! A place at a selector, which one channel after the other has.

use super::{ChannelInterest, ChannelPhase, InterestWait};

#[cfg(test)]
#[path = "channel_slot_test.rs"]
mod tests;

/// A place at a selector, which one channel after the other has.
///
/// Every call but [`open`](Self::open) names a generation. One that names another generation than the
/// channel that has the slot now changes nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChannelSlot {
  generation: u64,
  phase: ChannelPhase,
  requests: u64,
  read: InterestWait,
  write: InterestWait,
}

impl ChannelSlot {
  /// A slot that no channel has had.
  pub const NEW: Self = Self {
    generation: 0,
    phase: ChannelPhase::Vacant,
    requests: 0,
    read: InterestWait::IDLE,
    write: InterestWait::IDLE,
  };

  /// Gives a vacant slot to a new channel and answers its generation.
  ///
  /// `None` when the slot is not vacant, and when the generations have run out: the slot then stays
  /// vacant for ever.
  pub const fn open(&mut self) -> Option<u64> {
    if !matches!(self.phase, ChannelPhase::Vacant) || self.generation == u64::MAX {
      return None;
    }
    self.generation += 1;
    self.phase = ChannelPhase::Open;
    self.requests = 0;
    self.read = InterestWait::IDLE;
    self.write = InterestWait::IDLE;
    Some(self.generation)
  }

  /// Answers the number of a new request of an open channel. `None` when the numbers have run out too.
  pub const fn request(&mut self, generation: u64) -> Option<u64> {
    if !self.is_open(generation) || self.requests == u64::MAX {
      return None;
    }
    self.requests += 1;
    Some(self.requests)
  }

  /// Enables `interest` of an open channel, and answers the number of the request for the host. `None`
  /// when there is nothing to ask the host for.
  pub const fn enable(&mut self, generation: u64, interest: ChannelInterest) -> Option<u64> {
    if self.wait(interest).is_enabled() {
      return None;
    }
    let Some(op) = self.request(generation) else {
      return None;
    };
    match interest {
      | ChannelInterest::Read => self.read.enable(op),
      | ChannelInterest::Write => self.write.enable(op),
    }
    Some(op)
  }

  /// Disables `interest` of an open channel, and answers whether the host has to be told.
  pub const fn disable(&mut self, generation: u64, interest: ChannelInterest) -> bool {
    if !self.is_open(generation) {
      return false;
    }
    match interest {
      | ChannelInterest::Read => self.read.disable(),
      | ChannelInterest::Write => self.write.disable(),
    }
  }

  /// Takes the readiness that ends the request `op`, and answers whether the channel is told.
  pub const fn ready(&mut self, generation: u64, interest: ChannelInterest, op: u64) -> bool {
    if !self.is_open(generation) {
      return false;
    }
    match interest {
      | ChannelInterest::Read => self.read.ready(op),
      | ChannelInterest::Write => self.write.ready(op),
    }
  }

  /// Starts to close an open channel, and answers whether the host has to be asked.
  pub const fn begin_close(&mut self, generation: u64) -> bool {
    if !self.is_open(generation) {
      return false;
    }
    self.phase = ChannelPhase::Closing;
    true
  }

  /// Makes the slot of a closed channel vacant, and answers whether it was not before.
  pub const fn vacate(&mut self, generation: u64) -> bool {
    if self.generation != generation || matches!(self.phase, ChannelPhase::Vacant) {
      return false;
    }
    self.phase = ChannelPhase::Vacant;
    true
  }

  /// Whether the channel `generation` has the slot and is not being closed.
  #[must_use]
  pub const fn is_open(&self, generation: u64) -> bool {
    self.generation == generation && matches!(self.phase, ChannelPhase::Open)
  }

  /// Whether no channel has the slot.
  #[must_use]
  pub const fn is_vacant(&self) -> bool {
    matches!(self.phase, ChannelPhase::Vacant)
  }

  /// How far the registration is.
  #[must_use]
  pub const fn phase(&self) -> ChannelPhase {
    self.phase
  }

  /// The generation of the channel that has the slot, or had it last.
  #[must_use]
  pub const fn generation(&self) -> u64 {
    self.generation
  }

  const fn wait(&self, interest: ChannelInterest) -> &InterestWait {
    match interest {
      | ChannelInterest::Read => &self.read,
      | ChannelInterest::Write => &self.write,
    }
  }
}
