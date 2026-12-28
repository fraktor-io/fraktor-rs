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

//! Track the calls that precede a plugin's shutdown marker.

use super::{PluginDrainAction, PluginDrainPhase};

/// The admission phase and number of outstanding storage calls.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PluginDrainState {
  phase: PluginDrainPhase,
  in_flight: u64,
}

impl PluginDrainState {
  /// Starts accepting calls with none outstanding.
  #[must_use]
  pub const fn new() -> Self {
    Self { phase: PluginDrainPhase::Running, in_flight: 0 }
  }

  /// Reserves one call if admission is open and the count fits.
  #[must_use]
  pub fn accept(&mut self) -> bool {
    if !matches!(self.phase, PluginDrainPhase::Running) || self.in_flight == u64::MAX {
      return false;
    }
    self.in_flight += 1;
    true
  }

  /// Releases a call. An unmatched completion leaves the count at zero.
  #[must_use]
  pub fn finish(&mut self) -> PluginDrainAction {
    self.in_flight = self.in_flight.saturating_sub(1);
    self.notify_if_idle()
  }

  /// Closes admission and reports whether all accepted calls have ended.
  #[must_use]
  pub fn request_drain(&mut self) -> PluginDrainAction {
    if matches!(self.phase, PluginDrainPhase::Running) {
      self.phase = PluginDrainPhase::Draining;
    }
    self.notify_if_idle()
  }

  fn notify_if_idle(&mut self) -> PluginDrainAction {
    if matches!(self.phase, PluginDrainPhase::Draining) && self.in_flight == 0 {
      self.phase = PluginDrainPhase::Drained;
      return PluginDrainAction::ReplyDone;
    }
    PluginDrainAction::Continue
  }
}

impl Default for PluginDrainState {
  fn default() -> Self {
    Self::new()
  }
}
