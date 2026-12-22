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

//! Sans-IO inbound control junction (`Control.scala:121-179`).

use alloc::vec::Vec;
use core::mem::take;

use super::{InboundControlAction, JunctionMessage};

/// Diverts inbound control messages to side-channel observers while forwarding ordinary messages.
#[derive(Debug)]
pub struct InboundControlJunction {
  observers: Vec<u64>,
  next_observer_id: u64,
  demand: usize,
  upstream_pulled: bool,
  stopped: bool,
}

impl Default for InboundControlJunction {
  fn default() -> Self {
    Self::new()
  }
}

impl InboundControlJunction {
  /// Creates a new inbound control junction with no attached observers.
  #[must_use]
  pub const fn new() -> Self {
    Self { observers: Vec::new(), next_observer_id: 1, demand: 0, upstream_pulled: false, stopped: false }
  }

  /// Attaches a side-channel control observer and returns its handle, or `None` if stopped.
  pub fn attach(&mut self) -> Option<u64> {
    if self.stopped {
      return None;
    }
    let id = self.next_observer_id;
    self.next_observer_id = self.next_observer_id.saturating_add(1);
    self.observers.push(id);
    Some(id)
  }

  /// Detaches `observer_id`, preserving the order of remaining observers.
  pub fn detach(&mut self, observer_id: u64) -> bool {
    let before = self.observers.len();
    self.observers.retain(|id| *id != observer_id);
    self.observers.len() != before
  }

  /// Returns attached observer IDs in registration order.
  #[must_use]
  pub fn observer_ids(&self) -> &[u64] {
    &self.observers
  }

  /// Adds downstream demand for `count` ordinary messages; returns `true` when upstream is newly pulled.
  pub const fn request(&mut self, count: usize) -> bool {
    if self.stopped || count == 0 {
      return false;
    }
    self.demand = self.demand.saturating_add(count);
    if !self.upstream_pulled {
      self.upstream_pulled = true;
      return true;
    }
    false
  }

  /// Routes an upstream message: control messages notify observers without consuming demand;
  /// ordinary messages forward downstream (`Control.scala:150-158`).
  pub fn on_push<M>(&mut self, message: JunctionMessage<M>) -> InboundControlAction<M> {
    if self.stopped {
      return InboundControlAction::Dropped(message);
    }
    match message {
      | JunctionMessage::Control(ctrl) => {
        let pull_upstream = self.demand > 0;
        self.upstream_pulled = pull_upstream;
        InboundControlAction::NotifyControl { observers: self.observers.clone(), message: ctrl, pull_upstream }
      },
      | JunctionMessage::Ordinary(msg) => {
        self.demand = self.demand.saturating_sub(1);
        self.upstream_pulled = self.demand > 0;
        InboundControlAction::ForwardDownstream(msg)
      },
    }
  }

  /// Stops the junction and returns attached observer IDs for one-time completion (`Control.scala:144-147`).
  pub fn stop(&mut self) -> Vec<u64> {
    (self.stopped, self.demand, self.upstream_pulled) = (true, 0, false);
    take(&mut self.observers)
  }

  /// Returns outstanding downstream demand.
  #[must_use]
  pub const fn demand(&self) -> usize {
    self.demand
  }

  /// Returns `true` after [`Self::stop`] has been called.
  #[must_use]
  pub const fn is_stopped(&self) -> bool {
    self.stopped
  }
}
