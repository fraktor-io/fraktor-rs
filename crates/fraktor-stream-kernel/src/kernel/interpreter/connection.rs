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

//! Connection between an upstream outlet and downstream inlet (`GraphInterpreter.Connection`).

use alloc::boxed::Box;
use core::any::Any;

use fraktor_stream_kernel_domain::port::{PortChaseState, PortState};

use crate::kernel::error::StreamError;

/// Owns the [`PortState`], chasing flags, in-flight element slot, and error/cancel causes for one
/// edge.
pub struct Connection {
  port_state: PortState,
  chased_push: bool,
  chased_pull: bool,
  slot: Option<Box<dyn Any + Send>>,
  delivered_slot: Option<Box<dyn Any + Send>>,
  failure: Option<StreamError>,
  cancel_cause: Option<StreamError>,
  queued: bool,
  in_owner: Option<(usize, usize)>,
  out_owner: Option<(usize, usize)>,
  snapshot_in_stage: Option<usize>,
  snapshot_out_stage: Option<usize>,
}

impl Connection {
  /// Creates an open connection between `out_owner` `(stage_id, out_idx)` and `in_owner`
  /// `(stage_id, in_idx)`.
  #[must_use]
  pub fn new(out_owner: Option<(usize, usize)>, in_owner: Option<(usize, usize)>) -> Self {
    Self {
      port_state: PortState::new(),
      chased_push: false,
      chased_pull: false,
      slot: None,
      delivered_slot: None,
      failure: None,
      cancel_cause: None,
      queued: false,
      in_owner,
      out_owner,
      snapshot_in_stage: in_owner.map(|(s, _)| s),
      snapshot_out_stage: out_owner.map(|(s, _)| s),
    }
  }

  /// Returns the current [`PortState`].
  #[must_use]
  pub const fn port_state(&self) -> PortState {
    self.port_state
  }

  /// Replaces the current [`PortState`].
  pub fn set_port_state(&mut self, state: PortState) {
    self.port_state = state;
  }

  /// Returns the combined [`PortChaseState`] for domain transitions.
  #[must_use]
  pub const fn port_chase_state(&self) -> PortChaseState {
    PortChaseState { port: self.port_state, chased_push: self.chased_push, chased_pull: self.chased_pull }
  }

  /// Applies a new [`PortChaseState`].
  pub fn set_port_chase_state(&mut self, state: PortChaseState) {
    self.port_state = state.port;
    self.chased_push = state.chased_push;
    self.chased_pull = state.chased_pull;
  }

  /// Returns whether this connection currently occupies `chasedPush`.
  #[must_use]
  pub const fn is_chased_push(&self) -> bool {
    self.chased_push
  }

  /// Updates the `chasedPush` flag.
  pub fn set_chased_push(&mut self, value: bool) {
    self.chased_push = value;
  }

  /// Returns whether this connection currently occupies `chasedPull`.
  #[must_use]
  pub const fn is_chased_pull(&self) -> bool {
    self.chased_pull
  }

  /// Updates the `chasedPull` flag.
  pub fn set_chased_pull(&mut self, value: bool) {
    self.chased_pull = value;
  }

  /// Returns whether this connection is currently in the interpreter event queue.
  #[must_use]
  pub const fn is_queued(&self) -> bool {
    self.queued
  }

  /// Updates the queued flag.
  pub fn set_queued(&mut self, queued: bool) {
    self.queued = queued;
  }

  /// Stores a pushed element in the pending slot until `deliver_push` makes it grabbable.
  pub fn set_slot(&mut self, elem: Option<Box<dyn Any + Send>>) {
    self.slot = elem;
  }

  /// Moves the pending pushed element into the delivered slot for downstream `grab`.
  pub fn deliver_slot(&mut self) {
    self.delivered_slot = self.slot.take();
  }

  /// Returns whether a delivered element is waiting to be grabbed.
  #[must_use]
  pub const fn has_available_element(&self) -> bool {
    self.delivered_slot.is_some()
  }

  /// Returns whether any pending or delivered payload is retained on this connection.
  #[must_use]
  pub const fn has_any_payload(&self) -> bool {
    self.slot.is_some() || self.delivered_slot.is_some()
  }

  /// Takes the delivered element from the connection slot (only after `deliver_push`).
  pub fn take_delivered_slot(&mut self) -> Option<Box<dyn Any + Send>> {
    self.delivered_slot.take()
  }

  /// Clears any ungrabbed delivered element (e.g. on `pull`, `GraphInterpreterPortsSpec:98-110`).
  pub fn clear_delivered_slot(&mut self) {
    self.delivered_slot = None;
  }

  /// Clears any pending or ungrabbed element from the connection.
  pub fn clear_slot(&mut self) {
    self.slot = None;
    self.delivered_slot = None;
  }

  /// Stores the upstream failure cause.
  pub fn set_failure(&mut self, error: Option<StreamError>) {
    self.failure = error;
  }

  /// Takes the upstream failure cause.
  pub fn take_failure(&mut self) -> Option<StreamError> {
    self.failure.take()
  }

  /// Stores the downstream cancel cause.
  pub fn set_cancel_cause(&mut self, cause: Option<StreamError>) {
    self.cancel_cause = cause;
  }

  /// Takes the downstream cancel cause.
  pub fn take_cancel_cause(&mut self) -> Option<StreamError> {
    self.cancel_cause.take()
  }

  /// Returns the downstream owner `(stage_id, inlet_index)`.
  #[must_use]
  pub const fn in_owner(&self) -> Option<(usize, usize)> {
    self.in_owner
  }

  /// Returns the upstream owner `(stage_id, outlet_index)`.
  #[must_use]
  pub const fn out_owner(&self) -> Option<(usize, usize)> {
    self.out_owner
  }

  /// Returns the stable initial input stage id for snapshots (`GraphInterpreter.scala:265`).
  #[must_use]
  pub const fn snapshot_in_stage(&self) -> Option<usize> {
    self.snapshot_in_stage
  }

  /// Returns the stable initial output stage id for snapshots (`GraphInterpreter.scala:266`).
  #[must_use]
  pub const fn snapshot_out_stage(&self) -> Option<usize> {
    self.snapshot_out_stage
  }

  /// Detaches owner references for `stage_id` when that stage finalizes
  /// (`GraphInterpreter.scala:801-820`).
  pub fn release_stage_owner(&mut self, stage_id: usize) {
    if self.in_owner.is_some_and(|(s, _)| s == stage_id) {
      self.in_owner = None;
    }
    if self.out_owner.is_some_and(|(s, _)| s == stage_id) {
      self.out_owner = None;
    }
    if self.in_owner.is_none() && self.out_owner.is_none() && !self.has_available_element() {
      self.slot = None;
    }
  }

  /// Releases all owner, slot, queue, and chase state (`GraphInterpreter.scala:398-409`).
  pub fn clear_all(&mut self) {
    self.in_owner = None;
    self.out_owner = None;
    self.slot = None;
    self.delivered_slot = None;
    self.failure = None;
    self.cancel_cause = None;
    self.queued = false;
    self.chased_push = false;
    self.chased_pull = false;
  }
}
