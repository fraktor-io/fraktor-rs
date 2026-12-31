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
use core::{any::Any, mem};

use fraktor_stream_domain::port::{PortChaseState, PortState};

use super::{element_cell::ElementCell, element_payload::ElementPayload, typed_cell::TypedCell};
use crate::kernel::error::StreamError;

#[cfg(test)]
#[path = "connection_test.rs"]
mod tests;

/// Owns the [`PortState`], chasing flags, in-flight element slot, and error/cancel causes for one
/// edge.
///
/// Pekko overwrites one field with each element (`GraphInterpreter.scala:127`). A connection does the
/// same with one cell that it allocates for the first element that a stage pushes with its type. The
/// cell is in a slot while it holds an element, and in `spare` while it is empty.
pub struct Connection {
  port_state: PortState,
  chased_push: bool,
  chased_pull: bool,
  slot: Option<ElementPayload>,
  delivered_slot: Option<ElementPayload>,
  /// The empty cell for the next element, as long as a stage owns the connection.
  spare: Option<Box<dyn ElementCell>>,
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
      spare: None,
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
    self.replace_slot(elem.map(ElementPayload::Boxed));
  }

  /// Like [`set_slot`](Self::set_slot) for an element whose type is known. It goes into the cell of
  /// this connection if it is of the cell's type.
  pub(crate) fn put<T: Send + 'static>(&mut self, element: T) {
    let payload = if TypedCell::<T>::IS_REUSED {
      ElementPayload::Cell(TypedCell::filled(&mut self.spare, element))
    } else {
      ElementPayload::Boxed(Box::new(element))
    };
    self.replace_slot(Some(payload));
  }

  /// Drops the pending element, if there is one.
  pub(crate) fn discard_pending(&mut self) {
    self.replace_slot(None);
  }

  /// Moves the pending pushed element into the delivered slot for downstream `grab`.
  pub fn deliver_slot(&mut self) {
    let ungrabbed = mem::replace(&mut self.delivered_slot, self.slot.take());
    self.discard(ungrabbed);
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
    match self.delivered_slot.take()? {
      | ElementPayload::Boxed(element) => Some(element),
      | ElementPayload::Cell(mut cell) => {
        let element = cell.take_erased();
        self.keep(cell);
        element
      },
    }
  }

  /// Takes the delivered element as it is stored. The caller gives the cell back with
  /// [`give_back`](Self::give_back) once it has moved the element out.
  pub(crate) fn take_payload(&mut self) -> Option<ElementPayload> {
    self.delivered_slot.take()
  }

  /// Stores a pushed element as it is, like [`set_slot`](Self::set_slot). A connection has one cell, so
  /// that of `payload` replaces the spare.
  pub(crate) fn put_payload(&mut self, payload: ElementPayload) {
    if matches!(payload, ElementPayload::Cell(_)) {
      self.spare = None;
    }
    self.replace_slot(Some(payload));
  }

  /// Lends the empty cell for the next element.
  pub(crate) fn lend_spare(&mut self) -> Option<Box<dyn ElementCell>> {
    self.spare.take()
  }

  /// Takes a cell back. An element that is still in `payload` is dropped.
  pub(crate) fn give_back(&mut self, payload: ElementPayload) {
    self.discard(Some(payload));
  }

  /// Takes the delivered element if it is in a cell for `T`. It stays where it is otherwise.
  pub(crate) fn take<T: Send + 'static>(&mut self) -> Option<T> {
    let Some(ElementPayload::Cell(cell)) = &mut self.delivered_slot else {
      return None;
    };
    let element = cell.as_any_mut().downcast_mut::<TypedCell<T>>()?.take();
    if let Some(ElementPayload::Cell(emptied)) = self.delivered_slot.take() {
      self.keep(emptied);
    }
    element
  }

  /// Clears any ungrabbed delivered element (on `pull`, `GraphInterpreterPortsSpec:98-110`, and on
  /// the cancellation of an open upstream, `:685-715`).
  pub fn clear_delivered_slot(&mut self) {
    let ungrabbed = self.delivered_slot.take();
    self.discard(ungrabbed);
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
    if !self.has_owner() {
      self.spare = None;
      if !self.has_available_element() {
        self.discard_pending();
      }
    }
  }

  /// Releases all owner, slot, queue, and chase state (`GraphInterpreter.scala:398-409`).
  ///
  /// # Errors
  /// Returns the first panic of a destructor. Nothing stays in the connection all the same.
  pub fn clear_all(&mut self) -> Result<(), StreamError> {
    self.in_owner = None;
    self.out_owner = None;
    self.queued = false;
    self.chased_push = false;
    self.chased_pull = false;
    self.spare = None;
    let mut outcome = Ok(());
    StreamError::release(&mut outcome, || self.discard_pending());
    StreamError::release(&mut outcome, || self.clear_delivered_slot());
    StreamError::release_each(&mut outcome, self.failure.take());
    StreamError::release_each(&mut outcome, self.cancel_cause.take());
    outcome
  }

  const fn has_owner(&self) -> bool {
    self.in_owner.is_some() || self.out_owner.is_some()
  }

  fn replace_slot(&mut self, payload: Option<ElementPayload>) {
    let overwritten = mem::replace(&mut self.slot, payload);
    self.discard(overwritten);
  }

  /// Drops the element of `payload`, which has left its slot, and keeps its cell.
  fn discard(&mut self, payload: Option<ElementPayload>) {
    if let Some(ElementPayload::Cell(mut cell)) = payload {
      cell.clear();
      self.keep(cell);
    }
  }

  /// Keeps an empty cell for the next push. Nobody pushes to a connection without an owner.
  fn keep(&mut self, cell: Box<dyn ElementCell>) {
    if self.has_owner() {
      self.spare = Some(cell);
    }
  }
}
