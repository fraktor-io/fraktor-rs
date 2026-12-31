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

//! The handle materialized by [`MonitorFlow`](super::MonitorFlow) (`FlowMonitor`, `FlowMonitor.scala:25-33`).

use core::mem;

use super::FlowMonitorState;
use crate::kernel::{
  error::StreamError,
  sync::{Arc, CloneSlot, LockCell},
};

/// Reads the current [`FlowMonitorState`] of one materialized [`MonitorFlow`](super::MonitorFlow).
pub struct FlowMonitor<T> {
  state: Arc<LockCell<FlowMonitorState<CloneSlot<T>>>>,
}

impl<T> Clone for FlowMonitor<T> {
  fn clone(&self) -> Self {
    Self { state: self.state.clone() }
  }
}

impl<T> FlowMonitor<T> {
  pub(super) fn new() -> Self {
    Self { state: Arc::new(LockCell::new(FlowMonitorState::Initialized)) }
  }

  pub(super) fn set(&self, next: FlowMonitorState<T>) {
    let next = next.map(CloneSlot::new);
    let previous = self.state.with(|state| mem::replace(state, next));
    drop(previous);
  }

  /// Records `error` unless the stream already finished or failed.
  pub(super) fn fail_unless_terminal(&self, error: StreamError) {
    let previous = self.state.with(|state| {
      if state.is_terminal() {
        None
      } else {
        Some(mem::replace(state, FlowMonitorState::Failed(error)))
      }
    });
    drop(previous);
  }
}

impl<T: Clone> FlowMonitor<T> {
  /// Returns the current state of the monitored stream (`FlowMonitor.state`).
  ///
  /// `T::clone` runs outside the lock of the monitor, so it may read the same monitor again.
  ///
  /// # Panics
  /// Panics if the element was taken out of the monitor, which no operation does.
  #[must_use]
  pub fn state(&self) -> FlowMonitorState<T> {
    let seen = self.state.with(|state| match state {
      | FlowMonitorState::Initialized => FlowMonitorState::Initialized,
      | FlowMonitorState::Received(element) => FlowMonitorState::Received(element.share()),
      | FlowMonitorState::Failed(error) => FlowMonitorState::Failed(error.clone()),
      | FlowMonitorState::Finished => FlowMonitorState::Finished,
    });
    seen.map(|element| element.read().expect("nobody takes the element out of its monitor"))
  }
}
