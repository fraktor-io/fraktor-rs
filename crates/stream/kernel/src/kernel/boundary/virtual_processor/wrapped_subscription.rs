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

//! The subscription that the subscriber of a [`VirtualProcessor`](super::VirtualProcessor) gets.

use fraktor_stream_domain::boundary::virtual_processor::DemandGate;

use super::processor_state::ProcessorState;
use crate::kernel::{
  boundary::Subscription,
  error::{SpecViolationError, StreamError},
  sync::{Arc, LockCell, Weak},
};

/// Holds the demand back until the subscriber has returned from its `on_subscribe`, and lets the
/// processor forget the subscriber when it leaves (`WrappedSubscription`, `StreamLayout.scala:387-452`).
pub(super) struct WrappedSubscription<T> {
  real: Arc<dyn Subscription>,
  gate: Arc<LockCell<DemandGate>>,
  // The subscriber keeps its subscription, and the state keeps the subscriber.
  state: Weak<LockCell<ProcessorState<T>>>,
}

impl<T> WrappedSubscription<T> {
  pub(super) fn new(real: Arc<dyn Subscription>, state: &Arc<LockCell<ProcessorState<T>>>) -> Self {
    Self { real, gate: Arc::new(LockCell::new(DemandGate::new())), state: Arc::downgrade(state) }
  }

  /// `ungateDemandAndRequestBuffered` (`StreamLayout.scala:400-410`).
  pub(super) fn open_gate(&self) -> Result<(), StreamError> {
    let demand = self.gate.with(|gate| {
      let (next, demand) = gate.open();
      *gate = next;
      demand
    });
    self.forward(demand)
  }

  fn forward(&self, demand: i64) -> Result<(), StreamError> {
    if demand > 0 {
      self.real.request(demand)
    } else {
      Ok(())
    }
  }

  fn end(&self) -> Option<ProcessorState<T>> {
    self.state.upgrade().map(|state| state.with(ProcessorState::end))
  }
}

impl<T> Clone for WrappedSubscription<T> {
  fn clone(&self) -> Self {
    Self { real: self.real.clone(), gate: self.gate.clone(), state: self.state.clone() }
  }
}

impl<T: Send + 'static> Subscription for WrappedSubscription<T> {
  fn request(&self, n: i64) -> Result<(), StreamError> {
    if n >= 1 {
      let demand = self.gate.with(|gate| {
        let (next, demand) = gate.request(n);
        *gate = next;
        demand
      });
      return self.forward(demand);
    }
    self.real.cancel()?;
    let Some(before) = self.end() else { return Ok(()) };
    let told = before.subscriber.as_ref().filter(|_| before.phase.has_actual_subscriber());
    told.map_or(Ok(()), |subscriber| {
      subscriber.on_error(StreamError::from_error(SpecViolationError::non_positive_request()))
    })
  }

  fn cancel(&self) -> Result<(), StreamError> {
    if let Some(before) = self.end() {
      before.release();
    }
    self.real.cancel()
  }
}
