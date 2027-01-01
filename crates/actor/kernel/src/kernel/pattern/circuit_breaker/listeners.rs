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

//! The listeners registered on a circuit breaker.

use alloc::vec::Vec;
use core::time::Duration;

use fraktor_actor_domain::pattern::CircuitBreakerPhase;

use crate::kernel::actor::supervision::ActorError;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::sync::Arc;

/// The callback of a transition or of a refused call.
pub(crate) type TransitionFn = dyn Fn() -> Result<(), ActorError> + Send + Sync;

/// The callback of a call's outcome, given the time the call took.
pub(crate) type CallFn = dyn Fn(Duration) -> Result<(), ActorError> + Send + Sync;

/// A listener of a transition or of a refused call.
pub(crate) type TransitionListener = Arc<TransitionFn>;

/// A listener of a call's outcome.
pub(crate) type CallListener = Arc<CallFn>;

/// The listeners of one breaker, by event, in the order they were added
/// (Pekko keeps each in a `CopyOnWriteArrayList`).
#[derive(Default)]
pub(crate) struct CircuitBreakerListeners {
  close: DropOneByOne<Vec<TransitionListener>>,
  open: DropOneByOne<Vec<TransitionListener>>,
  half_open: DropOneByOne<Vec<TransitionListener>>,
  breaker_open: DropOneByOne<Vec<TransitionListener>>,
  call_success: DropOneByOne<Vec<CallListener>>,
  call_failure: DropOneByOne<Vec<CallListener>>,
  call_timeout: DropOneByOne<Vec<CallListener>>,
}

impl CircuitBreakerListeners {
  pub(crate) fn add_transition(&mut self, phase: CircuitBreakerPhase, listener: TransitionListener) {
    self.transition_mut(phase).push(listener);
  }

  pub(crate) fn transition(&self, phase: CircuitBreakerPhase) -> DropOneByOne<Vec<TransitionListener>> {
    match phase {
      | CircuitBreakerPhase::Closed => self.close.clone(),
      | CircuitBreakerPhase::Open => self.open.clone(),
      | CircuitBreakerPhase::HalfOpen => self.half_open.clone(),
    }
  }

  fn transition_mut(&mut self, phase: CircuitBreakerPhase) -> &mut Vec<TransitionListener> {
    match phase {
      | CircuitBreakerPhase::Closed => &mut self.close,
      | CircuitBreakerPhase::Open => &mut self.open,
      | CircuitBreakerPhase::HalfOpen => &mut self.half_open,
    }
  }

  pub(crate) fn add_breaker_open(&mut self, listener: TransitionListener) {
    self.breaker_open.push(listener);
  }

  pub(crate) fn breaker_open(&self) -> DropOneByOne<Vec<TransitionListener>> {
    self.breaker_open.clone()
  }

  pub(crate) fn add_call_success(&mut self, listener: CallListener) {
    self.call_success.push(listener);
  }

  pub(crate) fn call_success(&self) -> DropOneByOne<Vec<CallListener>> {
    self.call_success.clone()
  }

  pub(crate) fn add_call_failure(&mut self, listener: CallListener) {
    self.call_failure.push(listener);
  }

  pub(crate) fn call_failure(&self) -> DropOneByOne<Vec<CallListener>> {
    self.call_failure.clone()
  }

  pub(crate) fn add_call_timeout(&mut self, listener: CallListener) {
    self.call_timeout.push(listener);
  }

  pub(crate) fn call_timeout(&self) -> DropOneByOne<Vec<CallListener>> {
    self.call_timeout.clone()
  }
}
