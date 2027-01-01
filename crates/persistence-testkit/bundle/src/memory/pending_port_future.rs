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

//! Lazy borrowing port future supporting deterministic pending polls and manual wake gates.

use std::{
  collections::VecDeque,
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

use crate::fault::{GateRegistration, WakeGate};

type Action<'a, T> = Box<dyn FnOnce() -> T + Send + 'a>;

pub(crate) struct StoreControl<F> {
  pending_polls: usize,
  gates: VecDeque<WakeGate>,
  faults: DropOneByOne<VecDeque<F>>,
}

impl<F> Default for StoreControl<F> {
  fn default() -> Self {
    Self { pending_polls: 0, gates: VecDeque::new(), faults: DropOneByOne(VecDeque::new()) }
  }
}

impl<F> StoreControl<F> {
  pub(crate) fn set_pending_polls(&mut self, polls: usize) {
    self.pending_polls = polls;
  }

  pub(crate) fn arm_gate(&mut self, gate: WakeGate) {
    self.gates.push_back(gate);
  }

  pub(crate) fn inject_fault(&mut self, fault: F) {
    self.faults.push_back(fault);
  }

  pub(crate) fn take_schedule(&mut self) -> (usize, Option<WakeGate>) {
    (self.pending_polls, self.gates.pop_front())
  }

  pub(crate) fn pop_fault(&mut self, pred: impl Fn(&F) -> bool) -> DropOneByOne<Option<F>> {
    let idx = self.faults.iter().position(pred);
    DropOneByOne(idx.and_then(|idx| self.faults.remove(idx)))
  }
}

/// Borrowing future returned by the built-in in-memory persistence plugins.
///
/// Storage work runs lazily inside [`Future::poll`] only after any armed [`WakeGate`]
/// is released and any configured pending polls complete.
pub struct PendingPortFuture<'a, T> {
  pending_polls: usize,
  gate: Option<GateRegistration>,
  action: Option<Action<'a, T>>,
}

impl<'a, T> PendingPortFuture<'a, T> {
  pub(crate) fn new(pending_polls: usize, gate: Option<WakeGate>, action: impl FnOnce() -> T + Send + 'a) -> Self {
    let registration = gate.map(|g| g.register());
    Self { pending_polls, gate: registration, action: Some(Box::new(action)) }
  }
}

impl<T> Future for PendingPortFuture<'_, T> {
  type Output = T;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    if let Some(gate) = self.gate.as_mut() {
      if !gate.poll_ready(cx.waker()) {
        return Poll::Pending;
      }
      self.gate = None;
    }
    if self.pending_polls > 0 {
      self.pending_polls -= 1;
      cx.waker().wake_by_ref();
      return Poll::Pending;
    }
    let action = self.action.take().expect("PendingPortFuture polled after completion");
    Poll::Ready(action())
  }
}
