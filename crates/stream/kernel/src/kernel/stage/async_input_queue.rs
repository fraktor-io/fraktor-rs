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

//! The interpreter's queue of async inputs (`ActorGraphInterpreter`'s `AsyncInput` mailbox
//! traffic).

use alloc::{collections::VecDeque, vec::Vec};
use core::mem;

use portable_atomic::{AtomicBool, Ordering};

use super::{AsyncInput, InputAction};
use crate::kernel::{
  error::StreamError,
  sync::{Arc, LockCell},
};

type WakeHook = Arc<dyn Fn() + Send + Sync>;
type BoundaryDispatchHook = Arc<dyn Fn(usize, InputAction) + Send + Sync>;

/// The async inputs that other threads queued for the stages of one interpreter, in arrival
/// order (one FIFO for every stage, as the island actor's mailbox).
pub struct AsyncInputQueue {
  inputs: LockCell<VecDeque<AsyncInput>>,
  waker: LockCell<Option<WakeHook>>,
  boundary_dispatcher: LockCell<Option<BoundaryDispatchHook>>,
  wake_scheduled: AtomicBool,
}

impl AsyncInputQueue {
  pub(crate) fn new() -> Self {
    Self {
      inputs: LockCell::new(VecDeque::new()),
      waker: LockCell::new(None),
      boundary_dispatcher: LockCell::new(None),
      wake_scheduled: AtomicBool::new(false),
    }
  }

  pub(crate) fn set_waker(&self, waker: WakeHook) {
    let previous = self.waker.with(|slot| slot.replace(waker));
    drop(previous);
    if !self.is_empty() {
      self.notify_waker();
    }
  }

  pub(crate) fn set_boundary_dispatcher(&self, dispatcher: BoundaryDispatchHook) {
    let previous = self.boundary_dispatcher.with(|slot| slot.replace(dispatcher));
    drop(previous);
  }

  pub(crate) fn clear_waker(&self) {
    let previous = self.waker.with(Option::take);
    let prev_boundary = self.boundary_dispatcher.with(Option::take);
    self.wake_scheduled.store(false, Ordering::Release);
    drop((previous, prev_boundary));
  }

  /// Dispatches a cross-island boundary event directly via the hosting actor's `BoundaryEvent`
  /// mailbox protocol when bound, falling back to the interpreter's async input queue for
  /// standalone interpreters.
  pub(crate) fn dispatch_boundary(&self, stage: usize, action: InputAction) {
    let hook = self.boundary_dispatcher.with(|slot| slot.clone());
    if let Some(hook) = hook {
      hook(stage, action);
    } else {
      self.push(stage, action);
      self.notify_waker();
    }
  }

  pub(crate) fn clear_wake(&self) {
    self.wake_scheduled.store(false, Ordering::Release);
  }

  /// Wakes the interpreter for the inputs queued so far. A producer that queues under its own lock
  /// calls this only after releasing that lock: the wake can run the interpreter synchronously on
  /// an inline executor, and the interpreter takes the producer's lock again.
  pub(crate) fn wake(&self) {
    self.notify_waker();
  }

  fn notify_waker(&self) {
    if self.wake_scheduled.swap(true, Ordering::AcqRel) {
      return;
    }
    let hook = self.waker.with(|slot| slot.clone());
    if let Some(hook) = hook {
      hook();
    } else {
      self.wake_scheduled.store(false, Ordering::Release);
    }
  }

  /// Queues a callback input without waking the interpreter; the producer calls
  /// [`wake`](Self::wake) once it released its own lock.
  pub(crate) fn push(&self, stage: usize, action: InputAction) {
    self.inputs.with(|inputs| inputs.push_back(AsyncInput::Callback { stage, action }));
  }

  /// Queues a stage actor drain without waking the interpreter; the producer calls
  /// [`wake`](Self::wake) once it released its own lock.
  pub(crate) fn schedule_stage_actor_drain(&self, stage: usize) {
    self.inputs.with(|inputs| inputs.push_back(AsyncInput::StageActorDrain { stage }));
  }

  pub(crate) fn push_abort(&self, error: StreamError) {
    self.inputs.with(|inputs| inputs.push_back(AsyncInput::Abort { error }));
    self.notify_waker();
  }

  pub(crate) fn pop(&self) -> Option<AsyncInput> {
    self.inputs.with(VecDeque::pop_front)
  }

  /// Removes the inputs queued for `stage`, which stopped, and returns them so that the caller
  /// drops them outside the lock (`afterPostStop`: work queued for a stopped stage never runs).
  pub(crate) fn discard_stage(&self, stage: usize) -> Vec<AsyncInput> {
    self.inputs.with(|inputs| {
      let (discarded, kept): (Vec<AsyncInput>, Vec<AsyncInput>) =
        inputs.drain(..).partition(|input| input.stage() == Some(stage));
      inputs.extend(kept);
      discarded
    })
  }

  /// Removes every queued input, for an interpreter whose stages all stopped.
  pub(crate) fn take_all(&self) -> VecDeque<AsyncInput> {
    self.inputs.with(mem::take)
  }

  /// Returns the number of queued inputs.
  #[must_use]
  pub fn len(&self) -> usize {
    self.inputs.with(|inputs| inputs.len())
  }

  /// Returns `true` when no input is queued.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.len() == 0
  }
}
