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

//! The interpreter's queue of async inputs (`ActorGraphInterpreter`'s `AsyncInput` mailbox traffic).

use alloc::{collections::VecDeque, vec::Vec};
use core::mem;

use super::{AsyncInput, InputAction};
use crate::kernel::{error::StreamError, sync::LockCell};

/// The async inputs that other threads queued for the stages of one interpreter, in arrival
/// order (one FIFO for every stage, as the island actor's mailbox).
pub struct AsyncInputQueue {
  inputs: LockCell<VecDeque<AsyncInput>>,
}

impl AsyncInputQueue {
  pub(crate) fn new() -> Self {
    Self { inputs: LockCell::new(VecDeque::new()) }
  }

  pub(crate) fn push(&self, stage: usize, action: InputAction) {
    self.inputs.with(|inputs| inputs.push_back(AsyncInput::Callback { stage, action }));
  }

  pub(crate) fn schedule_stage_actor_drain(&self, stage: usize) {
    self.inputs.with(|inputs| inputs.push_back(AsyncInput::StageActorDrain { stage }));
  }

  pub(crate) fn push_abort(&self, error: StreamError) {
    self.inputs.with(|inputs| inputs.push_back(AsyncInput::Abort { error }));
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
