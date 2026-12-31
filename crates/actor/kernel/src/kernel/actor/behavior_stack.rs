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

//! The stack of behaviours an actor installs with `become`.

#![cfg_attr(not(test), deny(clippy::expect_used))]

use alloc::{boxed::Box, vec::Vec};
use core::mem;

use crate::kernel::{
  actor::{supervision::ActorError, ActorContext},
  execution_host::ignore_unwind,
  message::Message,
};

#[cfg(test)]
#[path = "behavior_stack_test.rs"]
mod tests;

/// One behaviour frame that can answer a message.
///
/// It reads and writes the context of the delivery it handles, so it can
/// `become` or `unbecome` again while it runs.
pub(crate) type Frame = Box<dyn FnMut(&mut ActorContext<'_>, Message) -> Result<(), ActorError> + Send + 'static>;

/// The head a delivery runs, taken out of the stack so it can be called.
///
/// Pekko runs `behaviorStack.head` without removing it, so `become` and
/// `unbecome` edit the stack while the running frame is still on it. The port
/// leaves a `None` placeholder in the head slot and hands the frame to the
/// caller; `finish_running` puts it back into that placeholder if the slot is
/// still there, which reproduces Pekko's stack for every `become`/`unbecome`
/// the frame issues.
pub(crate) enum Running {
  /// The stack was empty, so the initial `Actor::receive` runs and no slot was
  /// taken.
  Receive,
  /// The frame taken from `index` runs; its slot holds `None` until it returns.
  Frame { index: usize, frame: Frame },
}

/// The behaviours an actor installs above its initial `receive`.
///
/// Mirrors the `behaviorStack` of `org.apache.pekko.actor.ActorCell`: the head
/// is the last element, and `become`/`unbecome` edit the same list while a
/// frame runs. The port stores only the frames that `become` installed; the
/// initial `Actor::receive` runs when the stack is empty, which stands for
/// Pekko's implicit `receive` bottom frame.
///
/// While a delivery runs, the head slot holds `None` (see [`Running`]); the
/// `become`/`unbecome` operations below still read and write `frames` as the
/// head-containing stack Pekko holds, so the placeholder takes the place of the
/// running frame exactly.
///
/// A frame holds values of the user, whose drops may panic, and a second panic
/// that leaves a drop while the first one unwinds aborts the process. So no two
/// frames are dropped in one unwind: whoever can report a panic takes the frames
/// with [`pop_frame`](Self::pop_frame), and the drop of the stack keeps the
/// panics of the frames it still has inside.
pub(crate) struct BehaviorStack {
  frames: Vec<Option<Frame>>,
}

impl BehaviorStack {
  /// Creates an empty stack, which runs the initial behaviour.
  pub(crate) fn new() -> Self {
    Self { frames: Vec::new() }
  }

  /// Returns whether no `become` frame is installed above the initial `receive`.
  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.frames.is_empty()
  }

  /// Installs `frame` as the new head, dropping the previous head below it.
  ///
  /// Mirrors `become(frame, discardOld = true)`, which is
  /// `behavior :: behaviorStack.tail` when the stack is non-empty: only the
  /// head is dropped and the frames below it stay. The old head goes last, so
  /// `frame` is installed even when that drop panics.
  pub(crate) fn change(&mut self, frame: Frame) {
    match self.frames.last_mut() {
      | Some(head) => drop(head.replace(frame)),
      | None => self.frames.push(Some(frame)),
    }
  }

  /// Installs `frame` above the current head.
  ///
  /// Mirrors `become(frame, discardOld = false)`, which is
  /// `behavior :: behaviorStack`.
  pub(crate) fn push(&mut self, frame: Frame) {
    self.frames.push(Some(frame));
  }

  /// Drops the head, restoring the frame below it.
  ///
  /// Mirrors `unbecome`, which drops the head and leaves the frame below it (or
  /// the initial `receive`, the implicit bottom frame, when the stack empties).
  pub(crate) fn pop(&mut self) {
    self.frames.pop();
  }

  /// Takes the head off the stack for the caller to drop, or `None` when no
  /// frame is left. The slot of a running frame holds nothing to drop.
  pub(crate) fn pop_frame(&mut self) -> Option<Frame> {
    while let Some(slot) = self.frames.pop() {
      if slot.is_some() {
        return slot;
      }
    }
    None
  }

  /// Takes the head out of the stack so it can run.
  ///
  /// The head slot is left as `None` while the frame runs, so the
  /// `change`/`push`/`pop` it calls operate on the same list Pekko holds. An
  /// empty stack runs the initial `receive`.
  pub(crate) fn take_running(&mut self) -> Running {
    match self.frames.last_mut().and_then(Option::take) {
      | Some(frame) => Running::Frame { index: self.frames.len() - 1, frame },
      | None => Running::Receive,
    }
  }

  /// Puts the running frame back into its head slot when it is still the slot.
  ///
  /// If the frame replaced the head with `become` or dropped it with
  /// `unbecome`, the slot is gone or holds another frame, so the running frame
  /// does not return, as Pekko has it. The caller gets it to drop.
  pub(crate) fn finish_running(&mut self, running: Running) -> Option<Frame> {
    let Running::Frame { index, frame } = running else {
      return None;
    };
    match self.frames.get_mut(index) {
      | Some(slot) if slot.is_none() => {
        *slot = Some(frame);
        None
      },
      | _ => Some(frame),
    }
  }
}

impl Drop for BehaviorStack {
  /// Drops each frame that nobody has taken, the head first. The stack may go
  /// while a panic unwinds, so no panic of a frame leaves it.
  fn drop(&mut self) {
    while let Some(frame) = self.pop_frame() {
      ignore_unwind(|| drop(frame));
    }
  }
}

/// Holds the behaviour head [`ActorContext::run_behavior`] took out of
/// the stack and puts it back when the delivery ends, on a panic as on
/// a return. A frame that has left the stack while it ran is dropped here, and
/// a panic of that drop stays inside when the delivery unwinds already.
///
/// The stack is named through a raw pointer because the running frame
/// receives the whole context, stack included, while it runs: the
/// guard must not hold a borrow of the stack across that call. The
/// pointer stays valid because the guard is dropped before the context
/// it was taken from, and the stack outlives both.
pub(super) struct RunningRestore {
  stack: *mut BehaviorStack,
  running: mem::ManuallyDrop<Running>,
  has_returned: bool,
}

impl RunningRestore {
  pub(super) fn new(stack: *mut BehaviorStack, running: Running) -> Self {
    Self { stack, running: mem::ManuallyDrop::new(running), has_returned: false }
  }

  pub(super) fn running(&mut self) -> &mut Running {
    &mut self.running
  }

  /// Puts the head back after a delivery that has returned, so a panic of a dropped frame gets out.
  pub(super) fn finish(mut self) {
    self.has_returned = true;
  }
}

impl Drop for RunningRestore {
  fn drop(&mut self) {
    // SAFETY: `drop` runs once and `self.running` is never accessed after this take.
    let running = unsafe { mem::ManuallyDrop::take(&mut self.running) };
    // SAFETY: the pointer names the stack of the context this guard
    // was taken from, which outlives the guard, and no other borrow
    // of that stack is alive here.
    let left = unsafe { &mut *self.stack }.finish_running(running);
    if self.has_returned {
      drop(left);
    } else {
      ignore_unwind(|| drop(left));
    }
  }
}
