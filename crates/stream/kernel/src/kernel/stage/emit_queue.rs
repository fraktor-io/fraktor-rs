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

//! The queue that suspended emissions build on an outlet (`Emitting`, `GraphStage.scala:1278-1340`).

use alloc::collections::VecDeque;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_domain::lifecycle::{AddedFollowUps, FollowUpsTail};

use super::emission::Emission;
use crate::kernel::error::StreamError;

/// The emission that handles the next pull, and what `followUps` leads to from there.
#[derive(Default)]
pub(crate) struct EmitQueue {
  emissions: DropOneByOne<VecDeque<Emission>>,
  tail: FollowUpsTail,
  completions: usize,
}

impl EmitQueue {
  pub(crate) fn is_empty(&self) -> bool {
    self.emissions.is_empty()
  }

  /// Whether a completion is among the emissions.
  pub(crate) const fn completes(&self) -> bool {
    self.completions > 0
  }

  /// Empties the queue, whichever destructor panics.
  pub(crate) fn clear(&mut self, outcome: &mut Result<(), StreamError>) {
    self.completions = 0;
    self.emissions.drain(..).for_each(|emission| emission.release(outcome));
  }

  /// Drops a queue that nothing leads to any more, and goes on with the first panic after that.
  pub(crate) fn discard(mut self) {
    let mut dropped = Ok(());
    self.clear(&mut dropped);
    StreamError::raise(dropped);
  }

  /// Takes the head out while it pushes. Its tail stays here until [`dequeue`](Self::dequeue).
  pub(crate) fn take_head(&mut self) -> Option<Emission> {
    let head = self.emissions.pop_front()?;
    self.completions -= usize::from(matches!(head, Emission::Completion));
    Some(head)
  }

  /// Puts back a head that has more to push.
  pub(crate) fn restore_head(&mut self, head: Emission) {
    self.completions += usize::from(matches!(head, Emission::Completion));
    self.emissions.push_front(head);
  }

  /// `setOrAddEmitting` (`GraphStage.scala:1272-1276`).
  pub(crate) fn set_or_add(&mut self, emission: Emission) {
    let mut dropped = Ok(());
    let joins = if let Some(waiting) = self.emissions.len().checked_sub(1) {
      let added = self.tail.add(waiting, 1);
      self.cut_behind(1 + added.kept, added, &mut dropped);
      added.joins
    } else {
      self.tail = FollowUpsTail::new();
      true
    };
    if joins {
      self.completions += usize::from(matches!(emission, Emission::Completion));
      self.emissions.push_back(emission);
    } else {
      emission.release(&mut dropped);
    }
    StreamError::raise(dropped);
  }

  /// Adds the queue that the callback of the taken head has built, and gives it back if nothing
  /// leads to it (`GraphStage.scala:1288-1294`).
  pub(crate) fn follow_with(&mut self, mut emitted: Self) -> Option<Self> {
    if emitted.is_empty() {
      return None;
    }
    let added = self.tail.add(self.emissions.len(), emitted.emissions.len());
    let mut dropped = Ok(());
    self.cut_behind(added.kept, added, &mut dropped);
    StreamError::raise(dropped);
    if !added.joins {
      return Some(emitted);
    }
    self.completions += emitted.completions;
    self.emissions.append(&mut emitted.emissions);
    None
  }

  /// Hands the tail of the taken head on to the next emission (`GraphStage.scala:1336-1340`).
  pub(crate) fn dequeue(&mut self) {
    self.tail = self.tail.dequeue(self.emissions.len());
  }

  /// Moves a completion at the head behind the tail of what waits after it, and tells whether
  /// anything does (`GraphStage.scala:1296-1306,1323-1329`).
  pub(crate) fn passes_completion(&mut self) -> bool {
    if self.emissions.len() < 2 {
      return false;
    }
    if let Some(completion) = self.take_head() {
      self.dequeue();
      self.set_or_add(completion);
    }
    true
  }

  /// Whether the next to handle a pull is a completion.
  pub(crate) fn completion_is_next(&self) -> bool {
    matches!(self.emissions.front(), Some(Emission::Completion))
  }

  fn cut_behind(&mut self, kept: usize, added: AddedFollowUps, outcome: &mut Result<(), StreamError>) {
    let completes = |emission: &&Emission| matches!(emission, Emission::Completion);
    self.completions -= self.emissions.range(kept..).filter(completes).count();
    self.tail = added.tail;
    self.emissions.drain(kept..).for_each(|emission| emission.release(outcome));
  }
}

impl Drop for EmitQueue {
  /// Drops what a queue still holds behind a callback that failed. A panic of that callback may be unwinding, so
  /// none leaves this drop.
  fn drop(&mut self) {
    let mut dropped = Ok(());
    self.clear(&mut dropped);
    StreamError::run_cleanup(move || dropped);
  }
}
