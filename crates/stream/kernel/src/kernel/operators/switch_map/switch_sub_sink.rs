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

//! Endpoint through which an inner source of [`SwitchStage`](super::SwitchStage) feeds the stage
//! (`SubSinkInlet`, `GraphStage.scala`).

use core::{
  mem,
  task::{Context, Poll, Waker},
};

use crate::kernel::{
  error::StreamError,
  stage::callback::AsyncCallback,
  substream::SubstreamEvent,
  sync::{LockCell, Weak},
};

/// Demand the stage grants its current inner source, and the waker of a source waiting for it.
pub(super) struct SubDemand {
  pulled: bool,
  cancelled: bool,
  waker: Option<Waker>,
}

impl SubDemand {
  /// The demand of a freshly switched-to source, which the stage pulls at once (`Switch.scala:97`).
  pub(super) const fn pulled() -> Self {
    Self { pulled: true, cancelled: false, waker: None }
  }

  /// Grants one more element and returns the waker of the source waiting for it.
  pub(super) fn pull(&mut self) -> Option<Waker> {
    self.pulled = true;
    self.waker.take()
  }

  /// Cancels the source (`SubSinkInlet.cancel`) and returns the waker of a source waiting for
  /// demand, so it learns of the cancellation.
  pub(super) fn cancel(&mut self) -> Option<Waker> {
    self.cancelled = true;
    self.waker.take()
  }

  /// Spends the pending pull, unless the stage has cancelled the source.
  fn claim(&mut self) -> bool {
    let claimed = self.pulled && !self.cancelled;
    self.pulled = false;
    claimed
  }
}

/// Sink side of the inner source that [`SwitchStage`](super::SwitchStage) is currently switched
/// to.
///
/// The stage owns the demand. It pulls one element at a time and cancels the source by releasing
/// the demand when the next source arrives or when it stops. The stage drops whatever the source
/// sends after that, and whatever it sends after completing or failing (`SubSinkInlet`).
pub struct SwitchSubSink<T> {
  generation: u64,
  demand: Weak<LockCell<SubDemand>>,
  events: AsyncCallback<(u64, SubstreamEvent<T>)>,
}

impl<T: Send + 'static> SwitchSubSink<T> {
  pub(super) const fn new(
    generation: u64,
    demand: Weak<LockCell<SubDemand>>,
    events: AsyncCallback<(u64, SubstreamEvent<T>)>,
  ) -> Self {
    Self { generation, demand, events }
  }

  /// Returns `Ready(true)` while the stage has pulled, `Ready(false)` once the stage has
  /// cancelled this source, and otherwise registers the waker for the next pull.
  pub fn poll_pull(&self, cx: &mut Context<'_>) -> Poll<bool> {
    let Some(demand) = self.demand.upgrade() else {
      return Poll::Ready(false);
    };
    // The waker is cloned and dropped outside the lock, so a waker that polls this source again
    // from its clone or drop cannot re-enter the demand lock.
    let mut waiting = Some(cx.waker().clone());
    let (ready, replaced) = demand.with(|demand| {
      if demand.cancelled {
        (Some(false), None)
      } else if demand.pulled {
        (Some(true), None)
      } else {
        (None, mem::replace(&mut demand.waker, waiting.take()))
      }
    });
    drop(waiting);
    drop(replaced);
    ready.map_or(Poll::Pending, Poll::Ready)
  }

  /// Sends `element` for the pending pull and returns `true`. Without a pending pull, or after
  /// cancellation, drops `element` and returns `false`.
  pub fn push(&self, element: T) -> bool {
    let pulled = self.demand.upgrade().is_some_and(|demand| demand.with(SubDemand::claim));
    if pulled {
      self.events.invoke((self.generation, SubstreamEvent::Element(element)));
    }
    pulled
  }

  /// Completes this source.
  pub fn complete(&self) {
    self.events.invoke((self.generation, SubstreamEvent::Complete));
  }

  /// Fails this source, which fails the stage while it is still switched to it and this source
  /// has not completed.
  pub fn fail(&self, error: StreamError) {
    self.events.invoke((self.generation, SubstreamEvent::Fail(error)));
  }
}
