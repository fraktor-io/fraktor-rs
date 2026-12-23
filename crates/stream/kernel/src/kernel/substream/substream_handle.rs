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

//! Consumer-side handle for a substream emitted by a fan-out substream stage.
use super::{substream_outlet::EventChannel, SubstreamControl, SubstreamEvent};
use crate::kernel::{error::StreamError, stage::callback::AsyncCallback};
use portable_atomic::{AtomicBool, Ordering};

/// Consumer handle for a substream emitted by [`GroupByStage`](super::GroupByStage) or
/// [`SplitStage`](super::SplitStage).
///
/// Dropping a handle that was pulled cancels its substream, as a consumer that goes away does. A
/// handle that is dropped without a pull was never subscribed: its substream ends by the
/// subscription timeout of the parent stage.
pub struct SubstreamHandle<T> {
  id: u64,
  channel: EventChannel<T>,
  control: AsyncCallback<SubstreamControl>,
  pulled: AtomicBool,
}
impl<T: Send + 'static> SubstreamHandle<T> {
  pub(super) const fn new(id: u64, channel: EventChannel<T>, control: AsyncCallback<SubstreamControl>) -> Self {
    Self { id, channel, control, pulled: AtomicBool::new(false) }
  }
  /// Returns the substream identifier assigned by the parent stage.
  #[must_use]
  pub const fn id(&self) -> u64 {
    self.id
  }
  /// Requests the next element from the parent stage for this substream.
  pub fn pull(&self) {
    self.pulled.store(true, Ordering::Relaxed);
    self.control.invoke(SubstreamControl::Pull(self.id));
  }
  /// Cancels this substream with an optional failure `cause`.
  pub fn cancel(&self, cause: Option<StreamError>) {
    self.control.invoke(SubstreamControl::Cancel(self.id, cause));
  }
  /// Signals that the substream subscription timed out before its first pull.
  pub fn timeout(&self) {
    self.control.invoke(SubstreamControl::Timeout(self.id));
  }
  /// Removes and returns the next buffered [`SubstreamEvent`] delivered by the parent stage.
  #[must_use]
  pub fn poll_event(&self) -> Option<SubstreamEvent<T>> {
    self.channel.with(|(events, _)| events.pop_front())
  }
  /// Returns `true` once the parent stage has completed or failed this substream.
  #[must_use]
  pub fn is_closed(&self) -> bool {
    self.channel.with(|(_, closed)| *closed)
  }
}
impl<T> Drop for SubstreamHandle<T> {
  fn drop(&mut self) {
    // The parent ignores the cancellation of a substream it has closed.
    if *self.pulled.get_mut() {
      self.control.invoke(SubstreamControl::Cancel(self.id, None));
    }
  }
}
