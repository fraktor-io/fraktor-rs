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

//! Parent-side outlet for a substream (`SubSourceOutlet`, `StreamOfStreams.scala`).
use super::{SubstreamEvent, SubstreamHandle};
use crate::kernel::{
  attributes::SupervisionStrategyAttribute,
  error::StreamError,
  shape::InletId,
  stage::{callback::AsyncCallback, CreateContext, StageContext},
  supervision::SupervisionDecider,
  sync::{Arc, LockCell},
};
use alloc::collections::VecDeque;
pub(super) type EventChannel<T> = Arc<LockCell<(VecDeque<SubstreamEvent<T>>, bool)>>;
pub(crate) enum SubstreamControl {
  Pull(u64),
  Cancel(u64, Option<StreamError>),
  Timeout(u64),
}
pub(super) fn pull_in(cx: &mut StageContext<'_>, inlet: InletId) -> Result<(), StreamError> {
  if !cx.has_been_pulled(inlet) && !cx.is_closed_in(inlet) {
    cx.pull(inlet).map_err(StreamError::from_protocol)?;
  }
  Ok(())
}
pub(super) fn supervision_decider(cx: &CreateContext<'_>) -> SupervisionDecider {
  cx.inherited()
    .get::<SupervisionStrategyAttribute>()
    .map_or_else(SupervisionDecider::stopping, |attr| attr.decider().clone())
}

/// Parent-side endpoint pushing elements and terminal signals into a substream.
pub(crate) struct SubstreamOutlet<T> {
  id: u64,
  channel: EventChannel<T>,
  available: bool,
}
impl<T: Send + 'static> SubstreamOutlet<T> {
  pub(crate) fn pair(id: u64, control: AsyncCallback<SubstreamControl>) -> (Self, SubstreamHandle<T>) {
    let channel = Arc::new(LockCell::new((VecDeque::new(), false)));
    let handle = SubstreamHandle::new(id, channel.clone(), control);
    (Self { id, channel, available: false }, handle)
  }
  pub(crate) const fn id(&self) -> u64 {
    self.id
  }
  pub(crate) const fn is_available(&self) -> bool {
    self.available
  }
  pub(crate) const fn mark_available(&mut self) {
    self.available = true;
  }
  pub(crate) fn push(&mut self, element: T) {
    self.available = false;
    let dropped = self.channel.with(|(ev, closed)| {
      if *closed {
        Some(element)
      } else {
        ev.push_back(SubstreamEvent::Element(element));
        None
      }
    });
    drop(dropped);
  }
  pub(crate) fn finish(&mut self, error: Option<StreamError>) {
    self.available = false;
    let dropped = self.channel.with(|(ev, closed)| {
      if *closed {
        return error;
      }
      *closed = true;
      ev.push_back(error.map_or(SubstreamEvent::Complete, SubstreamEvent::Fail));
      None
    });
    drop(dropped);
  }
}
