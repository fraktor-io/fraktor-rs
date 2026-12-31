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

//! What a [`VirtualProcessor`](super::VirtualProcessor) holds.

use core::mem;

use fraktor_stream_domain::boundary::virtual_processor::VirtualProcessorPhase;

use super::stream_end::StreamEnd;
use crate::kernel::{
  boundary::{Subscriber, Subscription},
  error::StreamError,
  sync::Arc,
};

/// The phase, with the sides that came. The atomic reference of Pekko holds the same in one object
/// (`StreamLayout.scala:131`).
pub(super) struct ProcessorState<T> {
  pub(super) phase: VirtualProcessorPhase,
  pub(super) subscriber: Option<Arc<dyn Subscriber<T>>>,
  pub(super) subscription: Option<Arc<dyn Subscription>>,
  pub(super) end: Option<StreamEnd>,
}

impl<T> ProcessorState<T> {
  pub(super) const fn new() -> Self {
    Self { phase: VirtualProcessorPhase::Vacant, subscriber: None, subscription: None, end: None }
  }

  /// `set(Inert)`. The caller drops the state that was there after the lock is free.
  pub(super) const fn end(&mut self) -> Self {
    let ended = Self { phase: VirtualProcessorPhase::Inert, subscriber: None, subscription: None, end: None };
    mem::replace(self, ended)
  }

  /// Drops each side alone, so that a destructor that panics keeps neither the other side nor what the caller
  /// does next.
  pub(super) fn release(self) {
    let Self { phase: _, subscriber, subscription, end } = self;
    StreamError::run_cleanup(move || subscriber);
    StreamError::run_cleanup(move || subscription);
    StreamError::run_cleanup(move || end);
  }
}
