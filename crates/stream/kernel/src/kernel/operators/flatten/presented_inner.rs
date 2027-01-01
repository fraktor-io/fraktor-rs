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

//! What an inner source shows of itself to a [`FlattenStage`](super::FlattenStage)
//! (`StreamOfStreams.scala:127-150`, `FlattenConcat.scala:263-286`).

use alloc::boxed::Box;
use core::iter;

use crate::kernel::{error::StreamError, operators::concat::PresentedSource};

/// The content of an inner source that a [`FlattenStage`](super::FlattenStage) reads without running it.
pub enum PresentedInner<T> {
  /// No element and no failure (`TraversalBuilder.isEmptySource`). The stage drops the source.
  Empty,
  /// The elements in their order, followed by the completion. The stage takes each of them on demand, and looks for
  /// the next one ahead of that only if `size_hint` leaves open whether there is one (`hasNext`).
  Elements(Box<dyn Iterator<Item = T> + Send>),
  /// A failure without an element before it.
  Failed(StreamError),
}

impl<T: 'static> From<PresentedSource<T>> for PresentedInner<T> {
  fn from(source: PresentedSource<T>) -> Self {
    match source {
      | PresentedSource::Single(element) => Self::Elements(Box::new(iter::once_with(move || element()))),
      | PresentedSource::Iterable(elements) => Self::Elements(elements()),
      | PresentedSource::Failed(error) => Self::Failed(error),
    }
  }
}
