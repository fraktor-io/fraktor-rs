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

//! The sources in the queue of a [`FlattenStage`](super::FlattenStage) (`InflightSources.scala:43-106`).

use fraktor_stream_domain::lifecycle::IteratorCompletion;

use crate::kernel::{error::StreamError, operators::concat::ElementIter, substream::sink::SubSinkInlet};

/// An inner source that has a slot.
pub(super) enum InnerSource<T> {
  /// Runs as a stream of its own (`attachAndMaterializeSource`).
  Running(SubSinkInlet<T>),
  /// Gives its elements without running (`InflightIteratorSource`, `SingleSource`).
  Shown(ElementIter<T>),
  /// Has given all it had.
  Over,
}

impl<T: Send + 'static> InnerSource<T> {
  /// Takes the next element if it is there (`hasNext`, `next()`). Elements that end are over from then on.
  pub(super) fn take_element(&mut self) -> Result<Option<T>, StreamError> {
    match self {
      | Self::Running(inlet) if inlet.is_available() => inlet.grab().map(Some),
      | Self::Running(_) | Self::Over => Ok(None),
      | Self::Shown(elements) => {
        let element = elements.next();
        if element.is_none() {
          *self = Self::Over;
        }
        Ok(element)
      },
    }
  }

  /// Returns whether no element follows the last one taken (`isClosed`). The end of elements that do not know
  /// their number shows only when the next one is taken.
  pub(super) fn is_closed(&self) -> bool {
    match self {
      | Self::Running(inlet) => inlet.is_closed(),
      | Self::Shown(elements) => IteratorCompletion::after_push(elements.size_hint().1) == IteratorCompletion::Complete,
      | Self::Over => true,
    }
  }

  /// Asks a running source for an element, once (`tryPull`, `InflightSources.scala:49`). Shown elements are
  /// there without that.
  pub(super) fn try_pull(&self) -> Result<(), StreamError> {
    match self {
      | Self::Running(inlet) if !inlet.is_closed() && !inlet.has_been_pulled() => inlet.pull(),
      | Self::Running(_) | Self::Shown(_) | Self::Over => Ok(()),
    }
  }
}
