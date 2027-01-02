// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The sources in the queue of a [`FlattenStage`](super::FlattenStage)
//! (`stream/src/main/scala/org/apache/pekko/stream/impl/fusing/InflightSources.scala:43-106`).

use crate::kernel::{error::StreamError, operators::stateful_map_concat::LookAhead, substream::sink::SubSinkInlet};

/// An inner source that has a slot.
pub(super) enum InnerSource<T> {
  /// Runs as a stream of its own (`attachAndMaterializeSource`).
  Running(SubSinkInlet<T>),
  /// Gives its elements without running (`InflightIteratorSource`, `SingleSource`).
  Shown(LookAhead<T>),
  /// Has nothing but the failure of its slot (`InflightCompletedFutureSource`).
  Over,
}

impl<T: Send + 'static> InnerSource<T> {
  /// Takes the next element if it is there (`hasNext`, `next()`).
  pub(super) fn take_element(&mut self) -> Result<Option<T>, StreamError> {
    match self {
      | Self::Running(inlet) if inlet.is_available() => inlet.grab().map(Some),
      | Self::Running(_) | Self::Over => Ok(None),
      | Self::Shown(elements) => elements.has_next()?.then(|| elements.next()).transpose(),
    }
  }

  /// Returns whether no element follows the last one taken (`isClosed`). For shown elements that is `!hasNext`,
  /// which computes the next one if their number is not known (`InflightSources.scala:54-58`).
  pub(super) fn is_closed(&mut self) -> Result<bool, StreamError> {
    match self {
      | Self::Running(inlet) => Ok(inlet.is_closed()),
      | Self::Shown(elements) => elements.has_next().map(|has_next| !has_next),
      | Self::Over => Ok(true),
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
