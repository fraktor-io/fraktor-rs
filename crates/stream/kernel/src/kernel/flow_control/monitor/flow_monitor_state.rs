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

//! The state a [`FlowMonitor`](super::FlowMonitor) reports (`FlowMonitorState`, `FlowMonitor.scala:35-77`).

use crate::kernel::error::StreamError;

/// Where the monitored stream is: no element yet, the last element seen, or how it ended.
#[derive(Clone, Debug)]
pub enum FlowMonitorState<T> {
  /// No element has passed the stage yet (`Initialized`).
  Initialized,
  /// The last element that passed the stage (`Received`).
  Received(T),
  /// The stream failed, or the stage stopped without a terminal signal (`Failed`).
  Failed(StreamError),
  /// The stream completed, or downstream cancelled (`Finished`).
  Finished,
}

impl<T> FlowMonitorState<T> {
  pub(super) const fn is_terminal(&self) -> bool {
    matches!(self, Self::Failed(_) | Self::Finished)
  }

  /// Puts what `change` makes of the element in its place.
  pub(super) fn map<U>(self, change: impl FnOnce(T) -> U) -> FlowMonitorState<U> {
    match self {
      | Self::Initialized => FlowMonitorState::Initialized,
      | Self::Received(element) => FlowMonitorState::Received(change(element)),
      | Self::Failed(error) => FlowMonitorState::Failed(error),
      | Self::Finished => FlowMonitorState::Finished,
    }
  }
}
