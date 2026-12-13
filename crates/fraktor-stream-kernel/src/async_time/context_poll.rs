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

//! What a context pipeline answers when the stage asks it for the next pair.

use crate::kernel::error::StreamError;

/// The answer of one pull on a [`FlowWithContext`](super::FlowWithContext) pipeline.
pub(crate) enum ContextPoll<T> {
  /// The next value, produced for the downstream demand.
  Ready(T),
  /// Nothing can be produced until upstream pushes another element.
  Pending,
  /// Nothing more comes: upstream ended and nothing is buffered, or a truncating
  /// operator reached its end.
  Finished,
  /// The stream failed, after every `mapError` on the way.
  Failed(StreamError),
}

impl<T> ContextPoll<T> {
  /// Maps a ready value, keeping the other answers.
  pub(crate) fn map<U>(self, f: impl FnOnce(T) -> U) -> ContextPoll<U> {
    match self {
      | Self::Ready(value) => ContextPoll::Ready(f(value)),
      | Self::Pending => ContextPoll::Pending,
      | Self::Finished => ContextPoll::Finished,
      | Self::Failed(error) => ContextPoll::Failed(error),
    }
  }
}
