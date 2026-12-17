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

//! Result of offering an element to a source queue (`QueueOfferResult.scala`).

use crate::kernel::error::StreamError;

/// Outcome of offering one element to [`BoundedSourceQueue`](super::BoundedSourceQueue)
/// or [`SourceQueueWithComplete`](super::SourceQueueWithComplete) (`QueueOfferResult`).
#[derive(Clone, Debug)]
pub enum QueueOfferResult {
  /// The element was accepted into the queue or pushed directly downstream.
  Enqueued,
  /// The element was dropped because the queue was full or terminating.
  Dropped,
  /// The stream failed with the given error.
  Failure(StreamError),
  /// The queue was completed or cancelled before the element could be enqueued.
  QueueClosed,
}
