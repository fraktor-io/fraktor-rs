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

//! Sender-side flush classification for `ActorOutputBoundary` (`ActorGraphInterpreter.scala:491-508`).

/// Classification of the boundary message emitted when flushing an output batch buffer.
#[cfg_attr(test, derive(Debug))]
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum OutputBatchFlushKind {
  /// Buffer is empty; emit nothing.
  None,
  /// Buffer holds one element; emit `OnNext`.
  Single,
  /// Buffer holds two or more elements; emit `OnNextBatch`.
  Batch,
}
