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

//! Split boundary policy (`Split.SplitDecision`, `StreamOfStreams.scala:582-591`).

/// Controls whether [`SplitStage`](super::SplitStage) starts a new substream before or after an
/// element matching the predicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SplitDecision {
  /// Splits before the matching element; the element becomes the first element of the new
  /// substream.
  SplitBefore,
  /// Splits after the matching element; the element is the last element of the current substream.
  SplitAfter,
}
