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

//! The judgment on one event of a replay.

/// What a [`WriterHistory`](super::WriterHistory) says about the next event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Admission {
  /// Valid: the writer goes on.
  SameWriter,
  /// Valid: a new writer takes over. Events with the same or a higher number
  /// that are still held back are invalid now.
  NewWriter,
  /// Invalid: the number is lower than the last one of the same writer.
  WentBack,
  /// Invalid: a newer writer has replaced this one.
  OldWriter,
}
