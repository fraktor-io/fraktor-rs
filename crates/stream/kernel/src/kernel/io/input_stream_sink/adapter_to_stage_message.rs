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

//! What the reader tells the stage (`InputStreamSinkStage.AdapterToStageMessage`).

/// A reader's notice to the stage, delivered through the stage's async callback.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AdapterToStageMessage {
  /// The reader consumed a chunk, so the stage may pull again (`ReadElementAcknowledgement`).
  ReadElementAcknowledgement,
  /// The reader closed the stream, so the stage completes (`Close`).
  Close,
}
