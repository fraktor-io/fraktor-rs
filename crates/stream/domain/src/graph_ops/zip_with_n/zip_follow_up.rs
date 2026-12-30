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

//! What `ZipWithN` does behind a row (`Graph.scala:1314-1328`).

/// What the stage does after a row has left or has been dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ZipFollowUp {
  /// Ask every input for the next row.
  PullAll,
  /// Complete the stage, because an input has completed.
  CompleteStage,
  /// Fail the stage with the error of the zipper.
  FailStage,
}
