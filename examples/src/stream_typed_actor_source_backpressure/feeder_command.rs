// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Messages to the feeder (`Emitted` of `#actor-source-with-backpressure`).

/// What the stream tells its feeder.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FeederCommand {
  /// The stream emitted the latest job and accepts the next one.
  JobTaken,
  /// The stream completed, failed, or was cancelled.
  StreamEnded,
}
