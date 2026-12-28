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

//! Answer to a writer of `asOutputStream` that asks for a permit
//! (`OutputStreamSourceStage.scala:85`).

/// What a writer gets when it asks for one permit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PermitAcquisition {
  /// The writer holds one permit and may send its chunk.
  Acquired,
  /// No permit is free, and the writer waits for a release.
  Exhausted,
  /// The stage has stopped, and no permit will ever be given.
  Detached,
}
