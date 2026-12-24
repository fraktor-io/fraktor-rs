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

//! The failure of a publisher that has shut down as intended (`ActorPublisher.scala:32-34`).

use core::{error, fmt};

/// Signals that a publisher was used after its normal end, which is no failure of the stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NormalShutdownError;

impl fmt::Display for NormalShutdownError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("Cannot subscribe to shut-down Publisher")
  }
}

impl error::Error for NormalShutdownError {}
