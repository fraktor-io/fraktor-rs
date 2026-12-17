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

//! Failure raised when a substream endpoint is materialized a second time
//! (`StreamOfStreams.scala:873-875, 954-956`).

use core::{error::Error, fmt};

/// Signals that a [`SubSource`](super::source::SubSource) or [`SubSink`](super::sink::SubSink) was materialized
/// more than once (`createMaterializedTwiceException`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubstreamMaterializedTwiceError;
impl fmt::Display for SubstreamMaterializedTwiceError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("Substream cannot be materialized more than once")
  }
}
impl Error for SubstreamMaterializedTwiceError {}
