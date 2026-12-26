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

//! The failure of a materializer itself (`PhasedFusingActorMaterializer.scala`).

use core::{error::Error, fmt};

/// Why a materializer refuses to run or to inspect streams.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MaterializerError {
  /// The materializer was already shut down (`PhasedFusingActorMaterializer.scala:491`).
  ShutDown,
  /// The materializer shut down while it materialized a stream
  /// (`PhasedFusingActorMaterializer.scala:583-584`).
  ShutDownDuringMaterialization,
  /// The materializer has no `StreamSupervisor`, so no actor can run its streams. In Pekko every
  /// materializer has one.
  NoSupervisor,
  /// An `AfterDelay` cancellation needs a clock, and the materializer has none. In Pekko every
  /// materializer has a scheduler.
  NoClock,
  /// The streams of a materializer without a `StreamSupervisor` cannot be inspected
  /// (`MaterializerState.scala:47,58`).
  Unsupported,
}

impl fmt::Display for MaterializerError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      | Self::ShutDown => "Materializer has been shut down",
      | Self::ShutDownDuringMaterialization => "Materializer shut down during materialization",
      | Self::NoSupervisor => "StreamMaterializer has no StreamSupervisor",
      | Self::NoClock => "AfterDelay cancellation needs a clock, and the materializer has none",
      | Self::Unsupported => "Unsupported Materializer without a StreamSupervisor",
    })
  }
}

impl Error for MaterializerError {}
