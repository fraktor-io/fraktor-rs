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

//! The kind of result a kill switch completes with (`KillSwitch.scala:177-181`).

/// How a kill switch ends the streams it controls.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignalKind {
  /// `shutdown()`: the result is `Success(Done)` and each stage completes.
  Shutdown,
  /// `abort(ex)`: the result is `Failure(ex)` and each stage fails with `ex`.
  Abort,
}
