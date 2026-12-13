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

//! The kill switch interface (`KillSwitch`, `KillSwitch.scala:136-155`).

use crate::kernel::error::StreamError;

/// Ends the streams it controls from outside them.
pub trait KillSwitch {
  /// Completes the controlled streams: each stage completes downstream and cancels upstream.
  /// Only the first `shutdown` or `abort` has an effect.
  fn shutdown(&self);

  /// Fails the controlled streams with `error`: each stage fails downstream and cancels
  /// upstream. Only the first `shutdown` or `abort` has an effect.
  fn abort(&self, error: StreamError);
}
