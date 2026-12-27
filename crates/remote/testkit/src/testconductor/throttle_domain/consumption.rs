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

use super::ThrottleMode;

/// What a mode says to a payload (`ThrottlerTransportAdapter.scala:119`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::testconductor) struct Consumption {
  /// The mode for the next payload.
  pub(in crate::testconductor) next: ThrottleMode,
  /// Whether the payload may go on now.
  pub(in crate::testconductor) admitted: bool,
}
