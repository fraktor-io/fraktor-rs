// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Internal reset policy for backoff supervisors.

use core::time::Duration;

/// Mirrors `org.apache.pekko.pattern.BackoffReset`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BackoffResetPolicy {
  /// Counter resets only on [`Reset`](crate::kernel::pattern::backoff::Reset).
  Manual,
  /// Counter resets automatically after the child stays up for `Duration`.
  Auto(Duration),
}
