// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The setting `heartbeat-interval`.

use core::time::Duration;

/// The value of `heartbeat-interval` in a [`LeaseConfig`](super::LeaseConfig).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeartbeatInterval {
  /// A tenth of the heartbeat timeout, and at least five seconds. Pekko writes this as the empty
  /// string (`TimeoutSettings.scala:25-26`).
  FromTimeout,
  /// This interval.
  Every(Duration),
}
