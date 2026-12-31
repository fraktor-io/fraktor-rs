// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A claim on a key whose comparisons are still running.

use alloc::vec::Vec;

use crate::timer::TimerKey;

/// A start or a cancel that has not changed the timers yet.
pub(crate) struct OpenClaim {
  pub(crate) id: u64,
  pub(crate) key: TimerKey,
  /// The generations of the timers that started under the same key since the claim was opened. They
  /// end when it closes, because `updated` and `timers -= key` look the key up again
  /// (`TimerSchedulerImpl.scala:136-137,150-153`).
  pub(crate) started: Vec<u64>,
}
