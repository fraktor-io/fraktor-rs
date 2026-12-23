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

//! Who moves the timer wheel.

/// What a tick of the timer wheel is made by, and which clock it follows.
#[derive(Clone, Copy)]
pub(crate) enum TickDriver {
  /// Somebody who drives the system by hand.
  Manual,
  /// The scheduler's own thread, on the clock of the scheduler.
  Background,
  /// The scheduler's own thread, on the clock of the platform.
  PlatformClock,
}
