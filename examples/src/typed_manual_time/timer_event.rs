// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Events emitted by [`replaceable_timer_actor`](super::replaceable_timer_actor).

/// Observable events sent by the replaceable-timer actor to its observer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimerEvent {
  /// Initial timer has been scheduled during actor startup.
  Started,
  /// A scheduled tick fired for the given generation number.
  Tock(i32),
  /// Timer replacement completed after running the slow-processing hook.
  SlowThenBumpAck,
}
