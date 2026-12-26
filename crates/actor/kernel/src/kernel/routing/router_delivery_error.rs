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

//! The failure of a router that has no running actor system to ask through.

use core::{error::Error, fmt};

/// Why a scatter-gather or tail-chopping router could not ask its routees.
/// The sender of the message gets it in a
/// [`Status`](crate::kernel::actor::Status) failure.
///
/// A deadline that the scheduler itself refuses is reported as the
/// [`ScheduleError`](crate::kernel::actor::scheduler::ScheduleError) instead.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouterDeliveryError {
  /// The delivery has no dead letters of an actor system, and so no scheduler
  /// for its deadline. A Pekko router always has one
  /// (`ScatterGatherFirstCompleted.scala:67-71`, `TailChopping.scala:77`).
  NoActorSystem,
  /// The actor system has terminated, or tells no time, and takes no deadline
  /// (`LightArrayRevolverScheduler.scala:225,229,238`).
  SystemNotRunning,
}

impl fmt::Display for RouterDeliveryError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      | Self::NoActorSystem => "the router requires the dead letters of an actor system",
      | Self::SystemNotRunning => "the router requires a running actor system with a clock",
    })
  }
}

impl Error for RouterDeliveryError {}
