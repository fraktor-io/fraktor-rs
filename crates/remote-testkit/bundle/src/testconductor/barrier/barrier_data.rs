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

use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;

use crate::testconductor::controller::NodeInfo;

/// The data of the barrier coordinator, as its failures name it (`Conductor.scala:555`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BarrierData {
  /// The registered clients, in the order of their names.
  pub clients: Vec<NodeInfo>,
  /// The open barrier, or an empty text.
  pub barrier: String,
  /// The connections that have entered the open barrier, the latest one first. A connection that has
  /// entered twice is in the list twice.
  pub arrived: Vec<ActorRef>,
  /// The end of the last opened barrier on the clock of the actor system.
  pub deadline: Option<Duration>,
}
