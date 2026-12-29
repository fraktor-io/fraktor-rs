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

use std::{error::Error, fmt};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;

use crate::testconductor::barrier::BarrierData;

/// A client names another barrier than the open one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WrongBarrierError {
  /// The barrier that the client names.
  pub barrier: String,
  /// The connection of the client.
  pub client: ActorRef,
  /// The state of the coordinator.
  pub data: BarrierData,
}

impl fmt::Display for WrongBarrierError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    let (barrier, open) = (&self.barrier, &self.data.barrier);
    match self.data.clients.iter().find(|node| node.fsm == self.client) {
      | Some(node) => write!(formatter, "{}", node.name)?,
      | None => write!(formatter, "{}", self.client)?,
    }
    write!(formatter, " tried to enter '{barrier}' while we were waiting for '{open}'")
  }
}

impl Error for WrongBarrierError {}
