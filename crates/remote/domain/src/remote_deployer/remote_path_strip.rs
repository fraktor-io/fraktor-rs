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

//! How the logical path of an actor is found in its physical one.

use super::PathHead;

/// The next step of the search for the deployment of a path (`RemoteActorRefProvider.scala:454-473`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemotePathStrip {
  /// The deployment is looked up by the elements behind the first one.
  LookUpBelow,
  /// The first [`HOP_ELEMENTS`](Self::HOP_ELEMENTS) elements are dropped, and the search goes on.
  DropHop,
  /// The path has no deployment.
  NoDeployment,
}

impl RemotePathStrip {
  /// The elements of one hop: `remote`, the protocol, and the host with the port.
  pub const HOP_ELEMENTS: usize = 3;

  /// Takes one step. `is_below_hop` says that a hop was dropped before. Then only `user` has deployments, and
  /// `system` has none.
  #[must_use]
  pub const fn of(head: PathHead, is_below_hop: bool) -> Self {
    match head {
      | PathHead::Remote => Self::DropHop,
      | PathHead::User => Self::LookUpBelow,
      | PathHead::System => {
        if is_below_hop {
          Self::NoDeployment
        } else {
          Self::LookUpBelow
        }
      },
      | PathHead::End | PathHead::Other => Self::NoDeployment,
    }
  }
}
