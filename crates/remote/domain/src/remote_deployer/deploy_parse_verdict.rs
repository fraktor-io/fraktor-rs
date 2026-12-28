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

//! What a deployment section makes of its remote keys.

use super::{RemoteNodeName, RouterShape, TargetNodes};

/// What the remote deployer does with a section that the local one has read (`RemoteDeployer.scala:37-55`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeployParseVerdict {
  /// The actor is deployed on the node of `remote` (`RemoteDeployer.scala:42`).
  UseRemoteScope,
  /// Refused: `remote` is no address (`RemoteDeployer.scala:43`).
  RefuseNodeName,
  /// Refused: an item of `target.nodes` is no address (`RemoteDeployer.scala:45`).
  RefuseTargetNodes,
  /// The routees of the pool are deployed on the nodes of `target.nodes` (`RemoteDeployer.scala:49`).
  WrapPool,
  /// The deployment stays as the local deployer read it (`RemoteDeployer.scala:46, 50`).
  KeepLocal,
}

impl DeployParseVerdict {
  /// Judges a section in the order of Pekko: `target.nodes` counts only without a `remote`, and its items are
  /// read before the router is looked at.
  #[must_use]
  pub const fn of(remote: RemoteNodeName, nodes: TargetNodes, router: RouterShape) -> Self {
    match remote {
      | RemoteNodeName::Address => Self::UseRemoteScope,
      | RemoteNodeName::Unparseable => Self::RefuseNodeName,
      | RemoteNodeName::Blank => match nodes {
        | TargetNodes::Malformed => Self::RefuseTargetNodes,
        | TargetNodes::Empty => Self::KeepLocal,
        | TargetNodes::Addresses => match router {
          | RouterShape::Pool => Self::WrapPool,
          | RouterShape::NoRouter | RouterShape::Other => Self::KeepLocal,
        },
      },
    }
  }
}
