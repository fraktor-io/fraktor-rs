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

//! Which routers can place their routees on target nodes.

/// The router of a deployment, as the remote deployer tells it apart (`RemoteDeployer.scala:46-51`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouterShape {
  /// `NoRouter`.
  NoRouter,
  /// A `Pool`, which creates its routees.
  Pool,
  /// A `Group` or a router of a user, whose routees exist elsewhere.
  Other,
}
