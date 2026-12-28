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

//! What the deployment of an actor says about its place.

/// The scope of the deployment, after the settings for the path were merged into that of the props.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergedScope {
  /// No `RemoteScope`.
  NotRemote,
  /// A `RemoteScope` with an address of this system (`RemoteActorRefProvider.scala:486-488`).
  RemoteHere,
  /// A `RemoteScope` with the address of another system.
  RemoteElsewhere,
}
