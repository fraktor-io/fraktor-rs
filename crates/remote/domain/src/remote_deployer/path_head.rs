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

//! The first element of a path that a deployment is looked up for.

/// The first element of a path, or its end (`RemoteActorRefProvider.scala:456-471`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathHead {
  /// No element is left.
  End,
  /// `remote`, which begins a hop to another node: `remote`, the protocol, and the host with the port.
  Remote,
  /// `user`.
  User,
  /// `system`.
  System,
  /// Any other element.
  Other,
}
