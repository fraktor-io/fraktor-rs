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

//! Whether a child is the one that a path names (`RemoteDaemon.scala:127-134`).

/// The judgment on a child whose name a path has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildMatch {
  /// The path names this child.
  Same,
  /// The path names another incarnation, so it names nobody.
  OtherIncarnation,
}

impl ChildMatch {
  /// The `uid` of a path that names any incarnation (`ActorCell.undefinedUid`).
  const UNDEFINED_UID: i32 = 0;

  /// Compares the `uid` that a path asks for with the one of the child.
  #[must_use]
  pub const fn of(requested_uid: i32, child_uid: i32) -> Self {
    if requested_uid != Self::UNDEFINED_UID && requested_uid != child_uid {
      Self::OtherIncarnation
    } else {
      Self::Same
    }
  }
}
