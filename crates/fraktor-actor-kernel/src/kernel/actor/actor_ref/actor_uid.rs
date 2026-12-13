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

//! The uid of one incarnation of an actor.

/// The uid an incarnation of an actor carries.
///
/// Mirrors `ActorPath.uid` in Pekko: a signed 32-bit number assigned once
/// when the actor is created and kept across restarts. Zero
/// (`ActorCell.undefinedUid`) names no incarnation, as for guardians and
/// dead letters.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ActorUid {
  value: i32,
}

impl ActorUid {
  /// The uid that names no incarnation.
  pub(crate) const UNDEFINED: Self = Self { value: 0 };

  /// Wraps a raw uid, zero included.
  pub(crate) const fn new(value: i32) -> Self {
    Self { value }
  }

  /// Returns the raw uid.
  pub(crate) const fn get(self) -> i32 {
    self.value
  }
}
