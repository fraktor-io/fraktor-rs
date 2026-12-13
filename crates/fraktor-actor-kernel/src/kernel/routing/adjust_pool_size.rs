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

//! Management message adjusting the number of child routees in a pool router.

/// Instructs a pool router head to grow or shrink its pool by `change`
/// routees, clamped so that a pool without a resizer never shrinks below one
/// routee.
///
/// Mirrors `org.apache.pekko.routing.AdjustPoolSize`. Group routers do not
/// handle this message and report it as unhandled.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdjustPoolSize {
  change: i32,
}

impl AdjustPoolSize {
  /// Creates an `AdjustPoolSize` command with the signed delta `change`.
  pub const fn new(change: i32) -> Self {
    Self { change }
  }

  /// Returns the signed routee count adjustment.
  pub const fn change(&self) -> i32 {
    self.change
  }
}
