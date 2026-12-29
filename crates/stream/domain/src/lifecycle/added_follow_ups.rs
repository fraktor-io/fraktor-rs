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

//! Pure outcome of `addFollowUp` (`GraphStage.scala:1314-1321`).

use super::FollowUpsTail;

/// What an emit queue looks like once emissions were added to it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AddedFollowUps {
  /// How many of the emissions behind the head stay. The others are cut off.
  pub kept: usize,
  /// Whether the added emissions hang behind those. Otherwise nothing leads to them.
  pub joins: bool,
  /// The tail of the head from now on.
  pub tail: FollowUpsTail,
}
