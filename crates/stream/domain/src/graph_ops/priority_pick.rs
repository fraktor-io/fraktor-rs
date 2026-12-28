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

//! One step of `MergePrioritized`'s weighted selection (`Graph.scala:405-433`).

use super::PriorityDraw;

/// Result of offering one input to a [`PriorityDraw`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PriorityPick {
  /// The offered input is selected.
  Selected,
  /// The offered input is skipped; continue with the remaining draw.
  Skip(PriorityDraw),
}
