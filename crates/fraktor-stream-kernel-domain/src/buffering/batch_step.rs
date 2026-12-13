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

//! Outcome of offering one element to `batch` (`Ops.scala:1124-1167`).

/// How the `batch` stage handles one element given its remaining weight budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchStep {
  /// Starts a new aggregate with `seed` (no aggregate is being built).
  Seed,
  /// Folds the element into the current aggregate with `aggregate`.
  Aggregate,
  /// Keeps the element as pending and stops pulling: its cost exceeds the remaining budget.
  DeferToPending,
}
