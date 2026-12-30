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

//! Outcome of weighing one element of `groupedWeighted` (`Ops.scala:813-830`).

/// What the `groupedWeighted` stage does with an element after its weight is known.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupStep {
  /// Fails the stage: the weight is negative.
  Refuse,
  /// Keeps the element and asks for the next one: the group is still too light.
  Keep,
  /// Keeps the element and emits the group: it has reached the minimum weight.
  Emit,
}
